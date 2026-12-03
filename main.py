"""
CloudWin 11 backend
===================
FastAPI + Uvicorn + WebSockets.

Architecture: the phone supplies RAM/CPU for local rendering and execution, cloud/TeraBox
holds user files and state, and this server only coordinates: account-level one-time
Windows 11 install state, PC-equivalent spec mapping, workspace state and input events.

Lag-free design:
  * PING is answered inline in the receive loop (never queued).
  * MOUSE_MOVE / JOYSTICK are coalesced: only the newest sample is kept, so they cannot pile up.
  * Discrete events go through a bounded per-session queue drained by one worker task.
  * Discrete input is token-bucket rate limited; slow clients are dropped on send timeout.
  * Disk writes are atomic and run in a thread so the event loop is never blocked.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import tempfile
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote_plus, urlparse

from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

try:  # optional fast JSON
    import orjson

    def dumps(o: Any) -> str:
        return orjson.dumps(o).decode()

    loads = orjson.loads
except ImportError:  # pragma: no cover
    def dumps(o: Any) -> str:
        return json.dumps(o, separators=(",", ":"))

    loads = json.loads

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("cloudwin11")

# --------------------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------------------
SERVICE = "cloudwin11-backend"
MODE = "mobile_compute_cloud_storage"
VERSION = "1.0.0"
MAX_MSG_BYTES = 65536
MAX_SESSIONS_PER_ACCOUNT = 5
IDLE_TIMEOUT_S = 120
SEND_TIMEOUT_S = 3.0
INPUT_RATE_PER_S = 400.0
INPUT_BURST = 600.0
INSTALL_STALE_S = 1800
MAX_WINDOWS = 20
MAX_PRESSED = 64
STARTED_AT = time.time()

PING_INTERVAL_MS = 2000


def now_ms() -> int:
    return int(time.time() * 1000)


def clamp(v: Any, lo: float, hi: float, default: float = 0.0) -> float:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return default
    if f != f or f in (float("inf"), float("-inf")):
        return default
    return max(lo, min(hi, f))


def clean_str(v: Any, maxlen: int = 64) -> str:
    if v is None:
        return ""
    return str(v).strip()[:maxlen]


def first(d: Dict[str, Any], *keys: str) -> Any:
    for k in keys:
        v = d.get(k)
        if v is not None and v != "":
            return v
    return None


ACCOUNT_RE = re.compile(r"^[A-Za-z0-9._@+\-]{3,128}$")


def normalize_account(raw: Any) -> str:
    s = clean_str(raw, 129).lower()
    return s if ACCOUNT_RE.match(s) else ""


def parse_gb(v: Any, big_is_mb: bool = False) -> float:
    """Parse '8', 8, '8GB', '8192MB', '1TB' to gigabytes."""
    if v is None or isinstance(v, bool):
        return 0.0
    if isinstance(v, (int, float)):
        x = float(v)
        if x != x or x < 0:
            return 0.0
        return x / 1024.0 if (big_is_mb and x > 256) else x
    m = re.search(r"(\d+(?:\.\d+)?)\s*(tb|gb|g|mb|m)?", str(v).lower())
    if not m:
        return 0.0
    x = float(m.group(1))
    unit = m.group(2) or ""
    if unit in ("mb", "m"):
        return x / 1024.0
    if unit == "tb":
        return x * 1024.0
    if not unit and big_is_mb and x > 256:
        return x / 1024.0
    return x


# --------------------------------------------------------------------------------------
# Persistent account-level state (JSON file with safe fallback)
# --------------------------------------------------------------------------------------
class StateStore:
    def __init__(self, path: str) -> None:
        self.path = self._choose_path(path)
        self.lock = asyncio.Lock()
        self.data: Dict[str, Any] = self._load()
        log.info("state file: %s", self.path)

    @staticmethod
    def _writable(path: str) -> bool:
        try:
            d = os.path.dirname(os.path.abspath(path)) or "."
            os.makedirs(d, exist_ok=True)
            probe = os.path.join(d, ".probe-" + uuid.uuid4().hex)
            with open(probe, "w", encoding="utf-8") as f:
                f.write("ok")
            os.remove(probe)
            return True
        except OSError:
            return False

    def _choose_path(self, path: str) -> str:
        if self._writable(path):
            return path
        fb = os.path.join(tempfile.gettempdir(), "cloudwin_state.json")
        log.warning("state path %s not writable, falling back to %s", path, fb)
        return fb

    def _load(self) -> Dict[str, Any]:
        empty: Dict[str, Any] = {"version": 1, "accounts": {}}
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict) and isinstance(d.get("accounts"), dict):
                return d
            raise ValueError("unexpected state shape")
        except FileNotFoundError:
            return empty
        except Exception as e:  # corrupt file: keep a copy, start clean
            log.error("state load failed (%s); starting empty", e)
            try:
                os.replace(self.path, "%s.corrupt-%d" % (self.path, int(time.time())))
            except OSError:
                pass
            return empty

    def account(self, account_id: str) -> Dict[str, Any]:
        acc = self.data["accounts"].get(account_id)
        if not isinstance(acc, dict):
            acc = {}
            self.data["accounts"][account_id] = acc
        t = now_ms()
        defaults: Dict[str, Any] = {
            "installed": False,
            "installStatus": "none",  # none | installing | installed
            "installedAt": None,
            "installStartedAt": None,
            "installingSession": None,
            "installProgress": 0,
            "version": None,
            "createdAt": t,
            "lastSeen": t,
            "devices": {},
            "workspace": {"windows": []},
        }
        for k, v in defaults.items():
            if k not in acc:
                acc[k] = v
        if not isinstance(acc.get("devices"), dict):
            acc["devices"] = {}
        if not isinstance(acc.get("workspace"), dict):
            acc["workspace"] = {"windows": []}
        cloud = acc.get("cloud")
        if not isinstance(cloud, dict):
            cloud = {}
            acc["cloud"] = cloud
        root = "/CloudWin11/" + hashlib.sha256(account_id.encode()).hexdigest()[:16]
        cloud.setdefault("provider", "terabox")
        cloud.setdefault("connected", False)
        cloud.setdefault("root", root)
        if not isinstance(cloud.get("storage"), dict):
            cloud["storage"] = {}
        return acc

    def _write(self, payload: str) -> None:
        tmp = self.path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.path)
        except OSError as e:
            log.error("state write failed: %s", e)

    async def save(self) -> None:
        async with self.lock:
            payload = json.dumps(self.data, separators=(",", ":"))
            await asyncio.to_thread(self._write, payload)


store = StateStore(os.environ.get("STATE_FILE", "./data/cloudwin_state.json"))


# --------------------------------------------------------------------------------------
# Mobile spec -> PC equivalent mapping
# --------------------------------------------------------------------------------------
def parse_screen(v: Any, raw: Dict[str, Any]) -> Dict[str, Any]:
    w = h = dpr = hz = None
    if isinstance(v, dict):
        w = first(v, "width", "w")
        h = first(v, "height", "h")
        dpr = first(v, "dpr", "pixelRatio", "devicePixelRatio")
        hz = first(v, "refreshRate", "hz", "fps")
    elif isinstance(v, str):
        nums = re.findall(r"\d+(?:\.\d+)?", v)
        if len(nums) >= 2:
            w, h = nums[0], nums[1]
    if w is None:
        w = first(raw, "screenWidth", "width")
    if h is None:
        h = first(raw, "screenHeight", "height")
    if dpr is None:
        dpr = first(raw, "dpr", "pixelRatio", "devicePixelRatio")
    if hz is None:
        hz = first(raw, "refreshRate", "hz")
    refresh = int(clamp(hz, 0, 240, 60)) or 60
    return {
        "width": int(clamp(w, 0, 10000, 0)),
        "height": int(clamp(h, 0, 10000, 0)),
        "dpr": round(clamp(dpr, 0.5, 8, 1.0), 2),
        "refreshRate": refresh,
    }


def sanitize_mobile_specs(raw: Any) -> Dict[str, Any]:
    raw = raw if isinstance(raw, dict) else {}
    ram = clamp(
        parse_gb(first(raw, "ramGB", "ram_gb", "ram", "memoryGB", "deviceMemory", "memory"), big_is_mb=True),
        0,
        64,
    )
    cpu = clean_str(first(raw, "cpu", "cpuName", "chipset", "soc", "processor"), 80)
    cores = int(clamp(first(raw, "cores", "cpuCores", "hardwareConcurrency", "threads"), 0, 32))
    freq = clamp(first(raw, "maxFreqGHz", "cpuGHz", "freqGHz", "maxFrequencyGHz"), 0, 6)
    return {
        "ramGB": round(ram, 2),
        "cpu": cpu or "Unknown",
        "cores": cores,
        "maxFreqGHz": round(freq, 2),
        "gpu": clean_str(first(raw, "gpu", "gpuName"), 80),
        "model": clean_str(first(raw, "model", "device"), 64),
        "os": clean_str(first(raw, "os", "platform"), 32),
        "screen": parse_screen(first(raw, "screen", "display", "resolution"), raw),
    }


_T9 = re.compile(
    r"8\s*elite|x\s*elite|x\s*plus|\ba1[789]\b|\bapple\s*m\d|dimensity\s*9[4-9]\d\d|tensor\s*g[5-9]"
)
_T7 = re.compile(
    r"\b8s?\s*gen\s*[234]\b|dimensity\s*(9[23]\d\d|8[4-9]\d\d)|exynos\s*2[34]\d\d|tensor\s*g[34]\b|\ba16\b|\bsm8[56]\d\d"
)
_T5 = re.compile(
    r"\b8\+?\s*gen\s*1\b|\b(888|870|865|855)\b|\b7\+?\s*gen\s*[23]\b|dimensity\s*(9000|9[01]\d\d|8[0-3]\d\d|7[3-9]\d\d)"
    r"|exynos\s*2[12]\d\d|tensor\s*g[12]\b|\ba1[45]\b|\bsm8[0-4]\d\d"
)

PC_PROFILES: Dict[int, Dict[str, Any]] = {
    3: {"cpu": "AMD Ryzen 3 5300U-class", "cores": 4, "threads": 8, "base": 2.6, "boost": 3.8,
        "gpu": "AMD Radeon Vega 6-class", "res": (1280, 720), "max_hz": 60, "scale": 0.75,
        "profile": "light", "fps": 30},
    5: {"cpu": "AMD Ryzen 5 5500U-class", "cores": 6, "threads": 12, "base": 2.1, "boost": 4.0,
        "gpu": "AMD Radeon Vega 7-class", "res": (1600, 900), "max_hz": 60, "scale": 0.85,
        "profile": "balanced", "fps": 45},
    7: {"cpu": "AMD Ryzen 7 5800U-class", "cores": 8, "threads": 16, "base": 1.9, "boost": 4.4,
        "gpu": "AMD Radeon Vega 8-class", "res": (1920, 1080), "max_hz": 90, "scale": 1.0,
        "profile": "performance", "fps": 60},
    9: {"cpu": "AMD Ryzen 9 6900HX-class", "cores": 8, "threads": 16, "base": 3.3, "boost": 4.9,
        "gpu": "AMD Radeon 680M-class", "res": (1920, 1080), "max_hz": 120, "scale": 1.0,
        "profile": "ultra", "fps": 90},
}


def classify_tier(specs: Dict[str, Any]) -> int:
    name = specs.get("cpu", "").lower()
    tier = 0
    if _T9.search(name):
        tier = 9
    elif _T7.search(name):
        tier = 7
    elif _T5.search(name):
        tier = 5
    if tier == 0:
        cores, freq = specs.get("cores", 0), specs.get("maxFreqGHz", 0)
        if cores >= 8 and freq >= 3.0:
            tier = 7
        elif cores >= 8 and freq >= 2.4:
            tier = 5
        else:
            tier = 3
    ram = specs.get("ramGB", 0)
    if 0 < ram < 4:
        tier = min(tier, 3)
    elif 0 < ram < 6:
        tier = min(tier, 5)
    elif 0 < ram < 8 and tier == 9:
        tier = 7
    return tier


def map_pc_specs(specs: Dict[str, Any]) -> Dict[str, Any]:
    tier = classify_tier(specs)
    p = PC_PROFILES[tier]
    ram = specs.get("ramGB", 0)
    alloc = max(1.0, round(ram * 0.6 * 2) / 2) if ram > 0 else 2.0  # 60% of phone RAM for the PC workspace
    refresh = min(specs.get("screen", {}).get("refreshRate", 60) or 60, p["max_hz"])
    return {
        "os": "Windows 11",
        "cpu": p["cpu"],
        "cpuTier": "Ryzen %d" % tier,
        "cores": p["cores"],
        "threads": p["threads"],
        "baseGHz": p["base"],
        "boostGHz": p["boost"],
        "gpu": p["gpu"],
        "ramGB": alloc,
        "deviceRamGB": ram,
        "resolution": {"width": p["res"][0], "height": p["res"][1]},
        "refreshRate": refresh,
        "renderScale": p["scale"],
        "profile": p["profile"],
        "targetFps": p["fps"],
        "mappedFrom": {"cpu": specs.get("cpu"), "cores": specs.get("cores")},
    }


def update_cloud_meta(acc: Dict[str, Any], m: Dict[str, Any]) -> None:
    cloud = acc["cloud"]
    if "teraboxConnected" in m:
        cloud["connected"] = bool(m["teraboxConnected"])
    st = first(m, "teraboxStorage", "cloudStorage", "storage")
    if isinstance(st, dict):
        total = parse_gb(first(st, "totalGB", "total_gb", "total", "quotaGB", "quota"))
        used = parse_gb(first(st, "usedGB", "used_gb", "used"))
        if total > 0 or used > 0:
            cloud["storage"] = {
                "totalGB": round(total, 2),
                "usedGB": round(used, 2),
                "freeGB": round(max(0.0, total - used), 2),
                "updatedAt": now_ms(),
            }


def cloud_info(acc: Dict[str, Any]) -> Dict[str, Any]:
    c = acc["cloud"]
    root = c["root"]
    return {
        "provider": c.get("provider", "terabox"),
        "connected": bool(c.get("connected")),
        "root": root,
        "paths": {
            "image": root + "/windows11.img",
            "userData": root + "/userdata",
            "state": root + "/state.json",
        },
        "storage": c.get("storage", {}),
        "installed": bool(acc.get("installed")),
        "installedAt": acc.get("installedAt"),
        "version": acc.get("version"),
    }


def install_plan(acc: Dict[str, Any]) -> Dict[str, Any]:
    root = acc["cloud"]["root"]
    return {
        "oneTime": True,
        "scope": "account",
        "target": "terabox",
        "root": root,
        "imagePath": root + "/windows11.img",
        "statePath": root + "/state.json",
        "minFreeGB": 20,
        "steps": [
            "verify_terabox_session",
            "reserve_cloud_storage",
            "download_windows11_image",
            "prepare_local_runtime",
            "register_install",
        ],
        "report": "Send INSTALL_PROGRESS {percent, stage} while installing, then INSTALL_COMPLETE.",
    }


# --------------------------------------------------------------------------------------
# Apps, URLs, YouTube, shortcuts
# --------------------------------------------------------------------------------------
APPS: Dict[str, Tuple[str, str, Optional[str]]] = {
    "youtube": ("YouTube", "web", "https://www.youtube.com"),
    "browser": ("Browser", "web", "https://www.google.com"),
    "gmail": ("Gmail", "web", "https://mail.google.com"),
    "maps": ("Maps", "web", "https://maps.google.com"),
    "file_explorer": ("File Explorer", "builtin", None),
    "this_pc": ("This PC", "builtin", None),
    "settings": ("Settings", "builtin", None),
    "notepad": ("Notepad", "builtin", None),
    "calculator": ("Calculator", "builtin", None),
    "terminal": ("Terminal", "builtin", None),
    "task_manager": ("Task Manager", "builtin", None),
    "paint": ("Paint", "builtin", None),
    "photos": ("Photos", "builtin", None),
    "store": ("Microsoft Store", "builtin", None),
    "recycle_bin": ("Recycle Bin", "builtin", None),
}
APP_ALIASES = {
    "chrome": "browser", "edge": "browser", "firefox": "browser", "web": "browser",
    "explorer": "file_explorer", "files": "file_explorer", "file_manager": "file_explorer",
    "cmd": "terminal", "powershell": "terminal", "command_prompt": "terminal",
    "taskmgr": "task_manager", "calc": "calculator", "yt": "youtube", "you_tube": "youtube",
    "microsoft_store": "store", "pc": "this_pc", "my_computer": "this_pc",
    "control_panel": "settings", "mail": "gmail",
}
YT_HOSTS = {
    "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be",
    "www.youtu.be", "youtube-nocookie.com", "www.youtube-nocookie.com",
}
VID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
PL_RE = re.compile(r"^[A-Za-z0-9_-]{10,64}$")
HOSTLIKE_RE = re.compile(r"^[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:[:/?#].*)?$")


def resolve_app(name: str) -> Optional[str]:
    key = re.sub(r"[\s\-.]+", "_", name.strip().lower())
    key = APP_ALIASES.get(key, key)
    return key if key in APPS else None


def validate_url(u: str) -> Optional[str]:
    u = clean_str(u, 2048)
    if not u:
        return None
    if "://" not in u and HOSTLIKE_RE.match(u):
        u = "https://" + u
    try:
        p = urlparse(u)
    except ValueError:
        return None
    if p.scheme not in ("http", "https") or not p.hostname:
        return None
    return u


def youtube_links(video_id: str, playlist: str = "") -> Tuple[str, Dict[str, Any]]:
    url = "https://www.youtube.com/watch?v=" + video_id
    embed = "https://www.youtube.com/embed/%s?autoplay=1&rel=0&playsinline=1" % video_id
    if playlist:
        url += "&list=" + playlist
        embed += "&list=" + playlist
    return url, {"videoId": video_id, "embedUrl": embed}


def youtube_from_url(url: str) -> Tuple[str, Dict[str, Any]]:
    p = urlparse(url)
    host = (p.hostname or "").lower()
    qs = parse_qs(p.query)
    vid = None
    if host.endswith("youtu.be"):
        vid = p.path.strip("/").split("/")[0] if p.path.strip("/") else None
    elif p.path == "/watch":
        vid = (qs.get("v") or [None])[0]
    else:
        m = re.match(r"^/(?:shorts|embed|live|v)/([A-Za-z0-9_-]{11})", p.path)
        if m:
            vid = m.group(1)
    pl = (qs.get("list") or [""])[0]
    pl = pl if PL_RE.match(pl or "") else ""
    if vid and VID_RE.match(vid):
        return youtube_links(vid, pl)
    if pl:
        return url, {"playlistId": pl, "embedUrl": "https://www.youtube.com/embed/videoseries?list=" + pl}
    return url, {}


def canon_combo(combo: str) -> str:
    aliases = {"meta": "win", "windows": "win", "super": "win", "cmd": "win", "control": "ctrl",
               "escape": "esc", "option": "alt", "return": "enter"}
    parts = [aliases.get(p.strip().lower(), p.strip().lower()) for p in combo.split("+") if p.strip()]
    mods = [x for x in ("ctrl", "alt", "shift", "win") if x in parts]
    keys = [p for p in parts if p not in ("ctrl", "alt", "shift", "win")]
    return "+".join(mods + keys)


SHORTCUTS = {
    "copy": "ctrl+c", "paste": "ctrl+v", "cut": "ctrl+x", "undo": "ctrl+z", "redo": "ctrl+y",
    "select_all": "ctrl+a", "save": "ctrl+s", "find": "ctrl+f", "new_tab": "ctrl+t",
    "close_tab": "ctrl+w", "refresh": "f5", "fullscreen": "f11",
    "close_window": "alt+f4", "switch_window": "alt+tab", "task_view": "win+tab",
    "show_desktop": "win+d", "start": "win", "search": "win+s", "settings": "win+i",
    "file_explorer": "win+e", "run": "win+r", "lock": "win+l", "screenshot": "win+shift+s",
    "task_manager": "ctrl+shift+esc", "minimize_all": "win+m", "widgets": "win+w",
    "notifications": "win+n", "quick_settings": "win+a",
}
SHORTCUT_COMBOS = {name: canon_combo(c) for name, c in SHORTCUTS.items()}
COMBO_TO_NAME = {c: n for n, c in SHORTCUT_COMBOS.items()}


# --------------------------------------------------------------------------------------
# Sessions
# --------------------------------------------------------------------------------------
@dataclass(eq=False)
class Session:
    id: str
    ws: WebSocket
    connected_at: float = field(default_factory=time.time)
    last_activity: float = field(default_factory=time.time)
    account: str = ""
    device_id: str = ""
    authed: bool = False
    mounted: bool = False
    logged_out: bool = False
    closed: bool = False
    specs: Dict[str, Any] = field(default_factory=dict)
    pc: Dict[str, Any] = field(default_factory=dict)
    cursor: Dict[str, float] = field(default_factory=lambda: {"x": 0.0, "y": 0.0})
    buttons: set = field(default_factory=set)
    keys: set = field(default_factory=set)
    pad: set = field(default_factory=set)
    sticks: Dict[str, Tuple[float, float]] = field(default_factory=lambda: {"left": (0.0, 0.0), "right": (0.0, 0.0)})
    windows: List[Dict[str, Any]] = field(default_factory=list)
    focused: str = ""
    queue: Deque[Dict[str, Any]] = field(default_factory=lambda: deque(maxlen=512))
    pending_move: Optional[Dict[str, Any]] = None
    pending_sticks: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    tokens: float = INPUT_BURST
    last_refill: float = field(default_factory=time.monotonic)
    last_warn: float = 0.0
    dropped: int = 0
    worker: Optional[asyncio.Task] = None


SESSIONS: Dict[str, Session] = {}
ACCOUNT_SESSIONS: Dict[str, set] = {}


def account_sessions(account: str) -> List[Session]:
    return [SESSIONS[i] for i in list(ACCOUNT_SESSIONS.get(account, ())) if i in SESSIONS]


async def _close_quietly(ws: WebSocket, code: int = 1011) -> None:
    try:
        await ws.close(code=code)
    except Exception:
        pass


async def send(s: Session, payload: Dict[str, Any]) -> bool:
    if s.closed:
        return False
    text = dumps(payload)
    try:
        async with s.send_lock:
            await asyncio.wait_for(s.ws.send_text(text), timeout=SEND_TIMEOUT_S)
        return True
    except Exception:
        # slow or broken client: drop it so nothing backs up
        s.closed = True
        asyncio.create_task(_close_quietly(s.ws))
        return False


def ref_of(m: Optional[Dict[str, Any]]) -> Any:
    if not m:
        return None
    for k in ("id", "seq"):
        v = m.get(k)
        if isinstance(v, (str, int, float)) and not isinstance(v, bool):
            return v
    return None


async def err(s: Session, code: str, message: str, m: Optional[Dict[str, Any]] = None) -> None:
    out: Dict[str, Any] = {"type": "ERROR", "code": code, "message": message}
    r = ref_of(m)
    if r is not None:
        out["ref"] = r
    await send(s, out)


async def maybe_ack(s: Session, m: Dict[str, Any], t: str, extra: Optional[Dict[str, Any]] = None) -> None:
    if "seq" in m or m.get("ack"):
        out: Dict[str, Any] = {"type": "ACK", "for": t, "ref": ref_of(m)}
        if extra:
            out.update(extra)
        await send(s, out)


def win_summary(s: Session) -> List[Dict[str, Any]]:
    return [{"id": w["id"], "app": w["app"], "title": w["title"], "state": w["state"]} for w in s.windows]


def open_window(s: Session, app: str, title: str, kind: str, url: Optional[str] = None,
                extra: Optional[Dict[str, Any]] = None) -> Tuple[Dict[str, Any], bool]:
    if kind == "builtin":
        for e in s.windows:
            if e["app"] == app:
                e["state"] = "normal"
                s.focused = e["id"]
                return e, False
    w: Dict[str, Any] = {
        "id": uuid.uuid4().hex[:8], "app": app, "title": title, "kind": kind,
        "url": url, "state": "normal", "openedAt": now_ms(),
    }
    if extra:
        w.update(extra)
    s.windows.append(w)
    if len(s.windows) > MAX_WINDOWS:
        s.windows.pop(0)
    s.focused = w["id"]
    return w, True


def workspace_snapshot(s: Session) -> List[Dict[str, Any]]:
    return [dict(w) for w in s.windows[-MAX_WINDOWS:]]


# --------------------------------------------------------------------------------------
# Handlers (run sequentially in the per-session worker)
# --------------------------------------------------------------------------------------
async def send_mounted(s: Session, acc: Dict[str, Any], already: bool) -> None:
    ws_state = acc.get("workspace", {})
    saved = ws_state.get("windows") if isinstance(ws_state, dict) else None
    s.windows = [w for w in (saved or []) if isinstance(w, dict) and "id" in w and "app" in w][:MAX_WINDOWS]
    s.focused = s.windows[-1]["id"] if s.windows else ""
    s.mounted = True
    await send(s, {
        "type": "MOUNTED",
        "sessionId": s.id,
        "account": s.account,
        "installed": True,
        "alreadyInstalled": already,
        "oneTimeInstall": True,
        "cloud": cloud_info(acc),
        "pcSpecs": s.pc,
        "mobileSpecs": s.specs,
        "workspace": {"windows": win_summary(s), "focused": s.focused},
        "mode": MODE,
        "config": {"pingIntervalMs": PING_INTERVAL_MS, "maxMessageBytes": MAX_MSG_BYTES},
        "serverTime": now_ms(),
    })


def install_active(acc: Dict[str, Any], exclude_id: str) -> bool:
    sid = acc.get("installingSession")
    if acc.get("installStatus") != "installing" or not sid or sid == exclude_id:
        return False
    other = SESSIONS.get(sid)
    if other is None or other.closed:
        return False
    return (now_ms() - (acc.get("installStartedAt") or 0)) / 1000.0 < INSTALL_STALE_S


async def begin_install(s: Session, acc: Dict[str, Any]) -> None:
    acc["installStatus"] = "installing"
    acc["installingSession"] = s.id
    acc["installStartedAt"] = now_ms()
    acc["installProgress"] = 0
    await store.save()
    await send(s, {
        "type": "INSTALL_REQUIRED",
        "account": s.account,
        "cloud": cloud_info(acc),
        "pcSpecs": s.pc,
        "plan": install_plan(acc),
        "mode": MODE,
    })


async def run_auto_install(s: Session, acc: Dict[str, Any]) -> None:
    """Runs smooth progress updates when a user installs Windows 11 for the first time on their account."""
    stages = [
        (15, "verify_terabox_session"),
        (38, "reserve_cloud_storage"),
        (68, "download_windows11_image"),
        (88, "prepare_local_runtime"),
        (100, "register_install"),
    ]
    try:
        for pct, stage in stages:
            if s.closed or not s.authed:
                return
            if acc.get("installStatus") != "installing" or acc.get("installingSession") != s.id:
                return
            acc["installProgress"] = pct
            await store.save()
            await send(s, {
                "type": "INSTALL_STATUS",
                "account": s.account,
                "progress": pct,
                "stage": stage,
                "oneTimeInstall": True,
                "cloud": cloud_info(acc),
            })
            for other in account_sessions(s.account):
                if other is not s and other.authed and not other.mounted:
                    await send(other, {
                        "type": "INSTALL_STATUS",
                        "account": s.account,
                        "progress": pct,
                        "stage": stage,
                    })
            await asyncio.sleep(0.25)

        if s.closed or not s.authed:
            return
        acc["installed"] = True
        acc["installStatus"] = "installed"
        acc["installingSession"] = None
        acc["installProgress"] = 100
        acc["installedAt"] = acc.get("installedAt") or now_ms()
        acc["version"] = acc.get("version") or "Windows 11"
        acc["cloud"]["connected"] = True
        await store.save()
        await send(s, {
            "type": "INSTALL_DONE",
            "account": s.account,
            "installedAt": acc["installedAt"],
            "version": acc["version"],
            "cloud": cloud_info(acc),
        })
        await send_mounted(s, acc, False)
        for other in account_sessions(s.account):
            if other is not s and other.authed and not other.mounted:
                await send(other, {
                    "type": "ALREADY_INSTALLED",
                    "account": s.account,
                    "installedAt": acc["installedAt"],
                    "version": acc["version"],
                    "message": "Windows 11 finished installing on this account.",
                })
                await send_mounted(other, acc, True)
    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("auto install failed for %s", s.account)


async def h_start_install(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    if acc.get("installed"):
        return await send_mounted(s, acc, True)
    if acc.get("installStatus") != "installing" or acc.get("installingSession") != s.id:
        await begin_install(s, acc)
    if m.get("autoInstall", True) is not False:
        asyncio.create_task(run_auto_install(s, acc))
    asyncio.create_task(run_auto_install(s, acc))
    await maybe_ack(s, m, t, {"started": True, "account": s.account})


async def h_terabox_connect(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    tb_user = normalize_account(first(m, "teraboxAccount", "terabox_account", "account", "username")) or s.account
    acc["cloud"]["provider"] = "terabox"
    acc["cloud"]["connected"] = bool(m.get("connected", True))
    acc["cloud"]["accountLabel"] = tb_user
    update_cloud_meta(acc, m)
    await store.save()
    await send(s, {
        "type": "TERABOX_CONNECTED",
        "account": s.account,
        "teraboxAccount": tb_user,
        "cloud": cloud_info(acc),
        "ref": ref_of(m),
    })


async def h_list_cloud_files(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    c = cloud_info(acc)
    files = [
        {"name": "windows11.img", "path": c["paths"]["image"], "type": "image", "persistent": True, "installed": bool(acc.get("installed"))},
        {"name": "state.json", "path": c["paths"]["state"], "type": "state", "persistent": True},
        {"name": "userdata", "path": c["paths"]["userData"], "type": "folder", "persistent": True},
    ]
    await send(s, {
        "type": "CLOUD_FILES",
        "account": s.account,
        "cloud": c,
        "files": files,
        "ref": ref_of(m),
    })


async def h_auth(s: Session, m: Dict[str, Any], t: str) -> None:
    if s.authed:
        return await err(s, "ALREADY_AUTHED", "Session is already authenticated; open a new connection to switch account.", m)
    account = normalize_account(first(m, "account", "accountId", "account_id", "teraboxAccount", "terabox_account"))
    if not account:
        return await err(s, "INVALID_ACCOUNT", "AUTH_MOUNT requires a valid 'account' (3-128 chars: letters, digits, . _ @ + -).", m)
    if len(ACCOUNT_SESSIONS.get(account, ())) >= MAX_SESSIONS_PER_ACCOUNT:
        return await err(s, "TOO_MANY_SESSIONS", "Too many active sessions for this account.", m)

    s.specs = sanitize_mobile_specs(m.get("mobileSpecs"))
    s.pc = map_pc_specs(s.specs)
    s.device_id = clean_str(first(m, "deviceId", "device_id"), 64)
    s.account = account
    s.authed = True
    ACCOUNT_SESSIONS.setdefault(account, set()).add(s.id)

    acc = store.account(account)
    update_cloud_meta(acc, m)
    acc["lastSeen"] = now_ms()
    devices = acc["devices"]
    devices[s.device_id or s.id] = {
        "lastSeen": now_ms(), "cpu": s.specs["cpu"], "ramGB": s.specs["ramGB"],
        "model": s.specs["model"], "pcCpu": s.pc["cpu"],
    }
    if len(devices) > 10:
        for k, _ in sorted(devices.items(), key=lambda kv: kv[1].get("lastSeen", 0))[: len(devices) - 10]:
            devices.pop(k, None)

    if acc["installed"]:
        await store.save()
        await send(s, {
            "type": "ALREADY_INSTALLED", "account": account, "installedAt": acc.get("installedAt"),
            "version": acc.get("version"), "message": "Windows 11 already installed on this account; skipping install.",
        })
        return await send_mounted(s, acc, True)

    if install_active(acc, s.id):
        await store.save()
        await send(s, {
            "type": "INSTALL_IN_PROGRESS", "account": account,
            "progress": acc.get("installProgress", 0),
            "message": "Windows 11 is being installed on this account from another device; you will be mounted when it finishes.",
        })
        return

    await begin_install(s, acc)


def _installer_ok(s: Session, acc: Dict[str, Any]) -> bool:
    return acc.get("installStatus") == "installing" and acc.get("installingSession") == s.id


async def h_install_progress(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    if not _installer_ok(s, acc):
        return await err(s, "NOT_INSTALLING", "This session is not running the install.", m)
    pct = clamp(first(m, "percent", "progress"), 0, 100)
    stage = clean_str(m.get("stage"), 64)
    acc["installProgress"] = round(pct, 1)
    for other in account_sessions(s.account):
        if other is not s and other.authed and not other.mounted:
            await send(other, {"type": "INSTALL_STATUS", "progress": acc["installProgress"], "stage": stage})
    await maybe_ack(s, m, t, {"percent": acc["installProgress"]})


async def h_install_complete(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    if not _installer_ok(s, acc):
        return await err(s, "NOT_INSTALLING", "This session is not running the install.", m)
    acc["installed"] = True
    acc["installStatus"] = "installed"
    acc["installingSession"] = None
    acc["installProgress"] = 100
    acc["installedAt"] = now_ms()
    acc["version"] = clean_str(m.get("version"), 32) or "Windows 11"
    size = clamp(m.get("sizeBytes"), 0, 1e13)
    if size:
        acc["imageSizeBytes"] = int(size)
    update_cloud_meta(acc, m)
    await store.save()
    await send(s, {"type": "INSTALL_DONE", "account": s.account, "installedAt": acc["installedAt"], "version": acc["version"]})
    await send_mounted(s, acc, False)
    for other in account_sessions(s.account):
        if other is not s and other.authed and not other.mounted:
            await send(other, {
                "type": "ALREADY_INSTALLED", "account": s.account, "installedAt": acc["installedAt"],
                "version": acc["version"], "message": "Windows 11 finished installing on this account.",
            })
            await send_mounted(other, acc, True)


async def h_restore_state(s: Session, m: Dict[str, Any], t: str) -> None:
    snap = m.get("accountState")
    if not isinstance(snap, dict):
        return await err(s, "INVALID_SNAPSHOT", "RESTORE_STATE requires 'accountState' object.", m)
    acc = store.account(s.account)
    if not acc.get("installed") and snap.get("installed"):
        acc["installed"] = True
        acc["installStatus"] = "installed"
        acc["installingSession"] = None
        acc["installProgress"] = 100
        acc["installedAt"] = snap.get("installedAt") or now_ms()
        acc["version"] = clean_str(snap.get("version"), 32) or "Windows 11"
        if isinstance(snap.get("workspace"), dict):
            acc["workspace"] = snap["workspace"]
        if isinstance(snap.get("cloud"), dict):
            acc["cloud"].update(snap["cloud"])
        await store.save()
        await send(s, {
            "type": "ALREADY_INSTALLED",
            "account": s.account,
            "installedAt": acc.get("installedAt"),
            "version": acc.get("version"),
            "message": "Restored saved Windows 11 installation state.",
        })
        return await send_mounted(s, acc, True)
    await maybe_ack(s, m, t, {"installed": bool(acc.get("installed"))})


async def h_storage_update(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    update_cloud_meta(acc, m)
    await store.save()
    await send(s, {"type": "STORAGE_OK", "cloud": cloud_info(acc), "ref": ref_of(m)})


async def h_get_state(s: Session, m: Dict[str, Any], t: str) -> None:
    acc = store.account(s.account)
    await send(s, {
        "type": "STATE", "ref": ref_of(m), "mounted": s.mounted, "cloud": cloud_info(acc), "pcSpecs": s.pc,
        "workspace": {"windows": win_summary(s), "focused": s.focused},
        "input": {"cursor": s.cursor, "buttons": sorted(s.buttons), "keys": sorted(s.keys),
                  "gamepad": sorted(s.pad), "sticks": {k: list(v) for k, v in s.sticks.items()}},
        "droppedInputs": s.dropped, "serverTime": now_ms(),
    })


def apply_move(s: Session, m: Dict[str, Any]) -> None:
    if "dx" in m or "dy" in m:
        s.cursor = {
            "x": clamp(s.cursor["x"] + clamp(m.get("dx"), -1e5, 1e5), -1e5, 1e5),
            "y": clamp(s.cursor["y"] + clamp(m.get("dy"), -1e5, 1e5), -1e5, 1e5),
        }
    elif "x" in m and "y" in m:
        s.cursor = {"x": clamp(m["x"], -1e5, 1e5), "y": clamp(m["y"], -1e5, 1e5)}


def stick_key(m: Dict[str, Any]) -> str:
    v = clean_str(first(m, "stick", "side", "which"), 8).lower()
    return "right" if v in ("right", "r", "rs", "2") else "left"


def apply_stick(s: Session, m: Dict[str, Any]) -> None:
    key = stick_key(m)
    if m.get("active") is False:
        s.sticks[key] = (0.0, 0.0)
        return
    x, y = clamp(m.get("x"), -1, 1), clamp(m.get("y"), -1, 1)
    if (x * x + y * y) ** 0.5 < 0.08:  # dead zone
        x = y = 0.0
    s.sticks[key] = (round(x, 3), round(y, 3))


def norm_button(v: Any) -> str:
    if isinstance(v, int) and not isinstance(v, bool):
        return {0: "left", 1: "middle", 2: "right"}.get(v, "left")
    b = clean_str(v, 8).lower()
    return b if b in ("left", "right", "middle") else "left"


async def h_click(s: Session, m: Dict[str, Any], t: str) -> None:
    if "x" in m and "y" in m:
        apply_move(s, m)
    btn = norm_button(m.get("button"))
    action = clean_str(m.get("action"), 8).lower() or "click"
    if action not in ("down", "up", "click"):
        action = "click"
    if action == "down":
        s.buttons.add(btn)
    elif action == "up":
        s.buttons.discard(btn)
    await maybe_ack(s, m, t, {"button": btn, "action": action, "double": bool(m.get("double")), "cursor": s.cursor})


async def h_key(s: Session, m: Dict[str, Any], t: str) -> None:
    key = clean_str(first(m, "key", "code"), 32)
    if not key:
        return await err(s, "INVALID_KEY", "KEY_EVENT requires 'key' or 'code'.", m)
    action = clean_str(m.get("action"), 8).lower()
    if action not in ("down", "up", "press"):
        action = "press"
    if action == "down" and len(s.keys) < MAX_PRESSED:
        s.keys.add(key)
    elif action == "up":
        s.keys.discard(key)
    await maybe_ack(s, m, t, {"key": key, "action": action})


async def h_game_btn(s: Session, m: Dict[str, Any], t: str) -> None:
    btn = clean_str(first(m, "button", "btn", "key"), 12).upper()
    if not btn:
        return await err(s, "INVALID_BUTTON", "GAME_BTN requires 'button'.", m)
    if "pressed" in m:
        pressed = bool(m["pressed"])
    else:
        pressed = clean_str(m.get("action"), 8).lower() != "up"
    if pressed and len(s.pad) < MAX_PRESSED:
        s.pad.add(btn)
    elif not pressed:
        s.pad.discard(btn)
    await maybe_ack(s, m, t, {"button": btn, "pressed": pressed})


async def h_shortcut(s: Session, m: Dict[str, Any], t: str) -> None:
    name = clean_str(m.get("name"), 32).lower().replace(" ", "_")
    combo_raw = m.get("combo") if m.get("combo") is not None else m.get("keys")
    if isinstance(combo_raw, list):
        combo_raw = "+".join(clean_str(x, 16) for x in combo_raw[:5])
    combo_raw = clean_str(combo_raw, 48)
    if name and name in SHORTCUT_COMBOS:
        combo = SHORTCUT_COMBOS[name]
    elif combo_raw:
        combo = canon_combo(combo_raw)
        parts = combo.split("+") if combo else []
        if not combo or len(parts) > 4 or any(len(p) > 16 for p in parts):
            return await err(s, "INVALID_SHORTCUT", "Invalid key combination.", m)
        name = COMBO_TO_NAME.get(combo, "")
    else:
        return await err(s, "INVALID_SHORTCUT", "SHORTCUT requires 'name' or 'combo'.", m)

    handled_by = "client"
    if name in ("show_desktop", "minimize_all"):
        for w in s.windows:
            w["state"] = "minimized"
        s.focused = ""
        handled_by = "server"
    elif name == "close_window":
        if s.focused:
            s.windows = [w for w in s.windows if w["id"] != s.focused]
            live = [w for w in s.windows if w["state"] != "minimized"]
            s.focused = live[-1]["id"] if live else ""
        handled_by = "server"
    elif name == "switch_window" and s.windows:
        ids = [w["id"] for w in s.windows]
        idx = ids.index(s.focused) if s.focused in ids else -1
        nxt = s.windows[(idx + 1) % len(s.windows)]
        nxt["state"] = "normal"
        s.focused = nxt["id"]
        handled_by = "server"
    elif name in ("file_explorer", "settings", "task_manager"):
        title, kind, _ = APPS[name]
        open_window(s, name, title, kind)
        handled_by = "server"
    await send(s, {
        "type": "SHORTCUT_RESULT", "ok": True, "name": name or None, "combo": combo,
        "handledBy": handled_by, "windows": win_summary(s), "focused": s.focused, "ref": ref_of(m),
    })


async def h_launch(s: Session, m: Dict[str, Any], t: str) -> None:
    url = clean_str(m.get("url"), 2048)
    app_raw = clean_str(first(m, "app", "name", "target", "package"), 64)
    query = clean_str(first(m, "query", "search"), 200)
    video_id = clean_str(first(m, "videoId", "video_id"), 16)
    extra: Dict[str, Any] = {}

    if url:
        norm = validate_url(url)
        if not norm:
            return await err(s, "INVALID_URL", "Only valid http(s) URLs can be opened.", m)
        host = (urlparse(norm).hostname or "").lower()
        if host in YT_HOSTS:
            app = "youtube"
            link, extra = youtube_from_url(norm)
            title, kind = "YouTube", "web"
        else:
            app = resolve_app(app_raw) if app_raw else None
            app = app if app and APPS[app][1] == "web" else "browser"
            link, title, kind = norm, host, "web"
    else:
        app = resolve_app(app_raw) if app_raw else None
        if not app:
            return await err(s, "UNKNOWN_APP", "Unknown app. Supported: " + ", ".join(sorted(APPS)), m)
        title, kind, base = APPS[app]
        link = base
        if app == "youtube":
            if video_id and VID_RE.match(video_id):
                link, extra = youtube_links(video_id)
            elif query:
                link = "https://www.youtube.com/results?search_query=" + quote_plus(query)
                extra = {"query": query}
        elif app == "browser" and query:
            link = "https://www.google.com/search?q=" + quote_plus(query)
            extra = {"query": query}

    w, created = open_window(s, app, title, kind, link, extra)
    await send(s, {
        "type": "LAUNCH_RESULT", "ok": True, "requestType": t, "created": created, "window": w,
        "windows": win_summary(s), "focused": s.focused, "ref": ref_of(m),
    })


async def h_close_window(s: Session, m: Dict[str, Any], t: str) -> None:
    wid = clean_str(m.get("windowId"), 16)
    before = len(s.windows)
    s.windows = [w for w in s.windows if w["id"] != wid]
    if s.focused == wid:
        live = [w for w in s.windows if w["state"] != "minimized"]
        s.focused = live[-1]["id"] if live else ""
    await send(s, {"type": "WINDOW_CLOSED", "ok": len(s.windows) < before, "windowId": wid,
                   "windows": win_summary(s), "focused": s.focused, "ref": ref_of(m)})


async def h_logout(s: Session, m: Dict[str, Any], t: str) -> None:
    s.logged_out = True
    if s.authed:
        acc = store.account(s.account)
        acc["lastSeen"] = now_ms()
        if s.mounted:
            acc["workspace"] = {"windows": workspace_snapshot(s), "updatedAt": now_ms()}
        await store.save()
    await send(s, {"type": "LOGGED_OUT", "ok": True, "ref": ref_of(m)})
    await _close_quietly(s.ws, 1000)


HANDLERS = {
    "AUTH_MOUNT": h_auth,
    "LOGOUT": h_logout,
    "MOUSE_CLICK": h_click,
    "KEY_EVENT": h_key,
    "GAME_BTN": h_game_btn,
    "SHORTCUT": h_shortcut,
    "OPEN_URL": h_launch,
    "LAUNCH_APP": h_launch,
    "CLOSE_WINDOW": h_close_window,
    "START_INSTALL": h_start_install,
    "AUTO_INSTALL": h_start_install,
    "TERABOX_CONNECT": h_terabox_connect,
    "LIST_CLOUD_FILES": h_list_cloud_files,
    "INSTALL_PROGRESS": h_install_progress,
    "INSTALL_COMPLETE": h_install_complete,
    "RESTORE_STATE": h_restore_state,
    "STORAGE_UPDATE": h_storage_update,
    "GET_STATE": h_get_state,
}
PRE_AUTH = {"AUTH_MOUNT", "LOGOUT"}
INPUT_TYPES = {"MOUSE_CLICK", "KEY_EVENT", "GAME_BTN", "SHORTCUT"}
NEEDS_MOUNT = INPUT_TYPES | {"OPEN_URL", "LAUNCH_APP", "CLOSE_WINDOW"}


async def dispatch(s: Session, m: Dict[str, Any]) -> None:
    t = m.get("type", "")
    handler = HANDLERS.get(t)
    if handler is None:
        return await err(s, "UNKNOWN_TYPE", "Unknown message type: %s" % clean_str(t, 32), m)
    if t not in PRE_AUTH and not s.authed:
        return await err(s, "NOT_AUTHENTICATED", "Send AUTH_MOUNT first.", m)
    if t in NEEDS_MOUNT and not s.mounted:
        return await err(s, "NOT_MOUNTED", "Workspace is not mounted yet (install pending?).", m)
    await handler(s, m, t)


async def worker(s: Session) -> None:
    """Drains this session's coalesced + queued events sequentially, never blocking the receive loop."""
    try:
        while not s.closed:
            await s.wake.wait()
            s.wake.clear()
            while not s.closed:
                progressed = False
                if s.pending_move is not None:
                    mv, s.pending_move = s.pending_move, None
                    if s.mounted:
                        apply_move(s, mv)
                    progressed = True
                if s.pending_sticks:
                    sticks, s.pending_sticks = s.pending_sticks, {}
                    if s.mounted:
                        for sm in sticks.values():
                            apply_stick(s, sm)
                    progressed = True
                if s.queue:
                    item = s.queue.popleft()
                    try:
                        await dispatch(s, item)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        log.exception("handler failure for %s", item.get("type"))
                        await err(s, "INTERNAL", "Internal error handling %s." % clean_str(item.get("type"), 32), item)
                    progressed = True
                if not progressed:
                    break
                await asyncio.sleep(0)  # yield so PINGs and other sessions stay responsive
    except asyncio.CancelledError:
        pass


def take_token(s: Session) -> bool:
    now = time.monotonic()
    s.tokens = min(INPUT_BURST, s.tokens + (now - s.last_refill) * INPUT_RATE_PER_S)
    s.last_refill = now
    if s.tokens >= 1.0:
        s.tokens -= 1.0
        return True
    return False


async def cleanup(s: Session) -> None:
    s.closed = True
    if s.worker:
        s.worker.cancel()
    SESSIONS.pop(s.id, None)
    if s.account:
        ids = ACCOUNT_SESSIONS.get(s.account)
        if ids is not None:
            ids.discard(s.id)
            if not ids:
                ACCOUNT_SESSIONS.pop(s.account, None)
    if not s.authed:
        return
    try:
        acc = store.account(s.account)
        acc["lastSeen"] = now_ms()
        if s.mounted:
            acc["workspace"] = {"windows": workspace_snapshot(s), "updatedAt": now_ms()}
        promote: Optional[Session] = None
        if acc["installStatus"] == "installing" and acc.get("installingSession") == s.id and not acc["installed"]:
            acc["installStatus"] = "none"
            acc["installingSession"] = None
            acc["installProgress"] = 0
            waiting = [x for x in account_sessions(s.account) if x.authed and not x.mounted and not x.closed]
            promote = waiting[0] if waiting else None
        await store.save()
        if promote:
            await begin_install(promote, acc)
    except Exception:
        log.exception("cleanup failed")


# --------------------------------------------------------------------------------------
# App
# --------------------------------------------------------------------------------------
async def reaper() -> None:
    while True:
        await asyncio.sleep(15)
        cutoff = time.time() - IDLE_TIMEOUT_S
        for s in list(SESSIONS.values()):
            if not s.closed and s.last_activity < cutoff:
                log.info("closing idle session %s", s.id)
                await _close_quietly(s.ws, 1001)


@asynccontextmanager
async def lifespan(_: FastAPI):
    task = asyncio.create_task(reaper())
    log.info("%s %s starting (mode=%s)", SERVICE, VERSION, MODE)
    try:
        yield
    finally:
        task.cancel()
        for s in list(SESSIONS.values()):
            if s.authed and s.mounted:
                store.account(s.account)["workspace"] = {"windows": workspace_snapshot(s), "updatedAt": now_ms()}
        await store.save()


app = FastAPI(title="CloudWin 11 Backend", version=VERSION, lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def health_payload() -> Dict[str, Any]:
    return {
        "status": "ok",
        "service": SERVICE,
        "active_sessions": len(SESSIONS),
        "mode": MODE,
        "version": VERSION,
        "uptime_s": int(time.time() - STARTED_AT),
    }


@app.api_route("/", methods=["GET", "HEAD"])
async def root() -> JSONResponse:
    body = health_payload()
    body["websocket"] = "/ws"
    return JSONResponse(body, status_code=200)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health() -> JSONResponse:
    return JSONResponse(health_payload(), status_code=200)

from fastapi.responses import HTMLResponse


@app.get("/ui", response_class=HTMLResponse)
async def serve_ui() -> HTMLResponse:
    ui_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "client_workspace.html")
    if os.path.exists(ui_path):
        with open(ui_path, "r", encoding="utf-8") as f:
            return HTMLResponse(f.read(), status_code=200)
    return HTMLResponse("<h1>client_workspace.html not found</h1>", status_code=404)



@app.get("/apps")
async def apps_catalog() -> JSONResponse:
    catalog = [
        {"id": k, "title": v[0], "kind": v[1], "url": v[2]}
        for k, v in sorted(APPS.items())
    ]
    return JSONResponse({"apps": catalog, "shortcuts": SHORTCUTS}, status_code=200)


@app.get("/state/export")
async def state_export() -> JSONResponse:
    async with store.lock:
        snapshot = json.loads(json.dumps(store.data))
    return JSONResponse(snapshot, status_code=200)

@app.post("/state/import")
async def state_import(payload: Dict[str, Any]) -> JSONResponse:
    if not isinstance(payload, dict) or not isinstance(payload.get("accounts"), dict):
        return JSONResponse({"ok": False, "error": "Invalid state JSON format; expected {'accounts': {...}}."}, status_code=400)
    async with store.lock:
        merged = 0
        for raw_acc, acc_data in payload["accounts"].items():
            norm = normalize_account(raw_acc)
            if not norm or not isinstance(acc_data, dict):
                continue
            existing = store.account(norm)
            for k in ("installed", "installStatus", "installedAt", "version", "createdAt", "lastSeen", "workspace", "cloud", "devices", "imageSizeBytes"):
                if k in acc_data:
                    existing[k] = acc_data[k]
            if existing.get("installed"):
                existing["installStatus"] = "installed"
                existing["installingSession"] = None
                existing["installProgress"] = 100
            merged += 1
        raw_json = json.dumps(store.data, separators=(",", ":"))
        await asyncio.to_thread(store._write, raw_json)
    return JSONResponse({"ok": True, "importedAccounts": merged}, status_code=200)



@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    s = Session(id=uuid.uuid4().hex[:12], ws=ws)
    SESSIONS[s.id] = s
    s.worker = asyncio.create_task(worker(s))
    try:
        while not s.closed:
            event = await ws.receive()
            if event["type"] == "websocket.disconnect":
                break
            text = event.get("text")
            if text is None:
                b = event.get("bytes")
                if not b:
                    continue
                try:
                    text = b.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            s.last_activity = time.time()
            if len(text) > MAX_MSG_BYTES:
                await err(s, "TOO_LARGE", "Message exceeds %d bytes." % MAX_MSG_BYTES)
                continue
            try:
                m = loads(text)
            except Exception:
                await err(s, "BAD_JSON", "Message must be valid JSON.")
                continue
            if not isinstance(m, dict):
                await err(s, "BAD_MESSAGE", "Message must be a JSON object.")
                continue
            t = str(m.get("type", "")).upper()
            m["type"] = t

            if t == "PING":  # answered inline, never queued
                echo = m.get("t")
                if not isinstance(echo, (int, float, str)) or isinstance(echo, bool):
                    echo = None
                await send(s, {"type": "PONG", "t": echo, "s": now_ms()})
                continue
            if t == "MOUSE_MOVE":  # coalesced: newest sample wins
                s.pending_move = m
                s.wake.set()
                continue
            if t == "JOYSTICK":  # coalesced per stick
                s.pending_sticks[stick_key(m)] = m
                s.wake.set()
                continue
            if t in INPUT_TYPES and not take_token(s):
                s.dropped += 1
                now = time.monotonic()
                if now - s.last_warn > 2.0:
                    s.last_warn = now
                    await send(s, {"type": "RATE_LIMITED", "dropped": s.dropped})
                continue
            s.queue.append(m)
            s.wake.set()
    except Exception as e:
        log.debug("ws loop ended: %s", e)
    finally:
        await cleanup(s)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 8000)),
        log_level=os.environ.get("LOG_LEVEL", "info").lower(),
        access_log=False,
        ws_per_message_deflate=False,  # no compression: lowest latency
        ws_ping_interval=20,
        ws_ping_timeout=20,
        ws_max_size=MAX_MSG_BYTES * 2,
        timeout_keep_alive=65,
        proxy_headers=True,
        forwarded_allow_ips="*",
    )
