"""Give freed streaming memory back to the system so the server stays under its RAM limit.

Every streamed chunk is a 1 MB buffer. Python frees them, but glibc keeps the freed
space for itself, so the process size only grows until the host kills it (OOM).
This module limits glibc to 2 memory arenas and calls malloc_trim() now and then,
which returns that free space without touching anything that is still in use.
Nothing here changes how files are fetched or streamed.
"""
import asyncio
import ctypes
import time

from Backend.logger import LOGGER

_M_ARENA_MAX = -8
_IDLE_TRIM_MB = 150      # with no active streams, trim once the process is above this
_BUSY_TRIM_MB = 360      # while streaming, trim only when getting close to the 512 MB limit
_CHECK_EVERY = 10        # seconds between checks
_BUSY_MIN_GAP = 20       # seconds between trims while streaming

_libc = None
_started = False


def _load_libc():
    global _libc
    if _libc is None:
        try:
            lib = ctypes.CDLL("libc.so.6")
            lib.malloc_trim.argtypes = [ctypes.c_size_t]
            lib.malloc_trim.restype = ctypes.c_int
            lib.mallopt.argtypes = [ctypes.c_int, ctypes.c_int]
            lib.mallopt.restype = ctypes.c_int
            _libc = lib
        except Exception:
            _libc = False
    return _libc or None


def limit_arenas() -> None:
    """Same as MALLOC_ARENA_MAX=2; call before worker threads start."""
    lib = _load_libc()
    if lib:
        try:
            lib.mallopt(_M_ARENA_MAX, 2)
        except Exception:
            pass


def rss_mb() -> float:
    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * 4096 / (1024 * 1024)
    except Exception:
        return 0.0


def trim() -> float:
    """Return free memory to the system; gives the MB released."""
    lib = _load_libc()
    if not lib:
        return 0.0
    before = rss_mb()
    try:
        lib.malloc_trim(0)
    except Exception:
        return 0.0
    return max(0.0, before - rss_mb())


def _active_streams() -> int:
    try:
        from Backend.helper.custom_dl import ACTIVE_STREAMS
        return sum(1 for e in list(ACTIVE_STREAMS.values()) if (e.get("status") or "active") == "active")
    except Exception:
        return 0


async def _trim_loop():
    last_trim = 0.0
    while True:
        await asyncio.sleep(_CHECK_EVERY)
        try:
            rss = rss_mb()
            now = time.time()
            busy = _active_streams() > 0
            if busy:
                due = rss >= _BUSY_TRIM_MB and now - last_trim >= _BUSY_MIN_GAP
            else:
                due = rss >= _IDLE_TRIM_MB
            if not due:
                continue
            freed = trim()
            last_trim = now
            if freed >= 30:
                LOGGER.info(f"[MEM] Released {freed:.0f} MB back to the system (was {rss:.0f} MB, streams active: {busy})")
        except Exception:
            pass


def start() -> None:
    global _started
    if _started or not _load_libc():
        return
    _started = True
    asyncio.get_event_loop().create_task(_trim_loop())
