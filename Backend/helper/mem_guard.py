"""Keep the server under its RAM limit so the host never kills it (OOM).

Every streamed chunk is a 1 MB buffer. Python frees them, but glibc keeps the freed
space for itself, so the process size keeps growing. This module:
  * limits glibc to 2 memory arenas,
  * returns freed memory to the system with malloc_trim(),
  * as a last resort, ends the running streams before the host would kill the whole
    server (players simply reconnect and carry on).
It runs in its own thread, so it keeps working even when the CPU is maxed out and the
main event loop is too busy to run anything else. It never touches how files are fetched.
"""
import asyncio
import ctypes
import threading
import time

from Backend.logger import LOGGER

_M_ARENA_MAX = -8
_TICK = 1.0          # seconds between memory checks
_IDLE_TRIM_MB = 150  # no streams: trim once above this (at most every 10 s)
_SOFT_MB = 320       # streaming: trim once above this (at most every 4 s)
_HARD_MB = 430       # still above this after trimming: end the running streams (limit is 512)
_TRIM_GAP = 4.0
_IDLE_GAP = 10.0
_SHED_GAP = 15.0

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


def _shed_streams() -> int:
    """Runs on the event loop: end every running stream so its buffers are freed."""
    try:
        from Backend.helper.custom_dl import STREAM_STOPS
        events = list(STREAM_STOPS.values())
        for ev in events:
            ev.set()
        return len(events)
    except Exception:
        return 0


def _watch(loop: asyncio.AbstractEventLoop) -> None:
    last_trim = last_idle = last_shed = 0.0
    while True:
        time.sleep(_TICK)
        try:
            rss = rss_mb()
            now = time.monotonic()
            busy = _active_streams() > 0
            freed = 0.0
            if busy or rss >= _SOFT_MB:
                if rss >= _SOFT_MB and now - last_trim >= _TRIM_GAP:
                    freed = trim()
                    last_trim = now
            elif rss >= _IDLE_TRIM_MB and now - last_idle >= _IDLE_GAP:
                freed = trim()
                last_idle = now
            if freed >= 30:
                LOGGER.info(f"[MEM] Released {freed:.0f} MB back to the system (was {rss:.0f} MB, streams active: {busy})")
            after = rss - freed
            if after >= _HARD_MB and now - last_shed >= _SHED_GAP:
                last_shed = now
                LOGGER.warning(f"[MEM] {after:.0f} MB in use, close to the 512 MB limit: ending running streams so the server is not killed (players reconnect)")
                loop.call_soon_threadsafe(_shed_streams)
        except Exception:
            pass


def start() -> None:
    global _started
    if _started or not _load_libc():
        return
    _started = True
    loop = asyncio.get_event_loop()
    threading.Thread(target=_watch, args=(loop,), name="mem-guard", daemon=True).start()
