"""Telegram file index: a raw, gdrive-style list of every playable file in your channels.

The normal library only keeps files that match an IMDb/TMDb title. This index
keeps *every* playable file (videos, single .zip archives and split sets such as
``.mkv.001``/``.zip.001``, grouped into one item) so that:

* Stremio search can look through all of them by file name ("📡 Telegram Files"),
* channels the owner picks are shown as their own Stremio catalog (newest first),
* opening any movie/episode in Stremio also lists files whose names match it,
* every item plays directly (``tgf:<chat>:<msg>`` ids).

Indexed channels = AUTH + Manual channels + the picked catalog channels + extra
search channels. Files stream through the bot pool when a bot can read the
channel, otherwise through the Telegram user session (Settings -> Telegram User
Session). New posts are recorded live by the bot; everything else is synced on a
timer.

Everything lives in the tracking DB collection ``channel_files``; turning the
feature off (or reverting to upstream) leaves the rest of the app untouched.
"""
from __future__ import annotations

import asyncio
import random
import re
import time
import unicodedata
from typing import Any, Dict, Iterable, List, Optional, Tuple

import PTN
from pymongo import ASCENDING, DESCENDING, UpdateOne
from pyrogram import enums
from pyrogram.errors import FloodWait

from Backend.helper.settings_manager import SettingsManager
from Backend.helper.split_files import parse_split_info, split_archive_ext, strip_part_suffix
from Backend.logger import LOGGER

COLLECTION = "channel_files"
STATE_COLLECTION = "state"
STATE_ID = "channel_index"

USER_SYNC_INTERVAL = 15 * 60       # re-check user-session channels every 15 min
BOT_BATCH_SIZE = 200               # ids per get_messages call when back-filling with the bot
BOT_BATCH_DELAY = 0.5
BOT_MAX_EMPTY_BATCHES = 10         # heuristic stop when the probe message can't be sent
BULK_WRITE_SIZE = 200
SEARCH_LIMIT = 300                 # candidates pulled from Mongo for a title search
MIX_LIMIT = 2000                   # most recent files used for a shuffle playlist

VIDEO_EXTS = (".mkv", ".mp4", ".avi", ".ts", ".m4v", ".mov", ".wmv", ".webm", ".flv", ".m2ts", ".mpg", ".mpeg")
_NORM_RE = re.compile(r"[^a-z0-9]+")
_RES_RE = re.compile(r"(?i)\b(2160p|4k|uhd|1440p|1080p|720p|576p|480p|360p)\b")

_db = None
_sync_lock = asyncio.Lock()
_sync_task: Optional[asyncio.Task] = None
_loop_task: Optional[asyncio.Task] = None
_status: Dict[str, Any] = {"running": False, "current": "", "last_error": "", "last_run": 0}


# ── Settings helpers ─────────────────────────────────────────────────────────

def _setting(key: str, default=None):
    return SettingsManager.current().to_dict().get(key, default)


def enabled() -> bool:
    return bool(_setting("channel_catalogs", False))


def title_streams_enabled() -> bool:
    return enabled() and bool(_setting("channel_catalog_title_streams", True))


def mix_enabled() -> bool:
    """Shuffle playlists ("🔀 … · Shuffle" series) for the catalog channels."""
    return enabled() and bool(_setting("channel_mix", True))


def mix_minutes() -> int:
    """How long one shuffled order lasts before a fresh one is dealt."""
    try:
        value = int(_setting("channel_mix_minutes", 180) or 180)
    except (TypeError, ValueError):
        value = 180
    return min(max(value, 5), 7 * 24 * 60)


def canonical_chat_id(value) -> Optional[int]:
    """'-100123', '123', -100123 -> -100123 (full Telegram channel id)."""
    try:
        raw = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    if raw < 0:
        return raw
    return int(f"-100{raw}")


def short_chat_id(chat_id: int) -> int:
    """-100123 -> 123 (the form the library / bot stream ids use)."""
    return int(str(chat_id).replace("-100", "", 1))


def _ids(values) -> List[int]:
    out: List[int] = []
    for c in values or []:
        cid = canonical_chat_id(c)
        if cid is not None and cid not in out:
            out.append(cid)
    return out


def library_channels() -> List[int]:
    """AUTH + Manual channels (the bot is admin there)."""
    s = SettingsManager.current()
    return _ids(list(s.auth_channels) + list(s.manual_channels))


def catalog_channels() -> List[int]:
    """Channels the owner picked to show as their own Stremio catalog."""
    return _ids(_setting("channel_catalog_channels", []))


def extra_channels() -> List[int]:
    """Extra channels that are only searched (not shown as a catalog)."""
    return _ids(_setting("channel_catalog_user_channels", []))


def scene_channels() -> List[int]:
    """Favorite-scene channels: shown only in the Scenes catalogs, never on normal title pages."""
    return _ids(_setting("scene_channels", []))


def is_scene_channel(chat_id) -> bool:
    cid = canonical_chat_id(chat_id)
    return cid is not None and cid in scene_channels()


def indexed_channels() -> List[int]:
    """Every channel whose files are indexed and searchable."""
    out = library_channels()
    for cid in catalog_channels() + extra_channels() + scene_channels():
        if cid not in out:
            out.append(cid)
    return out


def is_indexed_channel(chat_id) -> bool:
    cid = canonical_chat_id(chat_id)
    return cid is not None and cid in indexed_channels()


# backwards-compatible names used elsewhere
def bot_channels() -> List[int]:
    return library_channels()


def all_channels() -> List[Tuple[int, str]]:
    lib = set(library_channels())
    return [(c, "bot" if c in lib else "auto") for c in indexed_channels()]


# ── Parsing ──────────────────────────────────────────────────────────────────

def normalize(text: str) -> str:
    return _NORM_RE.sub(" ", (text or "").lower()).strip()


def _first_line(text: Optional[str]) -> str:
    for line in (text or "").splitlines():
        line = line.strip()
        if line:
            return line
    return ""


def _media_name(message) -> str:
    media = getattr(message, "video", None) or getattr(message, "document", None)
    file_name = (getattr(media, "file_name", None) or "").strip() if media is not None else ""
    return file_name or _first_line(getattr(message, "caption", None))


def classify(message) -> Optional[Dict[str, Any]]:
    """What kind of playable item a message is: video, single zip, or one part of a split set."""
    if message is None or getattr(message, "empty", False):
        return None
    media = getattr(message, "video", None) or getattr(message, "document", None)
    if media is None:
        return None
    name = _media_name(message)
    split = parse_split_info(name) if name else None
    if not split:
        # Forwarded/renamed uploads often have a mangled file name
        # ("Movie_2006_1080p_mkv.001") while the caption keeps the real one
        # ("Movie.2006.1080p.mkv.zip.001"): fall back to the caption.
        caption_name = _first_line(getattr(message, "caption", None))
        caption_split = parse_split_info(caption_name) if caption_name and caption_name != name else None
        if caption_split:
            name, split = caption_name, caption_split
    if split:
        key, part = split
        return {"media": media, "kind": "part", "split_key": key, "part": int(part),
                "zip": split_archive_ext(name) == "zip", "display": strip_part_suffix(name) or name}
    lower = name.lower()
    if lower.endswith(".zip"):
        return {"media": media, "kind": "zip", "zip": True, "display": name}
    mime = (getattr(media, "mime_type", "") or "").lower()
    if getattr(message, "video", None) is not None or mime.startswith("video/") or lower.endswith(VIDEO_EXTS):
        return {"media": media, "kind": "video", "zip": False, "display": name or f"video_{message.id}.mkv"}
    return None


def playable_media(message) -> Optional[Any]:
    info = classify(message)
    return info["media"] if info else None


def _parse(name: str) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    try:
        p = PTN.parse(name or "")
    except Exception:
        p = {}
    title = (p.get("title") or "").strip()
    out["title"] = title
    if isinstance(p.get("year"), int):
        out["year"] = p["year"]
    season = p.get("season")
    episode = p.get("episode")
    if isinstance(season, list):
        season = season[0] if season else None
    if isinstance(season, int):
        out["season"] = season
    if isinstance(episode, list):
        eps = [e for e in episode if isinstance(e, int)]
        if eps:
            out["episodes"] = eps
            out["episode"] = eps[0]
    elif isinstance(episode, int):
        out["episode"] = episode
        out["episodes"] = [episode]
    res = p.get("resolution")
    if not res:
        m = _RES_RE.search(name or "")
        res = m.group(1) if m else None
    if res:
        res = res.lower()
        out["resolution"] = "2160p" if res in ("4k", "uhd") else res
    for key in ("quality", "codec", "audio"):
        if p.get(key):
            out[key] = str(p[key])
    return out


def build_record(message, chat_id: int, source: str, chat_title: str = "") -> Optional[Dict[str, Any]]:
    info = classify(message)
    if info is None:
        return None
    media = info["media"]
    file_name = (getattr(media, "file_name", None) or "").strip()
    caption_name = _first_line(getattr(message, "caption", None))
    display = info["display"]
    parse_from = display if info["kind"] == "part" else (file_name or caption_name)
    parsed = _parse(re.sub(r"(?i)\.zip$", "", parse_from))
    if not parsed.get("title") and caption_name and caption_name != file_name:
        parsed = _parse(caption_name)
    date = getattr(message, "date", None)
    rec = {
        "_id": f"{chat_id}:{message.id}",
        "chat_id": int(chat_id),
        "msg_id": int(message.id),
        "name": display,
        "caption": caption_name[:300],
        "size": int(getattr(media, "file_size", 0) or 0),
        "mime": getattr(media, "mime_type", "") or "",
        "duration": int(getattr(media, "duration", 0) or 0),
        "has_thumb": bool(getattr(media, "thumbs", None)),
        "date": int(date.timestamp()) if hasattr(date, "timestamp") else int(time.time()),
        "src": source,
        "chat_title": chat_title,
        "kind": info["kind"],
        "zip": bool(info["zip"]),
        "fuid": getattr(media, "file_unique_id", None) or "",
        "hidden": False,
        "norm": normalize(f"{display} {caption_name}"),
        "parsed": parsed,
        "indexed_at": int(time.time()),
    }
    if info["kind"] == "part":
        rec["split_key"] = info["split_key"]
        rec["part"] = info["part"]
        rec["hidden"] = info["part"] != 1   # a split set is listed once, by its first part
    return rec


# ── Storage ──────────────────────────────────────────────────────────────────

def bind_db(db) -> None:
    global _db
    _db = db


def _coll():
    if _db is None:
        return None
    tracking = _db.dbs.get("tracking")
    return tracking[COLLECTION] if tracking is not None else None


def _state_coll():
    tracking = _db.dbs.get("tracking") if _db is not None else None
    return tracking[STATE_COLLECTION] if tracking is not None else None


async def ensure_indexes() -> None:
    coll = _coll()
    if coll is None:
        return
    try:
        await coll.create_index([("chat_id", ASCENDING), ("msg_id", DESCENDING)])
        await coll.create_index([("parsed.title", ASCENDING)])
        await coll.create_index([("chat_id", ASCENDING), ("split_key", ASCENDING), ("part", ASCENDING)])
        await coll.create_index([("date", DESCENDING)])
    except Exception as e:
        LOGGER.warning(f"[ChannelIndex] index creation failed: {e}")


_BOT_SOURCES: Dict[str, Any] = {"at": 0.0, "ids": set()}


async def bots_can_read(chat_id) -> bool:
    """True for AUTH/manual channels and indexed channels synced through the bots."""
    cid = canonical_chat_id(chat_id)
    if cid is None:
        return False
    if cid in library_channels():
        return True
    now = time.time()
    if now - _BOT_SOURCES["at"] > 120:
        try:
            state = await _load_state()
            _BOT_SOURCES["ids"] = {
                int(k) for k, v in (state.get("sources") or {}).items()
                if v == "bot" and str(k).lstrip("-").isdigit()
            }
        except Exception as e:
            LOGGER.debug(f"[ChannelIndex] bot source lookup failed: {e}")
        _BOT_SOURCES["at"] = now
    return cid in _BOT_SOURCES["ids"] and cid in indexed_channels()


async def _load_state() -> Dict[str, Any]:
    sc = _state_coll()
    if sc is None:
        return {}
    doc = await sc.find_one({"_id": STATE_ID}) or {}
    doc.pop("_id", None)
    return doc


async def _save_state(update: Dict[str, Any]) -> None:
    sc = _state_coll()
    if sc is None:
        return
    await sc.update_one({"_id": STATE_ID}, {"$set": update}, upsert=True)


async def upsert_records(records: Iterable[Dict[str, Any]]) -> int:
    coll = _coll()
    if coll is None:
        return 0
    ops = [UpdateOne({"_id": r["_id"]}, {"$set": r}, upsert=True) for r in records if r]
    written = 0
    for i in range(0, len(ops), BULK_WRITE_SIZE):
        chunk = ops[i:i + BULK_WRITE_SIZE]
        if not chunk:
            continue
        await coll.bulk_write(chunk, ordered=False)
        written += len(chunk)
    return written


async def record_message(message, source: str = "bot") -> bool:
    """Live hook: store one channel post if the feature is on and the channel is indexed."""
    if not enabled() or message is None or not getattr(message, "chat", None):
        return False
    chat_id = message.chat.id
    if not is_indexed_channel(chat_id):
        return False
    rec = build_record(message, chat_id, source, getattr(message.chat, "title", "") or "")
    if not rec:
        return False
    try:
        await upsert_records([rec])
        return True
    except Exception as e:
        LOGGER.warning(f"[ChannelIndex] could not record {chat_id}/{message.id}: {e}")
        return False


async def remove_messages(chat_id, msg_ids: Iterable[int]) -> int:
    coll = _coll()
    cid = canonical_chat_id(chat_id)
    ids = [int(m) for m in msg_ids]
    if coll is None or cid is None or not ids:
        return 0
    res = await coll.delete_many({"chat_id": cid, "msg_id": {"$in": ids}})
    return res.deleted_count


async def get_record(chat_id, msg_id) -> Optional[Dict[str, Any]]:
    coll = _coll()
    cid = canonical_chat_id(chat_id)
    if coll is None or cid is None:
        return None
    return await coll.find_one({"_id": f"{cid}:{int(msg_id)}"})


def _search_filter(query: str) -> Dict[str, Any]:
    tokens = [t for t in normalize(query).split() if t]
    if not tokens:
        return {}
    return {"$and": [{"norm": {"$regex": rf"(?:^| ){re.escape(t)}"}} for t in tokens[:8]]}


async def list_channel(chat_id: int, skip: int = 0, limit: int = 100, search: Optional[str] = None) -> List[Dict[str, Any]]:
    coll = _coll()
    if coll is None:
        return []
    flt: Dict[str, Any] = {"chat_id": int(chat_id), "hidden": {"$ne": True}}
    if search:
        sf = _search_filter(search)
        if not sf:
            return []
        flt.update(sf)
    # de-duplicate the whole channel before paging, so a re-posted file never shows twice
    rows = await coll.find(flt, {"norm": 0}).sort("msg_id", DESCENDING) \
        .to_list(length=LIST_SCAN_LIMIT)
    skip = max(0, skip)
    return dedupe(rows)[skip:skip + limit]


async def search_all(query: str, chat_ids: Optional[List[int]] = None, limit: int = SEARCH_LIMIT,
                     skip: int = 0) -> List[Dict[str, Any]]:
    coll = _coll()
    sf = _search_filter(query)
    if coll is None or not sf:
        return []
    parts = [sf, {"hidden": {"$ne": True}}]
    if chat_ids is not None:
        parts.append({"chat_id": {"$in": chat_ids}})
    elif scene_channels():
        # favorite scenes stay inside their own catalogs
        parts.append({"chat_id": {"$nin": scene_channels()}})
    skip = max(0, skip)
    scan = min(LIST_SCAN_LIMIT, (skip + limit) * 3)
    rows = await coll.find({"$and": parts}, {"norm": 0}).sort("date", DESCENDING).to_list(length=scan)
    return dedupe(rows)[skip:skip + limit]


_STOPWORDS = {"the", "and", "what", "you", "your", "for", "with", "from", "this", "that", "are", "was", "who", "how", "why", "not"}


async def search_any(tokens: List[str], limit: int = SEARCH_LIMIT) -> List[Dict[str, Any]]:
    """Files whose name contains ANY of the tokens (used as a loose fallback)."""
    coll = _coll()
    tokens = [t for t in tokens if t]
    if coll is None or not tokens:
        return []
    parts = [{"$or": [{"norm": {"$regex": rf"(?:^| ){re.escape(t)}"}} for t in tokens]},
             {"hidden": {"$ne": True}}]
    if scene_channels():
        parts.append({"chat_id": {"$nin": scene_channels()}})
    rows = await coll.find({"$and": parts}, {"norm": 0}).sort("date", DESCENDING).to_list(length=LIST_SCAN_LIMIT)
    return dedupe(rows)[:limit]


async def alt_titles_for_imdb(imdb_id: str, media_type: str, primary: str = "") -> List[str]:
    """Other names a title is known by (TMDB title, original title, alternative titles).

    Cinemeta sometimes names a card by IMDb's English title ("Seeking True Love") while the
    files use the release name ("Bareilly.Ki.Barfi.2017..."). Only Latin-script names are
    returned, since file names are Latin-script.
    """
    if not imdb_id or not str(imdb_id).startswith("tt"):
        return []
    try:
        from Backend.helper.metadata.providers.cinemeta import get_detail
        from Backend.helper.metadata.providers import tmdb as tmdb_provider
        detail = await get_detail(imdb_id=imdb_id, media_type="tvSeries" if media_type == "series" else "movie")
        tmdb_id = (detail or {}).get("moviedb_id")
        if not tmdb_id:
            return []
        kind = "movie" if media_type == "movie" else "tv"
        names: List[str] = []
        det = await tmdb_provider.details(kind, tmdb_id)
        if det is not None:
            for attr in ("title", "original_title", "name", "original_name"):
                val = getattr(det, attr, None)
                if val:
                    names.append(val)
        names += await tmdb_provider._tmdb_alternative_titles(kind, tmdb_id) or []
    except Exception as e:
        LOGGER.debug(f"[ChannelIndex] alt titles failed for {imdb_id}: {e}")
        return []
    seen = {frozenset(_title_tokens(primary))} if primary else set()
    out: List[str] = []
    for n in names:
        toks = frozenset(_title_tokens(n))
        if toks and toks not in seen:
            seen.add(toks)
            out.append(n)
    return out[:8]


async def get_parts(rec: Dict[str, Any]) -> List[Dict[str, Any]]:
    """All parts of a split set (ordered), or [] when the set is incomplete."""
    coll = _coll()
    if coll is None or rec.get("kind") != "part":
        return []
    rows = await coll.find({"chat_id": rec["chat_id"], "split_key": rec.get("split_key")},
                           {"msg_id": 1, "part": 1, "size": 1, "src": 1}).sort("part", ASCENDING).to_list(length=500)
    seen: Dict[int, Dict[str, Any]] = {}
    for r in rows:
        seen.setdefault(int(r.get("part", 0)), r)
    ordered = [seen[k] for k in sorted(seen)]
    if len(ordered) < 2 or [int(r["part"]) for r in ordered] != list(range(1, len(ordered) + 1)):
        return []
    return ordered


DEDUPE_MIN_BYTES = 1024 * 1024
LIST_SCAN_LIMIT = 5000


def dedupe(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Drop repeat posts of the exact same file, keeping the first one in ``rows``.

    Same file = Telegram's file fingerprint (file_unique_id, identical when a file
    is forwarded or re-posted) matches, or the exact byte size matches: a re-upload
    under a new name ("... ita.mp4" vs "... ita AC3.mp4") is still byte-for-byte the same
    video, and two different videos practically never share a size to the byte.
    Split-set parts are cut to fixed sizes, so those also need the same name.
    """
    seen: set = set()
    out: List[Dict[str, Any]] = []
    for r in rows:
        keys = []
        if r.get("fuid"):
            keys.append(f"u:{r['fuid']}")
        size = int(r.get("size") or 0)
        if size:
            if r.get("split_key") or r.get("kind") == "part":
                keys.append(f"s:{size}:{normalize(r.get('display') or r.get('name') or '')}")
            elif size >= DEDUPE_MIN_BYTES:
                keys.append(f"b:{size}")
            else:
                keys.append(f"s:{size}:{normalize(r.get('name') or '')}")
        if any(k in seen for k in keys):
            continue
        seen.update(keys)
        out.append(r)
    return out


async def mix_records(chat_ids: List[int], limit: int = MIX_LIMIT) -> List[Dict[str, Any]]:
    """Playable files of these channels in a shuffled order.

    The order is seeded from the channels and the current time window, so every
    request inside one window sees the same order (the episode list Stremio
    shows stays put), and a new window deals a fresh shuffle.
    """
    coll = _coll()
    if coll is None or not chat_ids:
        return []
    rows = await coll.find(
        {"chat_id": {"$in": [int(c) for c in chat_ids]}, "hidden": {"$ne": True}},
        {"norm": 0, "caption": 0},
    ).sort([("date", DESCENDING), ("msg_id", DESCENDING)]).limit(limit).to_list(length=limit)
    rows = dedupe(rows)
    window = int(time.time() // (mix_minutes() * 60))
    rnd = random.Random(f"{','.join(str(c) for c in sorted(chat_ids))}:{window}")
    rnd.shuffle(rows)
    return rows


async def _max_msg_id(chat_id: int) -> int:
    coll = _coll()
    if coll is None:
        return 0
    doc = await coll.find_one({"chat_id": int(chat_id)}, {"msg_id": 1}, sort=[("msg_id", DESCENDING)])
    return int(doc["msg_id"]) if doc else 0


async def counts_by_channel() -> Dict[int, int]:
    coll = _coll()
    if coll is None:
        return {}
    out: Dict[int, int] = {}
    async for row in coll.aggregate([{"$group": {"_id": "$chat_id", "n": {"$sum": 1}}}]):
        out[int(row["_id"])] = int(row["n"])
    return out


# ── Title matching (for "click any movie in Stremio") ───────────────────────

def _title_tokens(s: str) -> set:
    # fold accents so "Pídeme" == "Pideme"
    folded = unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode("ascii")
    return set(normalize(folded).split())


_AKA_RE = re.compile(r"(?i)\s+(?:aka|a\.k\.a\.?)\s+")


# Country tags release names add to a show title ("Shameless US", "The Office UK")
_REGION_TOKENS = {"us", "usa", "uk", "au", "aus", "ca", "nz"}


def title_score(found: str, expected: str) -> float:
    # "Movie A aka Movie B": score each alternate title and keep the best
    alts = [a for a in _AKA_RE.split(found or "") if a.strip()]
    if len(alts) > 1:
        return max(_title_score_one(a, expected) for a in alts)
    return _title_score_one(found, expected)


def _title_score_one(found: str, expected: str) -> float:
    e, f = _title_tokens(expected), _title_tokens(found)
    if not e or not f:
        return 0.0
    # ignore a country tag the expected title doesn't have ("Shameless US" == "Shameless")
    extra_region = (f - e) & _REGION_TOKENS
    if extra_region and f - extra_region:
        f = f - extra_region
    common = len(e & f)
    if not common:
        return 0.0
    p, r = common / len(f), common / len(e)
    return 2 * p * r / (p + r)


def matches_title(rec: Dict[str, Any], expected_title: str, year: Optional[int],
                  season: Optional[int], episode: Optional[int], min_score: float = 0.75) -> bool:
    parsed = rec.get("parsed") or {}
    found_title = parsed.get("title") or ""
    if title_score(found_title, expected_title) < min_score:
        return False
    rec_season = parsed.get("season")
    rec_eps = parsed.get("episodes") or ([parsed["episode"]] if parsed.get("episode") is not None else [])
    is_episode_file = rec_season is not None or bool(rec_eps)
    wants_episode = season is not None or episode is not None
    if not wants_episode:
        if is_episode_file:
            return False
        rec_year = parsed.get("year")
        if year and rec_year and abs(int(rec_year) - int(year)) > 1:
            return False
        return True
    if not is_episode_file:
        return False
    if season is not None and rec_season is not None and int(rec_season) != int(season):
        return False
    if season is not None and rec_season is None:
        # absolute-numbered file ("Show - 1142.mkv"): only accept for season 1
        if int(season) != 1:
            return False
    if episode is not None and rec_eps and int(episode) not in [int(x) for x in rec_eps]:
        return False
    if episode is not None and not rec_eps:
        return False
    return True


# ── Season zips ──────────────────────────────────────────────────────────────
# A whole season zipped into one archive ("Show.S02.1080p.zip[.001]") has no episode
# number in its name. Its directory is read once (a small read at the archive's end) and
# each episode inside is offered on its own episode card. Per-episode zips are untouched.

PACK_SCAN_TIMEOUT = 25
PACK_SCAN_RETRY = 30 * 60
PACK_SCAN_VERSION = 2
PACK_SCAN_PER_REQUEST = 3
PACK_SCAN_PER_CYCLE = 60
PACK_MIN_EPISODE_BYTES = 30 * 1024 * 1024
_SAMPLE_RE = re.compile(r"(?i)(?:^|[^a-z])(sample|trailer|teaser|preview)(?:[^a-z]|$)")


def is_pack_candidate(rec: Dict[str, Any]) -> bool:
    """A zip (or first part of a split zip) whose name carries no episode number."""
    if not rec or not rec.get("zip") or rec.get("kind") not in ("zip", "part"):
        return False
    if rec.get("kind") == "part" and int(rec.get("part", 0) or 0) != 1:
        return False
    parsed = rec.get("parsed") or {}
    if parsed.get("episodes") or parsed.get("episode") is not None:
        return False
    if parsed.get("season") is not None:
        return True
    return not parsed.get("year")      # "Show Complete.zip": no season, no year


def _pack_needs_scan(rec: Dict[str, Any]) -> bool:
    if not is_pack_candidate(rec):
        return False
    scan = rec.get("pack_scan")
    if not scan or scan.get("v") != PACK_SCAN_VERSION:
        return True
    return not scan.get("ok") and time.time() - float(scan.get("at", 0)) > PACK_SCAN_RETRY


def _pack_entries(raw: List[Dict[str, Any]], rec: Dict[str, Any]) -> List[Dict[str, Any]]:
    base_season = (rec.get("parsed") or {}).get("season")
    out = []
    for e in raw:
        path = e.get("name") or ""
        name = path.split("/")[-1]
        if not name.lower().endswith(VIDEO_EXTS) or int(e.get("method", 1)) != 0 or int(e.get("size", 0)) <= 0:
            continue
        if _SAMPLE_RE.search(path) or int(e["size"]) < PACK_MIN_EPISODE_BYTES:
            continue    # samples / trailers, also when they carry an episode number
        p = _parse(name)
        eps = p.get("episodes") or []
        if not eps:
            continue
        season = p.get("season")
        if season is None and "/" in path:
            season = _parse(path.replace("/", " ")).get("season")
        if season is None:
            season = base_season
        out.append({"n": name, "s": int(e["size"]), "o": int(e["local_offset"]),
                    "season": season, "episodes": [int(x) for x in eps], "res": p.get("resolution")})
    out.sort(key=lambda x: (x["season"] if x["season"] is not None else 0, x["episodes"][0]))
    return out


async def scan_pack(rec: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
    """Read and store the episode list of one season zip. None = not ready (parts missing)."""
    coll = _coll()
    if coll is None:
        return None
    if rec.get("kind") == "part":
        parts = await get_parts(rec)
        if not parts:
            LOGGER.info(f"[ChannelIndex] season zip {rec.get('name')}: parts not complete yet, will retry")
            return None
        msg_ids = [int(p["msg_id"]) for p in parts]
    else:
        msg_ids = [int(rec["msg_id"])]
    user = rec.get("src") == "user"
    chat = int(rec["chat_id"]) if user else short_chat_id(int(rec["chat_id"]))
    payload = [{"chat_id": chat, "msg_id": m} for m in msg_ids]
    now = time.time()
    try:
        from Backend.fastapi.routes.stream_routes import list_archive_entries
        raw = await asyncio.wait_for(list_archive_entries(payload, user), timeout=PACK_SCAN_TIMEOUT)
    except Exception as e:
        LOGGER.warning(f"[ChannelIndex] season zip scan failed for {rec.get('name')}: {e}")
        raw = None
    entries = _pack_entries(raw or [], rec)
    scan = {"at": now, "ok": raw is not None and len(raw) > 0, "files": len(raw or []),
            "episodes": len(entries), "v": PACK_SCAN_VERSION}
    await coll.update_one({"_id": rec["_id"]}, {"$set": {"pack_entries": entries, "pack_scan": scan}})
    rec["pack_entries"], rec["pack_scan"] = entries, scan
    if entries:
        LOGGER.info(f"[ChannelIndex] season zip {rec.get('name')}: {len(entries)} episode(s) inside")
    elif raw:
        sample = "; ".join(f"{e.get('name')} m={e.get('method')} s={e.get('size')}" for e in raw[:4])
        LOGGER.info(f"[ChannelIndex] zip {rec.get('name')}: {len(raw)} file(s), no episodes usable [{sample}]")
    else:
        LOGGER.info(f"[ChannelIndex] zip {rec.get('name')}: could not read its file list")
    return entries


def expand_pack(rec: Dict[str, Any]) -> List[Dict[str, Any]]:
    """One record per episode inside a scanned season zip (same archive, a chosen entry)."""
    out = []
    for e in rec.get("pack_entries") or []:
        parsed = dict(rec.get("parsed") or {})
        if e.get("season") is not None:
            parsed["season"] = e["season"]
        parsed["episodes"] = list(e["episodes"])
        parsed["episode"] = e["episodes"][0]
        if e.get("res"):
            parsed["resolution"] = e["res"]
        r = dict(rec)
        r.update(parsed=parsed, name=e["n"], size=e["s"], pack_name=rec.get("name"),
                 pack_entry={"o": e["o"], "s": e["s"], "n": e["n"]})
        out.append(r)
    return out


async def _with_packs(candidates: List[Dict[str, Any]], expected_title: str) -> List[Dict[str, Any]]:
    """Swap season zips for their episodes, reading a new zip's directory on first use."""
    scanned, out = 0, []
    for rec in candidates:
        if is_pack_candidate(rec):
            if (_pack_needs_scan(rec) and scanned < PACK_SCAN_PER_REQUEST
                    and title_score((rec.get("parsed") or {}).get("title") or "", expected_title) >= 0.75):
                scanned += 1
                await scan_pack(rec)
            if rec.get("pack_entries"):
                out.extend(expand_pack(rec))
                continue
        out.append(rec)
    return out


async def scan_packs(limit: int = PACK_SCAN_PER_CYCLE) -> int:
    """Background pass: read the directory of season zips not scanned yet."""
    coll = _coll()
    if coll is None:
        return 0
    rows = await coll.find({"zip": True, "hidden": False}).sort("date", DESCENDING).to_list(length=LIST_SCAN_LIMIT)
    done = 0
    for rec in rows:
        if done >= limit:
            break
        if not _pack_needs_scan(rec):
            continue
        res = await scan_pack(rec)
        if res is not None:
            done += 1
        await asyncio.sleep(1)
    return done


async def find_title_matches(expected_title: str, year: Optional[int] = None,
                             season: Optional[int] = None, episode: Optional[int] = None) -> List[Dict[str, Any]]:
    if not expected_title:
        return []
    # Search on the most distinctive tokens only (titles in filenames are often shortened)
    tokens = [t for t in normalize(expected_title).split() if len(t) > 1 or t.isdigit()]
    if not tokens:
        tokens = normalize(expected_title).split()
    candidates = await _with_packs(await search_all(" ".join(tokens[:4])), expected_title)
    matches = [r for r in candidates if matches_title(r, expected_title, year, season, episode)]
    if matches:
        return matches
    # Fallback: the file may use another name for the title ("Ask Me What You Want aka
    # Pideme lo que quieras" for a card titled "Tell Me What You Want"). Pull files that
    # share any distinctive word and let matches_title() decide.
    loose = [t for t in tokens if len(t) > 2 and t not in _STOPWORDS] or tokens
    candidates = await _with_packs(await search_any(loose[:6]), expected_title)
    return [r for r in candidates if matches_title(r, expected_title, year, season, episode)]


# ── Back-filling ─────────────────────────────────────────────────────────────

async def _chat_title(client, chat_id: int) -> str:
    try:
        chat = await client.get_chat(chat_id)
        return getattr(chat, "title", None) or str(chat_id)
    except Exception:
        return str(chat_id)


async def _sync_with_history(client, chat_id: int, source: str, newer_than: int) -> Tuple[int, int]:
    """Walk a channel's full message history newest-first (needs a user session). Returns (written, max_id)."""
    title = await _chat_title(client, chat_id)
    buf: List[Dict[str, Any]] = []
    written = 0
    max_id = newer_than
    # Read the real message history, not Telegram's search index: posts that
    # Telegram never indexed for search (it happens, silently) are still in the
    # history, so search_messages(filter=...) would skip them forever.
    try:
        async for message in client.get_chat_history(chat_id):
            if message.id <= newer_than:
                break
            max_id = max(max_id, message.id)
            rec = build_record(message, chat_id, source, title)
            if rec:
                buf.append(rec)
            if len(buf) >= BULK_WRITE_SIZE:
                written += await upsert_records(buf)
                buf = []
    except FloodWait as e:
        LOGGER.info(f"[ChannelIndex] FloodWait {e.value}s on {title}")
        await asyncio.sleep(e.value)
    except Exception as e:
        LOGGER.warning(f"[ChannelIndex] history read failed for {title} ({chat_id}): {e}")
        _status["last_error"] = f"{title}: {e}"
    if buf:
        written += await upsert_records(buf)
    return written, max_id


async def _probe_last_id(client, chat_id: int) -> Optional[int]:
    try:
        probe = await client.send_message(chat_id, "🔄")
    except Exception as e:
        LOGGER.warning(f"[ChannelIndex] probe failed for {chat_id}: {e}")
        return None
    try:
        await client.delete_messages(chat_id, probe.id)
    except Exception:
        pass
    return probe.id


async def _sync_with_bot(client, chat_id: int, start_id: int) -> Tuple[int, int]:
    """Back-fill a bot-admin channel by fetching message ids in batches. Returns (written, next_id)."""
    title = await _chat_title(client, chat_id)
    last_id = await _probe_last_id(client, chat_id)
    current = max(1, start_id)
    written = 0
    empty = 0
    while True:
        if last_id is not None and current > last_id:
            break
        if last_id is None and empty >= BOT_MAX_EMPTY_BATCHES:
            break
        upper = current + BOT_BATCH_SIZE
        if last_id is not None:
            upper = min(upper, last_id + 1)
        ids = list(range(current, upper))
        try:
            messages = await client.get_messages(chat_id, ids)
        except FloodWait as e:
            await asyncio.sleep(e.value)
            continue
        except Exception as e:
            LOGGER.warning(f"[ChannelIndex] batch {current} failed for {title}: {e}")
            _status["last_error"] = f"{title}: {e}"
            messages = []
        if not isinstance(messages, list):
            messages = [messages]
        recs = [build_record(m, chat_id, "bot", title) for m in messages if m is not None and not getattr(m, "empty", False)]
        recs = [r for r in recs if r]
        has_any = any(m is not None and not getattr(m, "empty", False) for m in messages)
        empty = 0 if has_any else empty + 1
        if recs:
            written += await upsert_records(recs)
        current = upper
        _status["current"] = f"{title}: message {current}" + (f"/{last_id}" if last_id else "")
        await _save_state({f"bot_cursor.{chat_id}": current})
        await asyncio.sleep(BOT_BATCH_DELAY)
    return written, current


def _userbot():
    import Backend.pyrofork.bot as botmod
    return botmod.Userbot


def _streambot():
    import Backend.pyrofork.bot as botmod
    return botmod.StreamBot


async def _bot_can_read(streambot, chat_id: int) -> bool:
    if streambot is None:
        return False
    try:
        await streambot.get_chat(chat_id)
        return True
    except Exception:
        return False


async def sync_all(rebuild: bool = False) -> Dict[str, Any]:
    """Back-fill every indexed channel. Safe to call repeatedly (incremental)."""
    if not enabled() or _db is None:
        return {"ok": False, "message": "Telegram file index is turned off."}
    async with _sync_lock:
        _status.update(running=True, last_error="", current="starting")
        summary: Dict[str, Any] = {}
        try:
            if rebuild:
                coll = _coll()
                if coll is not None:
                    await coll.delete_many({})
                await _save_state({"bot_cursor": {}, "user_cursor": {}, "bot_done": {}, "titles": {}, "sources": {}})
            state = await _load_state()
            bot_cursor = {str(k): int(v) for k, v in (state.get("bot_cursor") or {}).items()}
            user_cursor = {str(k): int(v) for k, v in (state.get("user_cursor") or {}).items()}
            bot_done = dict(state.get("bot_done") or {})
            userbot = _userbot()
            streambot = _streambot()
            library = set(library_channels())

            for chat_id in indexed_channels():
                key = str(chat_id)
                try:
                    # Files stream fastest through the bot pool, so use the bots whenever
                    # they can read the channel; otherwise fall back to the user session.
                    via_bot = chat_id in library or await _bot_can_read(streambot, chat_id)
                    await _save_state({f"sources.{key}": "bot" if via_bot else "user"})

                    if not via_bot:
                        if userbot is None:
                            summary[key] = "needs Telegram user session (or make the bot admin there)"
                            continue
                        _status["current"] = f"channel {chat_id}"
                        title = await _chat_title(userbot, chat_id)
                        await _save_state({f"titles.{key}": title})
                        n, max_id = await _sync_with_history(userbot, chat_id, "user", user_cursor.get(key, 0))
                        await _save_state({f"user_cursor.{key}": max_id})
                        summary[key] = f"+{n}"
                        continue

                    title = await _chat_title(streambot, chat_id)
                    await _save_state({f"titles.{key}": title})
                    _status["current"] = title
                    if bot_done.get(key):
                        # the live handler keeps it current; a user session also catches
                        # anything posted while the server was offline
                        summary[key] = "up to date"
                        if userbot is not None:
                            try:
                                n, _ = await _sync_with_history(userbot, chat_id, "bot", await _max_msg_id(chat_id))
                                summary[key] = f"+{n}"
                            except Exception:
                                pass
                        continue
                    if userbot is not None:
                        try:
                            await userbot.get_chat(chat_id)
                            n, _ = await _sync_with_history(userbot, chat_id, "bot", 0)
                            await _save_state({f"bot_done.{key}": True, f"bot_cursor.{key}": 1})
                            summary[key] = f"+{n}"
                            continue
                        except Exception:
                            pass
                    n, nxt = await _sync_with_bot(streambot, chat_id, bot_cursor.get(key, 1) or 1)
                    await _save_state({f"bot_done.{key}": True, f"bot_cursor.{key}": nxt})
                    summary[key] = f"+{n}"
                except Exception as e:
                    LOGGER.error(f"[ChannelIndex] sync failed for {chat_id}: {e}")
                    _status["last_error"] = f"{chat_id}: {e}"
                    summary[key] = f"error: {e}"
            LOGGER.info(f"[ChannelIndex] sync finished: {summary}")
            return {"ok": True, "summary": summary}
        finally:
            _status.update(running=False, current="", last_run=int(time.time()))


def schedule_sync(rebuild: bool = False) -> bool:
    global _sync_task
    if not enabled():
        return False
    if _sync_task and not _sync_task.done():
        return False
    _sync_task = asyncio.get_event_loop().create_task(sync_all(rebuild=rebuild))
    return True


async def run_forever() -> None:
    """Start-up back-fill, then periodically pick up new posts in user-session channels."""
    await ensure_indexes()
    await asyncio.sleep(20)
    while True:
        try:
            if enabled():
                await sync_all()
                try:
                    await scan_packs()
                except Exception as e:
                    LOGGER.warning(f"[ChannelIndex] season zip scan error: {e}")
                if scene_channels():
                    from Backend.helper import scene_index
                    await scene_index.warm()
        except Exception as e:
            LOGGER.error(f"[ChannelIndex] periodic sync error: {e}")
        await asyncio.sleep(USER_SYNC_INTERVAL)


def start_background(db) -> None:
    global _loop_task
    bind_db(db)
    if _loop_task is None or _loop_task.done():
        _loop_task = asyncio.get_event_loop().create_task(run_forever())


async def channel_titles() -> Dict[str, str]:
    state = await _load_state()
    titles = {str(k): str(v) for k, v in (state.get("titles") or {}).items()}
    for k, v in (SettingsManager.current().channel_titles or {}).items():
        cid = canonical_chat_id(k)
        if cid is not None and v:
            titles.setdefault(str(cid), str(v))
    return titles


async def status() -> Dict[str, Any]:
    titles = await channel_titles()
    counts = await counts_by_channel() if _db is not None else {}
    state = await _load_state() if _db is not None else {}
    sources = state.get("sources") or {}
    catalogs = set(catalog_channels())
    library = set(library_channels())
    channels = [
        {"id": str(cid), "title": titles.get(str(cid), str(cid)), "files": counts.get(cid, 0),
         "source": sources.get(str(cid)) or ("bot" if cid in library else "pending"),
         "catalog": cid in catalogs, "library": cid in library}
        for cid in indexed_channels()
    ]
    return {
        "enabled": enabled(),
        "title_streams": title_streams_enabled(),
        "userbot": _userbot() is not None,
        "running": _status["running"],
        "current": _status["current"],
        "last_error": _status["last_error"],
        "last_run": _status["last_run"],
        "channels": channels,
        "total_files": sum(counts.values()) if counts else 0,
    }
