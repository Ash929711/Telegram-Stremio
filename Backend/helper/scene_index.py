"""Favorite Scenes: clips from "scene channels" grouped into TMDB movie and show cards.

Telegram has no folders, so grouping comes from each file's name (and caption):

* ``…S07E01…`` -> an episode of a show; every other file -> a movie (title + year).
* ``{tmdb-12345}``, an IMDb id (``tt1234567``) or an IMDb / TMDB link in the name
  or caption forces that exact title (the same references storage channels accept).
* ``clip 1`` / ``-clip2`` / ``_clip_3`` numbers a scene; files without a number
  are numbered by upload order after the numbered ones.
* every quality of the same movie (or episode) lands on the same card.

TMDB lookups are cached in the tracking DB (``scene_tmdb``) and resolved in the
background, so catalogs answer instantly; unresolved titles show with their file
name until TMDB answers.
"""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx
from pymongo import ASCENDING

from Backend.helper import channel_index
from Backend.logger import LOGGER

TMDB_API = "https://api.themoviedb.org/3"
TMDB_IMG = "https://image.tmdb.org/t/p"
CACHE_COLLECTION = "scene_tmdb"
MISS_RETRY_SECONDS = 24 * 3600
GROUP_TTL_SECONDS = 60
MAX_FILES = 5000

_TMDB_TAG = re.compile(r"\{tmdb-(\d+)\}", re.IGNORECASE)
_ID_NOISE = re.compile(r"\{tmdb-\d+\}|\btt\d{7,10}\b|\S*(?:imdb\.com|themoviedb\.org)/\S*", re.IGNORECASE)
_CLIP = re.compile(r"(?:^|[\s._\-\[(~])clip[\s._\-]*(\d{1,3})(?!\d)", re.IGNORECASE)
_EPISODE = re.compile(r"(?<![a-z0-9])s(\d{1,2})[ ._-]?e(\d{1,3})(?!\d)", re.IGNORECASE)
_CLIP_TAIL = re.compile(r"[\s._\-~]*(?:clip[\s._\-]*\d*|-c)\s*$", re.IGNORECASE)
_RES_RANK = {"2160p": 5, "1440p": 4, "1080p": 3, "720p": 2, "576p": 1, "480p": 1}

_groups_cache: Dict[str, Any] = {"ts": 0.0, "data": None}
_resolving: set = set()
_http: Optional[httpx.AsyncClient] = None


# ---- Settings ----

def scene_channels() -> List[int]:
    return channel_index.scene_channels()


def enabled() -> bool:
    return channel_index.enabled() and bool(scene_channels())


def scene_name() -> str:
    return (channel_index._setting("scene_name", "") or "My Favorite Scenes").strip() or "My Favorite Scenes"


def mix_enabled() -> bool:
    return enabled() and bool(channel_index._setting("scene_mix", True))


def invalidate() -> None:
    _groups_cache.update(ts=0.0, data=None)


# ---- Name parsing ----

def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")[:60] or "untitled"


def describe(rec: Dict[str, Any]) -> Dict[str, Any]:
    """What a scene file is: movie or episode, its title/year, TMDB tag and clip number."""
    name = rec.get("name") or ""
    caption = rec.get("caption") or ""
    text = f"{name} {caption}"
    parsed = rec.get("parsed") or {}

    ref = _id_ref(text)
    ep = _EPISODE.search(name) or _EPISODE.search(caption)
    season = int(ep.group(1)) if ep else parsed.get("season")
    episode = int(ep.group(2)) if ep else parsed.get("episode")
    kind = "tv" if season is not None and episode is not None else "movie"

    title = parsed.get("title") or ""
    if ep and (not title or _EPISODE.search(title)):
        title = re.sub(r"[._]+", " ", name[: ep.start()]).strip(" -")
    title = _CLIP_TAIL.sub("", _ID_NOISE.sub("", title)).strip(" .-_")
    if not title:
        title = re.sub(r"[._]+", " ", re.sub(r"\.\w{2,4}$", "", name)).strip()

    clip = _CLIP.search(name) or _CLIP.search(caption)
    return {
        "kind": kind,
        "title": title,
        "year": parsed.get("year") if kind == "movie" else None,
        "season": int(season) if season is not None else None,
        "episode": int(episode) if episode is not None else None,
        "tmdb_tag": ref if ref and ref.isdigit() else None,
        "imdb_tag": ref if ref and ref.startswith("tt") else None,
        "clip": int(clip.group(1)) if clip else None,
        "resolution": parsed.get("resolution") or "",
    }


def _id_ref(text: str) -> Optional[str]:
    """The same caption/name references the storage channels accept:
    {tmdb-12345}, an IMDb id (tt1234567), or an IMDb / TMDB link."""
    try:
        from Backend.helper.metadata.common import extract_default_id
        ref = extract_default_id(text)
    except Exception:
        m = _TMDB_TAG.search(text or "")
        ref = m.group(1) if m else None
    ref = str(ref).strip().lower() if ref else None
    return ref if ref and (ref.isdigit() or ref.startswith("tt")) else None


def _cache_key(d: Dict[str, Any]) -> str:
    if d.get("tmdb_tag"):
        return f"{d['kind']}:id:{d['tmdb_tag']}"
    if d.get("imdb_tag"):
        return f"{d['kind']}:imdb:{d['imdb_tag']}"
    return f"{d['kind']}:{channel_index.normalize(d['title'])}:{d.get('year') or ''}"


# ---- TMDB ----

def _tmdb_key() -> str:
    try:
        from Backend.helper.metadata.providers.tmdb import tmdb_api_key
        return tmdb_api_key() or ""
    except Exception:
        return ""


def _client() -> httpx.AsyncClient:
    global _http
    if _http is None or _http.is_closed:
        _http = httpx.AsyncClient(timeout=12.0)
    return _http


async def _tmdb_get(path: str, **params) -> Optional[dict]:
    key = _tmdb_key()
    if not key:
        return None
    query = {"api_key": key, **{k: v for k, v in params.items() if v not in (None, "")}}
    try:
        r = await _client().get(f"{TMDB_API}/{path}", params=query)
        if r.status_code != 200:
            return None
        return r.json()
    except Exception as e:
        LOGGER.warning(f"[Scenes] TMDB {path} failed: {e}")
        return None


def _cache_coll():
    db = channel_index._db
    tracking = db.dbs.get("tracking") if db is not None else None
    return tracking[CACHE_COLLECTION] if tracking is not None else None


def _slim(kind: str, data: dict) -> dict:
    title = data.get("title") or data.get("name") or ""
    date = data.get("release_date") or data.get("first_air_date") or ""
    return {
        "tmdb_id": int(data["id"]),
        "title": title,
        "year": int(date[:4]) if date[:4].isdigit() else None,
        "poster": f"{TMDB_IMG}/w500{data['poster_path']}" if data.get("poster_path") else None,
        "backdrop": f"{TMDB_IMG}/original{data['backdrop_path']}" if data.get("backdrop_path") else None,
        "overview": data.get("overview") or "",
        "genres": [g.get("name") for g in data.get("genres") or [] if g.get("name")],
    }


async def _lookup(d: Dict[str, Any]) -> Optional[dict]:
    kind = d["kind"]
    if d.get("tmdb_tag"):
        data = await _tmdb_get(f"{kind}/{d['tmdb_tag']}")
        return _slim(kind, data) if data and data.get("id") else None
    if d.get("imdb_tag"):
        found = await _tmdb_get(f"find/{d['imdb_tag']}", external_source="imdb_id")
        hits = (found or {}).get("movie_results" if kind == "movie" else "tv_results") or []
        if not hits:
            return None
        data = await _tmdb_get(f"{kind}/{hits[0]['id']}")
        return _slim(kind, data if data and data.get("id") else hits[0])
    if kind == "movie":
        res = await _tmdb_get("search/movie", query=d["title"], year=d.get("year"))
        hits = (res or {}).get("results") or []
        if not hits and d.get("year"):
            res = await _tmdb_get("search/movie", query=d["title"])
            hits = [h for h in (res or {}).get("results") or []
                    if str(h.get("release_date", ""))[:4].isdigit()
                    and abs(int(h["release_date"][:4]) - int(d["year"])) <= 1]
    else:
        res = await _tmdb_get("search/tv", query=d["title"])
        hits = (res or {}).get("results") or []
    return _slim(kind, hits[0]) if hits else None


async def _resolve(keys_to_desc: Dict[str, Dict[str, Any]]) -> None:
    coll = _cache_coll()
    if coll is None or not _tmdb_key():
        return
    sem = asyncio.Semaphore(4)

    async def one(key: str, d: Dict[str, Any]):
        async with sem:
            try:
                hit = await _lookup(d)
                doc = {"_id": key, "ts": int(time.time()), "miss": hit is None, **(hit or {})}
                await coll.replace_one({"_id": key}, doc, upsert=True)
            except Exception as e:
                LOGGER.warning(f"[Scenes] lookup failed for {key}: {e}")
            finally:
                _resolving.discard(key)

    await asyncio.gather(*(one(k, d) for k, d in keys_to_desc.items()))
    invalidate()
    LOGGER.info(f"[Scenes] resolved {len(keys_to_desc)} title(s) on TMDB")


async def season_details(tmdb_id: int, season: int) -> Dict[int, dict]:
    """Episode names / stills / air dates for one season (cached)."""
    coll = _cache_coll()
    key = f"season:{tmdb_id}:{season}"
    doc = await coll.find_one({"_id": key}) if coll is not None else None
    if doc and (not doc.get("miss") or time.time() - doc.get("ts", 0) < MISS_RETRY_SECONDS):
        return {int(k): v for k, v in (doc.get("episodes") or {}).items()}
    data = await _tmdb_get(f"tv/{tmdb_id}/season/{season}")
    episodes = {}
    for e in (data or {}).get("episodes") or []:
        if e.get("episode_number") is None:
            continue
        episodes[str(e["episode_number"])] = {
            "name": e.get("name") or "",
            "still": f"{TMDB_IMG}/w500{e['still_path']}" if e.get("still_path") else None,
            "air_date": e.get("air_date") or None,
            "overview": e.get("overview") or "",
        }
    if coll is not None:
        await coll.replace_one({"_id": key}, {"_id": key, "ts": int(time.time()), "miss": not episodes,
                                              "episodes": episodes}, upsert=True)
    return {int(k): v for k, v in episodes.items()}


# ---- Grouping ----

async def _scene_records() -> List[Dict[str, Any]]:
    coll = channel_index._coll()
    chats = scene_channels()
    if coll is None or not chats:
        return []
    rows = await coll.find({"chat_id": {"$in": chats}, "hidden": {"$ne": True}}, {"norm": 0}) \
        .sort([("chat_id", ASCENDING), ("msg_id", ASCENDING)]).to_list(length=MAX_FILES)
    # When the same video was posted twice, keep the copy that carries an id tag or a
    # clip number (so a tag on either copy still counts), else the newest one.
    def keep_first(r):
        text = f"{r.get('name') or ''} {r.get('caption') or ''}"
        return (0 if _id_ref(text) else 1, 0 if (_CLIP.search(text)) else 1, -int(r.get("msg_id") or 0))
    rows = channel_index.dedupe(sorted(rows, key=keep_first))
    return sorted(rows, key=lambda r: (r["chat_id"], r["msg_id"]))


def _label_clips(items: List[Tuple[dict, dict]]) -> List[Tuple[dict, dict, int]]:
    """Clip number from the name, else by upload order after the numbered ones."""
    taken = [d["clip"] for _, d in items if d.get("clip")]
    nxt = max(taken) if taken else 0
    out = []
    for rec, d in sorted(items, key=lambda x: (x[0]["chat_id"], x[0]["msg_id"])):
        n = d.get("clip")
        if not n:
            nxt += 1
            n = nxt
        out.append((rec, d, n))
    out.sort(key=lambda x: (x[2], -_RES_RANK.get(x[1].get("resolution") or "", 0), x[0]["msg_id"]))
    return out


async def groups(force: bool = False) -> Dict[str, Dict[str, Any]]:
    """{group_id: card} for every movie / show that has scenes."""
    now = time.time()
    if not force and _groups_cache["data"] is not None and now - _groups_cache["ts"] < GROUP_TTL_SECONDS:
        return _groups_cache["data"]

    records = await _scene_records()
    described = [(r, describe(r)) for r in records]
    keys = {_cache_key(d): d for _, d in described}

    cached: Dict[str, dict] = {}
    coll = _cache_coll()
    if coll is not None and keys:
        async for doc in coll.find({"_id": {"$in": list(keys)}}):
            cached[doc["_id"]] = doc
    pending = {k: d for k, d in keys.items()
               if k not in _resolving and (k not in cached or (cached[k].get("miss")
                                           and now - cached[k].get("ts", 0) > MISS_RETRY_SECONDS))}
    if pending and _tmdb_key():
        _resolving.update(pending)
        asyncio.get_event_loop().create_task(_resolve(pending))

    def resolved(d):
        hit = cached.get(_cache_key(d))
        return hit if hit and not hit.get("miss") and hit.get("tmdb_id") else None

    # One tagged clip is enough: untagged clips with the same name + year follow it
    # (shows: same name), even when their own title search found nothing or the wrong title.
    anchors: Dict[Tuple[str, str, Any], dict] = {}
    by_name: Dict[Tuple[str, str], List[dict]] = {}
    for _, d in described:
        if d.get("tmdb_tag") or d.get("imdb_tag"):
            hit = resolved(d)
            if hit:
                anchors.setdefault((d["kind"], _slug(d["title"]), d.get("year")), hit)
                by_name.setdefault((d["kind"], _slug(d["title"])), []).append(hit)

    def anchored(d):
        if d.get("tmdb_tag") or d.get("imdb_tag"):
            return None
        hit = anchors.get((d["kind"], _slug(d["title"]), d.get("year")))
        if hit is None and (d["kind"] == "tv" or not d.get("year")):
            # no year in a (truncated) name: follow the tag when only one title has that name
            same = {h["tmdb_id"]: h for h in by_name.get((d["kind"], _slug(d["title"])), [])}
            hit = next(iter(same.values())) if len(same) == 1 else None
        return hit

    out: Dict[str, Dict[str, Any]] = {}
    for rec, d in described:
        hit = anchored(d) or resolved(d)
        fallback = f"{d['kind']}-x-{_slug(d['title'])}" + (f"-{d['year']}" if d.get("year") else "")
        gid = f"{d['kind']}-{hit['tmdb_id']}" if hit else fallback
        g = out.get(gid)
        if g is None:
            g = out[gid] = {
                "id": gid, "alt": {fallback}, "kind": d["kind"],
                "title": (hit or {}).get("title") or d["title"],
                "year": (hit or {}).get("year") or d.get("year"),
                "poster": (hit or {}).get("poster"), "backdrop": (hit or {}).get("backdrop"),
                "overview": (hit or {}).get("overview") or "", "genres": (hit or {}).get("genres") or [],
                "tmdb_id": (hit or {}).get("tmdb_id"), "items": [], "latest": 0,
            }
        g["alt"].add(fallback)
        g["items"].append((rec, d))
        g["latest"] = max(g["latest"], int(rec.get("date") or 0))

    _groups_cache.update(ts=now, data=out)
    return out


async def find_group(gid: str) -> Optional[Dict[str, Any]]:
    gs = await groups()
    if gid in gs:
        return gs[gid]
    for g in gs.values():
        if gid in g["alt"]:
            return g
    return None


def clips_for(group: Dict[str, Any], season: Optional[int] = None, episode: Optional[int] = None):
    items = group["items"]
    if season is not None:
        items = [(r, d) for r, d in items if d.get("season") == season and d.get("episode") == episode]
    return _label_clips(items)


def episodes_of(group: Dict[str, Any]) -> List[Tuple[int, int, int]]:
    """[(season, episode, scene_count)] sorted."""
    counts: Dict[Tuple[int, int], int] = {}
    for _, d in group["items"]:
        if d.get("season") is not None:
            key = (d["season"], d["episode"])
            counts[key] = counts.get(key, 0) + 1
    return [(s, e, n) for (s, e), n in sorted(counts.items())]


async def warm() -> None:
    """Resolve every title now (used after a sync and at start-up)."""
    if not enabled():
        return
    await groups(force=True)
    pending = [k for k in list(_resolving)]
    for _ in range(30):
        if not any(k in _resolving for k in pending):
            break
        await asyncio.sleep(1)
    invalidate()
