"""
"Telegram Global": a second Stremio search row that looks through every chat the
Telegram user session can see (channels, groups, private chats, Saved Messages),
including the ones the bot is not in. Files already covered by "Telegram Files"
(the indexed channels) are left out. Results play through the user session.

Results are not stored: they are looked up live and ids are "tgg:<chat>:<msg>".
The on/off switch is at /admin/global-search (admin login).
"""
import asyncio
import time
from urllib.parse import quote, unquote

from fastapi import APIRouter, Depends
from fastapi.responses import HTMLResponse
from pyrogram import enums

from Backend.fastapi.routes import stremio_routes as st
from Backend.fastapi.security.credentials import require_auth
from Backend.fastapi.security.tokens import verify_token
from Backend.helper import channel_index, global_search
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER
from Backend.pyrofork import bot as botmod

router = APIRouter(tags=["Telegram Global"])

CATALOG_ID = "tgglobal"
PREFIX = "tgg:"
PAGE = 50
PART_WINDOW = 60          # how far around one part to look for the others
PER_FILTER = 100          # matches asked from Telegram for videos, and again for documents
CACHE_SECONDS = 600
SEARCH_TIMEOUT = 20

_cache: dict = {}         # query -> (time, records)
_lock = asyncio.Lock()    # one live Telegram search at a time


async def switched_on() -> bool:
    """The admin's on/off switch (on unless turned off). Off if it cannot be read."""
    try:
        coll = channel_index._state_coll()
        doc = await coll.find_one({"_id": CATALOG_ID}) if coll is not None else None
    except Exception as e:
        LOGGER.warning(f"[TG GLOBAL] could not read the switch: {e}")
        return False
    return bool((doc or {}).get("on", True))


async def enabled() -> bool:
    return global_search.is_global_search_enabled() and await switched_on()


async def _allowed(token_data: dict) -> bool:
    return await enabled() and not (token_data.get("subscription_expired") or token_data.get("limit_exceeded"))


def _chat_name(chat) -> str:
    if getattr(chat, "is_self", False):
        return "Saved Messages"
    return chat.title or getattr(chat, "first_name", None) or getattr(chat, "username", None) or str(chat.id)


def _record(message):
    chat = message.chat
    title = _chat_name(chat)
    if botmod.Userbot.me and chat.id == botmod.Userbot.me.id:
        title = "Saved Messages"
    return channel_index.build_record(message, chat.id, "user", title)


async def _live_search(query: str, out: list) -> None:
    for flt in (enums.MessagesFilter.VIDEO, enums.MessagesFilter.DOCUMENT):
        async for message in botmod.Userbot.search_global(query=query, filter=flt, limit=PER_FILTER):
            if not message or not message.chat:
                continue
            rec = _record(message)
            if rec:
                out.append(rec)


async def search(query: str) -> list:
    key = " ".join(query.lower().split())
    async with _lock:
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < CACHE_SECONDS:
            return hit[1]
        found: list = []
        complete = False
        try:
            await asyncio.wait_for(_live_search(query, found), SEARCH_TIMEOUT)
            complete = True
        except Exception as e:
            LOGGER.warning(f"[TG GLOBAL] search stopped early: {type(e).__name__}: {e}")

        #----- leave out what the "Telegram Files" row already shows
        indexed = set(channel_index.indexed_channels()) if channel_index.enabled() else set()
        shown = await channel_index.search_all(query) if indexed else []
        shown_ids = {r.get("fuid") for r in shown if r.get("fuid")}
        records, split_seen = [], set()
        for rec in sorted(found, key=lambda r: r["date"], reverse=True):
            if rec["chat_id"] in indexed or rec["fuid"] in shown_ids:
                continue
            if rec["kind"] == "part":        # a split set is listed once
                set_key = (rec["chat_id"], rec["split_key"])
                if set_key in split_seen:
                    continue
                split_seen.add(set_key)
            records.append(rec)
        records = channel_index.dedupe(records)
        if complete:
            if len(_cache) > 100:
                _cache.clear()
            _cache[key] = (time.time(), records)
        return records


async def _load(ref: str):
    """The record behind a "<chat>:<msg>" id, fetched fresh from Telegram."""
    try:
        chat_id, msg_id = (int(x) for x in ref.split(":", 1))
        message = await botmod.Userbot.get_messages(chat_id, msg_id)
        if not message or getattr(message, "empty", False) or not message.chat:
            return None
        return _record(message)
    except Exception as e:
        LOGGER.warning(f"[TG GLOBAL] could not load {ref}: {e}")
        return None


async def _parts(rec: dict) -> list:
    """Every part of a split set in order, or [] if some are missing."""
    mid = int(rec["msg_id"])
    ids = list(range(max(1, mid - PART_WINDOW), mid + PART_WINDOW + 1))
    parts: dict = {}
    for message in await botmod.Userbot.get_messages(rec["chat_id"], ids) or []:
        if not message or getattr(message, "empty", False) or not message.chat or message.chat.id != rec["chat_id"]:
            continue
        info = channel_index.classify(message)
        if info and info["kind"] == "part" and info["split_key"] == rec["split_key"]:
            parts.setdefault(info["part"], {"msg_id": message.id, "size_bytes": info["media"].file_size or 0})
    if len(parts) < 2 or sorted(parts) != list(range(1, len(parts) + 1)):
        return []
    return [parts[n] for n in sorted(parts)]


async def _meta(rec: dict, full: bool = False) -> dict:
    is_part = rec["kind"] == "part"
    # _record_meta looks split parts up in the channel index, which these chats are not in
    meta = await st._record_meta(dict(rec, kind="video") if is_part else rec, full=full)
    if meta["name"].lower().endswith(".zip"):
        meta["name"] = st._EXT_RE.sub("", meta["name"][:-4])
    meta["id"] = f"{PREFIX}{rec['chat_id']}:{rec['msg_id']}"
    if is_part:
        meta["description"] = f"{rec['name']}\n📦 split into parts\n📡 {rec['chat_title']}"
    if full:
        meta["behaviorHints"] = {"defaultVideoId": meta["id"]}
    return meta


async def _streams(token: str, rec: dict) -> list:
    parts = None
    size = int(rec.get("size") or 0)
    if rec["kind"] == "part":
        parts = await _parts(rec)
        if not parts:
            return []
        size = sum(int(p["size_bytes"]) for p in parts)
    enc = await st._record_payload(rec, parts)
    if not enc:
        return []
    quality = (rec.get("parsed") or {}).get("resolution") or "HD"
    filename = rec.get("name") or "video.mkv"
    title = f"{filename}\n💾 {st.get_readable_file_size(size)}\n📡 {rec['chat_title']}"
    if parts:
        title += f" · 📦 {len(parts)} parts"
    url = f"{SettingsManager.current().base_url}/dl/{token}/{enc}/{quote(filename)}"
    return [{"name": f"🌐 {quality}", "title": title, "url": url,
             "behaviorHints": {"filename": filename, "bingeGroup": f"telegram-global-{quality}"}}]


@router.get("/stremio/{token}/catalog/movie/tgglobal/{extra:path}.json")
async def global_catalog(token: str, extra: str, token_data: dict = Depends(verify_token)):
    query, skip = "", 0
    for param in extra.replace("&", "/").split("/"):
        if param.startswith("search="):
            query = unquote(param.removeprefix("search=")).strip()
        elif param.startswith("skip=") and param[5:].isdigit():
            skip = int(param[5:])
    if len(query) < 3 or not await _allowed(token_data):
        return {"metas": []}
    records = await search(query)
    return {"metas": [await _meta(r) for r in records[skip:skip + PAGE]]}


@router.get("/stremio/{token}/meta/{media_type}/tgg:{ref}.json")
async def global_meta(token: str, media_type: str, ref: str, token_data: dict = Depends(verify_token)):
    rec = await _load(ref) if await _allowed(token_data) else None
    return {"meta": await _meta(rec, full=True) if rec else {}}


@router.get("/stremio/{token}/stream/{media_type}/tgg:{ref}.json")
async def global_stream(token: str, media_type: str, ref: str, token_data: dict = Depends(verify_token)):
    rec = await _load(ref) if await _allowed(token_data) else None
    return {"streams": await _streams(token, rec) if rec else []}


#----- on/off switch
_SWITCH_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Telegram Global switch</title>
<style>body{font-family:system-ui,sans-serif;background:#0f172a;color:#f8fafc;text-align:center;padding:48px 16px}
button{font-size:1.1rem;font-weight:700;padding:14px 28px;border:0;border-radius:12px;background:#3b82f6;color:#fff;cursor:pointer}
a{color:#60a5fa}</style></head><body><h2>Telegram Global search</h2><p id="s">Loading...</p>
<button id="b" disabled>...</button><p><a href="/admin/settings">Back to Settings</a></p><script>
let on;const s=document.getElementById('s'),b=document.getElementById('b');
function show(v){on=v;s.textContent='It is '+(v?'ON':'OFF');b.textContent=v?'Turn OFF':'Turn ON';b.disabled=false}
async function call(opt){try{const r=await fetch('/api/admin/global-search',opt);if(!r.ok)throw 0;show((await r.json()).on)}
catch(e){s.textContent='Could not reach the addon. Reload this page.'}}
b.onclick=()=>{b.disabled=true;call({method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({on:!on})})};call()
</script></body></html>"""


@router.get("/admin/global-search", response_class=HTMLResponse)
async def switch_page(_: bool = Depends(require_auth)):
    return HTMLResponse(_SWITCH_PAGE)


@router.get("/api/admin/global-search")
async def switch_state(_: bool = Depends(require_auth)):
    return {"on": await switched_on()}


@router.post("/api/admin/global-search")
async def switch_set(payload: dict, _: bool = Depends(require_auth)):
    on = bool(payload.get("on"))
    await channel_index._state_coll().update_one({"_id": CATALOG_ID}, {"$set": {"on": on}}, upsert=True)
    _cache.clear()
    return {"on": on}


#----- add the search row to the manifest
_channel_entries = st._channel_catalog_entries


async def _entries_with_global() -> list:
    entries = await _channel_entries()
    if await enabled():
        entries.append({
            "type": "movie",
            "id": CATALOG_ID,
            "name": "🌐 Telegram Global",
            "extra": [{"name": "search", "isRequired": True}, {"name": "skip"}],
            "extraSupported": ["search", "skip"],
        })
    return entries


st._channel_catalog_entries = _entries_with_global
