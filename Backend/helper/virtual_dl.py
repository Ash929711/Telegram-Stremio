import asyncio
import math
from typing import Dict, List, Optional, Tuple

from fastapi import Request

from Backend.helper.custom_dl import ByteStreamer
from Backend.logger import LOGGER


#----- Fetch metadata for each split part and compute cumulative offsets -> (parts, total_size)
async def resolve_virtual_parts(
    parts_payload: List[dict],
    streamer: ByteStreamer,
    prefix_100: bool = True,
) -> Tuple[List[Dict], int]:
    parts: List[Dict] = []
    cum = 0
    refs = []
    for p in parts_payload:
        raw_chat = int(p["chat_id"])
        chat_id = int(f"-100{raw_chat}") if prefix_100 and raw_chat > 0 else raw_chat
        refs.append((chat_id, int(p["msg_id"])))

    #----- Look the parts up together instead of one round trip after another
    gate = asyncio.Semaphore(6)

    async def _props(chat_id: int, msg_id: int):
        async with gate:
            return await streamer.get_file_properties(chat_id=chat_id, message_id=msg_id)

    file_ids = await asyncio.gather(*[_props(c, m) for c, m in refs])
    for idx, ((chat_id, msg_id), file_id) in enumerate(zip(refs, file_ids)):
        size = file_id.file_size
        parts.append({
            "index": idx,
            "chat_id": chat_id,
            "msg_id": msg_id,
            "file_id": file_id,
            "size": size,
            "cum_start": cum,
        })
        cum += size
    return parts, cum


#----- Parts intersecting the virtual byte range [start, end]
def parts_overlapping_range(parts: List[Dict], start: int, end: int) -> List[Dict]:
    return [p for p in parts if not (p["cum_start"] + p["size"] - 1 < start or p["cum_start"] > end)]


#----- File ids of one part for the extra bots (bots that can't see it are skipped)
async def _extra_clients_for_part(extra_streamers, part: Dict) -> list:
    if not extra_streamers:
        return []

    async def _one(ec_idx: int, ec_streamer: ByteStreamer):
        try:
            fid = await ec_streamer.get_file_properties(chat_id=part["chat_id"], message_id=part["msg_id"])
            return (ec_idx, ec_streamer, fid)
        except Exception as e:
            LOGGER.debug("Extra client %s cannot fetch part %s: %s", ec_idx, part.get("index"), e)
            return None

    results = await asyncio.gather(*[_one(i, s) for i, s in extra_streamers])
    return [r for r in results if r is not None]


#----- Yield bytes across the virtual range [start, end], transparently spanning parts
async def virtual_stream_generator(
    parts: List[Dict],
    start: int,
    end: int,
    chunk_size: int,
    streamer: ByteStreamer,
    client_index: int,
    request: Optional[Request],
    meta: Optional[dict],
    stream_id: str,
    parallelism: int,
    prefetch_count: int,
    extra_streamers: Optional[List[Tuple[int, ByteStreamer]]] = None,
):
    """extra_streamers: other bots [(index, streamer)] that fetch chunks of each part
    alongside the main one, so split/zip media gets the same multi-bot speed as single files."""
    pos = start
    for part in parts:
        part_start = part["cum_start"]
        part_end = part_start + part["size"] - 1
        if part_end < pos:
            continue
        if part_start > end:
            break

        local_start = max(pos, part_start) - part_start
        local_end = min(end, part_end) - part_start

        offset = local_start - (local_start % chunk_size)
        first_part_cut = local_start - offset
        last_part_cut = (local_end % chunk_size) + 1
        part_count = math.ceil(local_end / chunk_size) - math.floor(offset / chunk_size)

        extra_clients = await _extra_clients_for_part(extra_streamers, part)

        body_gen = await streamer.prefetch_stream(
            file_id=part["file_id"],
            client_index=client_index,
            offset=offset,
            first_part_cut=first_part_cut,
            last_part_cut=last_part_cut,
            part_count=part_count,
            chunk_size=chunk_size,
            prefetch=prefetch_count,
            stream_id=f"{stream_id}-p{part['index']}",
            meta=meta,
            parallelism=parallelism,
            request=request,
            chat_id=part["chat_id"],
            message_id=part["msg_id"],
            extra_clients=extra_clients,
        )

        async for chunk in body_gen:
            yield chunk

        #----- Stop fetching further parts if the client has disconnected
        if request is not None:
            try:
                if await request.is_disconnected():
                    LOGGER.debug("Virtual stream %s: client gone, stopping at part %s", stream_id, part["index"])
                    return
            except Exception:
                pass

        pos = part_end + 1
        if pos > end:
            break
