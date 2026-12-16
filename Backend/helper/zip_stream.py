from Backend.logger import LOGGER

STORED = 0


def _u16(b, o):
    return int.from_bytes(b[o:o + 2], "little")


def _u32(b, o):
    return int.from_bytes(b[o:o + 4], "little")


def _u64(b, o):
    return int.from_bytes(b[o:o + 8], "little")


#----- Resolve the real (uncompressed, compressed) sizes from a Zip64 extra field
def _zip64_sizes(extra, uncomp, comp, need_offset=False, offset=0):
    i = 0
    while i + 4 <= len(extra):
        hid = _u16(extra, i)
        hsz = _u16(extra, i + 2)
        body = extra[i + 4:i + 4 + hsz]
        if hid == 0x0001:
            vals = [_u64(body, j) for j in range(0, (len(body) // 8) * 8, 8)]
            k = 0
            if uncomp == 0xFFFFFFFF and k < len(vals):
                uncomp = vals[k]; k += 1
            if comp == 0xFFFFFFFF and k < len(vals):
                comp = vals[k]; k += 1
            if need_offset and offset == 0xFFFFFFFF and k < len(vals):
                offset = vals[k]; k += 1
            break
        i += 4 + hsz
    return uncomp, comp, offset


#----- Parse a local file header (PK\x03\x04) into entry metadata
def parse_local_header(buf):
    if len(buf) < 30 or buf[0:4] != b"PK\x03\x04":
        return None
    flag = _u16(buf, 6)
    method = _u16(buf, 8)
    comp = _u32(buf, 18)
    uncomp = _u32(buf, 22)
    name_len = _u16(buf, 26)
    extra_len = _u16(buf, 28)
    name = buf[30:30 + name_len].decode("utf-8", "ignore")
    extra = buf[30 + name_len:30 + name_len + extra_len]
    if uncomp == 0xFFFFFFFF or comp == 0xFFFFFFFF:
        uncomp, comp, _ = _zip64_sizes(extra, uncomp, comp)
    return {
        "method": method,
        "name": name,
        "data_offset": 30 + name_len + extra_len,
        "size": uncomp,
        "comp_size": comp,
        "has_descriptor": bool(flag & 0x08),
    }


#----- Parse the first central-directory record from a tail buffer
def _parse_central_directory(tail, tail_base, zip_size):
    eocd = tail.rfind(b"PK\x05\x06")
    if eocd < 0:
        return None
    cd_offset = _u32(tail, eocd + 16)

    z64loc = tail.rfind(b"PK\x06\x07")
    if cd_offset == 0xFFFFFFFF and z64loc >= 0:
        z64_eocd_off = _u64(tail, z64loc + 8)
        rel = z64_eocd_off - tail_base
        if 0 <= rel < len(tail) and tail[rel:rel + 4] == b"PK\x06\x06":
            cd_offset = _u64(tail, rel + 48)

    rel_cd = cd_offset - tail_base
    if rel_cd < 0 or rel_cd + 46 > len(tail) or tail[rel_cd:rel_cd + 4] != b"PK\x01\x02":
        return None

    b = tail
    o = rel_cd
    method = _u16(b, o + 10)
    comp = _u32(b, o + 20)
    uncomp = _u32(b, o + 24)
    name_len = _u16(b, o + 28)
    extra_len = _u16(b, o + 30)
    comment_len = _u16(b, o + 32)
    local_offset = _u32(b, o + 42)
    name = b[o + 46:o + 46 + name_len].decode("utf-8", "ignore")
    extra = b[o + 46 + name_len:o + 46 + name_len + extra_len]
    if uncomp == 0xFFFFFFFF or comp == 0xFFFFFFFF or local_offset == 0xFFFFFFFF:
        uncomp, comp, local_offset = _zip64_sizes(extra, uncomp, comp, need_offset=True, offset=local_offset)
    return {"method": method, "name": name, "size": uncomp, "comp_size": comp, "local_offset": local_offset}


#----- Locate the streamable (STORED) inner file inside a (possibly split) zip.
#----- `read` is an async callable read(start, length) -> bytes over the concatenated zip.
async def resolve_zip_entry(read, zip_size):
    try:
        head = await read(0, min(65536, zip_size))
        lh = parse_local_header(head)
        if (lh and lh["method"] == STORED and lh["size"] > 0
                and not lh["has_descriptor"]
                and lh["data_offset"] + lh["size"] <= zip_size):
            return lh

        tail_len = min(262144, zip_size)
        tail = await read(zip_size - tail_len, tail_len)
        cd = _parse_central_directory(tail, zip_size - tail_len, zip_size)
        if not cd or cd["method"] != STORED or cd["size"] <= 0:
            #----- Archive of a folder: the first entry is the folder itself; use the largest file
            files = [e for e in await list_zip_entries(read, zip_size) if e["size"] > 0]
            if files:
                best = max(files, key=lambda e: e["size"])
                return await resolve_zip_entry_at(read, zip_size, {"o": best["local_offset"], "s": best["size"], "n": best["name"]}) or lh
            return lh

        lh_buf = await read(cd["local_offset"], min(4096, zip_size - cd["local_offset"]))
        lh2 = parse_local_header(lh_buf)
        if not lh2:
            return None
        data_offset = cd["local_offset"] + lh2["data_offset"]
        if data_offset + cd["size"] > zip_size:
            return None
        return {"method": STORED, "name": cd["name"], "data_offset": data_offset,
                "size": cd["size"], "comp_size": cd["comp_size"], "has_descriptor": False}
    except Exception as e:
        LOGGER.warning(f"[ZIP] Failed to resolve inner entry: {e}")
        return None


#----- Locate the central directory from the archive's tail: (offset, size, entry count)
def _central_directory_span(tail, tail_base):
    eocd = tail.rfind(b"PK\x05\x06")
    if eocd < 0 or eocd + 22 > len(tail):
        return None
    count = _u16(tail, eocd + 10)
    cd_size = _u32(tail, eocd + 12)
    cd_offset = _u32(tail, eocd + 16)
    if 0xFFFFFFFF in (cd_size, cd_offset) or count == 0xFFFF:
        z64loc = tail.rfind(b"PK\x06\x07", 0, eocd)
        if z64loc < 0:
            return None
        rel = _u64(tail, z64loc + 8) - tail_base
        if not (0 <= rel and rel + 56 <= len(tail)) or tail[rel:rel + 4] != b"PK\x06\x06":
            return None
        count = _u64(tail, rel + 32)
        cd_size = _u64(tail, rel + 40)
        cd_offset = _u64(tail, rel + 48)
    return cd_offset, cd_size, count


#----- Every file inside a (possibly split) zip, from its central directory.
#----- Returns [{"name", "method", "size", "comp_size", "local_offset"}] or [] if unreadable.
MAX_CENTRAL_DIRECTORY = 8 * 1024 * 1024


async def list_zip_entries(read, zip_size):
    try:
        tail_len = min(262144, zip_size)
        tail_base = zip_size - tail_len
        tail = await read(tail_base, tail_len)
        span = _central_directory_span(tail, tail_base)
        if not span:
            LOGGER.warning(f"[ZIP] No end-of-archive record in the last {tail_len} bytes (size {zip_size})")
            return []
        cd_offset, cd_size, count = span
        if cd_size <= 0 or cd_size > MAX_CENTRAL_DIRECTORY or cd_offset + cd_size > zip_size:
            LOGGER.warning(f"[ZIP] Bad directory span offset={cd_offset} size={cd_size} archive={zip_size}")
            return []
        if cd_offset >= tail_base:
            cd = tail[cd_offset - tail_base:cd_offset - tail_base + cd_size]
        else:
            cd = await read(cd_offset, cd_size)
        entries, o = [], 0
        while o + 46 <= len(cd) and cd[o:o + 4] == b"PK\x01\x02" and len(entries) < max(count, 1) + 1:
            method = _u16(cd, o + 10)
            comp = _u32(cd, o + 20)
            uncomp = _u32(cd, o + 24)
            name_len = _u16(cd, o + 28)
            extra_len = _u16(cd, o + 30)
            comment_len = _u16(cd, o + 32)
            local_offset = _u32(cd, o + 42)
            name = cd[o + 46:o + 46 + name_len].decode("utf-8", "ignore")
            extra = cd[o + 46 + name_len:o + 46 + name_len + extra_len]
            if 0xFFFFFFFF in (uncomp, comp, local_offset):
                uncomp, comp, local_offset = _zip64_sizes(extra, uncomp, comp, need_offset=True, offset=local_offset)
            if name and not name.endswith("/"):
                entries.append({"name": name, "method": method, "size": uncomp,
                                 "comp_size": comp, "local_offset": local_offset})
            o += 46 + name_len + extra_len + comment_len
        if not entries:
            LOGGER.warning(f"[ZIP] Directory had no readable file records (count={count}, bytes={len(cd)}, head={cd[:4].hex()})")
        return entries
    except Exception as e:
        LOGGER.warning(f"[ZIP] Failed to list archive entries: {e}")
        return []


#----- Resolve one chosen file inside a zip (hint from list_zip_entries: o=local offset, s=size)
async def resolve_zip_entry_at(read, zip_size, hint):
    try:
        local_offset, size = int(hint["o"]), int(hint["s"])
        if local_offset < 0 or size <= 0 or local_offset >= zip_size:
            return None
        lh = parse_local_header(await read(local_offset, min(4096, zip_size - local_offset)))
        if not lh:
            return None
        data_offset = local_offset + lh["data_offset"]
        if data_offset + size > zip_size:
            return None
        return {"method": lh["method"], "name": lh["name"] or hint.get("n", ""), "data_offset": data_offset,
                "size": size, "comp_size": size, "has_descriptor": lh["has_descriptor"]}
    except Exception as e:
        LOGGER.warning(f"[ZIP] Failed to resolve chosen entry: {e}")
        return None
