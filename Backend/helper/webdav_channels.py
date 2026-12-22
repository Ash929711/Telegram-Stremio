"""
Adds /Channels/<channel title>/<file name> to the WebDAV tree, one folder per
Stremio channel catalog. A failure here never affects Movies or TV Shows.
"""
from __future__ import annotations

import re
import time

from Backend.helper.webdav_fs import VNode, WebDAVFilesystem, _mime_for_ext, quality_ext, safe_name
from Backend.logger import LOGGER


class ChannelWebDAVFilesystem(WebDAVFilesystem):
    async def _build_tree(self) -> VNode:
        root = await super()._build_tree()
        try:
            await self._add_channels(root)
        except Exception as e:
            LOGGER.warning("[WebDAV] channel scan failed: %s", e)
        return root

    async def _add_channels(self, root: VNode) -> None:
        """/Channels/<channel title>/<file name> for each Stremio channel catalog."""
        from Backend.helper import channel_index
        if not channel_index.enabled() or not channel_index.catalog_channels():
            return
        from Backend.fastapi.routes.stremio_routes import _record_payload

        titles = await channel_index.channel_titles()
        top = VNode(path="/Channels", name="Channels", is_dir=True)
        for cid in channel_index.catalog_channels():
            title = safe_name(titles.get(str(cid)) or str(cid))
            if title in top.children:
                title = f"{title} [{abs(cid)}]"
            cdir = VNode(path=f"/Channels/{title}", name=title, is_dir=True)
            top.children[title] = cdir
            for rec in await channel_index.list_channel(cid, limit=channel_index.LIST_SCAN_LIMIT):
                try:
                    parts = await channel_index.get_parts(rec) if rec.get("kind") == "part" else None
                    stream_id = await _record_payload(rec, parts)
                    if not stream_id:
                        continue  # incomplete split set
                    name = re.sub(r"(?i)\.zip$", "", rec.get("name") or "video")
                    ext = quality_ext(name)
                    if name.lower().endswith(ext):
                        name = name[:-len(ext)]
                    stem = safe_name(name)
                    fname, n = f"{stem}{ext}", 2
                    while fname in cdir.children:
                        fname, n = f"{stem} [{n}]{ext}", n + 1
                    size = sum(int(p.get("size") or 0) for p in parts) if parts else int(rec.get("size") or 0)
                    cdir.children[fname] = VNode(
                        path=f"{cdir.path}/{fname}",
                        name=fname,
                        is_dir=False,
                        size=size or 1,
                        mtime=float(rec.get("date") or time.time()),
                        content_type=_mime_for_ext(ext),
                        kind="channel_video",
                        stream_id=stream_id,
                        stream_name=rec.get("name"),
                    )
                except Exception as e:
                    LOGGER.warning("[WebDAV] skipped channel file %s: %s", rec.get("_id"), e)
        root.children["Channels"] = top


# singleton used by routes
fs = ChannelWebDAVFilesystem(cache_ttl=300)
