"""Hand-off to the "JfResolve Ingest" Jellyfin add-on for brand-new folders.

Without it, a brand-new show folder makes Jellyfin's file watcher refresh the
whole library root (every series, one at a time), so the new show's episodes
can take up to an hour to appear. With it:

  1. ``begin(path)``    BEFORE the folder is created  -> Jellyfin's watcher
     ignores the folder (and the change event on its parent, the library root).
  2. ``complete(path)`` AFTER the files are written   -> the add-on creates the
     show and fills its seasons/episodes in its own task (seconds), then hands
     the folder back to the watcher.

Enabled by the ``jellyfin_ingest_plugin`` setting (default off); uses the
existing ``jellyfin_server_url`` / ``jellyfin_api_key``. Every failure is logged
as a warning and swallowed: jf-resolve then carries on exactly as before and
Jellyfin's normal watcher picks the folder up.
"""

from typing import Optional

import httpx

from .log_service import log_service

TIMEOUT_SECONDS = 5.0


class JellyfinIngest:
    def __init__(self, settings):
        self.settings = settings

    async def _config(self) -> Optional[tuple]:
        if not await self.settings.get("jellyfin_ingest_plugin", False):
            return None
        url = await self.settings.get("jellyfin_server_url")
        key = await self.settings.get("jellyfin_api_key")
        if not url or not key:
            return None
        return str(url).rstrip("/"), key

    async def _call(self, step: str, path: str) -> bool:
        cfg = await self._config()
        if not cfg:
            return False
        url, key = cfg
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT_SECONDS) as client:
                response = await client.post(
                    f"{url}/JfResolveIngest/{step}",
                    params={"path": path},
                    headers={"X-Emby-Token": key},
                )
                response.raise_for_status()
            log_service.info(f"Jellyfin ingest {step}: {path}")
            return True
        except Exception as e:  # never let the add-on break an add
            log_service.warning(
                f"Jellyfin ingest {step} failed for {path} ({e!r}); "
                f"falling back to Jellyfin's normal folder watching"
            )
            return False

    async def enabled(self) -> bool:
        return await self._config() is not None

    async def begin(self, path: str) -> bool:
        """Tell Jellyfin a new folder is about to be written. True if accepted."""
        return await self._call("Begin", path)

    async def complete(self, path: str) -> bool:
        """Tell Jellyfin the folder is fully written so it can add it now."""
        return await self._call("Complete", path)
