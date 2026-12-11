"""Library management service"""

import asyncio
import json
import shutil
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import urlparse

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..models.library_item import LibraryItem
from .anthology_resolver import AnthologyResolver
from .jellyfin_ingest import JellyfinIngest
from .log_service import log_service
from .settings_manager import SettingsManager
from .stremio_service import StremioService
from .tmdb_service import TMDBService
from .zilean_service import ZileanService


class LibraryService:
    """Manage library items and STRM files"""

    def __init__(self, db: AsyncSession, tmdb: TMDBService, settings: SettingsManager):
        self.db = db
        self.tmdb = tmdb
        self.settings = settings

    @staticmethod
    def _provider_season(item: LibraryItem, season_num: int) -> int:
        """
        Season number to put in a STRM url, i.e. the one the PROVIDER indexes under.

        Equals the TMDB season for everything normal (offset 0). Folder and file
        names must keep using the TMDB number so Jellyfin still matches metadata —
        only the url is shifted.
        """
        return season_num + (item.season_offset or 0)

    async def _recover_imdb_id(
        self, title: str, episode_count: int = 1
    ) -> Optional[tuple]:
        """
        Find an IMDB id and season offset for a show TMDB has no id for.

        Returns (imdb_id, season_offset) or None. Never guesses the season — see
        anthology_resolver for how the mapping is measured.

        The probe must mirror the resolve walk's catalogue order EXACTLY: Zilean
        first, and Stremio only when Zilean returns nothing. That "only when"
        matters more than it looks. Zilean searches by title+season, so for a show
        whose releases are all named S01 it answers a season-1 query with a handful
        of rows and answers season 4 with none. At season 1 those few rows suppress
        the Stremio fallback entirely, so playback is stuck with them — measured
        live, that is three foreign-dub candidates and a 404 on episode 3. At season
        4 Zilean's silence lets Stremio supply seven English ones that play.
        Measuring either source alone prefers season 1 and gets this backwards; only
        the combination reproduces what playback will actually see.
        """
        zilean_enabled = await self.settings.get("zilean_enabled", False)
        zilean_url = await self.settings.get("zilean_url", "")
        zilean = ZileanService(zilean_url) if (zilean_enabled and zilean_url) else None

        manifest_urls = await self.settings.get("stremio_manifest_urls", [])
        if isinstance(manifest_urls, str):
            manifest_urls = [manifest_urls] if manifest_urls else []
        if not manifest_urls:
            single = await self.settings.get("stremio_manifest_url")
            manifest_urls = [single] if single else []
        stremio = StremioService(manifest_urls[0]) if manifest_urls else None

        if zilean is None and stremio is None:
            log_service.error(
                f"Cannot recover an IMDB id for '{title}': neither Zilean nor a "
                f"Stremio manifest is configured to check release names against"
            )
            return None

        async def probe(imdb_id, probe_title, season, episode):
            if zilean is not None:
                # Zilean searches by title, so imdb_id is not used for it.
                streams = await zilean.get_episode_streams(probe_title, season, episode)
                if streams:
                    return streams
            if stremio is not None:
                return await stremio.get_episode_streams(imdb_id, season, episode)
            return []

        source_name = "+".join(
            n for n, s in (("zilean", zilean), ("stremio", stremio)) if s is not None
        )

        resolver = AnthologyResolver(probe, source_name)
        try:
            return await resolver.resolve_series(title, episode_count=episode_count)
        except Exception as e:
            log_service.error(f"IMDB recovery failed for '{title}': {e}")
            return None

    async def _get_stream_server_url(self) -> str:
        """
        Get the stream server URL for STRM file generation.
        """
        stream_url = await self.settings.get("stream_server_url")
        if stream_url:
            return stream_url.rstrip("/")
        resolve_url = await self.settings.get("jfresolve_server_url")
        if resolve_url:
            parsed = urlparse(resolve_url)
            scheme = parsed.scheme or "http"
            hostname = parsed.hostname or "localhost"
            return f"{scheme}://{hostname}:8766"
        return "http://127.0.0.1:8766"

    async def is_in_library(self, tmdb_id: int, media_type: str) -> bool:
        """Check if item is already in library"""
        result = await self.db.execute(
            select(LibraryItem).where(
                LibraryItem.tmdb_id == tmdb_id, LibraryItem.media_type == media_type
            )
        )
        return result.scalar_one_or_none() is not None

    async def get_or_fetch_imdb_id(
        self, tmdb_id: int, media_type: str
    ) -> Optional[str]:
        """
        Get IMDB ID from cache (library_items) or fetch from TMDB
        """
        result = await self.db.execute(
            select(LibraryItem).where(
                LibraryItem.tmdb_id == tmdb_id, LibraryItem.media_type == media_type
            )
        )
        item = result.scalar_one_or_none()

        if item and item.imdb_id:
            return item.imdb_id
        imdb_id = await self.tmdb.get_imdb_id(tmdb_id, media_type)
        if item and imdb_id:
            item.imdb_id = imdb_id
            await self.db.commit()

        return imdb_id

    async def add_to_library(
        self,
        tmdb_id: int,
        media_type: str,
        quality_versions: List[str],
        user_id: int = 1,
        added_via: str = "search",
    ) -> LibraryItem:
        """
        Add item to library and create STRM files
        """
        if await self.is_in_library(tmdb_id, media_type):
            raise ValueError(f"{media_type}:{tmdb_id} already in library")

        quality_versions = await self._resolve_movie_qualities(media_type, quality_versions)

        if media_type == "movie":
            details = await self.tmdb.get_movie_details(tmdb_id)
            title = details.get("title", "Unknown")
            year = None
            if details.get("release_date"):
                try:
                    year = int(details["release_date"].split("-")[0])
                except (ValueError, IndexError):
                    pass

            total_seasons = None
            total_episodes = None
        else:  # TV show
            details = await self.tmdb.get_tv_details(tmdb_id)
            title = details.get("name", "Unknown")
            year = None
            if details.get("first_air_date"):
                try:
                    year = int(details["first_air_date"].split("-")[0])
                except (ValueError, IndexError):
                    pass

            total_seasons = details.get("number_of_seasons", 0)
            total_episodes = details.get("number_of_episodes", 0)

        # Get IMDB ID
        imdb_id = await self.tmdb.get_imdb_id(tmdb_id, media_type)
        season_offset = 0

        if not imdb_id and media_type == "tv":
            # TMDB has no id — normal for anthologies it splits per season, and for
            # very new titles. Try to recover one (and the season it maps to) instead
            # of refusing the request outright. See anthology_resolver.
            recovered = await self._recover_imdb_id(
                title, episode_count=total_episodes or 1
            )
            if recovered:
                imdb_id, season_offset = recovered

        if not imdb_id:
            log_service.error(
                f"No IMDB ID found for {media_type}:{tmdb_id} ({title})"
            )
            raise ValueError(
                f"'{title}': TMDB has no IMDB id and no matching release was found "
                f"- cannot create STRM files"
            )

        is_anime = self.tmdb.is_anime(details)
        folder_path = await self._get_folder_path(media_type, is_anime, added_via)

        folder_name = self._get_folder_name(title, year)
        full_path = Path(folder_path) / folder_name

        item = LibraryItem(
            tmdb_id=tmdb_id,
            imdb_id=imdb_id,
            media_type=media_type,
            title=title,
            year=year,
            poster_path=details.get("poster_path"),
            backdrop_path=details.get("backdrop_path"),
            overview=details.get("overview"),
            total_seasons=total_seasons,
            total_episodes=total_episodes,
            season_offset=season_offset,
            folder_path=str(full_path),
            quality_versions=json.dumps(quality_versions),
            added_by_user_id=user_id,
            added_via=added_via,
        )

        self.db.add(item)

        # Jellyfin ingest add-on (setting jellyfin_ingest_plugin): announce the
        # folder BEFORE it exists so Jellyfin's watcher doesn't refresh the whole
        # library root, then hand it over once the files are written. Any failure
        # falls back to normal folder watching. See services/jellyfin_ingest.py.
        ingest = JellyfinIngest(self.settings)
        ingest_begun = await ingest.begin(str(full_path))

        await self._create_strm_files(item, details, quality_versions)
        await self.db.commit()
        await self.db.refresh(item)
        if ingest_begun:
            await ingest.complete(str(full_path))
        # Targeted scan of just this item's folder (fast) instead of a full
        # library refresh — critical now the library is a network share and
        # Jellyfin's real-time monitor can't see remote writes.
        await self._trigger_jellyfin_scan(specific_path=str(full_path))

        log_service.info(f"Added to library: {media_type}:{tmdb_id} - {title}")

        return item

    async def _get_folder_path(
        self, media_type: str, is_anime: bool, added_via: str
    ) -> str:
        """Determine base folder path for item"""
        use_search_paths = await self.settings.get("use_separate_search_paths", False)
        if added_via == "search" and use_search_paths:
            if media_type == "movie":
                search_path = await self.settings.get("search_movie_path", "")
                if search_path:
                    if (
                        is_anime
                        and await self.settings.get("use_separate_anime_paths")
                        and await self.settings.get("use_separate_anime_search_paths")
                    ):
                        anime_search_path = await self.settings.get(
                            "anime_search_movie_path", ""
                        )
                        if anime_search_path:
                            return anime_search_path
                    return search_path
            else:  # TV
                search_path = await self.settings.get("search_tv_path", "")
                if search_path:
                    if (
                        is_anime
                        and await self.settings.get("use_separate_anime_paths")
                        and await self.settings.get("use_separate_anime_search_paths")
                    ):
                        anime_search_path = await self.settings.get(
                            "anime_search_tv_path", ""
                        )
                        if anime_search_path:
                            return anime_search_path
                    return search_path
        if is_anime and await self.settings.get("use_separate_anime_paths"):
            if media_type == "movie":
                anime_movie_path = await self.settings.get("anime_movie_path")
                if anime_movie_path:
                    return anime_movie_path
            else:  # TV
                anime_tv_path = await self.settings.get("anime_tv_path")
                if anime_tv_path:
                    return anime_tv_path
        if media_type == "movie":
            return await self.settings.get("jellyfin_movie_path", "/movies")
        else:
            return await self.settings.get("jellyfin_tv_path", "/tv")

    @staticmethod
    def _get_folder_name(title: str, year: Optional[int] = None) -> str:
        """
        Generate folder name
        """
        clean_title = LibraryService._sanitize_filename(title)

        if year:
            return f"{clean_title} ({year})"
        return f"{clean_title}"

    @staticmethod
    def _sanitize_filename(name: str) -> str:
        """Remove invalid filesystem characters"""
        name = name.replace(":", "")
        invalid_chars = '<>"/\\|?*'
        for char in invalid_chars:
            name = name.replace(char, "")
        return name.strip()

    @staticmethod
    def _build_version_label(quality: str, index: int) -> str:
        """
        Build the version label suffix for a STRM filename.
        Jellyfin groups files with `Title - VersionLabel` as alternate versions.
          index=0, quality=1080p  →  " - 1080p"
          index=1, quality=1080p  →  " - 1080p-2"
          index=0, quality=unknown → ""
          index=1, quality=unknown → "-2"
        """
        index_suffix = f"-{index + 1}" if index > 0 else ""
        if quality and quality != "unknown":
            return f" - {quality}{index_suffix}"
        elif index > 0:
            return index_suffix
        return ""

    async def _resolve_movie_qualities(
        self, media_type: str, quality_versions: Optional[List[str]]
    ) -> List[str]:
        """
        Movies should always be expanded to the user's configured quality_versions
        when the caller passed nothing meaningful (empty list or the TV-style
        ["auto"] sentinel). TV shows pass through unchanged — "auto" is intentional
        there and resolved at play time.
        """
        if media_type == "movie" and (not quality_versions or quality_versions == ["auto"]):
            return await self.settings.get("quality_versions", ["1080p"])
        return quality_versions

    async def _create_strm_files(
        self, item: LibraryItem, details: Dict, quality_versions: List[str]
    ):
        """Create STRM files based on media type"""
        if item.media_type == "movie":
            await self._create_movie_strms(item, quality_versions)
        else:
            await self._create_tv_strms(item, details, quality_versions)

    async def _create_movie_strms(self, item: LibraryItem, qualities: List[str]):
        """
        Create movie STRM files
        Format: Movie Title (Year) - [quality].strm
        Also creates a .jfresolve marker file to identify JF-Resolve managed folders
        """
        folder_path = Path(item.folder_path)
        await asyncio.to_thread(folder_path.mkdir, parents=True, exist_ok=True)
        server_url = await self._get_stream_server_url()
        streams_per_quality = await self.settings.get("streams_per_quality", 2)

        for quality in qualities:
            clean_title = self._sanitize_filename(item.title)
            year_part = f" ({item.year})" if item.year else ""
            for i in range(streams_per_quality):
                version_label = self._build_version_label(quality, i)
                filename = f"{clean_title}{year_part}{version_label}.strm"
                strm_path = folder_path / filename

                base_url = f"{server_url}/api/stream/resolve/movie/{item.tmdb_id}?quality={quality}&index={i}"
                stream_url = (
                    f"{base_url}&imdb_id={item.imdb_id}" if item.imdb_id else base_url
                )

                await asyncio.to_thread(strm_path.write_text, stream_url)
                await asyncio.to_thread(strm_path.chmod, 0o644)

        marker_path = folder_path / ".jfresolve"
        await asyncio.to_thread(marker_path.write_text, "")

        metadata = {
            "tmdb_id": item.tmdb_id,
            "imdb_id": item.imdb_id,
            "media_type": "movie",
            "title": item.title,
            "year": item.year,
            "quality_versions": qualities,
            "created_at": item.created_at.isoformat() if item.created_at else None,
            "updated_at": item.updated_at.isoformat() if item.updated_at else None,
        }

        metadata_path = folder_path / ".metadata.json"
        await asyncio.to_thread(
            metadata_path.write_text, json.dumps(metadata, indent=2)
        )

        log_service.info(
            f"Created STRM files for movie: {item.title} with qualities: {qualities}"
        )

    @staticmethod
    def _episode_released(
        episode: Dict, released_only: bool, buffer_days: int = 0
    ) -> bool:
        """
        Decide whether an episode should get STRM files.

        When released_only is on, an episode is kept only if its air_date is on
        or before (today - buffer_days); episodes dated later are skipped as
        unreleased. The buffer (settings.release_buffer_days) lets an episode
        wait a few days after airing so debrid caches can fill before it shows
        up. Episodes with no air_date at all are kept: TMDB normally only lists
        dated, aired episodes, so withholding undated ones risks hiding real
        content. The filter therefore only removes episodes we can positively
        confirm haven't reached the cutoff yet.
        """
        if not released_only:
            return True
        import datetime

        air_date = episode.get("air_date")
        if not air_date:
            return True
        try:
            aired = datetime.date.fromisoformat(air_date)
        except (ValueError, TypeError):
            return True
        try:
            buffer = max(0, int(buffer_days or 0))
        except (ValueError, TypeError):
            buffer = 0
        cutoff = datetime.date.today() - datetime.timedelta(days=buffer)
        return aired <= cutoff

    async def _create_tv_strms(
        self, item: LibraryItem, details: Dict, qualities: List[str]
    ):
        """
        Create TV show STRM files for all seasons and episodes
        Format: Show Name (Year) - S01E01 - Episode Title - [quality].strm
        Also creates a .jfresolve marker file to identify JF-Resolve managed folders
        """
        folder_path = Path(item.folder_path)
        await asyncio.to_thread(folder_path.mkdir, parents=True, exist_ok=True)

        server_url = await self._get_stream_server_url()
        streams_per_quality = await self.settings.get("streams_per_quality", 2)
        released_only = await self.settings.get("filter_unreleased", True)
        release_buffer_days = await self.settings.get("release_buffer_days", 0)

        num_seasons = details.get("number_of_seasons", 0)
        skipped_unreleased = 0

        for season_num in range(1, num_seasons + 1):
            try:
                season_details = await self.tmdb.get_season_details(
                    item.tmdb_id, season_num
                )
            except Exception as e:
                # TMDB sometimes lists a season in number_of_seasons before its
                # detail record exists (announced/upcoming season → 404). Skip
                # it so the rest of the show still regenerates cleanly.
                log_service.warning(
                    f"Skipping season {season_num} of {item.title}: {e}"
                )
                continue
            episodes = season_details.get("episodes", [])

            season_folder = folder_path / f"Season {season_num:02d}"
            await asyncio.to_thread(season_folder.mkdir, parents=True, exist_ok=True)

            for episode in episodes:
                if not self._episode_released(
                    episode, released_only, release_buffer_days
                ):
                    skipped_unreleased += 1
                    continue
                episode_num = episode.get("episode_number", 0)
                episode_title = episode.get("name", f"Episode {episode_num}")
                clean_title = self._sanitize_filename(item.title)
                year_part = f" ({item.year})" if item.year else ""
                ep_tag = f"S{season_num:02d}E{episode_num:02d} - {self._sanitize_filename(episode_title)}"

                for quality in qualities:
                    for i in range(streams_per_quality):
                        version_label = self._build_version_label(quality, i)
                        filename = f"{clean_title}{year_part} - {ep_tag}{version_label}.strm"
                        strm_path = season_folder / filename

                        url_season = self._provider_season(item, season_num)
                        base_url = f"{server_url}/api/stream/resolve/tv/{item.tmdb_id}?season={url_season}&episode={episode_num}&quality={quality}&index={i}"
                        stream_url = (
                            f"{base_url}&imdb_id={item.imdb_id}"
                            if item.imdb_id
                            else base_url
                        )

                        await asyncio.to_thread(strm_path.write_text, stream_url)
                        await asyncio.to_thread(strm_path.chmod, 0o644)

        # Create JF-Resolve marker file in the root folder
        marker_path = folder_path / ".jfresolve"
        await asyncio.to_thread(marker_path.write_text, "")

        # Update last checked season/episode
        item.last_season_checked = num_seasons
        if num_seasons > 0:
            try:
                last_season = await self.tmdb.get_season_details(
                    item.tmdb_id, num_seasons
                )
                item.last_episode_checked = len(last_season.get("episodes", []))
            except Exception as e:
                # Final season may not have a TMDB record yet (announced only).
                log_service.warning(
                    f"Could not fetch final season {num_seasons} of {item.title} "
                    f"for episode count: {e}"
                )

        # Create metadata JSON
        metadata = {
            "tmdb_id": item.tmdb_id,
            "imdb_id": item.imdb_id,
            "media_type": "tv",
            "title": item.title,
            "year": item.year,
            "season_offset": item.season_offset or 0,
            "total_seasons": num_seasons,
            "quality_versions": qualities,
            "created_at": item.created_at.isoformat() if item.created_at else None,
            "updated_at": item.updated_at.isoformat() if item.updated_at else None,
        }

        metadata_path = folder_path / ".metadata.json"
        await asyncio.to_thread(
            metadata_path.write_text, json.dumps(metadata, indent=2)
        )

        log_service.info(
            f"Created STRM files for TV show: {item.title} ({num_seasons} seasons)"
            + (
                f" — skipped {skipped_unreleased} unreleased episode(s)"
                if skipped_unreleased
                else ""
            )
        )

    async def remove_from_library(self, item_id: int):
        """Remove item from library and delete STRM files"""
        result = await self.db.execute(
            select(LibraryItem).where(LibraryItem.id == item_id)
        )
        item = result.scalar_one_or_none()

        if not item:
            raise ValueError(f"Library item {item_id} not found")

        # Delete folder (verify .jfresolve marker exists for safety)
        folder_path = Path(item.folder_path)

        # Check if folder contains .jfresolve marker file to verify it's safe to delete
        marker_path = folder_path / ".jfresolve"
        if not marker_path.exists():
            raise ValueError(
                "Folder does not contain .jfresolve marker file, refusing to delete for safety"
            )

        if folder_path.exists():
            shutil.rmtree(folder_path)
            log_service.info(f"Deleted folder: {folder_path}")

        # Delete from database
        await self.db.delete(item)
        await self.db.commit()

        # Trigger Jellyfin scan
        await self._trigger_jellyfin_scan()

        log_service.info(
            f"Removed from library: {item.media_type}:{item.tmdb_id} - {item.title}"
        )

    async def purge_all_jfr_items(self) -> Dict:
        """Delete all items with .jfresolve marker file from library"""
        result = await self.db.execute(select(LibraryItem))
        items = result.scalars().all()

        deleted_count = 0
        for item in items:
            folder_path = Path(item.folder_path)

            # Check if folder contains .jfresolve marker file
            marker_path = folder_path / ".jfresolve"
            has_marker = marker_path.exists() if folder_path.exists() else False

            # Only delete if folder has .jfresolve marker
            if has_marker:
                shutil.rmtree(folder_path)
                deleted_count += 1

        # Clear database
        for item in items:
            await self.db.delete(item)

        await self.db.commit()

        # Trigger Jellyfin scan
        await self._trigger_jellyfin_scan()

        log_service.info(f"Purged {deleted_count} items from library")

        return {
            "deleted_count": deleted_count,
            "message": f"Successfully deleted {deleted_count} items",
        }

    async def refresh_item(self, item_id: int, force_regenerate: bool = False) -> Dict:
        """
        Refresh metadata and check for new episodes (TV shows)
        """
        result = await self.db.execute(
            select(LibraryItem).where(LibraryItem.id == item_id)
        )
        item = result.scalar_one_or_none()

        if not item:
            raise ValueError(f"Library item {item_id} not found")

        if item.media_type == "movie":
            # Disable autoflush for the whole movie flow. Two failure modes we're
            # avoiding:
            #   1. settings.get on a dirty session → autoflush fires during the
            #      query → greenlet_spawn in async land.
            #   2. Committing before _create_movie_strms expires `updated_at`
            #      (because of onupdate=func.now()), so reading it later inside
            #      _create_movie_strms triggers an async lazy-load → greenlet_spawn.
            # With autoflush off we can mutate freely and commit once at the end.
            with self.db.no_autoflush:
                stored_qualities = None
                qualities = None
                if force_regenerate:
                    stored_qualities = (
                        json.loads(item.quality_versions)
                        if item.quality_versions
                        else None
                    )
                    qualities = await self._resolve_movie_qualities(
                        "movie", stored_qualities
                    )

                details = await self.tmdb.get_movie_details(item.tmdb_id)
                item.poster_path = details.get("poster_path")
                item.backdrop_path = details.get("backdrop_path")
                item.overview = details.get("overview")
                if force_regenerate and stored_qualities != qualities:
                    # Persist the resolved list so .metadata.json and future regens
                    # stay consistent (e.g. ["auto"] rows from the old Jellyseerr
                    # path get healed).
                    item.quality_versions = json.dumps(qualities)

                if force_regenerate:
                    # Strip stale .strm files in the movie folder so removed
                    # qualities or legacy naming (e.g. "auto.strm",
                    # "[1080p].strm") don't linger.
                    folder_path = Path(item.folder_path)
                    if folder_path.exists():
                        for strm_file in folder_path.glob("*.strm"):
                            await asyncio.to_thread(strm_file.unlink)

                    await self._create_movie_strms(item, qualities)
                    log_service.info(
                        f"Regenerated STRM files for movie: {item.title}"
                    )

            await self.db.commit()
            return {"new_episodes": 0, "message": "Metadata updated"}

        else:  # TV show
            details = await self.tmdb.get_tv_details(item.tmdb_id)
            current_seasons = details.get("number_of_seasons", 0)

            stored_qualities = (
                json.loads(item.quality_versions)
                if item.quality_versions
                else None
            )
            # On force-regen, heal legacy ["auto"]/empty rows (old Jellyseerr
            # path) to the user's configured quality versions so TV shows rebuild
            # full quality sets the same way movies do. settings.get here is safe:
            # the item isn't dirty yet, so no autoflush fires.
            heal_qualities = force_regenerate and (
                not stored_qualities or stored_qualities == ["auto"]
            )
            if heal_qualities:
                qualities = await self.settings.get("quality_versions", ["1080p"])
            else:
                qualities = stored_qualities or ["1080p"]
            server_url = await self._get_stream_server_url()
            streams_per_quality = await self.settings.get("streams_per_quality", 2)
            folder_path = Path(item.folder_path)

            if force_regenerate:
                # Delete all existing .strm files across all season folders then recreate everything
                if folder_path.exists():
                    for season_folder in folder_path.iterdir():
                        if season_folder.is_dir() and season_folder.name.startswith("Season"):
                            for strm_file in season_folder.glob("*.strm"):
                                await asyncio.to_thread(strm_file.unlink)

                # NOTE: don't mutate item before _create_tv_strms — it does its own
                # settings.get calls and a dirty session would autoflush mid-query
                # (greenlet_spawn error). _create_tv_strms updates last_season_checked
                # to num_seasons internally at the end.
                await self._create_tv_strms(item, details, qualities)
                if heal_qualities:
                    # Persist the resolved list now (after _create_tv_strms has
                    # done its settings.get calls) so the legacy ["auto"] row is
                    # healed in the DB and won't need re-healing on next regen.
                    item.quality_versions = json.dumps(qualities)
                await self.db.commit()
                await self._trigger_jellyfin_scan(specific_path=str(folder_path))
                log_service.info(f"Regenerated all STRM files for TV show: {item.title}")
                return {"new_episodes": 0, "message": "STRM files regenerated"}

            # Normal refresh: re-scan from the last checked season onward so we
            # catch both brand-new seasons AND newly-aired episodes of an
            # in-progress season. Episodes that were still unreleased when the
            # show was first added get their STRM files created once they air.
            # The per-file exists() check below keeps re-scans idempotent.
            new_episodes = 0
            released_only = await self.settings.get("filter_unreleased", True)
            release_buffer_days = await self.settings.get("release_buffer_days", 0)
            start_season = max(1, item.last_season_checked)
            for season_num in range(start_season, current_seasons + 1):
                try:
                    season_details = await self.tmdb.get_season_details(
                        item.tmdb_id, season_num
                    )
                except Exception as e:
                    # Announced season with no TMDB detail record yet (→ 404).
                    log_service.warning(
                        f"Skipping season {season_num} of {item.title}: {e}"
                    )
                    continue
                episodes = season_details.get("episodes", [])

                season_folder = folder_path / f"Season {season_num:02d}"
                await asyncio.to_thread(
                    season_folder.mkdir, parents=True, exist_ok=True
                )

                for episode in episodes:
                    if not self._episode_released(
                        episode, released_only, release_buffer_days
                    ):
                        continue
                    episode_num = episode.get("episode_number", 0)
                    episode_title = episode.get("name", f"Episode {episode_num}")
                    clean_title = self._sanitize_filename(item.title)
                    year_part = f" ({item.year})" if item.year else ""
                    ep_tag = f"S{season_num:02d}E{episode_num:02d} - {self._sanitize_filename(episode_title)}"

                    for quality in qualities:
                        for i in range(streams_per_quality):
                            version_label = self._build_version_label(quality, i)
                            filename = f"{clean_title}{year_part} - {ep_tag}{version_label}.strm"
                            strm_path = season_folder / filename

                            # An episode's title can change after we first wrote its
                            # STRM (TMDB fills a real name over a "Episode N"/"TBA"
                            # placeholder once it airs, or tweaks capitalisation).
                            # The title is part of the filename, so the exists()
                            # check below would miss the old file and write a SECOND
                            # one, leaving two cards for the same episode. Every file
                            # for a slot resolves by episode NUMBER (title is cosmetic),
                            # so before writing we drop any file for this exact slot
                            # (same SxxExx + version label) whose only difference is
                            # the title. Skip when version_label is empty: without a
                            # label we cannot tell this slot's file apart from a
                            # different-quality file of the same episode.
                            if version_label:
                                slot_prefix = (
                                    f"{clean_title}{year_part} - "
                                    f"S{season_num:02d}E{episode_num:02d} - "
                                )
                                slot_suffix = f"{version_label}.strm"

                                def _find_stale():
                                    return [
                                        f
                                        for f in season_folder.glob("*.strm")
                                        if f.name != filename
                                        and f.name.startswith(slot_prefix)
                                        and f.name.endswith(slot_suffix)
                                    ]

                                for stale in await asyncio.to_thread(_find_stale):
                                    await asyncio.to_thread(stale.unlink)
                                    log_service.info(
                                        f"Removed stale duplicate STRM {stale.name} "
                                        f"(title now '{episode_title}')"
                                    )

                            if not await asyncio.to_thread(strm_path.exists):
                                url_season = self._provider_season(item, season_num)
                                base_url = f"{server_url}/api/stream/resolve/tv/{item.tmdb_id}?season={url_season}&episode={episode_num}&quality={quality}&index={i}"
                                stream_url = (
                                    f"{base_url}&imdb_id={item.imdb_id}"
                                    if item.imdb_id
                                    else base_url
                                )
                                await asyncio.to_thread(strm_path.write_text, stream_url)
                                await asyncio.to_thread(strm_path.chmod, 0o644)
                                new_episodes += 1

            # Update metadata
            item.total_seasons = current_seasons
            item.total_episodes = details.get("number_of_episodes", 0)
            item.last_season_checked = current_seasons
            if current_seasons > 0:
                last_season = await self.tmdb.get_season_details(
                    item.tmdb_id, current_seasons
                )
                item.last_episode_checked = len(last_season.get("episodes", []))

            await self.db.commit()

            if new_episodes > 0:
                await self._trigger_jellyfin_scan(specific_path=str(folder_path))
                log_service.info(f"Added {new_episodes} new episodes for {item.title}")

            return {
                "new_episodes": new_episodes,
                "message": f"Added {new_episodes} new episodes",
            }

    async def regenerate_all(self) -> Dict:
        """Force regenerate STRM files for every item in the library"""
        # Read just the (id, title) pairs we need. Holding session-attached ORM
        # objects across iterations is unsafe: a per-item rollback expires every
        # attached instance, and the next iteration's attribute access triggers
        # an async lazy-load (greenlet_spawn) that escapes the per-item handler.
        result = await self.db.execute(select(LibraryItem.id, LibraryItem.title))
        items = result.all()

        regenerated = 0
        failed = 0
        for item_id, title in items:
            try:
                await self.refresh_item(item_id, force_regenerate=True)
                regenerated += 1
            except Exception as e:
                try:
                    await self.db.rollback()
                except Exception:
                    pass
                log_service.error(f"Failed to regenerate {title}: {e}")
                failed += 1

        log_service.info(f"Regenerated {regenerated} items ({failed} failed)")
        return {
            "regenerated": regenerated,
            "failed": failed,
            "message": f"Regenerated {regenerated} items" + (f" ({failed} failed)" if failed else ""),
        }

    async def _trigger_jellyfin_scan(self, specific_path: str = None):
        """
        Trigger Jellyfin library scan if enabled

        Args:
            specific_path: Optional path to scan (faster than full library scan)
        """
        if not await self.settings.get("trigger_jellyfin_scan", False):
            return

        jellyfin_url = await self.settings.get("jellyfin_server_url")
        api_key = await self.settings.get("jellyfin_api_key")

        if not jellyfin_url or not api_key:
            return

        try:
            async with httpx.AsyncClient() as client:
                if specific_path:
                    # Targeted scan - only scan specific path (much faster)
                    response = await client.post(
                        f"{jellyfin_url}/Library/Media/Updated",
                        headers={"X-Emby-Token": api_key},
                        json={
                            "Updates": [
                                {"Path": specific_path, "UpdateType": "Created"}
                            ]
                        },
                    )
                else:
                    # Full library refresh (slower)
                    response = await client.post(
                        f"{jellyfin_url}/Library/Refresh",
                        headers={"X-Emby-Token": api_key},
                    )

                response.raise_for_status()
                log_service.info(
                    f"Triggered Jellyfin scan{' for ' + specific_path if specific_path else ''}"
                )
        except Exception as e:
            log_service.error(f"Failed to trigger Jellyfin scan: {e}")
