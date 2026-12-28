"""Stream resolution API routes"""

import asyncio
import httpx
import re
import time
from dataclasses import replace as dc_replace
from datetime import datetime
from typing import Dict, List, Optional
from urllib.parse import quote, unquote, urlparse

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import RedirectResponse
from sqlalchemy.ext.asyncio import AsyncSession

from ..api.auth import get_current_user
from ..database import get_db
from ..models.user import User
from ..services.failover_manager import FailoverManager
from ..services.library_service import LibraryService
from ..services.log_service import log_service
from ..services.rd_service import (
    RDService,
    RD_BLOCKED_RELEASE_TAGS,
    rd_filename_blocked,
)
from ..services import pick_memory, resolve_progress
from ..services.episode_span import in_span
from ..services.torbox_service import TorBoxService
from ..services.settings_manager import SettingsManager
from ..services.stream_validator import (
    DEFAULT_AUDIO_DENYLIST,
    DEFAULT_CONTAINER_DENYLIST,
    DEFAULT_VIDEO_DENYLIST,
    StreamValidator,
    ValidationPolicy,
    _norm_lang,
)
from ..services.stremio_service import (
    CAM_PATTERN,
    StremioService,
    is_foreign_only_release,
)
from ..services.tmdb_service import TMDBService
from ..services import tracker_scrape
from ..services.stremthru_service import StremThruService
from ..services.zilean_service import ZileanService

router = APIRouter(prefix="/api/stream", tags=["stream"])

# Explicit foreign-DUB filename markers. These indicate the ORIGINAL audio was
# replaced with a foreign dub (unwatchable in English). Deliberately does NOT
# match *SUBBED* tags (e.g. PLSUBBED) — a subbed release keeps the original
# English audio with foreign subtitles, which is fine. Used as a ground-truth
# check on the RESOLVED filename, where ffprobe language tags are unreliable
# (many dubs ship untagged as 'und').
FOREIGN_DUB_PATTERN = re.compile(
    r'\b(dubbing|dubbed|dublado|dublaj|dublagem|pldub|dubpl|lektor|'
    r'multidub|mdub|rusdub|itadub|castellano|latino)\b'
)


def _filename_from_url(url: str) -> str:
    """Best-effort decoded filename from a resolved stream URL (lowercased)."""
    try:
        return unquote(urlparse(url).path).rsplit("/", 1)[-1].lower()
    except Exception:
        return ""

# Cache for resolved URLs: {key: (timestamp, url)}
RESOLVE_CACHE = {}
RESOLVE_CACHE_TTL = 3600  # 60 minutes

# In-flight coalescing. Jellyfin fires the SAME resolve request several times in
# a few seconds (observed: 7 dup requests for one episode in ~45s). Without this,
# each duplicate independently walks all RD candidates in parallel — the bursts
# stacked up and tripped RD's rate breaker mid-play, so the first press failed and
# only the second (RD cache now warm) played. A per-key asyncio lock makes the
# duplicates queue: the leader does the one RD walk and fills RESOLVE_CACHE; the
# followers wake, hit that cache, and return instantly instead of hammering RD.
# Locks are ref-counted so the registry doesn't grow unbounded.
_RESOLVE_LOCKS: dict = {}
_RESOLVE_LOCK_REFS: dict = {}


def _acquire_resolve_lock(key: str):
    """Return the per-key lock, bumping its refcount. Single event loop → the
    get/create + refcount bump run without an await, so no race."""
    lock = _RESOLVE_LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _RESOLVE_LOCKS[key] = lock
    _RESOLVE_LOCK_REFS[key] = _RESOLVE_LOCK_REFS.get(key, 0) + 1
    return lock


def _drop_resolve_lock(key: str):
    """Decrement the refcount; drop the lock from the registry once nobody holds
    a reference to it."""
    n = _RESOLVE_LOCK_REFS.get(key, 1) - 1
    if n <= 0:
        _RESOLVE_LOCK_REFS.pop(key, None)
        _RESOLVE_LOCKS.pop(key, None)
    else:
        _RESOLVE_LOCK_REFS[key] = n

# Matches a torrentio /resolve/ URL → captures (infohash, filename). Used to
# convert the addon's volatile resolve URL into a stable RD direct link.
_TORRENTIO_RESOLVE_RE = re.compile(
    r"/resolve/[^/]+/[^/]+/([0-9a-fA-F]{40})/[^/]+/\d+/([^/?]+)"
)


def _parse_torrentio_url(url: str):
    """Return (infohash, filename) for a torrentio resolve URL, else (None, None)."""
    m = _TORRENTIO_RESOLVE_RE.search(url)
    if not m:
        return None, None
    return m.group(1).lower(), unquote(m.group(2))


# Video-quality ordering so the subtitle hunt never demotes resolution. Higher
# rank = better picture. Mirrors StremioService.detect_quality buckets.
_QUALITY_RANK = {
    "cam": 0, "unknown": 1, "480p": 2, "720p": 3,
    "1080p": 4, "1440p": 5, "4k": 6,
}

# Torrentio encodes live seeders as "👤 N" in the stream title. Zilean rows
# carry no seeder count at all — those come back as None (unknown), which the
# uncached-load gate treats as "allow" (TorBox's own no-seeds stall-detection
# kills a truly dead magnet fast), while an explicit 0 is dropped.
_SEEDER_RE = re.compile(r'👤\s*(\d+)')


def _stream_seeders(stream: dict):
    """Best-effort seeder count for a candidate source dict, or None if unknown."""
    if not stream:
        return None
    bh = stream.get("behaviorHints") or {}
    for src in (stream, bh):
        for key in ("seeders", "seeds"):
            v = src.get(key)
            if isinstance(v, bool):
                continue
            if isinstance(v, int):
                return v
            if isinstance(v, str) and v.isdigit():
                return int(v)
    m = _SEEDER_RE.search(f"{stream.get('title', '')} {stream.get('name', '')}")
    return int(m.group(1)) if m else None


def _synth_torrent_ref(infohash: str, file_idx, name: str) -> str:
    """Synthetic candidate ref for TORRENT-MODE scraper results.

    When a scraper is configured without a debrid key it returns infoHash +
    fileIdx instead of a playable URL. We wrap those into
    ``torrent://<infohash>/<fileIdx>?name=<url-encoded name>``. These refs are
    NEVER playable directly — they MUST go through our own single-IP,
    cached-only RD conversion. That is exactly what keeps our RD key off the
    scraper's servers and out of the multi-IP ban pattern.
    """
    idx = file_idx if file_idx is not None else ""
    return f"torrent://{infohash.lower()}/{idx}?name={quote(name or '')}"


def _dedupe_candidates(streams: list) -> list:
    """Merge per-source candidate lists, keeping the first copy of each torrent.

    The same release reaches us from several catalogues (StremThru and Zilean
    both index DebridMediaManager, so they share hashes outright), and probing
    one twice just burns a slot in the walk budget. Identity is the infohash;
    candidates that have neither an infoHash nor a url are pass-through, because
    dropping something we cannot identify would make this a filter, and this is
    a merge — the validator and denylists are the only gates.
    """
    seen = set()
    out = []
    for s in streams:
        ident = (s.get("infoHash") or "").lower() or (s.get("url") or "")
        if ident:
            if ident in seen:
                continue
            seen.add(ident)
        out.append(s)
    return out


def _parse_stream_ref(url: str):
    """Return (infohash, file_idx, name, is_torrent_mode) for a candidate ref.

    Handles both our synthetic ``torrent://`` refs (torrent-mode: single-IP RD
    conversion is mandatory, cached-only, no raw fallback) and legacy torrentio
    ``/resolve/`` URLs (debrid-mode: a playable raw URL exists as a fallback).
    Returns (None, None, None, False) for a plain playable URL with no
    extractable infohash.
    """
    if url.startswith("torrent://"):
        rest = url[len("torrent://"):]
        path, _, query = rest.partition("?")
        infohash, _, idx = path.partition("/")
        name = unquote(query[len("name="):]) if query.startswith("name=") else ""
        file_idx = int(idx) if idx.isdigit() else None
        return infohash.lower(), file_idx, name, True
    infohash, name = _parse_torrentio_url(url)
    return infohash, None, name, False


def _resolve_cache_key(media_type, tmdb_id, season, episode, quality, index) -> str:
    """The identity of a resolve. Built in exactly ONE place.

    `/resolve` and `/progress` must agree on this string or the loading page
    silently watches the wrong resolve, so neither route formats it inline.
    """
    return f"{media_type}:{tmdb_id}:{season}:{episode}:{quality}:{index}"


def _media_label(media_type, media_title, tmdb_id, season, episode) -> str:
    """Human name for on-screen status text, e.g. `PAW Patrol S01E05`."""
    title = media_title or f"{media_type} {tmdb_id}"
    if media_type == "tv" and season is not None and episode is not None:
        return f"{title} S{season:02d}E{episode:02d}"
    return title


def _pretty_provider(provider: str) -> str:
    return {"torbox": "TorBox", "rd": "Real-Debrid"}.get(provider, provider)


def _short_source_name(name: str, limit: int = 46) -> str:
    """Trim a release filename down to something readable on a TV."""
    if not name:
        return ""
    base = name.rsplit("/", 1)[-1]
    for ext in (".mkv", ".mp4", ".avi", ".m4v"):
        if base.lower().endswith(ext):
            base = base[: -len(ext)]
            break
    base = base.replace(".", " ").replace("_", " ").strip()
    return base if len(base) <= limit else base[: limit - 1].rstrip() + "…"


@router.get("/progress/{media_type}/{tmdb_id}")
async def resolve_progress_status(
    media_type: str,
    tmdb_id: int,
    quality: str = Query("1080p"),
    season: Optional[int] = Query(None),
    episode: Optional[int] = Query(None),
    index: int = Query(0),
    imdb_id: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Live phase of the resolve for this exact item, for the player's loading page.

    Deliberately mirrors `/resolve/{media_type}/{tmdb_id}` in path shape and
    query params, so a client turns one URL into the other by replacing
    `/resolve/` with `/progress/` — no re-deriving parameters, therefore no way
    for the two sides to disagree about which resolve is being watched.
    `imdb_id` is accepted and ignored for exactly that reason.

    Never 404s on an unknown item: a 404 is indistinguishable from "this server
    is too old to have this endpoint", and the client must be able to tell those
    apart to decide whether to fall back to its own timer-driven text.
    """
    settings = SettingsManager(db)
    await settings.load_cache()
    if not await settings.get("resolve_progress_enabled", True):
        return {"state": "disabled"}

    cache_key = _resolve_cache_key(
        media_type, tmdb_id, season, episode, quality, index
    )
    snapshot = resolve_progress.get(cache_key)
    if snapshot is not None:
        return snapshot

    # No live entry. A warm resolve cache means the answer is already sitting
    # there and playback is about to start, which is worth saying out loud.
    if cache_key in RESOLVE_CACHE:
        ts, _url = RESOLVE_CACHE[cache_key]
        if time.time() - ts < RESOLVE_CACHE_TTL:
            return {
                "state": "done",
                "phase": "cached",
                "message": "Ready — starting playback",
                "detail": {},
                "elapsed_ms": 0,
                "updated_ms_ago": 0,
            }

    return {"state": "idle"}


@router.get("/providers")
async def provider_health(
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Lightweight provider health for player error screens. Pings the ACTIVE debrid
    provider (TorBox or Real-Debrid) and the Zilean indexer with short timeouts so it
    returns fast even when a provider is hanging. Player clients call this on a resolve
    failure/timeout to show WHY (e.g. "TorBox down (403)") instead of a bare "timeout".
    Auth: internal-IP whitelist (same as /resolve), so LAN players can call it tokenless.
    """
    settings = SettingsManager(db)
    await settings.load_cache()

    out = {
        "provider": None,
        "debrid": {"status": "unknown", "message": ""},
        "stremthru": {"status": "unknown", "message": ""},
        "zilean": {"status": "unknown", "message": ""},
        "overall": "ok",
    }

    debrid_provider = await settings.get("debrid_provider", "torbox") or "torbox"
    out["provider"] = debrid_provider

    # Active debrid provider (the usual point of failure).
    try:
        if debrid_provider == "rd":
            token = await settings.get("rd_api_key")
            url = "https://api.real-debrid.com/rest/1.0/user"
        else:
            token = await settings.get("torbox_api_key")
            url = "https://api.torbox.app/v1/api/torrents/mylist?limit=1"
        if not token:
            out["debrid"] = {"status": "not_configured", "message": "No API key set"}
            out["overall"] = "degraded"
        else:
            async with httpx.AsyncClient() as client:
                r = await client.get(
                    url, headers={"Authorization": f"Bearer {token}"}, timeout=8.0
                )
            if r.status_code == 200:
                out["debrid"] = {"status": "ok", "message": "Connected"}
            else:
                out["debrid"] = {"status": "error", "message": f"HTTP {r.status_code}"}
                out["overall"] = "degraded"
    except Exception as e:
        out["debrid"] = {"status": "error", "message": type(e).__name__}
        out["overall"] = "degraded"

    # StremThru indexer (best-effort; a candidate source, not fatal on its
    # own). A 200 from the torznab caps endpoint = service up and answering.
    try:
        stremthru_url = await settings.get("stremthru_url", "")
        if not stremthru_url:
            out["stremthru"] = {"status": "not_configured", "message": "URL not set"}
        else:
            base = stremthru_url.strip().rstrip("/")
            if base and not base.startswith(("http://", "https://")):
                base = f"http://{base}"
            async with httpx.AsyncClient() as client:
                r = await client.get(f"{base}/v0/torznab/api?t=caps", timeout=4.0)
            if r.status_code == 200:
                out["stremthru"] = {"status": "ok", "message": "Connected"}
            else:
                out["stremthru"] = {"status": "error", "message": f"HTTP {r.status_code}"}
                if out["overall"] == "ok":
                    out["overall"] = "degraded"
    except Exception as e:
        out["stremthru"] = {"status": "error", "message": type(e).__name__}
        if out["overall"] == "ok":
            out["overall"] = "degraded"

    # Zilean indexer (best-effort; a candidate source, not fatal on its own).
    try:
        zilean_url = await settings.get("zilean_url", "")
        if not zilean_url:
            out["zilean"] = {"status": "not_configured", "message": "URL not set"}
        else:
            base = zilean_url.strip().rstrip("/")
            if base and not base.startswith(("http://", "https://")):
                base = f"http://{base}"
            async with httpx.AsyncClient() as client:
                r = await client.get(f"{base}/healthchecks/ping", timeout=4.0)
            if r.status_code == 200:
                out["zilean"] = {"status": "ok", "message": "Connected"}
            else:
                out["zilean"] = {"status": "error", "message": f"HTTP {r.status_code}"}
                if out["overall"] == "ok":
                    out["overall"] = "degraded"
    except Exception as e:
        out["zilean"] = {"status": "error", "message": type(e).__name__}
        if out["overall"] == "ok":
            out["overall"] = "degraded"

    return out


@router.api_route("/resolve/{media_type}/{tmdb_id}", methods=["GET", "HEAD"])
async def resolve_stream(
    media_type: str,
    tmdb_id: int,
    quality: str = Query("1080p"),
    season: Optional[int] = Query(None),
    episode: Optional[int] = Query(None),
    index: int = Query(0),
    imdb_id: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Resolve stream URL with failover
    Returns 302 redirect to actual stream URL from Stremio manifest
    """
    log_service.info(
        f"Stream resolve request: {media_type}/{tmdb_id} quality={quality} "
        f"index={index} imdb_id={imdb_id} season={season} episode={episode}"
    )

    # Check cache for resolved URL
    cache_key = _resolve_cache_key(
        media_type, tmdb_id, season, episode, quality, index
    )
    # Did the copy we would serve again actually play last time? Checked before
    # the cache: a bad copy would otherwise be replayed for the whole TTL.
    feedback_settings = SettingsManager(db)
    await feedback_settings.load_cache()
    remember_picks = await feedback_settings.get("remember_picks_enabled", True)
    switch_copy = False
    if remember_picks:
        title_key = (
            f"movie:{tmdb_id}" if media_type == "movie"
            else f"tv:{tmdb_id}:{season}:{episode}"
        )
        verdict = await pick_memory.check_feedback(
            cache_key, title_key, feedback_settings
        )
        if verdict != "ok":
            RESOLVE_CACHE.pop(cache_key, None)
        switch_copy = verdict == "reject"

    if cache_key in RESOLVE_CACHE:
        ts, cached_url = RESOLVE_CACHE[cache_key]
        if time.time() - ts < RESOLVE_CACHE_TTL:
            log_service.info(f"Using cached resolved URL for {cache_key}")
            resolve_progress.finish(
                cache_key, True, "Ready — starting playback", cached=True
            )
            return RedirectResponse(url=cached_url, status_code=302)

    # Narrate this resolve for the player's loading page (see resolve_progress).
    # `begin` yields to an already-active entry, so the coalesced waiter below
    # cannot rewind the leader's phase back to the start.
    resolve_progress.begin(cache_key, "Getting ready…")
    if switch_copy:
        resolve_progress.switching(cache_key)

    # Start of the wall clock the player actually experiences. Used by the walk
    # budget below, which has to measure the WHOLE resolve — library lookup +
    # catalogue query + parallel pre-flight + serial walk. Timing only the serial
    # walk would miss most of the wait (Encanto: 26 of its 41s were spent before
    # the walk even started).
    resolve_started = time.monotonic()

    if media_type not in ["movie", "tv"]:
        raise HTTPException(status_code=400, detail="Invalid media type")

    if media_type == "tv" and (season is None or episode is None):
        raise HTTPException(
            status_code=400, detail="Season and episode required for TV shows"
        )

    settings = SettingsManager(db)
    await settings.load_cache()

    tmdb = None
    api_key = await settings.get("tmdb_api_key")

    # The self-hosted DMM catalogue is the primary candidate source (replaces
    # public Torrentio, which 429-blocks us). StremThru supersedes Zilean
    # (abandoned upstream, broken by the 2026-09-30 DMM format change); when
    # both are enabled StremThru wins, Zilean stays as a flip-back rollback.
    # Read here so the manifest-required check below can stand down when a
    # catalogue is providing the candidates.
    stremthru_enabled = await settings.get("stremthru_enabled", False)
    stremthru_url = await settings.get("stremthru_url", "")
    zilean_enabled = await settings.get("zilean_enabled", False)
    zilean_url = await settings.get("zilean_url", "")
    # Retry StremThru by title when its by-id lookup finds nothing for the
    # requested episode. Its imdb mapping collides on duplicate show titles
    # ("Saturday Night Live" matches six IMDb series, all tvSeries, and the
    # release names carry no year to break the tie), so the title search can
    # reach rows the id search cannot. On by default; a switch because it costs
    # a second StremThru round-trip on the miss path.
    stremthru_title_fallback = await settings.get(
        "stremthru_title_fallback_enabled", True
    )
    # Merge candidates from EVERY enabled source instead of stopping at the
    # first one that answers. See the merge block below for why.
    merge_sources = await settings.get("merge_candidate_sources", True)

    # Get manifest URLs (support both list and single legacy format)
    manifest_urls = await settings.get("stremio_manifest_urls")
    if not manifest_urls:
        # Fallback to legacy single URL setting
        single_url = await settings.get("stremio_manifest_url")
        if single_url:
            manifest_urls = [single_url]

    # Ensure it's a list
    if isinstance(manifest_urls, str):
        manifest_urls = [manifest_urls]
    if not manifest_urls:
        manifest_urls = []

    # Stremio manifests are only mandatory when no self-hosted catalogue is
    # the source. With StremThru or Zilean enabled, running with zero Stremio
    # addons is a valid (and intended) configuration — the catalogue is
    # primary, Stremio is just an optional fallback.
    if not manifest_urls and not (
        (stremthru_enabled and stremthru_url) or (zilean_enabled and zilean_url)
    ):
        raise HTTPException(
            status_code=500, detail="No Stremio manifest URLs configured"
        )

    failover = FailoverManager(db)

    # Coalesce duplicate concurrent resolves for this exact key (see registry
    # above). Acquired as the first thing in the try so the finally always
    # releases it; released only if we actually took it.
    resolve_lock = _acquire_resolve_lock(cache_key)
    lock_held = False
    debrid_svc = None  # hoisted for the finally
    direct_fallback_url = None  # hoisted for the except
    stremio = None  # hoisted: the finally references it, and the coalesced
                    # cache-hit can return before its in-body assignment

    try:
        await resolve_lock.acquire()
        lock_held = True

        # Re-check the cache under the lock: while we waited, the leader for this
        # key may have just resolved and cached it — serve that and skip the walk.
        if cache_key in RESOLVE_CACHE:
            ts, cached_url = RESOLVE_CACHE[cache_key]
            if time.time() - ts < RESOLVE_CACHE_TTL:
                log_service.info(
                    f"Coalesced resolve for {cache_key} — serving leader's cached URL"
                )
                resolve_progress.finish(
                    cache_key, True, "Ready — starting playback", cached=True
                )
                return RedirectResponse(url=cached_url, status_code=302)

        if media_type == "movie":
            state_key = f"movie:{tmdb_id}"
        else:
            state_key = f"tv:{tmdb_id}:{season}:{episode}"

        grace_seconds = await settings.get("failover_grace_seconds", 45)
        reset_seconds = await settings.get("failover_window_seconds", 120)

        state = await failover.get_state(state_key)

        should_increment, use_index = failover.should_failover(
            state, grace_seconds, reset_seconds
        )

        now = datetime.utcnow()
        if state.first_attempt is None:
            state.first_attempt = now
        state.last_attempt = now

        if should_increment:
            state.current_index = use_index
            state.attempt_count += 1
        else:
            use_index = state.current_index

        await failover.update_state(state)

        resolve_progress.publish(cache_key, "lookup", "Looking up this title…")

        if not imdb_id:
            if not api_key:
                raise HTTPException(
                    status_code=500, detail="TMDB API key not configured"
                )
            tmdb = TMDBService(api_key)
            library = LibraryService(db, tmdb, settings)
            imdb_id = await library.get_or_fetch_imdb_id(tmdb_id, media_type)

        if not imdb_id:
            log_service.error(f"No IMDB ID found for {media_type}:{tmdb_id}")
            raise HTTPException(status_code=404, detail="IMDB ID not found")

        stremio = None

        # Fetch TMDB metadata once — used by both RD direct lookup and the
        # post-Stremio metadata filter to reject mistagged streams.
        media_title = None
        media_year = None
        if not tmdb and api_key:
            tmdb = TMDBService(api_key)
        if tmdb:
            try:
                if media_type == "tv":
                    details = await tmdb.get_tv_details(tmdb_id)
                    media_title = details.get("name") or details.get("original_name")
                else:
                    details = await tmdb.get_movie_details(tmdb_id)
                    media_title = details.get("title") or details.get("original_title")
                    release_date = details.get("release_date", "")
                    if release_date:
                        try:
                            media_year = int(release_date.split("-")[0])
                        except (ValueError, IndexError):
                            pass
            except Exception as e:
                log_service.error(
                    f"Failed to fetch TMDB metadata for {media_type}/{tmdb_id}: {e}"
                )

        # Human name for every status line from here on.
        label = _media_label(media_type, media_title, tmdb_id, season, episode)

        # --- Debrid provider selection (TorBox primary, RD fallback) ---
        # One setting swaps the whole direct-resolve path between providers.
        # TorBoxService is API-compatible with RDService (same 3 methods), so
        # everything downstream is provider-agnostic. `debrid_service_cls` is the
        # class used at every instantiation site; `debrid_api_key_val` keeps the
        # historical var name the enable-gates below read.
        debrid_provider = (
            await settings.get("debrid_provider", "torbox") or "torbox"
        ).lower()
        if debrid_provider == "rd":
            debrid_service_cls = RDService
            debrid_api_key_val = await settings.get("rd_api_key")
        else:
            debrid_provider = "torbox"
            debrid_service_cls = TorBoxService
            debrid_api_key_val = await settings.get("torbox_api_key")

        # --- Direct Library Lookup ---
        rd_api_key_val = debrid_api_key_val
        rd_direct_enabled = await settings.get("rd_direct_enabled", False)

        # When on (default), cam/telesync/DCP-rip/screener sources are never
        # served — better to show "unavailable" than a camcorder of an
        # in-cinema film. Applies to both the RD library lookup and the
        # Stremio addon fallback below.
        block_cam = await settings.get("block_cam", True)

        # Build the ffprobe validator ONCE, up front, so the same playability +
        # language policy governs BOTH the RD library lookup and the Stremio
        # candidates below. When prefer_english_audio is on (default), a source
        # whose audio is an explicit foreign-only dub is rejected and the
        # resolver falls through to an English/original-audio source.
        prefer_english_audio = await settings.get("prefer_english_audio", True)
        preferred_audio_langs = await settings.get("preferred_audio_langs", ["eng"])
        # Subtitle preference (soft tiebreaker, not a hard gate): among sources
        # that already pass the audio-language check, prefer one that carries a
        # preferred-language subtitle track; only fall back to a subtitle-less
        # source when no subtitled one is available.
        prefer_subtitles = await settings.get("prefer_subtitles", True)
        # HARD requirement: this household's player cannot decode DTS/TrueHD at
        # all, so a DTS/TrueHD-only file plays SILENTLY and is unservable. A
        # source MUST carry at least one player-decodable audio track (AC3/EAC3/
        # AAC/...) or it is rejected outright — never held, never served. (The
        # `prefer_decodable_audio` setting key is retained for compatibility; it
        # now gates a hard reject rather than a soft preference.)
        require_decodable_audio = await settings.get("prefer_decodable_audio", True)
        preferred_subtitle_langs = await settings.get("preferred_subtitle_langs", ["eng"])
        _pref_sub_set = {
            "eng" if s.strip().lower() in ("en", "eng", "english") else s.strip().lower()
            for s in preferred_subtitle_langs
        }
        def _has_preferred_sub(probe) -> bool:
            """True when `probe` carries a preferred-language subtitle track.

            Also True when the subtitle preference is off / unset, i.e. there is
            nothing to satisfy. This is the SINGLE definition used by BOTH the
            parallel pre-flight race and the serial walk — they previously
            disagreed (the race ignored subtitles entirely), so the race would
            declare a sub-less source the winner, cancel every other in-flight
            probe, and hand the walk a source it then rejected. The walk was then
            left to probe the remaining candidates live and serially, which is
            exactly the 30-50s stall this predicate exists to prevent.
            """
            if not (prefer_subtitles and _pref_sub_set):
                return True
            return any(
                (lang in _pref_sub_set) or lang in ("", "und", None)
                for lang in probe.sub_langs
            )

        _pref_audio_set = {_norm_lang(l) for l in preferred_audio_langs}

        def _is_labelled(probe) -> bool:
            """True when the audio that will play is LABELLED as preferred.

            The validator passes unlabelled audio, because plenty of English
            releases carry no label. So do foreign dubs (Uaflix, 2026-12-22), so
            an unlabelled copy is held back while a labelled one is looked for."""
            return (
                not prefer_english_audio
                or probe.default_audio_lang is None
                or probe.default_audio_lang in _pref_audio_set
            )

        def _is_fully_acceptable(probe) -> bool:
            """Would the serial walk SERVE this probe outright (no deferral)?"""
            return (
                probe.ok
                and probe.has_decodable_audio
                and (not require_decodable_audio or probe.default_audio_decodable)
                and _has_preferred_sub(probe)
                and _is_labelled(probe)
            )

        validation_enabled = await settings.get("stream_validation_enabled", True)
        validator = None
        walk_validator = None
        if validation_enabled:
            if StreamValidator.available():
                policy = ValidationPolicy(
                    min_duration_seconds=await settings.get("stream_min_duration_seconds", 180),
                    video_denylist=await settings.get("stream_video_denylist", DEFAULT_VIDEO_DENYLIST),
                    audio_denylist=await settings.get("stream_audio_denylist", DEFAULT_AUDIO_DENYLIST),
                    container_denylist=await settings.get("stream_container_denylist", DEFAULT_CONTAINER_DENYLIST),
                    probe_timeout_seconds=await settings.get("stream_probe_timeout_seconds", 10),
                    preferred_audio_langs=preferred_audio_langs,
                    require_preferred_audio=prefer_english_audio,
                    block_dv_no_fallback=await settings.get(
                        "block_dolby_vision_no_fallback", True
                    ),
                )
                validator = StreamValidator(policy)
                # Shorter-timeout validator for the multi-candidate walk and the
                # pre-flight race. The direct library hit is ONE probe where
                # waiting out a slow-but-healthy source pays off; inside the walk
                # there are many candidates, so failing fast and moving on beats
                # stalling the whole resolve on a single slow link.
                walk_validator = StreamValidator(
                    dc_replace(
                        policy,
                        probe_timeout_seconds=await settings.get(
                            "stream_probe_timeout_walk_seconds", 6
                        ),
                    )
                )
            else:
                log_service.warning(
                    "stream_validation_enabled but ffprobe is not installed — "
                    "serving streams unvalidated"
                )

        # A direct library hit that is playable but not ideal (default audio is
        # DTS/TrueHD, or its language is unlabelled) is deferred here and used only
        # if the walk finds nothing better (see the fallback chain below).
        direct_fallback_url = None
        rd_target_quality = quality
        rd_strict_quality = bool(quality and quality.lower() != "auto")
        if not quality or quality == "auto":
            rd_target_quality = await settings.get("series_preferred_quality", "1080p")

        # One service instance per resolve, so the library is fetched once and the
        # torrents we add along the way are known.
        debrid_svc = debrid_service_cls(rd_api_key_val) if rd_api_key_val else None
        if debrid_svc is not None and media_type == "movie":
            debrid_svc.movie = (media_title, media_year)
        use_memory = remember_picks and debrid_provider == "torbox"
        # resolved url -> (infohash, file id, release name), to remember the pick
        served_refs: dict = {}
        blocked, skipped = set(), set()
        if use_memory:
            blocked, skipped = await pick_memory.get_rejected(state_key)

        async def _reject_if_bad(infohash, reason, url=None) -> None:
            """Block a copy for this title, but only on proof that it is bad."""
            if not (use_memory and infohash):
                return
            if reason == "probe_failed" and url:
                async with httpx.AsyncClient(verify=False) as c:
                    if await pick_memory.is_dead_link(c, url):
                        reason = "dead_link"
            if pick_memory.is_hard(reason):
                blocked.add(infohash.lower())
                await pick_memory.reject(state_key, infohash, reason)

        async def _remember(url) -> None:
            ref = served_refs.get(url)
            if use_memory and ref and ref[0]:
                await pick_memory.save_pick(cache_key, *ref)

        # --- The copy served last time -----------------------------------------
        # Resuming must open the same file, not whatever ranks first today.
        if use_memory and debrid_svc is not None:
            pick = await pick_memory.get_pick(cache_key)
            if pick is not None and (
                pick.infohash in blocked | skipped
                or (prefer_english_audio and is_foreign_only_release(pick.name))
            ):
                pick = None
            if pick is not None:
                resolve_progress.publish(
                    cache_key, "library", f"Opening the copy of {label} you had before…"
                )
                try:
                    pick_url = await debrid_svc.resolve_pick(
                        pick.infohash, pick.file_id, pick.name, season, episode
                    )
                    reason = "" if pick_url else "no_link"
                    if pick_url and validator is not None:
                        probe = await validator.validate(pick_url)
                        reason = "" if probe.ok else probe.reason
                        if probe.ok and require_decodable_audio and (
                            not probe.has_decodable_audio
                        ):
                            reason = "undecodable_audio"
                    if not reason:
                        log_service.info(
                            f"pick memory: {state_key} reusing {pick.infohash[:8]}"
                        )
                        RESOLVE_CACHE[cache_key] = (time.time(), pick_url)
                        resolve_progress.finish(
                            cache_key, True, "Same copy as last time — starting playback"
                        )
                        return RedirectResponse(url=pick_url, status_code=302)
                    log_service.info(
                        f"pick memory: {pick.infohash[:8]} no longer usable for "
                        f"{state_key} ({reason}) — choosing again"
                    )
                    await _reject_if_bad(pick.infohash, reason, pick_url)
                    skipped.add(pick.infohash)  # this request only, unless blocked
                except Exception as e:
                    log_service.warning(
                        f"pick memory: reuse failed for {state_key} "
                        f"([{type(e).__name__}] {e}) — choosing again"
                    )

        if debrid_svc is not None and rd_direct_enabled:
            resolve_progress.publish(
                cache_key,
                "library",
                f"Checking your {_pretty_provider(debrid_provider)} library for {label}…",
                provider=debrid_provider,
            )
            try:
                if media_title:
                    rd = debrid_svc
                    rd_url = None
                    first_rank = None
                    # Always the best copy first. This used to start at the failover
                    # index, which advances on elapsed time, not on failure: every
                    # second play skipped the best copy. Now the next copy is tried
                    # only after this one fails its check, and only within the same
                    # quality; below that the full search does better.
                    for _attempt in range(4 if debrid_provider == "torbox" else 1):
                        if debrid_provider == "torbox":
                            rd.exclude_hashes = frozenset(blocked | skipped)
                            rd.last_hit = None
                        if media_type == "tv":
                            rd_url = await rd.find_episode_stream(
                                media_title, season, episode, rd_target_quality,
                                0, strict_quality=rd_strict_quality,
                                block_cam=block_cam, prefer_english=prefer_english_audio,
                            )
                        else:
                            rd_url = await rd.find_movie_stream(
                                media_title, media_year, rd_target_quality,
                                0, strict_quality=rd_strict_quality,
                                block_cam=block_cam, prefer_english=prefer_english_audio,
                            )
                        hit = getattr(rd, "last_hit", None) or {}
                        if not rd_url:
                            break
                        if first_rank is None:
                            first_rank = hit.get("rank")
                        elif hit.get("rank") != first_rank:
                            rd_url = None
                            break
                        served_refs[rd_url] = (
                            hit.get("infohash"), hit.get("file_id"), hit.get("name"),
                        )
                        if validator is None:
                            break
                        resolve_progress.publish(
                            cache_key,
                            "library",
                            "Found a copy in your library — checking it plays…",
                            provider=debrid_provider,
                        )
                        rd_probe = await validator.validate(rd_url)
                        reason, usable = "", False
                        if not rd_probe.ok:
                            reason = rd_probe.reason
                        elif require_decodable_audio and not rd_probe.has_decodable_audio:
                            # Every track is DTS/TrueHD: plays silently here.
                            reason = "undecodable_audio"
                        elif require_decodable_audio and not rd_probe.default_audio_decodable:
                            reason, usable = "default audio is DTS/TrueHD", True
                        elif not _is_labelled(rd_probe):
                            reason, usable = "audio language is unlabelled", True
                        if not reason:
                            break
                        log_service.info(
                            f"{debrid_provider} direct: "
                            f"{'holding' if usable else 'rejected'} "
                            f"{(hit.get('name') or '')[:60]!r} for {state_key} ({reason})"
                        )
                        if usable:
                            direct_fallback_url = direct_fallback_url or rd_url
                        else:
                            await _reject_if_bad(hit.get("infohash"), reason, rd_url)
                        rd_url = None
                        if not hit.get("infohash"):
                            break  # can't exclude it, so it would come straight back
                        skipped.add(hit["infohash"])

                    if rd_url:
                        log_service.stream(
                            f"{debrid_provider} direct: {state_key} quality={rd_target_quality} "
                            f"→ {rd_url[:100]}..."
                        )
                        RESOLVE_CACHE[cache_key] = (time.time(), rd_url)
                        await _remember(rd_url)
                        resolve_progress.finish(
                            cache_key,
                            True,
                            "Playing your library copy — starting playback",
                            source="library",
                        )
                        return RedirectResponse(url=rd_url, status_code=302)
                    else:
                        log_service.info(
                            f"{debrid_provider} direct: no match for {state_key}, falling back to Stremio addons"
                        )
                        resolve_progress.publish(
                            cache_key,
                            "library",
                            "Nothing usable in your library — searching for sources…",
                        )
                else:
                    log_service.info(
                        f"{debrid_provider} direct: could not determine title for {media_type}/{tmdb_id}, skipping"
                    )
            except Exception as e:
                log_service.error(f"RD direct lookup failed for {state_key}: {e}")

        streams = []
        stremio = None
        # Keep a concrete manifest_url for the StremioService re-init below
        # (ordered_candidates/detect_quality are network-free utility methods);
        # defaults to "" when running Zilean-only with no addons configured.
        manifest_url = manifest_urls[0] if manifest_urls else ""

        # --- Primary source: StremThru (self-hosted DMM catalogue) ---
        # Query by IMDb id (already resolved from TMDB above) — exact-id
        # lookup, immune to the title-normalisation bugs Zilean had. Results
        # are infohash-only and get resolved through the same cached-only
        # TorBox path as any torrent-mode candidate.
        if stremthru_enabled and stremthru_url:
            resolve_progress.publish(
                cache_key, "search", f"Searching StremThru for {label}…"
            )
            try:
                stremthru = StremThruService(stremthru_url)
                if imdb_id or media_title:
                    if media_type == "movie":
                        streams = await stremthru.get_movie_streams(
                            imdb_id, title=media_title
                        )
                    else:
                        streams = await stremthru.get_episode_streams(
                            imdb_id, season, episode, title=media_title
                        )
                        # StremThru's torznab endpoint accepts season/ep params
                        # but does NOT guarantee the season you asked for. SNL
                        # S52 came back as 37 rows of S39-S50: 1480 of its 1489
                        # SNL torrents are mapped to tt1372614, a *different*
                        # 2009 series of the same name, leaving only old dregs
                        # on the real tt0072562. Rows that contain no trace of
                        # the requested episode are worse than no rows at all —
                        # they dilute the walk and (before the merge below) used
                        # to silence the other sources entirely.
                        # episode_match_count is the strict predicate (it never
                        # soft-falls back), so a zero here is a real zero.
                        if streams and media_title:
                            usable = StremioService.episode_match_count(
                                streams, media_title, season, episode
                            )
                            # By-id found nothing for this episode. Retry by
                            # TITLE: the torznab title search does not go through
                            # the broken imdb mapping, so it reaches rows the id
                            # lookup cannot see. Measured on SNL S52E01 at the
                            # same instant: by-id 37 rows / 0 are S52, by-title
                            # 38 rows / 1 is S52. Only swap in the title result
                            # if it actually beats zero — an equally useless list
                            # is not an improvement, just a different 37 rows.
                            if not usable and imdb_id and stremthru_title_fallback:
                                log_service.info(
                                    f"StremThru: id lookup found no "
                                    f"S{season:02d}E{episode:02d} for {state_key}"
                                    f" — retrying by title '{media_title}'"
                                )
                                by_title = await stremthru.get_episode_streams(
                                    None, season, episode, title=media_title
                                )
                                title_usable = StremioService.episode_match_count(
                                    by_title, media_title, season, episode
                                ) if by_title else 0
                                if title_usable:
                                    log_service.info(
                                        f"StremThru: title lookup recovered "
                                        f"{title_usable} match(es) of "
                                        f"{len(by_title)} candidate(s) for "
                                        f"{state_key} that the id lookup missed"
                                    )
                                    streams = by_title
                                    usable = title_usable
                            if not usable:
                                log_service.warning(
                                    f"StremThru: {len(streams)} candidate(s) for "
                                    f"{state_key} but none identify "
                                    f"S{season:02d}E{episode:02d} — discarding "
                                    f"and falling back to the other sources"
                                )
                                streams = []
                    if streams:
                        log_service.info(
                            f"StremThru: {len(streams)} candidate(s) for {state_key} "
                            f"({imdb_id or media_title})"
                        )
                        resolve_progress.publish(
                            cache_key,
                            "search",
                            f"StremThru found {len(streams)} source(s)",
                            found=len(streams),
                        )
                    else:
                        log_service.info(
                            f"StremThru: no candidates for {state_key} — "
                            f"falling back"
                        )
                else:
                    log_service.info(
                        f"StremThru: no IMDb id or title for "
                        f"{media_type}/{tmdb_id}, skipping"
                    )
            except Exception as e:
                log_service.error(
                    f"StremThru query failed for {state_key}: {e} — falling back"
                )

        # --- Candidate merge, part 1 of 3 ---
        # First-source-wins was the deeper half of the SNL bug. Each source
        # below is gated on `not streams`, so whichever one answered FIRST
        # decided the entire candidate list — and "answered" only ever meant
        # "returned rows", never "returned rows that play". Zilean answered
        # S52E01 with 3 dead copies (all three `probe_failed`, even after a
        # fresh TorBox load) and that was enough to skip Torrentio, which had
        # 18 working cached copies of the same episode.
        #
        # So: collect from EVERY enabled source and let the measured rank key
        # (§5 of the playbook) and the validator decide. This is not a latency
        # trade — measured from CT104, Torrentio answers in 0.09-0.47s, the same
        # ballpark as StremThru on the LAN — and the walk is already capped by
        # stream_max_retries (8) and torbox_max_probes (40), so a longer list
        # buys coverage, not probe volume.
        collected: List[Dict] = []
        if merge_sources:
            collected.extend(streams)
            streams = []

        # --- Secondary source: Zilean (legacy DMM catalogue, rollback path) ---
        # Query by canonical TMDB title (Zilean has no imdb_id when import
        # matching is off). Disabled 2026-10-09 (deprecated) but still wired.
        if not streams and zilean_enabled and zilean_url:
            resolve_progress.publish(
                cache_key, "search", f"Searching Zilean for {label}…"
            )
            try:
                zilean = ZileanService(zilean_url)
                if media_title:
                    if media_type == "movie":
                        streams = await zilean.get_movie_streams(media_title, media_year)
                    else:
                        streams = await zilean.get_episode_streams(
                            media_title, season, episode
                        )
                    if streams:
                        log_service.info(
                            f"Zilean: {len(streams)} candidate(s) for {state_key} "
                            f"('{media_title}')"
                        )
                        resolve_progress.publish(
                            cache_key,
                            "search",
                            f"Zilean found {len(streams)} source(s)",
                            found=len(streams),
                        )
                    else:
                        log_service.info(
                            f"Zilean: no candidates for {state_key} — "
                            f"falling back to Stremio addons"
                        )
                else:
                    log_service.info(
                        f"Zilean: no title for {media_type}/{tmdb_id}, skipping"
                    )
            except Exception as e:
                log_service.error(
                    f"Zilean query failed for {state_key}: {e} — "
                    f"falling back to Stremio addons"
                )

        # --- Candidate merge, part 2 of 3 ---
        if merge_sources:
            collected.extend(streams)
            streams = []

        # --- Stremio addons (Torrentio) ---
        # Try each manifest URL until we get streams
        for manifest_url in (manifest_urls if not streams else []):
            try:
                log_service.info(f"Attempting to fetch streams from: {manifest_url}")
                resolve_progress.publish(
                    cache_key, "search", "Searching add-ons for sources…"
                )
                stremio = StremioService(manifest_url)

                if media_type == "movie":
                    current_streams = await stremio.get_movie_streams(imdb_id)
                else:
                    current_streams = await stremio.get_episode_streams(imdb_id, season, episode)

                if current_streams:
                    streams = current_streams
                    log_service.info(f"Successfully found {len(streams)} streams from {manifest_url}")
                    break
                else:
                    log_service.warning(f"No streams found from {manifest_url}, trying next..." if len(manifest_urls) > 1 else f"No streams found from {manifest_url}")

            except Exception as e:
                log_service.error(f"Error fetching from {manifest_url}: {e}")
                continue
            finally:
                if stremio:
                    await stremio.close()

        # --- Candidate merge, part 3 of 3 ---
        if merge_sources:
            collected.extend(streams)
            before = len(collected)
            streams = _dedupe_candidates(collected)
            if streams:
                log_service.info(
                    f"Merged candidates for {state_key}: {len(streams)} unique "
                    f"of {before} across all sources"
                )
                resolve_progress.publish(
                    cache_key,
                    "search",
                    f"Found {len(streams)} source(s)",
                    found=len(streams),
                )

        if not streams:
            log_service.error(
                f"Every configured source returned zero streams for {state_key} "
                f"(IMDb: {imdb_id})"
            )
            raise HTTPException(
                status_code=404, detail="No streams available from any configured source"
            )

        # Drop streams whose title/filename clearly does not match the requested
        # media — guards against indexer cross-tagging (e.g. unrelated torrents
        # returned for a given IMDb id).
        if media_title:
            streams = StremioService.filter_streams_by_metadata(
                streams,
                media_title,
                year=media_year if media_type == "movie" else None,
                season=season if media_type == "tv" else None,
                episode=episode if media_type == "tv" else None,
            )
            # The filter now returns [] for a TV season/episode mismatch instead
            # of silently handing back the unfiltered list. Catch that here: with
            # no check, an empty list falls through to the block_cam branch below
            # and surfaces as "Only cam-tier sources available", which sends the
            # next person debugging this in entirely the wrong direction.
            if not streams:
                log_service.error(
                    f"No source identifies {state_key} "
                    f"('{media_title}') — every candidate was for other content"
                )
                raise HTTPException(
                    status_code=404,
                    detail="No source found for this episode",
                )

        # Normalise TORRENT-MODE scraper results into synthetic candidate refs
        # so the rest of the pipeline is source-shape-agnostic. When a scraper is
        # given no debrid key it returns infoHash + fileIdx and no playable
        # `url`; wrap those so ordered_candidates/selection can carry them and the
        # resolve loop routes them through our single-IP cached-only RD path.
        # Debrid-mode streams already have a playable `url` and are left as-is.
        for s in streams:
            if not s.get("url") and s.get("infoHash"):
                s["url"] = _synth_torrent_ref(
                    s["infoHash"], s.get("fileIdx"),
                    s.get("title") or s.get("name") or "",
                )

        # Drop cam-tier sources entirely (default on). Better a clean 404 than
        # streaming a camcorder rip of something still in cinemas.
        if block_cam:
            before = len(streams)
            streams = [
                s for s in streams if StremioService.detect_quality(s) != "cam"
            ]
            dropped = before - len(streams)
            if dropped:
                log_service.info(
                    f"block_cam: dropped {dropped} cam-tier stream(s) for {state_key}"
                )
            if not streams:
                log_service.info(
                    f"block_cam: only cam-tier sources available for {state_key} — refusing"
                )
                raise HTTPException(
                    status_code=404,
                    detail="Only cam-tier sources available (blocked by block_cam)",
                )

        # Re-initialize StremioService with the successful URL for select_stream logic
        # Note: We closed it in the loop, but select_stream is a static/utility method on the instance
        # actually select_stream is an async method on the instance, so we need an open instance?
        # Let's check StremioService implementation. 
        # But wait, select_stream doesn't use self.manifest_url or http client. 
        # It just filters the list of streams. 
        # However, to be safe, let's keep the last used instance or create a new one.
        stremio = StremioService(manifest_url) 

        fallback_enabled = await settings.get("quality_fallback_enabled", True)
        fallback_order = await settings.get(
            "quality_fallback_order", ["1080p", "720p", "4k", "480p"]
        )

        target_quality = quality
        if not quality or quality == "auto":
            target_quality = await settings.get("series_preferred_quality", "1080p")

        # Convert torrentio addon resolve URLs into stable real-debrid.com
        # direct links so players survive mid-stream reconnects (no more 0:00
        # freezes). Falls back to the raw addon URL when RD can't resolve it
        # (not cached, no file match). Reuses the RD api key already loaded.
        rd_resolve_enabled = await settings.get("rd_resolve_torrentio_enabled", True)
        rd_converter = None
        if rd_api_key_val and rd_resolve_enabled:
            rd_converter = debrid_svc

        # Safety budget for torrent-mode plays: how many candidates we'll actually
        # push through the debrid provider. The candidate loop can walk many
        # streams for quality/validation reasons, but only this many will ever be
        # probed — the real cap on provider volume per play. R_BLOCKED tags are
        # skipped BEFORE they count against this budget.
        #
        # Provider-aware: RD's cache probe is an expensive add+poll+delete dance
        # that trips its rate breaker, so it stays tightly capped (4). TorBox's
        # probe is a single cheap /checkcached READ (no add, our own single IP,
        # multi-IP lenient service) — a low cap there just means a cached copy
        # deeper in the list never gets served (the Severance S02E02 bug). So
        # TorBox walks far deeper by default. Combined with the cached-first
        # pre-scan below, the walk almost always serves on probe #1 anyway.
        if debrid_provider == "torbox":
            rd_max_probes = await settings.get("torbox_max_probes", 40)
        else:
            rd_max_probes = await settings.get("rd_max_probes", 4)
        # RD's May-2026 filename filter-gate is RD-only; TorBox has no such
        # filter, so it must NOT pre-skip those releases (it serves them fine).
        rd_blocked_tags = (
            await settings.get("rd_blocked_release_tags", RD_BLOCKED_RELEASE_TAGS)
            if debrid_provider == "rd"
            else []
        )
        rd_probes_used = 0

        # Build one flat, de-duplicated candidate list ordered as
        # requested-quality → fallback-qualities → rest. The validation-retry
        # loop below walks THIS list, so a dead link in a single-stream quality
        # bucket falls through to other qualities instead of dead-ending.
        candidates = stremio.ordered_candidates(
            streams,
            target_quality,
            fallback_enabled,
            fallback_order,
            season=season,
            episode=episode,
            english_first=prefer_english_audio,
        )

        # Map each candidate URL back to its source dict so the uncached-load
        # pass (below) can read the seeder count / quality for a given ref.
        url_to_stream = {s["url"]: s for s in streams if s.get("url")}

        if candidates:
            resolve_progress.publish(
                cache_key,
                "rank",
                f"{len(streams)} source(s) found, {len(candidates)} worth trying",
                found=len(streams),
                candidates=len(candidates),
            )

        if not candidates:
            log_service.error(
                f"Stream selection failed for {state_key}. Quality requested: {target_quality}, "
                f"Index: {use_index}, Total streams: {len(streams)}"
            )
            available_qualities = set(stremio.detect_quality(s) for s in streams)
            log_service.error(
                f"Available qualities in addon response: {available_qualities}"
            )
            raise HTTPException(
                status_code=404, detail="No suitable stream quality found"
            )

        # Copies proven bad for this title are out. Copies that were only skipped
        # go to the back, so they are still there if nothing else works.
        if use_memory and (blocked or skipped):
            def _ref_hash(u):
                return (_parse_stream_ref(u)[0] or "").lower()

            candidates = [u for u in candidates if _ref_hash(u) not in blocked]
            # Longest-ago skip first; one that failed in this very request last.
            skip_times = await pick_memory.skip_times(state_key)
            candidates.sort(
                key=lambda u: skip_times.get(_ref_hash(u), float("inf"))
                if _ref_hash(u) in skipped else 0.0
            )
            if not candidates and direct_fallback_url is None:
                raise HTTPException(
                    status_code=404, detail="Every known copy has failed"
                )

        # --- TorBox cached-first pre-scan -------------------------------------
        # Batch-check EVERY candidate infohash against TorBox's cache in one
        # cheap read, then stable-reorder so already-cached sources lead the
        # walk. This is what makes playback reliable: a cached copy sitting
        # deeper in the candidate list (e.g. Severance S02E02's H.265-NTb at
        # index 4) is surfaced to the front and served on the first probe,
        # instead of the walk dead-ending on a probe cap or on uncached hashes
        # ahead of it. Quality order is preserved WITHIN the cached group and
        # within the uncached group, so this only ever promotes a cached source
        # over an equal-or-worse uncached one — never demotes quality between
        # two cached sources. No-op for RD (no cheap batch cache-check).
        if debrid_provider == "torbox" and rd_converter is not None and len(candidates) > 1:
            try:
                cand_hashes = []
                for url in candidates:
                    ih, _fi, _nm, is_tm = _parse_stream_ref(url)
                    cand_hashes.append(ih.lower() if (ih and is_tm) else None)
                to_check = [h for h in cand_hashes if h]
                if to_check:
                    cached_set = await rd_converter.check_cached_batch(to_check)
                    if cached_set:
                        cached_c = [
                            u for u, h in zip(candidates, cand_hashes)
                            if h and h in cached_set
                        ]
                        rest_c = [
                            u for u, h in zip(candidates, cand_hashes)
                            if not (h and h in cached_set)
                        ]
                        candidates = cached_c + rest_c
                        log_service.info(
                            f"TorBox cache pre-scan for {state_key}: "
                            f"{len(cached_set)}/{len(to_check)} candidate(s) "
                            f"cached — leading walk with cached sources."
                        )
                        resolve_progress.publish(
                            cache_key,
                            "rank",
                            f"{len(cached_set)} of {len(to_check)} source(s) "
                            f"already cached — trying those first",
                            cached=len(cached_set),
                            checked=len(to_check),
                        )
                    else:
                        log_service.info(
                            f"TorBox cache pre-scan for {state_key}: "
                            f"0/{len(to_check)} candidate(s) cached — "
                            f"walk proceeds in quality order (uncached-load may follow)."
                        )
            except Exception as e:
                # Pre-scan is a best-effort optimisation; never let it break a
                # play. Fall through to the normal per-candidate walk.
                log_service.warning(
                    f"TorBox cache pre-scan failed for {state_key} "
                    f"([{type(e).__name__}] {e}) — continuing unordered."
                )

        # Bound the failover start index to the candidate list.
        if use_index >= len(candidates):
            log_service.info(
                f"Index {use_index} out of range (max {len(candidates)-1}). Resetting to 0."
            )
            use_index = 0
            state.current_index = 0
            await failover.update_state(state)

        # The in-request validation walk ALWAYS starts at the best-quality
        # candidate (index 0) and scans the whole list, regardless of the
        # failover offset. should_failover() advances current_index on elapsed
        # time (not proven playback failure), so a long/seeked healthy playback
        # can drift the persisted index past the best sources; honouring it as a
        # hard start-offset permanently demoted quality (e.g. skipping a cached
        # 1080p HEVC and landing on 480p). Per-candidate validation still skips
        # genuinely dead links, and the held-quality guard prevents demotion.
        walk_start = 0
        stream_url = candidates[walk_start] if candidates else None

        log_service.stream(
            f"Resolved {state_key} quality={quality} walk_start={walk_start} "
            f"(failover_index={use_index}) attempt={state.attempt_count} → "
            f"{(stream_url or 'library copy only')[:100]}..."
        )

        # The ffprobe validator (playability + language gate) was built once up
        # front and is reused here for the Stremio candidate loop.

        # Resolve redirect chain with in-request retry on season-pack episode
        # mismatch AND failed playability validation. Each retry selects the next
        # stream index immediately rather than waiting for Jellyfin to re-request.
        MAX_EPISODE_RETRIES = await settings.get("stream_max_retries", 8)

        final_url = None
        retry_stream_url = stream_url
        retry_index = walk_start
        # Set when a candidate is rejected specifically for being a cam-tier or
        # foreign-dub source, so the exhausted-retries fallback 404s instead of
        # serving one of those (better "unavailable" than a camcorder/dub).
        saw_unacceptable = False
        # Best playable copy whose audio language is unlabelled, held while a copy
        # labelled English is looked for (bounded like the subtitle hunt).
        held_unlabelled_url = None
        held_unlabelled_rank = -1
        unlabelled_scans = 0
        # Subtitle hunt state: hold the BEST-quality playable candidate that
        # lacked a usable embedded subtitle while we scan up to 3 candidates for
        # one that has subs. Quality is never demoted to get a subtitle.
        held_no_sub_url = None
        held_no_sub_rank = -1
        sub_scans = 0
        # DTS/TrueHD-only sources are hard-rejected (see require_decodable_audio),
        # so there is no "held" fallback for them — a silent source is never
        # served. Kept only as a counter for logging how many we skipped.
        no_audio_rejects = 0
        # A source whose DEFAULT audio track is DTS/TrueHD but which also carries a
        # decodable secondary track. Playable only if the player switches tracks,
        # so it's held as a LAST resort — a decodable-default source always wins.
        held_dts_default_url = None
        held_dts_default_rank = -1
        async with httpx.AsyncClient(follow_redirects=True, verify=False) as client:
            # ── Parallel pre-flight race (torbox only) ────────────────────────
            # The walk below is strictly serial: each candidate's convert + HEAD
            # + ffprobe runs one after another. A title whose leading sources are
            # dead links or foreign-audio dubs can burn 30-50s walking the list
            # before it reaches a playable English source — long enough that the
            # player gives up, then the now-cached result plays instantly on the
            # user's SECOND press (the "works the second time" complaint). Here we
            # RACE the top N candidates concurrently, warming a shared probe cache
            # the serial walk then consumes (instant). Crucially this is a race,
            # not a batch: the moment one candidate warms as playable + English +
            # decodable-audio, we STOP launching probes and hand off — so a title
            # whose good source is shallow finishes in a couple of seconds instead
            # of always paying the full window. A hard deadline bounds the dig for
            # deep-buried sources; whatever isn't warmed, the walk probes live.
            # Pre-flight can therefore only help, never hurt. Torbox only: it is a
            # lenient, multi-IP cache service, so a few concurrent reads are safe;
            # RD (single-IP, rate-limited) keeps the plain serial walk.
            preflight_convert: dict = {}   # infohash -> direct url (or None)
            preflight_probe: dict = {}     # resolved url -> ProbeResult
            if (
                debrid_provider == "torbox"
                and rd_converter is not None
                and len(candidates) > 1
                and await settings.get("parallel_preflight_enabled", True)
            ):
                pf_n = await settings.get("parallel_preflight_count", 16)
                # Concurrency is capped SEPARATELY from how many candidates we may
                # dig through: firing too many ffprobe pulls at the TorBox CDN at
                # once provokes transient TLS resets that look like dead links and
                # falsely reject good sources. A gentle cap keeps the latency win
                # without stressing the CDN into false negatives.
                pf_conc = await settings.get("parallel_preflight_concurrency", 6)
                pf_deadline = await settings.get(
                    "parallel_preflight_deadline_seconds", 12
                )
                pf_targets = [
                    u for u in candidates
                    if (_parse_stream_ref(u)[0] or "").lower() not in skipped
                ][:pf_n]
                pf_sem = asyncio.Semaphore(max(1, pf_conc))
                pf_winner = asyncio.Event()
                resolve_progress.publish(
                    cache_key,
                    "preflight",
                    f"Testing the best {min(len(pf_targets), pf_conc)} source(s) "
                    f"at once…",
                    targets=len(pf_targets),
                    concurrency=pf_conc,
                )

                async def _preflight(cand_url):
                    async with pf_sem:
                        # A good source already surfaced — don't launch more work.
                        if pf_winner.is_set():
                            return
                        try:
                            ih, _fi, fname, is_tm = _parse_stream_ref(cand_url)
                            if not ih:
                                return
                            direct = await rd_converter.resolve_infohash(
                                ih, season, episode, filename_hint=fname
                            )
                            preflight_convert[ih] = direct
                            play_url = direct or (None if is_tm else cand_url)
                            if not play_url:
                                return
                            resolved = play_url
                            if not any(
                                d in play_url
                                for d in ("torrentio", "real-debrid", "elfhosted")
                            ):
                                try:
                                    r = await client.head(play_url, timeout=8.0)
                                    if r.status_code != 405:
                                        resolved = str(r.url)
                                except Exception:
                                    # Let the walk do its GET-fallback + probe.
                                    return
                            if walk_validator is not None:
                                probe = await walk_validator.validate(resolved)
                                preflight_probe[resolved] = probe
                                # Stop digging ONLY for a source the walk would
                                # actually serve. Testing less than the walk does
                                # (e.g. ignoring the subtitle preference) cancels
                                # the other probes for a source that is about to be
                                # deferred, forcing the walk back into a live
                                # serial crawl — worse than no pre-flight at all.
                                if _is_fully_acceptable(probe):
                                    pf_winner.set()
                        except Exception as e:
                            log_service.info(
                                f"Pre-flight skip for {state_key} "
                                f"([{type(e).__name__}] {e})"
                            )

                pf_tasks = [
                    asyncio.create_task(_preflight(u)) for u in pf_targets
                ]
                pf_all = asyncio.gather(*pf_tasks, return_exceptions=True)
                pf_win_wait = asyncio.create_task(pf_winner.wait())
                try:
                    # Proceed the instant a good source is warmed, or when every
                    # probe has finished, or when the deadline expires.
                    await asyncio.wait(
                        {pf_all, pf_win_wait},
                        timeout=pf_deadline,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                except Exception as e:
                    log_service.warning(
                        f"Parallel pre-flight failed for {state_key} "
                        f"([{type(e).__name__}] {e}) — walk proceeds serially."
                    )
                finally:
                    # Stop any still-running probes and DRAIN them so their
                    # CancelledError is retrieved (otherwise asyncio logs a
                    # traceback for every cancelled task and buries real errors).
                    pf_win_wait.cancel()
                    for t in pf_tasks:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(
                        pf_all, pf_win_wait, *pf_tasks, return_exceptions=True
                    )
                log_service.info(
                    f"Parallel pre-flight for {state_key}: warmed "
                    f"{len(preflight_probe)} source(s), "
                    f"{'playable source found' if pf_winner.is_set() else 'no winner yet'}"
                    f" — serial walk consumes the cache."
                )
                resolve_progress.publish(
                    cache_key,
                    "preflight",
                    "Found a good source — checking it over"
                    if pf_winner.is_set()
                    else f"Tested {len(preflight_probe)} source(s), none ideal yet",
                    warmed=len(preflight_probe),
                    winner=pf_winner.is_set(),
                )

            # Wall-clock budget for the subtitle hunt (see the gate below).
            sub_hunt_budget = await settings.get("subtitle_hunt_budget_seconds", 10)
            # Wall-clock budget for the whole resolve, enforced at the top of the
            # walk loop. Separate from the subtitle hunt above, which only bounds
            # the scan for a better-subtitled source once something playable is
            # already held.
            resolve_budget = await settings.get("resolve_budget_seconds", 20)
            walk_started = time.monotonic()

            for retry in range(MAX_EPISODE_RETRIES + 1 if candidates else 0):
                if retry > 0:
                    # Hard cap on the walk. A title with no fully-acceptable
                    # source (every candidate a foreign dub / DV-without-fallback
                    # / TrueHD-default) otherwise probes the ENTIRE candidate list
                    # live at ~3-4s each, only to end up serving a source it
                    # already held seconds in — Encanto burned 33s to re-serve the
                    # library hit it had at 8s.
                    #
                    # Gated on actually HOLDING something servable, so the cap can
                    # never convert a slow play into a failed one: with nothing in
                    # hand the walk runs to exhaustion exactly as before.
                    resolve_elapsed = time.monotonic() - resolve_started
                    have_fallback = (
                        held_no_sub_url is not None
                        or held_unlabelled_url is not None
                        or held_dts_default_url is not None
                        or direct_fallback_url is not None
                    )
                    if have_fallback and resolve_elapsed >= resolve_budget:
                        log_service.info(
                            f"Resolve budget reached for {state_key} "
                            f"({resolve_elapsed:.1f}s/{resolve_budget}s after "
                            f"{retry} walked candidate(s)) — serving the best "
                            f"source held so far instead of probing the rest."
                        )
                        resolve_progress.publish(
                            cache_key,
                            "walk",
                            "No perfect match — going with the best source "
                            "found so far…",
                            index=retry_index + 1,
                            total=len(candidates),
                            elapsed_s=round(resolve_elapsed, 1),
                        )
                        break
                    retry_index += 1
                    if retry_index >= len(candidates):
                        log_service.warning(
                            f"No more candidates at index {retry_index} for {state_key} "
                            f"({len(candidates)} total across all qualities), stopping retries."
                        )
                        break
                    retry_stream_url = candidates[retry_index]
                    log_service.info(
                        f"Validation/mismatch retry {retry}/{MAX_EPISODE_RETRIES}: "
                        f"trying candidate index {retry_index} (cross-quality) → "
                        f"{retry_stream_url[:80]}..."
                    )

                try:
                    # Convert a torrentio resolve URL into a stable RD direct
                    # link. On success the player streams from real-debrid.com
                    # directly (range-capable, reconnect-safe). On failure we
                    # keep the addon URL and proceed as before.
                    play_url = retry_stream_url
                    infohash, _file_idx, fname, is_torrent_mode = _parse_stream_ref(
                        retry_stream_url
                    )
                    short_name = _short_source_name(fname or "")
                    resolve_progress.publish(
                        cache_key,
                        "walk",
                        f"Checking source {retry_index + 1} of {len(candidates)}"
                        + (f" — {short_name}" if short_name else "…"),
                        index=retry_index + 1,
                        total=len(candidates),
                        source=short_name,
                    )
                    if infohash and rd_converter is not None:
                        # Skip release tags RD's filter-gate will 451 anyway —
                        # BEFORE they eat into the probe budget. (torrent-mode
                        # only: a debrid-mode ref still has a playable addon URL.)
                        if is_torrent_mode and rd_filename_blocked(
                            fname, rd_blocked_tags
                        ):
                            log_service.info(
                                f"RD: skipping blocked release tag for "
                                f"{state_key} ({(fname or '')[:60]}) — RD would "
                                f"reject it (filter-gate)."
                            )
                            continue
                        # Hard cap on how many candidates ever touch RD per play.
                        # Each uncached probe costs several RD calls (addMagnet +
                        # info + select + status polls); walking a long candidate
                        # list blows the self-imposed rate cap and trips the
                        # breaker, which then locks RD out for the whole cooldown
                        # — so every play during that window fails. Once the
                        # budget is spent we STOP calling RD: torrent-mode has no
                        # playable raw URL so it ends the walk, while debrid-mode
                        # keeps walking but plays the torrentio addon URL as-is.
                        rd_budget_spent = rd_probes_used >= rd_max_probes
                        if is_torrent_mode and rd_budget_spent:
                            log_service.warning(
                                f"RD probe budget ({rd_max_probes}) spent for "
                                f"{state_key} — no cached source found, stopping "
                                f"(protects the account)."
                            )
                            break
                        if rd_budget_spent:
                            # debrid-mode: budget spent — leave RD alone and play
                            # the addon URL for the remaining candidates.
                            log_service.info(
                                f"RD probe budget ({rd_max_probes}) spent for "
                                f"{state_key} — using addon URL without RD "
                                f"conversion (protects the account)."
                            )
                        else:
                            rd_probes_used += 1
                            if infohash in preflight_convert:
                                # Warmed concurrently in the pre-flight above.
                                direct = preflight_convert[infohash]
                            else:
                                direct = await rd_converter.resolve_infohash(
                                    infohash, season, episode, filename_hint=fname
                                )
                            if direct:
                                log_service.stream(
                                    f"{debrid_provider}-converted infohash {infohash[:8]} for "
                                    f"{state_key} → {direct[:80]}..."
                                )
                                play_url = direct
                            elif is_torrent_mode:
                                # Torrent-mode ref with no cached RD copy: there is
                                # no playable raw URL to fall back to (it's just a
                                # magnet). Cached-only policy — skip to the next
                                # candidate rather than serve/queue a download.
                                log_service.info(
                                    f"RD: infohash {infohash[:8]} not cached for "
                                    f"{state_key} — skipping (cached-only)."
                                )
                                continue
                            else:
                                log_service.info(
                                    f"RD conversion unavailable for infohash "
                                    f"{infohash[:8]}, using addon URL"
                                )
                    elif is_torrent_mode:
                        # Torrent-mode but RD converter disabled/unavailable: a
                        # magnet ref is unplayable, so this candidate is unusable.
                        log_service.warning(
                            f"Torrent-mode candidate but no RD converter for "
                            f"{state_key} — skipping."
                        )
                        continue

                    skip_head = any(
                        d in play_url
                        for d in ("torrentio", "real-debrid", "elfhosted")
                    )
                    if skip_head:
                        log_service.info(
                            f"Skipping HEAD for known blocking domain: {play_url}"
                        )

                    resolved = play_url

                    if not skip_head:
                        try:
                            log_service.info("Attempting HEAD request...")
                            response = await client.head(play_url, timeout=8.0)
                            log_service.info(
                                f"HEAD response: {response.status_code} {response.url}"
                            )
                            if response.status_code == 405:
                                raise Exception("Method Not Allowed (405)")
                            resolved = str(response.url)
                        except Exception as e:
                            log_service.info(
                                f"HEAD failed ({e}), switching to GET stream..."
                            )
                            skip_head = True

                    if skip_head:
                        async with client.stream(
                            "GET", play_url, timeout=8.0
                        ) as response:
                            resolved = str(response.url)
                            log_service.info(f"GET response URL: {resolved}")

                    log_service.stream(f"Final resolved URL: {resolved[:100]}...")

                    if infohash:
                        served_refs[resolved] = (infohash, None, fname or "")

                    # Check for season-pack episode mismatch
                    if media_type == "tv" and season is not None and episode is not None:
                        ep_match = re.search(rf's{season:02d}e(\d+)', resolved.lower())
                        if ep_match:
                            resolved_ep = int(ep_match.group(1))
                            if resolved_ep != episode and not in_span(
                                resolved, season, episode
                            ):
                                log_service.warning(
                                    f"Season-pack mismatch (attempt {retry + 1}/{MAX_EPISODE_RETRIES + 1}) "
                                    f"for {state_key}: wanted E{episode:02d}, got E{resolved_ep:02d}."
                                    + (
                                        " Retrying next stream."
                                        if retry < MAX_EPISODE_RETRIES
                                        else " Retries exhausted."
                                    )
                                )
                                continue

                    # Ground-truth filename gate. The torrentio title was
                    # already cam-filtered, but rd_converter may resolve the
                    # infohash to a DIFFERENT file inside the torrent (e.g. a
                    # Polish DCP-rip dub). Re-check the ACTUAL resolved filename
                    # for cam-tier markers and foreign dubs — this is the only
                    # reliable signal for untagged dubs that ffprobe reports as
                    # 'und'.
                    resolved_name = _filename_from_url(resolved)
                    if resolved_name:
                        if block_cam and CAM_PATTERN.search(resolved_name):
                            saw_unacceptable = True
                            await _reject_if_bad(infohash, "cam_tier")
                            log_service.warning(
                                f"Resolved file is cam-tier "
                                f"({resolved_name[:80]}) for {state_key} "
                                f"(attempt {retry + 1}/{MAX_EPISODE_RETRIES + 1})"
                                + (" — trying next stream." if retry < MAX_EPISODE_RETRIES else " — retries exhausted.")
                            )
                            continue
                        if prefer_english_audio and FOREIGN_DUB_PATTERN.search(resolved_name):
                            saw_unacceptable = True
                            await _reject_if_bad(infohash, "foreign_dub_filename")
                            log_service.warning(
                                f"Resolved file is a foreign dub "
                                f"({resolved_name[:80]}) for {state_key} "
                                f"(attempt {retry + 1}/{MAX_EPISODE_RETRIES + 1})"
                                + (" — trying next stream." if retry < MAX_EPISODE_RETRIES else " — retries exhausted.")
                            )
                            continue

                    # Playability gate: probe the resolved file and reject dead
                    # links, non-media, too-short, or unplayable-codec streams.
                    if validator is not None:
                        # Reuse the concurrent pre-flight probe when we have one
                        # for this exact resolved URL; otherwise probe live.
                        probe = preflight_probe.get(resolved)
                        if probe is None:
                            probe = await (walk_validator or validator).validate(
                                resolved
                            )
                        if not probe.ok:
                            await _reject_if_bad(infohash, probe.reason, resolved)
                            log_service.warning(
                                f"Validation rejected stream (attempt {retry + 1}/"
                                f"{MAX_EPISODE_RETRIES + 1}) for {state_key}: "
                                f"{probe.reason}"
                                + (
                                    " — trying next stream."
                                    if retry < MAX_EPISODE_RETRIES
                                    else " — retries exhausted."
                                )
                            )
                            continue
                        log_service.stream(
                            f"Validation passed for {state_key}: "
                            f"fmt={probe.format_name} v={probe.video_codec} "
                            f"a={probe.audio_codec} langs={probe.audio_langs} "
                            f"default_audio={probe.default_audio_lang} "
                            f"subs={probe.sub_langs} dur={probe.duration}"
                        )

                        # Audio (HARD gate — checked FIRST, before any soft
                        # preference can hold this source): the player cannot
                        # decode DTS/TrueHD, so a source whose every audio track
                        # is DTS/TrueHD plays silently and is unservable. Reject
                        # it outright and walk on — never hold it, never serve it
                        # as a subtitle/quality fallback.
                        if require_decodable_audio and not probe.has_decodable_audio:
                            no_audio_rejects += 1
                            await _reject_if_bad(infohash, "undecodable_audio")
                            log_service.info(
                                f"Rejected DTS/TrueHD-only source for {state_key} "
                                f"(a={probe.audio_codec}) — no player-decodable "
                                f"audio track; trying next candidate."
                            )
                            continue

                        # Default-audio preference (soft): the player auto-plays the
                        # DEFAULT audio track and cannot decode DTS/TrueHD, so a
                        # source whose default track is DTS/TrueHD plays silently
                        # unless the player switches tracks. Prefer a source whose
                        # DEFAULT audio is itself decodable; hold this best-quality
                        # one as a last resort and keep scanning for a cleaner one.
                        if require_decodable_audio and not probe.default_audio_decodable:
                            dd_rank = _QUALITY_RANK.get(
                                stremio.detect_quality(
                                    {"title": resolved_name or resolved}
                                ),
                                1,
                            )
                            if (
                                held_dts_default_url is None
                                or dd_rank > held_dts_default_rank
                            ):
                                held_dts_default_url = resolved
                                held_dts_default_rank = dd_rank
                            resolve_progress.publish(
                                cache_key,
                                "walk",
                                f"Source {retry_index + 1} would play silently — "
                                f"looking for one with better audio…",
                                index=retry_index + 1,
                            )
                            log_service.info(
                                f"Deferred DTS/TrueHD-default source for {state_key} "
                                f"(a={probe.audio_codec}) — default audio not "
                                f"player-decodable; preferring a decodable-default source."
                            )
                            continue

                        # Language label (soft): prefer audio LABELLED English over
                        # unlabelled. May step down to 1080p to get it, no lower.
                        # Quality comes from the release: TorBox links are bare ids
                        # with no filename in them.
                        cand_q = _QUALITY_RANK.get(
                            stremio.detect_quality(
                                url_to_stream.get(retry_stream_url)
                                or {"title": fname or resolved_name or resolved}
                            ),
                            1,
                        )
                        if (
                            held_unlabelled_url is not None
                            and (
                                cand_q < min(held_unlabelled_rank, _QUALITY_RANK["1080p"])
                                # Already skipped for this title: last resort only.
                                or (infohash or "").lower() in skipped
                            )
                        ):
                            log_service.info(
                                f"No labelled copy of {state_key} worth switching to "
                                f"— serving the unlabelled one."
                            )
                            final_url = held_unlabelled_url
                            break
                        if not _is_labelled(probe):
                            if held_unlabelled_url is None or cand_q > held_unlabelled_rank:
                                held_unlabelled_url = resolved
                                held_unlabelled_rank = cand_q
                            unlabelled_scans += 1
                            resolve_progress.publish(
                                cache_key,
                                "walk",
                                "Playable source found — looking for one labelled "
                                "English…",
                                index=retry_index + 1,
                            )
                            if (
                                unlabelled_scans >= 4
                                or time.monotonic() - walk_started >= sub_hunt_budget
                            ):
                                log_service.info(
                                    f"No labelled copy found for {state_key} in time — "
                                    f"serving the best unlabelled one."
                                )
                                final_url = held_no_sub_url or held_unlabelled_url
                                break
                            continue

                        # Subtitle preference (soft): prefer a source carrying a
                        # usable subtitle track, but scan at most 3 playable
                        # candidates and NEVER demote video quality to get one.
                        # Any track counts as usable — untagged ('')/'und' tracks
                        # are almost always English on English releases. Bounding
                        # the hunt at 3 keeps our own (single-IP) RD unrestrict
                        # volume low while still finding embedded subs when close.
                        if not _has_preferred_sub(probe):
                            cand_rank = _QUALITY_RANK.get(
                                stremio.detect_quality(
                                    {"title": resolved_name or resolved}
                                ),
                                1,
                            )
                            # Hold the best-quality sub-less source and keep
                            # scanning; a lower-res subbed source can never
                            # displace it.
                            if held_no_sub_url is None or cand_rank > held_no_sub_rank:
                                held_no_sub_url = resolved
                                held_no_sub_rank = cand_rank
                            sub_scans += 1
                            hunt_elapsed = time.monotonic() - walk_started
                            resolve_progress.publish(
                                cache_key,
                                "subs",
                                "Playable source found — looking for one with "
                                "subtitles…",
                                scans=sub_scans,
                                elapsed_s=round(hunt_elapsed, 1),
                            )
                            # Bound the hunt by BOTH playable scans and wall clock.
                            # The scan counter alone could never fire on a title
                            # whose other candidates are foreign dubs / dead links
                            # (those never reach here, so they don't count), so the
                            # walk ran the ENTIRE candidate list probing live —
                            # 30-50s of spinning for a source already in hand.
                            if sub_scans >= 3 or hunt_elapsed >= sub_hunt_budget:
                                log_service.info(
                                    f"Subtitle hunt stopped for {state_key} "
                                    f"(scans={sub_scans}, elapsed="
                                    f"{hunt_elapsed:.1f}s/{sub_hunt_budget}s); "
                                    f"serving best-quality playable source."
                                )
                                final_url = held_no_sub_url
                                break
                            # Keep looking for a subtitled candidate.
                            continue

                    # Correct episode (or movie/unknown), playable, and either
                    # subtitle-satisfied or subtitles not required — accept this
                    # first (best-quality) acceptable source.
                    final_url = resolved
                    break

                except Exception as e:
                    log_service.error(
                        f"Failed to resolve redirects (attempt {retry + 1}/{MAX_EPISODE_RETRIES + 1}) "
                        f"[{type(e).__name__}]: {e}"
                    )
                    continue

        # Subtitle hunt ended without a subtitled candidate (ran out of
        # candidates before the 3-scan cap): serve the best-quality sub-less
        # source we held.
        if final_url is None and held_no_sub_url is not None:
            final_url = held_no_sub_url
        # Nothing labelled English: the best unlabelled copy, library copy first.
        if (
            final_url is None
            and held_unlabelled_url is not None
            and direct_fallback_url is None
        ):
            final_url = held_unlabelled_url
        # Last resort: a source whose DEFAULT audio is DTS/TrueHD but which carries
        # a decodable secondary track (playable only if the player switches tracks).
        # Always ranked below any decodable-default source; above serving nothing.
        if final_url is None and held_dts_default_url is not None:
            final_url = held_dts_default_url
        # Deferred direct library hit (DTS/TrueHD default) — used only if the walk
        # produced no source at all.
        if final_url is None and direct_fallback_url is not None:
            final_url = direct_fallback_url

        # No decodable-audio fallback exists by design: DTS/TrueHD-only sources
        # are hard-rejected above (they play silently on this player), so the walk
        # simply moves on to Pass 2 / not-cached rather than serving a silent file.
        if no_audio_rejects:
            log_service.info(
                f"{state_key}: skipped {no_audio_rejects} DTS/TrueHD-only "
                f"source(s) with no player-decodable audio track."
            )

        # ── Pass 2: uncached load-and-wait (opt-in) ────────────────────────
        # Pass 1 walked every candidate cached-only and found nothing playable.
        # Before falling back to a 404 / not-cached stub, optionally queue the
        # best UNCACHED candidate onto TorBox, wait a bounded window for it to
        # download, and serve it on the fly. Any title with a cached source is
        # served in Pass 1 and never reaches here, so the hot path is untouched.
        uncached_attempted = False
        allow_uncached = await settings.get("allow_uncached_load", False)
        if (
            final_url is None
            and allow_uncached
            and debrid_provider == "torbox"
            and rd_converter is not None
        ):
            min_seeders = await settings.get("uncached_min_seeders", 1)
            wait_budget = await settings.get("uncached_load_wait_seconds", 20)

            # Live seeder counts for the whole candidate list in one batched UDP
            # scrape (~1s regardless of list size). Without it every Zilean row
            # reports "unknown" — DMM hashlists carry no seeder data at all —
            # so the min-seeders gate below could never fire, and a 0-seed
            # magnet got queued and burned the entire wait budget on EVERY
            # retry (TorBox reports plain "downloading" for minutes before
            # admitting "stalled (no seeds)"). Best-effort: if no tracker
            # answers, every hash stays unknown and behaviour is exactly as it
            # was before this scrape existed.
            scraped: dict = {}
            if await settings.get("tracker_scrape_enabled", True):
                scraped = await tracker_scrape.scrape_seeders(
                    [
                        ih
                        for ih, _f, _c, _t in (
                            _parse_stream_ref(u) for u in candidates
                        )
                        if ih
                    ],
                    await settings.get(
                        "tracker_scrape_trackers", tracker_scrape.DEFAULT_TRACKERS
                    ),
                    float(
                        await settings.get(
                            "tracker_scrape_timeout_seconds",
                            tracker_scrape.DEFAULT_TIMEOUT_SECONDS,
                        )
                    ),
                )

            # Rank the uncached candidates by (seeders, quality). Explicit
            # 0-seed torrents can never finish downloading, so drop them;
            # unknown-seeder rows (no tracker answered) are still allowed —
            # TorBox's stall detection remains the backstop for those.
            ranked = []
            seen_hashes = set()
            for cand_url in candidates:
                ih, _fidx, cname, _tm = _parse_stream_ref(cand_url)
                if not ih or ih in seen_hashes:
                    continue
                seen_hashes.add(ih)
                src = url_to_stream.get(cand_url, {})
                # A live scrape beats the addon's self-reported figure, which is
                # stale at best and a hardcoded 999 in Zilean's Torznab output.
                seeders = scraped.get(ih)
                if seeders is None:
                    seeders = _stream_seeders(src)
                if seeders is not None and seeders < min_seeders:
                    continue
                rank = _QUALITY_RANK.get(stremio.detect_quality(src), 1)
                ranked.append((rank, seeders or 0, ih, cname))
            # Seeders lead, resolution breaks the tie: an uncached candidate is
            # worth nothing until it finishes downloading, so a well-seeded
            # 1080p beats a 2160p with two peers. (Cached candidates never reach
            # this branch — Pass 1 already served them — so this ordering cannot
            # demote a ready-to-play copy.)
            ranked.sort(key=lambda x: (x[1], x[0]), reverse=True)

            if not ranked:
                log_service.info(
                    f"Uncached-load: no candidate with ≥{min_seeders} seeder(s) "
                    f"for {state_key} — nothing to queue."
                )
            else:
                uncached_attempted = True
                queued = set()
                # Try the best few, but keep the TOTAL wait bounded (shared
                # deadline) so Jellyfin's play request doesn't time out when the
                # first magnet is slow.
                load_deadline = time.monotonic() + wait_budget
                for rank, seeders, ih, cname in ranked[:3]:
                    remaining = load_deadline - time.monotonic()
                    if remaining < 3:
                        break
                    log_service.info(
                        f"Uncached-load: queuing {ih[:8]} "
                        f"({(cname or '')[:50]}, 👤{seeders or '?'}) onto TorBox, "
                        f"waiting ≤{remaining:.0f}s for {state_key}."
                    )
                    resolve_progress.publish(
                        cache_key,
                        "load",
                        f"No ready-to-play copy — downloading one now "
                        f"(up to {remaining:.0f}s)…",
                        wait_seconds=round(remaining),
                    )
                    queued.add(ih.lower())
                    loaded = await rd_converter.load_and_wait(
                        ih, season, episode,
                        filename_hint=cname,
                        wait_budget=remaining,
                    )
                    if not loaded:
                        continue
                    if validator is not None:
                        probe = await validator.validate(loaded)
                        if not probe.ok:
                            log_service.warning(
                                f"Uncached-load: {ih[:8]} loaded but failed "
                                f"validation ({probe.reason}) for {state_key}."
                            )
                            continue
                    log_service.stream(
                        f"Uncached-load: served freshly-loaded {ih[:8]} for "
                        f"{state_key} → {loaded[:80]}..."
                    )
                    served_refs[loaded] = (ih, None, cname or "")
                    final_url = loaded
                    break

        if final_url:
            RESOLVE_CACHE[cache_key] = (time.time(), final_url)
            await _remember(final_url)
            served = ((served_refs.get(final_url) or ("",))[0] or "").lower()
            same_copy = False
            if switch_copy and served in skipped:
                times = await pick_memory.skip_times(state_key)
                same_copy = bool(times) and served == max(times, key=times.get)
            resolve_progress.finish(
                cache_key, True, "Source found — starting playback",
                same_copy=same_copy,
            )
        elif uncached_attempted and queued and queued <= rd_converter.no_match_hashes:
            # Fully downloaded, but none contains it: retrying can't help.
            what = "movie" if media_type == "movie" else "episode"
            log_service.warning(
                f"No copy of {state_key} contains this {what}. Returning 404."
            )
            raise HTTPException(
                status_code=404,
                detail=f"None of the copies found include this {what}",
            )
        elif uncached_attempted:
            # We queued an uncached download but it wasn't ready inside the wait
            # window (it keeps downloading server-side). Serving the not-cached
            # addon stub here would just play a ~30s "downloading" clip, so
            # return unavailable — the next play press should hit cache.
            log_service.warning(
                f"Uncached-load in progress for {state_key} — not ready yet. "
                f"Returning 404 (retry shortly to play from cache)."
            )
            raise HTTPException(
                status_code=404,
                detail="Source is caching now — try again in a moment",
            )
        elif saw_unacceptable:
            # Every remaining candidate was a cam-tier or foreign-dub source.
            # Refuse rather than serve one — Jellyfin shows "unavailable".
            log_service.warning(
                f"All acceptable candidates exhausted for {state_key} — only "
                f"cam-tier/foreign-dub sources remain. Returning 404."
            )
            raise HTTPException(
                status_code=404,
                detail="Only cam-tier or foreign-dub sources available (blocked)",
            )
        elif retry_stream_url and not retry_stream_url.startswith("torrent://"):
            # Debrid-mode only: serve the last resolved addon URL as a fallback.
            # (Torrent-mode refs are unplayable magnets, so they never land here.)
            final_url = retry_stream_url
            log_service.warning(
                f"All stream retries exhausted for {state_key}. "
                f"Serving best available — episode may be incorrect."
            )
            state.current_index = retry_index + 1
            state.attempt_count += 1
            await failover.update_state(state)
            resolve_progress.finish(
                cache_key, True, "Serving best available source — starting playback"
            )
        else:
            # Torrent-mode: nothing cached and playable across all candidates.
            log_service.warning(
                f"No cached, playable source for {state_key} across "
                f"{retry_index + 1} candidate(s) — returning 404."
            )
            raise HTTPException(
                status_code=404, detail="No cached playable source available"
            )

        return RedirectResponse(url=final_url, status_code=302)

    except HTTPException as e:
        # The search came up empty, but a playable library copy was set aside
        # while something better was looked for. Serve that rather than nothing.
        if direct_fallback_url is not None and e.status_code == 404:
            log_service.info(
                f"{state_key}: nothing better found ({e.detail}) — serving the "
                f"library copy held earlier."
            )
            RESOLVE_CACHE[cache_key] = (time.time(), direct_fallback_url)
            await _remember(direct_fallback_url)
            resolve_progress.finish(
                cache_key, True, "Playing your library copy — starting playback"
            )
            return RedirectResponse(url=direct_fallback_url, status_code=302)
        # Single place that closes the progress entry out as failed — every
        # "no playable source" path in this function raises, so the loading page
        # gets the real reason instead of the app's generic wording.
        resolve_progress.finish(
            cache_key, False, str(e.detail) or "No playable source found"
        )
        raise
    except Exception as e:
        log_service.error(f"Stream resolution error: {e}")
        resolve_progress.finish(
            cache_key, False, "Something went wrong finding a source"
        )
        raise HTTPException(
            status_code=500, detail=f"Failed to resolve stream: {str(e)}"
        )
    finally:
        if lock_held:
            resolve_lock.release()
        _drop_resolve_lock(cache_key)
        # Only torrents this service added itself are ever candidates for removal.
        if (
            isinstance(debrid_svc, TorBoxService)
            and debrid_svc.added_hashes
            and await feedback_settings.get("delete_spares_enabled", True)
        ):
            pick_memory.schedule_cleanup(debrid_svc, debrid_svc.added_hashes)
        if tmdb:
            await tmdb.close()
        if stremio:
            await stremio.close()
