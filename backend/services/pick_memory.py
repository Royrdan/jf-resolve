"""Remember which copy was served, judge it by real playback, tidy up spares.

Why this exists (2026-12-22, "Unbearable Christmas"): the first play served a good
4K copy. Pre-flight had also added three other copies to TorBox. The resume 1h40m
later (resolve cache expired) skipped the best library copy, because the failover
index advances on elapsed time rather than on failure, and served an unlabelled
Ukrainian dub instead.

Playback feedback comes from Jellyfin's activity log: the player streams straight
from the TorBox CDN, so jf-resolve never sees a playback failure itself.

Everything here is best effort: a failure is logged and the resolve carries on.
"""

import asyncio
import time
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import parse_qs, urlparse

import httpx
from sqlalchemy import delete, select

from ..database import AsyncSessionLocal
from ..models.stream_memory import AddedTorrent, RejectedCopy, StreamPick
from .log_service import log_service

SHORT_PLAY_SECONDS = 60      # "barely watched"
GOOD_PLAY_SECONDS = 300      # "watched properly"
SHORT_PLAY_WINDOW = 180      # a short play is re-tested only this soon after it
THIRD_TRY_SECONDS = 300      # opened and closed twice in this time: the third open switches copy
SPARE_DELAY_SECONDS = 90     # let a resolve settle before deleting its spares
PROTECT_SECONDS = 6 * 3600   # a replaced copy may still be playing somewhere

# Validator reasons that prove a copy is bad. "probe_failed" is NOT here: it also
# covers a slow link, which proves nothing (see is_dead_link).
HARD_REASONS = (
    "dead_link", "foreign_", "no_video_stream", "too_short", "video_codec_denied",
    "audio_codec_denied", "container_denied", "dolby_vision_no_fallback",
    "undecodable_audio", "cam_tier",
)

_protected: Dict[str, float] = {}   # infohash -> monotonic expiry
_tasks: Set[asyncio.Task] = set()
_item_keys: Dict[str, Optional[tuple]] = {}   # jellyfin item id -> identity
_feedback_locks: Dict[str, asyncio.Lock] = {}
_feedback_seen: Dict[str, Tuple[float, float]] = {}  # key -> (checked, last stop)


def is_hard(reason: str) -> bool:
    return (reason or "").startswith(HARD_REASONS)


async def is_dead_link(client: httpx.AsyncClient, url: str) -> bool:
    """True only when the CDN says outright that the file is gone."""
    try:
        r = await client.head(url, timeout=3.0, follow_redirects=True)
        return r.status_code in (404, 410)
    except Exception:
        return False


# ── picks ───────────────────────────────────────────────────────────────────
async def get_pick(cache_key: str) -> Optional[StreamPick]:
    try:
        async with AsyncSessionLocal() as db:
            return (
                await db.execute(
                    select(StreamPick).where(StreamPick.cache_key == cache_key)
                )
            ).scalar_one_or_none()
    except Exception as e:
        log_service.warning(f"pick memory: read failed for {cache_key}: {e}")
        return None


async def save_pick(
    cache_key: str, infohash: str, file_id: Optional[int], name: str
) -> None:
    infohash = (infohash or "").lower()
    if not infohash:
        return
    try:
        async with AsyncSessionLocal() as db:
            row = (
                await db.execute(
                    select(StreamPick).where(StreamPick.cache_key == cache_key)
                )
            ).scalar_one_or_none()
            if row is not None and row.infohash == infohash:
                if file_id is not None:
                    row.file_id = file_id
            else:
                if row is None:
                    row = StreamPick(cache_key=cache_key)
                    db.add(row)
                else:
                    _protected[row.infohash] = time.monotonic() + PROTECT_SECONDS
                row.infohash = infohash
                row.file_id = file_id
                row.name = (name or "")[:1024]
                row.picked_at = time.time()
                row.confirmed = 0
                log_service.info(
                    f"pick memory: {cache_key} -> {infohash[:8]} {(name or '')[:70]!r}"
                )
            await db.commit()
    except Exception as e:
        log_service.warning(f"pick memory: save failed for {cache_key}: {e}")


async def _confirm(cache_key: str) -> None:
    async with AsyncSessionLocal() as db:
        row = (
            await db.execute(
                select(StreamPick).where(StreamPick.cache_key == cache_key)
            )
        ).scalar_one_or_none()
        if row is not None:
            row.confirmed = 1
            await db.commit()


# ── rejected copies ─────────────────────────────────────────────────────────
async def reject(state_key: str, infohash: str, reason: str, hard: bool = True) -> None:
    """Stop using this copy for this title, and forget it if it was the pick."""
    infohash = (infohash or "").lower()
    if not infohash:
        return
    try:
        async with AsyncSessionLocal() as db:
            row = (
                await db.execute(
                    select(RejectedCopy).where(
                        RejectedCopy.state_key == state_key,
                        RejectedCopy.infohash == infohash,
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                row = RejectedCopy(
                    state_key=state_key, infohash=infohash, hard=0,
                    created_at=time.time(),
                )
                db.add(row)
            row.hard = 1 if (hard or row.hard) else 0
            row.reason = (reason or "")[:255]
            row.created_at = time.time()  # newest skip goes last in line
            # cache_key is "<state_key padded with None>:<quality>:<index>"
            await db.execute(
                delete(StreamPick).where(
                    StreamPick.cache_key.like(_pick_prefix(state_key) + "%"),
                    StreamPick.infohash == infohash,
                )
            )
            await db.commit()
        log_service.info(
            f"pick memory: {infohash[:8]} {'blocked' if hard else 'skipped'} "
            f"for {state_key} ({reason})"
        )
    except Exception as e:
        log_service.warning(f"pick memory: reject failed for {state_key}: {e}")


def _pick_prefix(state_key: str) -> str:
    """state_key -> cache_key prefix. movie:550 -> movie:550:None:None:"""
    parts = state_key.split(":")
    while len(parts) < 4:
        parts.append("None")
    return ":".join(parts) + ":"


async def get_rejected(state_key: str) -> Tuple[Set[str], Set[str]]:
    """(never use, use only as a last resort) infohashes for this title."""
    try:
        async with AsyncSessionLocal() as db:
            rows = (
                await db.execute(
                    select(RejectedCopy).where(RejectedCopy.state_key == state_key)
                )
            ).scalars().all()
        return (
            {r.infohash for r in rows if r.hard},
            {r.infohash for r in rows if not r.hard},
        )
    except Exception as e:
        log_service.warning(f"pick memory: rejected read failed for {state_key}: {e}")
        return set(), set()


async def skip_times(state_key: str) -> Dict[str, float]:
    """When each soft-skipped copy was last skipped, so that once every copy has
    been skipped they take turns instead of the top one always coming back."""
    try:
        async with AsyncSessionLocal() as db:
            rows = (
                await db.execute(
                    select(RejectedCopy).where(
                        RejectedCopy.state_key == state_key, RejectedCopy.hard == 0
                    )
                )
            ).scalars().all()
        return {r.infohash: r.created_at for r in rows}
    except Exception as e:
        log_service.warning(f"pick memory: skip order failed for {state_key}: {e}")
        return {}


# ── playback feedback ───────────────────────────────────────────────────────
def _ts(value: str) -> float:
    base, _, frac = value.rstrip("Z").partition(".")
    dt = datetime.fromisoformat(base).replace(tzinfo=timezone.utc)
    return dt.timestamp() + (float(f"0.{frac}") if frac.isdigit() else 0.0)


def completed_plays(entries: List[Dict], item_id: str) -> List[Tuple[float, float]]:
    """[(start, stop)] for one item. Players repeat start/stop reports, so a
    second start keeps the first and a stop with no start is ignored."""
    opened: Dict[str, float] = {}
    plays = []
    for e in sorted(entries, key=lambda e: _ts(e["Date"])):
        if e.get("ItemId") != item_id:
            continue
        user, when = e.get("UserId") or "", _ts(e["Date"])
        if e.get("Type") == "VideoPlayback":
            opened.setdefault(user, when)
        elif e.get("Type") == "VideoPlaybackStopped" and user in opened:
            plays.append((opened.pop(user), when))
    return plays


def judge(
    plays: List[Tuple[float, float]], picked_at: float, now: float, confirmed: bool
) -> Tuple[str, float]:
    """('good' | 'reject' | 'recheck' | 'ok', time of the newest short stop)."""
    plays = [p for p in plays if p[0] >= picked_at]
    # Checked first and whatever the history: opening it a third time this quickly
    # is the viewer asking for another copy, even of one they once watched.
    recent = [b for a, b in plays if now - a <= THIRD_TRY_SECONDS]
    if len(recent) >= 2:
        return "reject", max(recent)
    if not confirmed and any(b - a >= GOOD_PLAY_SECONDS for a, b in plays):
        return "good", 0.0
    short = [
        b for a, b in plays
        if b - a < SHORT_PLAY_SECONDS and now - b <= SHORT_PLAY_WINDOW
    ]
    if not short:
        return "ok", 0.0
    return "recheck", max(short)


def identity_from_url(url: str) -> Optional[tuple]:
    """(type, tmdb id, season, episode) from one of our own .strm URLs."""
    parsed = urlparse(url or "")
    parts = parsed.path.strip("/").split("/")
    if len(parts) < 5 or parts[:3] != ["api", "stream", "resolve"]:
        return None
    q = parse_qs(parsed.query)
    return (
        parts[3], parts[4],
        q.get("season", ["None"])[0], q.get("episode", ["None"])[0],
    )


async def check_feedback(cache_key: str, state_key: str, settings) -> str:
    """How did the last plays of the current copy go?

    'ok'      keep serving it
    'recheck' it was opened and closed straight away once: test it again
    'reject'  third open within THIRD_TRY_SECONDS: the copy has been skipped
    Each short play is acted on once.
    """
    lock = _feedback_locks.setdefault(cache_key, asyncio.Lock())
    async with lock:
        checked, handled = _feedback_seen.get(cache_key, (0.0, 0.0))
        if time.monotonic() - checked < 3 and checked:
            return "ok"
        verdict, stop = "ok", 0.0
        try:
            pick = await get_pick(cache_key)
            if pick is not None:
                verdict, stop = await _judge_from_jellyfin(cache_key, pick, settings)
                if verdict == "good":
                    await _confirm(cache_key)
                    verdict = "ok"
                elif verdict != "ok" and stop <= handled:
                    verdict = "ok"
                if verdict == "reject":
                    await reject(
                        state_key, pick.infohash,
                        "opened and closed twice", hard=False,
                    )
                    _protected[pick.infohash] = time.monotonic() + PROTECT_SECONDS
        except Exception as e:
            log_service.info(f"pick memory: no playback feedback for {cache_key}: {e}")
            verdict = "ok"
        _feedback_seen[cache_key] = (time.monotonic(), max(handled, stop))
        return verdict


async def _judge_from_jellyfin(cache_key: str, pick, settings) -> Tuple[str, float]:
    base = await settings.get("jellyfin_server_url")
    key = await settings.get("jellyfin_api_key")
    if not base or not key:
        return "ok", 0.0
    base, headers = str(base).rstrip("/"), {"X-Emby-Token": key}
    now = time.time()
    since = now - 3600 if pick.confirmed else pick.picked_at
    async with httpx.AsyncClient(timeout=3.0, headers=headers) as client:
        r = await client.get(
            f"{base}/System/ActivityLog/Entries",
            params={
                "minDate": datetime.fromtimestamp(since, timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "limit": 500,
            },
        )
        r.raise_for_status()
        entries = [
            e for e in r.json().get("Items", [])
            if str(e.get("Type", "")).startswith("VideoPlayback") and e.get("ItemId")
        ]
        ids = {e["ItemId"] for e in entries}
        unknown = [i for i in ids if i not in _item_keys]
        if unknown:
            r = await client.get(
                f"{base}/Items",
                params={"ids": ",".join(unknown), "fields": "Path,MediaSources"},
            )
            r.raise_for_status()
            for item in r.json().get("Items", []):
                sources = item.get("MediaSources") or [{}]
                _item_keys[item["Id"]] = identity_from_url(sources[0].get("Path"))
    want = tuple(cache_key.split(":")[:4])
    plays = [
        p for i in ids if _item_keys.get(i) == want
        for p in completed_plays(entries, i)
    ]
    return judge(plays, pick.picked_at, now, bool(pick.confirmed))


# ── spares ──────────────────────────────────────────────────────────────────
async def record_added(infohashes: Iterable[str]) -> None:
    async with AsyncSessionLocal() as db:
        for ih in {h.lower() for h in infohashes}:
            if await db.get(AddedTorrent, ih) is None:
                db.add(AddedTorrent(infohash=ih, added_at=time.time()))
        await db.commit()


def schedule_cleanup(service, added: Iterable[str]) -> None:
    """Fire and forget: note what this resolve added, then remove unused spares."""

    async def _run():
        try:
            await record_added(added)
            await asyncio.sleep(SPARE_DELAY_SECONDS)
            await delete_spares(service)
        except Exception as e:
            log_service.warning(f"spares: cleanup failed: [{type(e).__name__}] {e}")

    task = asyncio.create_task(_run())
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)


async def delete_spares(service) -> List[str]:
    """Delete torrents WE added that no title is using. Returns their hashes."""
    now = time.monotonic()
    async with AsyncSessionLocal() as db:
        added = set((await db.execute(select(AddedTorrent.infohash))).scalars())
        used = set((await db.execute(select(StreamPick.infohash))).scalars())
        skipped = set(
            (
                await db.execute(
                    select(RejectedCopy.infohash).where(RejectedCopy.hard == 0)
                )
            ).scalars()
        )
    spare = {
        h for h in added - used - skipped
        if _protected.get(h, 0) < now
        and now - service.recently_resolved.get(h, -1e9) >= SPARE_DELAY_SECONDS / 2
    }
    if not spare:
        return []
    library = await service.get_library()
    if not library:
        return []  # could be an API failure: never conclude anything from it
    by_hash = {str(t.get("hash", "")).lower(): t for t in library}
    gone = []
    for h in sorted(spare):
        torrent = by_hash.get(h)
        if torrent is not None:
            if not await service.delete_torrent(torrent.get("id")):
                continue
            log_service.info(f"spares: deleted unused {h[:8]} {torrent.get('name', '')!r}")
        gone.append(h)
    if gone:
        async with AsyncSessionLocal() as db:
            await db.execute(delete(AddedTorrent).where(AddedTorrent.infohash.in_(gone)))
            await db.commit()
    return gone
