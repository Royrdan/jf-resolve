"""When does an episode actually come out?

TMDB only gives a calendar date, in the show's own country. From Brisbane that
is up to a day and a half early, so an episode used to be listed long before it
could play. The moment comes from, in order:

1. TVmaze, when it knows the time of day (nearly all broadcast TV).
2. Otherwise the usual release hour of the service (streaming services: TVmaze
   leaves the time blank and fills in a meaningless 12:00 UTC, so it is ignored).

Episodes not out yet but due within a couple of days are written to a small
file; the scheduler adds each one shortly after its moment.
"""

import json
import os
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

import httpx

from .log_service import log_service

EASTERN = ZoneInfo("America/New_York")
PACIFIC = ZoneInfo("America/Los_Angeles")

# Services that do not release at midnight Pacific on the listed date.
SERVICE_TIMES = {
    "hbo": (time(20, 0), EASTERN),
    "hbo max": (time(20, 0), EASTERN),
    "max": (time(20, 0), EASTERN),
}
DEFAULT_TIME = (time(0, 0), PACIFIC)

# Only dates this close to today need a clock; the rest are plainly out or not.
WINDOW_DAYS = 2

UPCOMING_PATH = Path(os.environ.get("UPCOMING_EPISODES_PATH", "/data/upcoming_episodes.json"))


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def parse_date(value) -> Optional[date]:
    try:
        return date.fromisoformat(value) if value else None
    except (ValueError, TypeError):
        return None


def usual_time(aired: date, networks: Optional[List[Dict]] = None) -> datetime:
    """The service's usual release moment on that date."""
    clock, zone = DEFAULT_TIME
    for network in networks or []:
        known = SERVICE_TIMES.get((network.get("name") or "").strip().lower())
        if known:
            clock, zone = known
            break
    return datetime.combine(aired, clock, zone).astimezone(timezone.utc)


def match_tvmaze(
    episodes: List[Dict], season: int, number: int, aired: date
) -> Optional[datetime]:
    """Exact moment from a TVmaze episode list, or None when it has no time.

    Same season and number, and a date within a day of TMDB's. The two sites
    sometimes number seasons differently; then a single episode on the same
    date is accepted instead.
    """
    timed = [e for e in episodes if e.get("airtime") and e.get("airstamp")]
    hit = None
    for e in timed:
        listed = parse_date(e.get("airdate"))
        if (
            e.get("season") == season
            and e.get("number") == number
            and listed
            and abs((listed - aired).days) <= 1
        ):
            hit = e
            break
    if hit is None:
        same_day = [e for e in timed if parse_date(e.get("airdate")) == aired]
        if len(same_day) == 1:
            hit = same_day[0]
    if hit is None:
        return None
    try:
        return datetime.fromisoformat(
            hit["airstamp"].replace("Z", "+00:00")
        ).astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None


class ReleaseClock:
    """Release decisions for one show during one refresh.

    TVmaze is asked at most once, and only if an episode falls in the window.
    """

    def __init__(self, item_id, imdb_id, networks, released_only=True, buffer_days=0, now=None):
        self.item_id = item_id
        self.imdb_id = imdb_id
        self.networks = networks or []
        self.released_only = released_only
        try:
            self.buffer = timedelta(days=max(0, int(buffer_days or 0)))
        except (ValueError, TypeError):
            self.buffer = timedelta(0)
        self.now = now or utcnow()
        self._tvmaze: Optional[List[Dict]] = None
        self.upcoming: List[datetime] = []

    async def _tvmaze_episodes(self) -> List[Dict]:
        if self._tvmaze is not None:
            return self._tvmaze
        self._tvmaze = []
        if not self.imdb_id:
            return self._tvmaze
        try:
            async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
                show = await client.get(
                    "https://api.tvmaze.com/lookup/shows", params={"imdb": self.imdb_id}
                )
                if show.status_code == 404:
                    return self._tvmaze
                show.raise_for_status()
                eps = await client.get(
                    f"https://api.tvmaze.com/shows/{show.json()['id']}/episodes"
                )
                eps.raise_for_status()
                self._tvmaze = eps.json()
        except Exception as e:
            log_service.warning(
                f"Release time lookup failed for {self.imdb_id}, "
                f"using the service's usual hour: {e!r}"
            )
        return self._tvmaze

    async def is_out(self, season: int, episode: Dict) -> bool:
        if not self.released_only:
            return True
        aired = parse_date(episode.get("air_date"))
        if aired is None:
            # Undated: TMDB normally lists only dated episodes, so hiding these
            # risks hiding real content.
            return True
        # Whole days first: no lookup for anything far from its date.
        days = (self.now - self.buffer).date() - aired
        if days.days > WINDOW_DAYS:
            return True
        if days.days < -WINDOW_DAYS:
            return False
        moment = match_tvmaze(
            await self._tvmaze_episodes(), season, episode.get("episode_number", 0), aired
        ) or usual_time(aired, self.networks)
        moment += self.buffer
        if moment <= self.now:
            return True
        self.upcoming.append(moment)
        return False

    def save_upcoming(self):
        """Remember this show's next release (replaces what was stored)."""
        data = load_upcoming()
        key = str(self.item_id)
        if self.upcoming:
            data[key] = min(self.upcoming).isoformat()
        elif data.pop(key, None) is None:
            return
        _write_upcoming(data)


def load_upcoming() -> Dict[str, str]:
    try:
        return json.loads(UPCOMING_PATH.read_text())
    except (OSError, ValueError):
        return {}


def _write_upcoming(data: Dict[str, str]):
    try:
        tmp = UPCOMING_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=1))
        tmp.replace(UPCOMING_PATH)
    except OSError as e:
        log_service.error(f"Could not save upcoming episodes: {e}")


def due_items(now: Optional[datetime] = None) -> List[int]:
    now = now or utcnow()
    return [int(k) for k, v in load_upcoming().items() if datetime.fromisoformat(v) <= now]


def forget(item_id: int):
    data = load_upcoming()
    if data.pop(str(item_id), None) is not None:
        _write_upcoming(data)
