"""Themed rows: check a draft, store it, serve today's rows, add what is missing.

The contract with the TV app (Wholphin) and the weekly picker:

  GET  /api/themes/active?audience=kids|adults
       -> {generated_at, audience, rows:[{id,title,reason,starts,ends,items:[...]}]}
       Only rows active today on the Brisbane calendar. Each item carries
       ``jellyfin_id`` (Jellyfin's own item id, or null) and ``ready``.

  POST /api/themes/draft   {"audiences": {"kids": {"rows": [...]}, "adults": ...}}
       Every item is checked (rules in theme_checks.py and CopyChecker below),
       failures are dropped, the result becomes the current catalogue and the one
       it replaces is kept for undo. The reply lists what was kept, what was
       dropped and why.

Nothing here ever removes a title from the library, and nothing triggers a
Jellyfin library scan: missing titles go in through LibraryService.add_to_library
a few at a time (see add_missing).
"""

import asyncio
import datetime
import json
import re
import time
from typing import Dict, List, Optional

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from ..models.library_item import LibraryItem
from ..models.theme import ThemeCatalogue, ThemeItem, ThemeRow
from . import theme_checks as checks
from .jellyfin_lookup import JellyfinLookup
from .log_service import log_service

KEEP_OLD_CATALOGUES = 5
MAX_ADD_ATTEMPTS = 3
CHECK_CONCURRENCY = 3
# If the copy check finds nothing for this share of a draft, the sources are
# down rather than the draft being that bad: refuse it, keep last week's rows.
COPY_OUTAGE_SHARE = 0.5
COPY_OUTAGE_MIN_ITEMS = 8
UNCACHED_MIN_SEEDERS = 3
MAX_IDS_LOST_PER_PASS = 2


# Camera recordings the resolver's own pattern does not catch because the tag
# is glued to another word ("HDCAMRip", "HD-CAM", "HDTSRip").
_CINEMA_COPY = re.compile(
    r"cam[\s._-]*rip|hd[\s._-]*cam|hq[\s._-]*cam|hd[\s._-]*ts(?:rip)?\b|tele[\s._-]*sync",
    re.IGNORECASE,
)


class DraftError(ValueError):
    """The draft cannot be read at all (as opposed to items being dropped)."""


class CopyChecker:
    """Is there a copy of this title that would actually play?

    Asks the same sources playback uses, in the same order (the self-hosted
    StremThru index first, the Stremio manifest only when that has nothing),
    throws out camera recordings and wrong-title results, then asks TorBox which
    of them it already holds. Read-only: nothing is added to the TorBox account.

    Returns (state, detail) with state one of
      cached      TorBox already holds a copy - plays straight away
      uncached    not held, but a copy with enough seeders exists and loading
                  uncached copies is switched on
      none        no playable copy (e.g. a film still only in cinemas)
      unverified  nothing is configured to check against - kept, flagged
    """

    # StremThru answers in well under a second when healthy and takes its full
    # 15 s timeout when it is not. After this many slow empty answers in a row it
    # is left out for the rest of the draft, so a 240-title draft does not spend
    # an hour waiting on it (the Stremio manifest still answers).
    STREMTHRU_SLOW_SECONDS = 10.0
    STREMTHRU_GIVE_UP_AFTER = 3

    def __init__(self, settings):
        self.settings = settings
        self._stremthru_slow = 0

    async def _candidates(self, media_type, imdb_id, title, season, episode) -> List[Dict]:
        from .stremio_service import StremioService
        from .stremthru_service import StremThruService

        streams: List[Dict] = []
        if await self.settings.get("stremthru_enabled", False):
            url = await self.settings.get("stremthru_url", "")
            if url and self._stremthru_slow < self.STREMTHRU_GIVE_UP_AFTER:
                st = StremThruService(url)
                started = time.monotonic()
                if media_type == "movie":
                    streams = await st.get_movie_streams(imdb_id, title=title)
                else:
                    streams = await st.get_episode_streams(
                        imdb_id, season, episode, title=title
                    )
                slow = time.monotonic() - started >= self.STREMTHRU_SLOW_SECONDS
                if not streams and slow:
                    self._stremthru_slow += 1
                    if self._stremthru_slow == self.STREMTHRU_GIVE_UP_AFTER:
                        log_service.warning(
                            "Themes: StremThru is not answering; using the Stremio "
                            "manifest alone for the rest of this draft"
                        )
                elif streams:
                    self._stremthru_slow = 0
        if not streams and imdb_id:
            manifests = await self.settings.get("stremio_manifest_urls") or []
            if isinstance(manifests, str):
                manifests = [manifests]
            if not manifests:
                single = await self.settings.get("stremio_manifest_url")
                manifests = [single] if single else []
            for manifest in manifests:
                stremio = StremioService(manifest)
                if media_type == "movie":
                    streams = await stremio.get_movie_streams(imdb_id)
                else:
                    streams = await stremio.get_episode_streams(imdb_id, season, episode)
                if streams:
                    break
        return streams

    async def _configured(self) -> bool:
        if await self.settings.get("stremthru_enabled", False) and await self.settings.get(
            "stremthru_url", ""
        ):
            return True
        return bool(
            await self.settings.get("stremio_manifest_urls")
            or await self.settings.get("stremio_manifest_url")
        )

    async def check(
        self,
        media_type: str,
        imdb_id: Optional[str],
        title: str,
        year: Optional[int] = None,
        season: Optional[int] = None,
        episode: Optional[int] = None,
    ) -> tuple:
        from ..api.stream import _parse_stream_ref, _stream_seeders
        from .stremio_service import StremioService
        from .torbox_service import TorBoxService

        if not await self._configured():
            return "unverified", "no source is configured to check against"

        streams = await self._candidates(media_type, imdb_id, title, season, episode)
        if not streams:
            return "none", "no copy found"

        if media_type == "movie":
            matched = StremioService.filter_streams_by_metadata(streams, title, year=year)
        else:
            matched = StremioService.filter_streams_by_metadata(
                streams, title, season=season, episode=episode
            )
        usable = [
            s for s in matched
            if StremioService.detect_quality(s) != "cam"
            and not _CINEMA_COPY.search(StremioService._stream_text(s))
        ]
        if not usable:
            return "none", (
                "only cinema camera recordings found" if matched else "no copy of this title found"
            )

        hashes = []
        for s in usable:
            h = (s.get("infoHash") or "").lower()
            if not h and s.get("url"):
                h = (_parse_stream_ref(s["url"])[0] or "").lower()
            hashes.append(h)

        provider = await self.settings.get("debrid_provider", "torbox") or "torbox"
        key = await self.settings.get("torbox_api_key")
        if provider != "torbox" or not key:
            return "unverified", f"{len(usable)} copy(ies) listed; no TorBox to confirm"

        cached = await TorBoxService(key).check_cached_batch([h for h in hashes if h])
        if cached:
            return "cached", f"{len(cached)} copy(ies) ready"

        if await self.settings.get("allow_uncached_load", False):
            seeders = max((_stream_seeders(s) or 0) for s in usable)
            if seeders >= UNCACHED_MIN_SEEDERS:
                return "uncached", f"not held yet; best copy has {seeders} seeders"
        return "none", "copies are listed but none is ready to play"


class ThemeService:
    # Personal suggestions reuse the checks, the id matching and the slow adder
    # with their own item table (see suggestion_service.py).
    item_model = ThemeItem
    added_via = "themes"

    def __init__(
        self,
        db: AsyncSession,
        tmdb=None,
        settings=None,
        copy_checker=None,
        lookup=None,
    ):
        self.db = db
        self.tmdb = tmdb
        self.settings = settings
        self.copy_checker = copy_checker
        self.lookup = lookup  # a JellyfinLookup; made from settings when None
        self._show_cache: Dict[int, Dict] = {}
        self._episode_cache: Dict[int, List[Dict]] = {}
        self._imdb_cache: Dict[tuple, Optional[str]] = {}
        self._copy_cache: Dict[tuple, tuple] = {}

    # ------------------------------------------------------------------ read

    async def _current(self) -> Optional[ThemeCatalogue]:
        result = await self.db.execute(
            select(ThemeCatalogue)
            .where(ThemeCatalogue.state == "current")
            .order_by(ThemeCatalogue.id.desc())
        )
        return result.scalars().first()

    async def _rows(self, catalogue_id: int, audience: Optional[str] = None) -> List[ThemeRow]:
        query = select(ThemeRow).where(ThemeRow.catalogue_id == catalogue_id)
        if audience:
            query = query.where(ThemeRow.audience == audience)
        result = await self.db.execute(query.order_by(ThemeRow.audience, ThemeRow.position, ThemeRow.id))
        return list(result.scalars().all())

    async def _items(self, row_ids: List[int]) -> Dict[int, List[ThemeItem]]:
        out: Dict[int, List[ThemeItem]] = {rid: [] for rid in row_ids}
        if not row_ids:
            return out
        result = await self.db.execute(
            select(ThemeItem)
            .where(ThemeItem.row_id.in_(row_ids))
            .order_by(ThemeItem.position, ThemeItem.id)
        )
        for item in result.scalars().all():
            out[item.row_id].append(item)
        return out

    @staticmethod
    def _item_json(item: ThemeItem) -> Dict:
        out = {"type": item.type, "title": item.title}
        if item.year:
            out["year"] = item.year
        out["tmdb_id"] = item.tmdb_id
        if item.type == "episode":
            out["season"] = item.season
            out["episode"] = item.episode
            out["episode_title"] = item.episode_title
        out["jellyfin_id"] = item.jellyfin_id or None
        out["ready"] = bool(item.jellyfin_id)
        return out

    async def active(self, audience: str, today: Optional[datetime.date] = None) -> Dict:
        """Today's rows for one audience, exactly as the contract describes."""
        today = today or checks.brisbane_today()
        rows_out = []
        catalogue = await self._current()
        if catalogue is not None:
            rows = [
                r for r in await self._rows(catalogue.id, audience)
                if r.enabled and checks.row_is_active(r.starts, r.ends, today)
            ]
            items = await self._items([r.id for r in rows])
            for row in rows:
                rows_out.append(
                    {
                        "id": row.slug,
                        "title": row.title,
                        "reason": row.reason or "",
                        "starts": row.starts,
                        "ends": row.ends,
                        "items": [
                            self._item_json(i) for i in items[row.id] if not i.removed
                        ],
                    }
                )
        return {
            "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "audience": audience,
            "rows": rows_out,
        }

    async def overview(self) -> Dict:
        """Everything in the current catalogue, for the web screen."""
        today = checks.brisbane_today()
        catalogue = await self._current()
        previous = (
            await self.db.execute(
                select(ThemeCatalogue).where(ThemeCatalogue.state == "previous")
            )
        ).scalars().first()
        out = {
            "today": today.isoformat(),
            "catalogue": None,
            "has_previous": previous is not None,
            "previous_created_at": previous.created_at if previous else None,
            "rows": [],
            "report": None,
        }
        if catalogue is None:
            return out
        out["catalogue"] = {
            "id": catalogue.id,
            "created_at": catalogue.created_at,
            "source": catalogue.source,
        }
        try:
            out["report"] = json.loads(catalogue.report) if catalogue.report else None
        except ValueError:
            out["report"] = None
        rows = await self._rows(catalogue.id)
        items = await self._items([r.id for r in rows])
        in_library = await self._library_folders(
            [i for r in rows for i in items[r.id]]
        )
        for row in rows:
            row_items = []
            for i in items[row.id]:
                j = self._item_json(i)
                j.update(
                    {
                        "item_id": i.id,
                        "removed": bool(i.removed),
                        "in_library": (i.media_type, i.tmdb_id) in in_library,
                        "copy": i.copy_state or "",
                        "min_age": i.min_age,
                        "add_state": i.add_state or "",
                        "add_error": i.add_error,
                    }
                )
                row_items.append(j)
            out["rows"].append(
                {
                    "row_id": row.id,
                    "audience": row.audience,
                    "id": row.slug,
                    "title": row.title,
                    "reason": row.reason or "",
                    "starts": row.starts,
                    "ends": row.ends,
                    "enabled": bool(row.enabled),
                    "active_today": bool(row.enabled)
                    and checks.row_is_active(row.starts, row.ends, today),
                    "items": row_items,
                }
            )
        return out

    # --------------------------------------------------------- web screen

    async def set_row_enabled(self, row_id: int, enabled: bool) -> bool:
        row = await self.db.get(ThemeRow, row_id)
        if row is None:
            return False
        row.enabled = 1 if enabled else 0
        await self.db.commit()
        return True

    async def set_item_removed(self, item_id: int, removed: bool) -> bool:
        """Takes a title out of its ROW only. It stays in the library."""
        item = await self.db.get(ThemeItem, item_id)
        if item is None:
            return False
        item.removed = 1 if removed else 0
        await self.db.commit()
        return True

    async def undo(self) -> bool:
        """Put the previous catalogue back (and keep the current one as the
        new 'previous', so undo twice returns to where you started)."""
        previous = (
            await self.db.execute(
                select(ThemeCatalogue)
                .where(ThemeCatalogue.state == "previous")
                .order_by(ThemeCatalogue.id.desc())
            )
        ).scalars().first()
        if previous is None:
            return False
        current = await self._current()
        if current is not None:
            current.state = "previous"
        previous.state = "current"
        await self.db.commit()
        await self.reconcile()
        return True

    # ---------------------------------------------------------------- checks

    async def _find_title(self, item_type: str, title: str, year, tmdb_id) -> Optional[Dict]:
        """The film database record for a film or a show, or None."""
        movie = item_type == "movie"
        if tmdb_id:
            try:
                details = await (
                    self.tmdb.get_movie_details(int(tmdb_id))
                    if movie
                    else self._show(int(tmdb_id))
                )
            except Exception:
                details = None
            # A given id is only believed when the name agrees: ids in a draft
            # come from an AI and can point at a different title.
            if details and checks.result_matches(details, title, year):
                return details
        try:
            search = self.tmdb.search_movies if movie else self.tmdb.search_tv
            results = (await search(title)).get("results", [])
        except Exception as e:
            log_service.warning(f"Themes: film database search failed for {title!r}: {e!r}")
            return None
        return checks.pick_result(results, title, year)

    async def _show(self, tmdb_id: int) -> Dict:
        if tmdb_id not in self._show_cache:
            self._show_cache[tmdb_id] = await self.tmdb.get_tv_details(tmdb_id)
        return self._show_cache[tmdb_id]

    async def _show_episodes(self, tmdb_id: int) -> List[Dict]:
        """Every episode of a show, specials (season 0) included."""
        if tmdb_id in self._episode_cache:
            return self._episode_cache[tmdb_id]
        details = await self._show(tmdb_id)
        numbers = {s.get("season_number") for s in details.get("seasons") or []}
        numbers |= set(range(1, (details.get("number_of_seasons") or 0) + 1))
        episodes: List[Dict] = []
        for number in sorted(n for n in numbers if n is not None):
            try:
                season = await self.tmdb.get_season_details(tmdb_id, number)
            except Exception:
                continue  # announced-only seasons have no record yet
            for ep in season.get("episodes", []):
                episodes.append(
                    {
                        "season_number": ep.get("season_number", number),
                        "episode_number": ep.get("episode_number"),
                        "name": ep.get("name"),
                        "air_date": ep.get("air_date"),
                    }
                )
        self._episode_cache[tmdb_id] = episodes
        return episodes

    async def _imdb(self, tmdb_id: int, media_type: str) -> Optional[str]:
        key = (media_type, tmdb_id)
        if key not in self._imdb_cache:
            self._imdb_cache[key] = await self.tmdb.get_imdb_id(tmdb_id, media_type)
        return self._imdb_cache[key]

    async def _copy(self, media_type, tmdb_id, title, year, season, episode) -> tuple:
        if self.copy_checker is None:
            return "unverified", "copy check switched off"
        key = (media_type, tmdb_id, season, episode)
        if key not in self._copy_cache:
            try:
                imdb_id = await self._imdb(tmdb_id, media_type)
                self._copy_cache[key] = await self.copy_checker.check(
                    media_type, imdb_id, title, year, season, episode
                )
            except Exception as e:
                log_service.warning(f"Themes: copy check failed for {title!r}: {e!r}")
                self._copy_cache[key] = ("none", f"copy check failed ({type(e).__name__})")
        return self._copy_cache[key]

    async def check_item(self, raw, audience: str) -> Dict:
        """Run every rule on one draft item.

        Returns {"ok": True, "item": {...clean fields...}, "notes": [...]}
        or      {"ok": False, "reason": "..."}.
        """
        if not isinstance(raw, dict):
            return {"ok": False, "reason": "not an item"}
        item_type = str(raw.get("type") or "").strip().lower()
        if item_type in ("tv", "show"):
            item_type = "series"
        title = str(raw.get("title") or "").strip()
        if item_type not in checks.ITEM_TYPES:
            return {"ok": False, "reason": f"unknown type {raw.get('type')!r}"}
        if not title:
            return {"ok": False, "reason": "no title"}
        year = raw.get("year") if isinstance(raw.get("year"), int) else None
        tmdb_id = raw.get("tmdb_id") if isinstance(raw.get("tmdb_id"), int) else None
        notes: List[str] = []

        # Cheapest rule first: no lookups are spent on a kids title that fails.
        if audience == "kids":
            problem = checks.kids_age_problem(raw)
            if problem:
                return {"ok": False, "reason": f"kids age check: {problem}"}

        # For an episode, title/year/tmdb_id describe the SHOW.
        found = await self._find_title(item_type, title, year, tmdb_id)
        if not found:
            what = "film" if item_type == "movie" else "show"
            return {"ok": False, "reason": f"{what} not found in the film database"}
        found_id = int(found["id"])
        if tmdb_id and tmdb_id != found_id:
            notes.append(f"film database id corrected {tmdb_id} -> {found_id}")
        clean = {
            "type": item_type,
            "title": found.get("title") or found.get("name") or title,
            "year": checks._year_of(found),
            "tmdb_id": found_id,
            "season": None,
            "episode": None,
            "episode_title": None,
            "min_age": float(raw["min_age"]) if audience == "kids" else None,
            "min_age_source": (
                str(raw.get("min_age_source") or "") if audience == "kids" else None
            ),
        }

        today = checks.brisbane_today()
        if item_type == "movie":
            try:
                releases = await self.tmdb.get_release_dates(found_id)
            except Exception:
                releases = None  # could not ask: not held against the film
            problem = checks.home_release_problem(found.get("release_date"), releases, today)
            if problem:
                return {"ok": False, "reason": problem}
        elif item_type == "series":
            first = checks.parse_date(found.get("first_air_date"))
            if first is None or first > today:
                return {"ok": False, "reason": "show has not started yet"}

        season = episode = None
        if item_type == "episode":
            wanted = str(raw.get("episode_title") or "").strip()
            if not wanted:
                return {"ok": False, "reason": "episode has no episode name to match"}
            try:
                episodes = await self._show_episodes(found_id)
            except Exception as e:
                return {"ok": False, "reason": f"could not read the show's episode list ({type(e).__name__})"}
            hint = (raw.get("season"), raw.get("episode"))
            # The library only carries real seasons (specials are not written
            # out), so match there first.
            match = checks.match_episode(
                wanted, [e for e in episodes if e["season_number"]], hint
            )
            if match is None:
                if checks.match_episode(
                    wanted, [e for e in episodes if not e["season_number"]], hint
                ):
                    return {
                        "ok": False,
                        "reason": "only listed as a special, which the library does not carry",
                    }
                return {"ok": False, "reason": f"no episode named {wanted!r} in this show"}
            season, episode = match["season_number"], match["episode_number"]
            aired = checks.parse_date(match.get("air_date"))
            if aired is not None and aired > today:
                return {"ok": False, "reason": f"episode has not aired yet (due {aired.isoformat()})"}
            if hint != (season, episode) and hint != (None, None):
                notes.append(
                    f"numbers corrected S{hint[0]}E{hint[1]} -> S{season}E{episode}"
                )
            clean.update(season=season, episode=episode, episode_title=match["name"])
        elif item_type == "series":
            season, episode = 1, 1  # a show is playable if its first episode is

        media_type = "movie" if item_type == "movie" else "tv"
        state, detail = await self._copy(
            media_type, found_id, clean["title"], clean["year"], season, episode
        )
        if state == "none":
            return {"ok": False, "reason": f"no playable copy: {detail}", "copy_miss": True}
        clean["copy_state"] = state
        if state != "cached":
            notes.append(f"copy: {detail}")
        return {"ok": True, "item": clean, "notes": notes}

    # ----------------------------------------------------------------- draft

    async def submit_draft(self, body, source: str = "draft") -> Dict:
        """Check a draft and, if anything survives, make it the current catalogue."""
        if not isinstance(body, dict) or not isinstance(body.get("audiences"), dict):
            raise DraftError('expected {"audiences": {"kids": {"rows": [...]}, "adults": {...}}}')
        audiences = {}
        for name, value in body["audiences"].items():
            if name not in checks.AUDIENCES:
                raise DraftError(f"unknown audience {name!r} (use kids or adults)")
            rows = value.get("rows") if isinstance(value, dict) else None
            if not isinstance(rows, list):
                raise DraftError(f"audience {name!r} has no rows list")
            audiences[name] = rows
        if not audiences:
            raise DraftError("no audiences in the draft")

        semaphore = asyncio.Semaphore(CHECK_CONCURRENCY)

        async def run(raw, audience):
            async with semaphore:
                try:
                    return await self.check_item(raw, audience)
                except Exception as e:  # one bad item must not sink the draft
                    log_service.warning(f"Themes: check crashed on {raw!r}: {e!r}")
                    return {"ok": False, "reason": f"check failed ({type(e).__name__})"}

        report = {"stored": False, "catalogue_id": None, "audiences": {}, "notes": []}
        plan = []  # (audience, row fields, [clean items])
        checked = copy_misses = 0

        for audience, rows in audiences.items():
            rep = {"rows": [], "dropped_rows": []}
            report["audiences"][audience] = rep
            used_slugs = set()
            for raw_row in rows:
                if not isinstance(raw_row, dict):
                    rep["dropped_rows"].append({"title": None, "reason": "not a row"})
                    continue
                title = str(raw_row.get("title") or "").strip()
                starts = checks.parse_date(raw_row.get("starts"))
                ends = checks.parse_date(raw_row.get("ends"))
                raw_items = raw_row.get("items")
                problem = None
                if not title:
                    problem = "row has no title"
                elif starts is None or ends is None:
                    problem = "row needs starts and ends dates (YYYY-MM-DD)"
                elif ends < starts:
                    problem = "row ends before it starts"
                elif not isinstance(raw_items, list) or not raw_items:
                    problem = "row has no items"
                if problem:
                    rep["dropped_rows"].append({"title": title or None, "reason": problem})
                    continue

                results = await asyncio.gather(*(run(r, audience) for r in raw_items))
                kept, dropped, seen = [], [], set()
                for raw, res in zip(raw_items, results):
                    label = {
                        "title": raw.get("title") if isinstance(raw, dict) else None,
                        "episode_title": raw.get("episode_title") if isinstance(raw, dict) else None,
                    }
                    if res.get("copy_miss") or res["ok"]:
                        checked += 1
                    if res.get("copy_miss"):
                        copy_misses += 1
                    if not res["ok"]:
                        dropped.append({**label, "reason": res["reason"]})
                        continue
                    item = res["item"]
                    key = checks.item_key(item["type"], item["tmdb_id"], item["season"], item["episode"])
                    if key in seen:
                        dropped.append({**label, "reason": "already in this row"})
                        continue
                    if len(kept) >= checks.MAX_ITEMS_PER_ROW:
                        dropped.append(
                            {**label, "reason": f"row already has {checks.MAX_ITEMS_PER_ROW} titles"}
                        )
                        continue
                    seen.add(key)
                    kept.append((item, res["notes"]))
                if not kept:
                    rep["dropped_rows"].append(
                        {"title": title, "reason": "no title in this row passed the checks", "dropped": dropped}
                    )
                    continue
                slug = checks.slugify(str(raw_row.get("id") or title))
                base, n = slug, 2
                while slug in used_slugs:
                    slug, n = f"{base}-{n}", n + 1
                used_slugs.add(slug)
                fields = {
                    "slug": slug,
                    "title": title,
                    "reason": str(raw_row.get("reason") or ""),
                    "starts": starts.isoformat(),
                    "ends": ends.isoformat(),
                }
                plan.append((audience, fields, [i for i, _ in kept]))
                rep["rows"].append(
                    {
                        "id": slug,
                        "title": title,
                        "kept": [
                            {k: v for k, v in {**i, "notes": notes}.items() if v not in (None, [], "")}
                            for i, notes in kept
                        ],
                        "dropped": dropped,
                    }
                )

        if (
            checked >= COPY_OUTAGE_MIN_ITEMS
            and copy_misses / checked > COPY_OUTAGE_SHARE
        ):
            report["notes"].append(
                f"Not stored: {copy_misses} of {checked} titles had no playable copy, "
                f"which means the copy sources are not answering. The catalogue "
                f"already in place was left alone."
            )
            report["totals"] = self._totals(report)
            return report
        if not plan:
            report["notes"].append(
                "Not stored: no row passed the checks. The catalogue already in "
                "place was left alone."
            )
            report["totals"] = self._totals(report)
            return report

        catalogue = await self._store(plan, set(audiences), source, report)
        report["stored"] = True
        report["catalogue_id"] = catalogue.id
        report["totals"] = self._totals(report)
        catalogue.report = json.dumps(report)
        await self.db.commit()
        counts = await self.reconcile()
        report["totals"].update(counts)
        return report

    @staticmethod
    def _totals(report: Dict) -> Dict:
        kept = dropped = 0
        for rep in report["audiences"].values():
            for row in rep["rows"]:
                kept += len(row["kept"])
                dropped += len(row["dropped"])
            for row in rep["dropped_rows"]:
                dropped += len(row.get("dropped") or [])
        return {"kept": kept, "dropped": dropped}

    async def _store(self, plan, draft_audiences: set, source: str, report: Dict) -> ThemeCatalogue:
        """Write the new catalogue; the current one becomes 'previous'."""
        old = await self._current()
        old_rows: List[ThemeRow] = await self._rows(old.id) if old else []
        old_items = await self._items([r.id for r in old_rows])

        new = ThemeCatalogue(created_at=time.time(), source=source, state="building")
        self.db.add(new)
        await self.db.flush()

        # What the person did on the web screen survives a new draft: a row they
        # switched off stays off, a title they took out stays out, and titles
        # Jellyfin already knows keep their id (so nothing blinks out weekly).
        remembered_rows = {(r.audience, r.slug): r for r in old_rows}
        position = 0
        for audience, fields, items in plan:
            before = remembered_rows.get((audience, fields["slug"]))
            row = ThemeRow(
                catalogue_id=new.id,
                audience=audience,
                position=position,
                enabled=before.enabled if before is not None else 1,
                **fields,
            )
            position += 1
            self.db.add(row)
            await self.db.flush()
            before_items = {
                checks.item_key(i.type, i.tmdb_id, i.season, i.episode): i
                for i in (old_items[before.id] if before is not None else [])
            }
            for n, item in enumerate(items):
                was = before_items.get(
                    checks.item_key(item["type"], item["tmdb_id"], item["season"], item["episode"])
                )
                self.db.add(
                    ThemeItem(
                        row_id=row.id,
                        position=n,
                        removed=was.removed if was is not None else 0,
                        jellyfin_id=was.jellyfin_id if was is not None else None,
                        **item,
                    )
                )

        # An audience the draft did not mention keeps the rows it had.
        carried = 0
        for row in old_rows:
            if row.audience in draft_audiences:
                continue
            copy = ThemeRow(
                catalogue_id=new.id, audience=row.audience, slug=row.slug,
                title=row.title, reason=row.reason, starts=row.starts,
                ends=row.ends, position=position, enabled=row.enabled,
            )
            position += 1
            carried += 1
            self.db.add(copy)
            await self.db.flush()
            for i in old_items[row.id]:
                self.db.add(
                    ThemeItem(
                        row_id=copy.id, position=i.position, type=i.type,
                        title=i.title, year=i.year, tmdb_id=i.tmdb_id,
                        season=i.season, episode=i.episode,
                        episode_title=i.episode_title, min_age=i.min_age,
                        min_age_source=i.min_age_source, copy_state=i.copy_state,
                        jellyfin_id=i.jellyfin_id, removed=i.removed,
                    )
                )
        if carried:
            report["notes"].append(
                f"{carried} row(s) for an audience not in this draft were carried over unchanged."
            )

        result = await self.db.execute(
            select(ThemeCatalogue).where(ThemeCatalogue.state.in_(("current", "previous")))
        )
        for cat in result.scalars().all():
            cat.state = "previous" if cat.state == "current" else "old"
        new.state = "current"
        await self.db.flush()
        await self._prune()
        await self.db.commit()
        return new

    async def _prune(self):
        """Old catalogues beyond the last few are deleted. This is only the
        row lists — titles in the library are never touched."""
        result = await self.db.execute(
            select(ThemeCatalogue.id)
            .where(ThemeCatalogue.state == "old")
            .order_by(ThemeCatalogue.id.desc())
        )
        for cat_id in list(result.scalars().all())[KEEP_OLD_CATALOGUES:]:
            row_ids = list(
                (
                    await self.db.execute(
                        select(ThemeRow.id).where(ThemeRow.catalogue_id == cat_id)
                    )
                ).scalars().all()
            )
            if row_ids:
                await self.db.execute(delete(ThemeItem).where(ThemeItem.row_id.in_(row_ids)))
            await self.db.execute(delete(ThemeRow).where(ThemeRow.catalogue_id == cat_id))
            await self.db.execute(delete(ThemeCatalogue).where(ThemeCatalogue.id == cat_id))

    # ------------------------------------------------- Jellyfin ids and adds

    async def _library_folders(self, items: List[ThemeItem]) -> Dict[tuple, str]:
        """(media_type, tmdb_id) -> folder, for the titles already in the library."""
        ids = {i.tmdb_id for i in items}
        if not ids:
            return {}
        result = await self.db.execute(
            select(LibraryItem.media_type, LibraryItem.tmdb_id, LibraryItem.folder_path).where(
                LibraryItem.tmdb_id.in_(ids)
            )
        )
        return {(m, t): f for m, t, f in result.all()}

    async def _current_items(self) -> List[tuple]:
        """(row, item) for everything not removed in the current catalogue."""
        catalogue = await self._current()
        if catalogue is None:
            return []
        rows = await self._rows(catalogue.id)
        items = await self._items([r.id for r in rows])
        return [(r, i) for r in rows for i in items[r.id] if not i.removed]

    async def reconcile(self) -> Dict:
        """Fill in (or correct) Jellyfin's item id on every title in the
        current catalogue. Read-only towards Jellyfin."""
        pairs = await self._current_items()
        counts = {"ready": 0, "not_ready": 0}
        if not pairs:
            return counts
        lookup = self.lookup or await JellyfinLookup.from_settings(self.settings)
        try:
            if lookup is None or not await lookup.load():
                # Jellyfin not answering: leave what we have exactly as it is.
                for _, item in pairs:
                    counts["ready" if item.jellyfin_id else "not_ready"] += 1
                return counts
            folders = await self._library_folders([i for _, i in pairs])
            changes = []
            for _, item in pairs:
                title_id = await lookup.title_id(
                    item.media_type, item.tmdb_id, folders.get((item.media_type, item.tmdb_id))
                )
                if item.type != "episode":
                    new_id = title_id
                elif title_id is None or item.season is None or item.episode is None:
                    new_id = None
                else:
                    new_id = await lookup.episode_id(title_id, item.season, item.episode)
                    if new_id is None and item.jellyfin_id:
                        # One failed episode call must not un-ready an episode
                        # whose show is still there.
                        new_id = item.jellyfin_id
                changes.append((item, new_id))
            # Titles do not vanish from Jellyfin in bulk. If this pass would
            # blank many ids at once the listing is wrong (it happened: asked as
            # a user with a rating limit, every grown-up title "disappeared"),
            # so in that case only fill ids in and blank none.
            had = sum(1 for i, _ in changes if i.jellyfin_id)
            lost = sum(1 for i, new in changes if i.jellyfin_id and not new)
            distrust = lost > max(MAX_IDS_LOST_PER_PASS, had // 10)
            if distrust:
                log_service.warning(
                    f"Themes: Jellyfin listing would blank {lost} of {had} ids; "
                    f"not believed, keeping them"
                )
            for item, new_id in changes:
                if distrust and item.jellyfin_id and not new_id:
                    new_id = item.jellyfin_id
                if new_id != (item.jellyfin_id or None):
                    item.jellyfin_id = new_id
                counts["ready" if new_id else "not_ready"] += 1
            await self.db.commit()
        finally:
            if lookup is not None and self.lookup is None:
                await lookup.close()
        return counts

    async def needs_ids(self) -> bool:
        """Is any title in the current catalogue still without a Jellyfin id?"""
        return any(not i.jellyfin_id for _, i in await self._current_items())

    async def pending_adds(self) -> List[ThemeItem]:
        """Titles that are in a row but not in the library yet, in the order
        they should go in: one from each row in turn, so every row fills up
        together rather than the first row hogging the queue."""
        today = checks.brisbane_today()
        pairs = [
            (r, i) for r, i in await self._current_items()
            if r.enabled
            and (checks.parse_date(r.ends) or today) >= today
            and not i.jellyfin_id
            and i.add_state != "failed"
        ]
        folders = await self._library_folders([i for _, i in pairs])
        pairs.sort(key=lambda p: (p[1].position, p[0].position, p[0].id))
        out, seen = [], set()
        for _, item in pairs:
            key = (item.media_type, item.tmdb_id)
            if key in folders or key in seen:
                continue
            seen.add(key)
            out.append(item)
        return out

    async def add_missing(self, library, limit: int) -> List[Dict]:
        """Add up to ``limit`` missing titles through the normal add path.

        ``library`` is a LibraryService. Nothing is ever removed, and no library
        scan is asked for: add_to_library hands each new folder to Jellyfin by
        itself (the ingest add-on), exactly as an add from the search page does.
        """
        done: List[Dict] = []
        qualities = await self.settings.get("populate_default_qualities", ["1080p"])
        queue = [
            (i.media_type, i.tmdb_id, i.title)
            for i in (await self.pending_adds())[: max(0, int(limit))]
        ]
        for media_type, tmdb_id, title in queue:
            entry = {"type": media_type, "tmdb_id": tmdb_id, "title": title}
            try:
                await library.add_to_library(
                    tmdb_id=tmdb_id,
                    media_type=media_type,
                    quality_versions=qualities,
                    added_via=self.added_via,
                )
                state, error = "added", None
                log_service.info(f"Themes: added {media_type}:{tmdb_id} {title}")
            except ValueError as e:
                if "already in library" in str(e):
                    state, error = "added", None
                else:
                    state, error = "failed", str(e)  # e.g. no IMDB id: retrying cannot help
            except Exception as e:
                await self.db.rollback()
                state, error = "retry", f"{type(e).__name__}: {e}"
            entry["result"] = state if not error else f"{state}: {error}"
            done.append(entry)
            if error:
                log_service.warning(f"Themes: could not add {title}: {error}")
            # Every row that holds this title shares the outcome.
            same = await self.db.execute(
                select(self.item_model).where(
                    self.item_model.tmdb_id == tmdb_id,
                    self.item_model.type.in_(
                        ("movie",) if media_type == "movie" else ("series", "episode")
                    ),
                )
            )
            for other in same.scalars().all():
                other.add_error = error
                if state == "retry":
                    other.add_attempts = (other.add_attempts or 0) + 1
                    other.add_state = (
                        "failed" if other.add_attempts >= MAX_ADD_ATTEMPTS else ""
                    )
                else:
                    other.add_state = state
            await self.db.commit()
        return done
