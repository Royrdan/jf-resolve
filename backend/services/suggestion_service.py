"""Personal suggestions: rows made for one Jellyfin profile.

Two kinds of row, both per profile:
* ``because`` - "Because you watched X", rebuilt every night from the profile's
  own history and the film database's recommendations. No AI.
* ``ai``      - "Picked for You" and other hand-picked rows, sent weekly by an
                outside job.

  GET  /api/suggestions/active?user=<jellyfin user id>   (no login, TV app)
  GET  /api/suggestions/brief?user=<id>                  what the weekly job needs
  POST /api/suggestions/ages                             reviewed minimum ages
  POST /api/suggestions/draft                            the weekly rows
  POST /api/suggestions/rebuild?user=<id>&dry_run=1      nightly build by hand

Settings: ``suggestion_profiles`` {"<jellyfin user id>": "adults" | "kids"},
``suggestion_new_per_week`` (40), ``suggestion_because_new_per_week`` (15).

The title checks, the copy check, the slow adder and the Jellyfin id matching
are the themed rows' own (this class extends ThemeService); only the tables
differ. Rules that matter:
* a title the profile has watched or started is never suggested;
* new titles are capped per profile per week, counted in SuggestionAdd;
* a kids row only holds titles whose age comes from a review and is under 8;
* any failure leaves the rows already stored exactly as they were.
"""

import asyncio
import datetime
import json
import time
from collections import Counter
from typing import Dict, List, Optional

import httpx
from sqlalchemy import delete, select

from ..models.library_item import LibraryItem
from ..models.suggestion import (
    SuggestionAdd,
    SuggestionAge,
    SuggestionItem,
    SuggestionRow,
    SuggestionRun,
)
from ..models.theme import ThemeItem, ThemeRow
from . import suggestion_checks as rules
from . import theme_checks as checks
from .jellyfin_lookup import JellyfinDown, JellyfinLookup
from .log_service import log_service
from .theme_service import (
    CHECK_CONCURRENCY,
    COPY_OUTAGE_MIN_ITEMS,
    COPY_OUTAGE_SHARE,
    DraftError,
    ThemeService,
)

# Builds and drafts both rewrite a profile's rows, so one at a time.
write_lock = asyncio.Lock()

MAX_SOURCES_TRIED = 60
RECOMMENDATION_PAGES = 3
NEW_PER_ROW = 2
NEW_TRIED_PER_ROW = 6
MIN_AI_ITEMS = 3  # the TV app hides a shorter row
AGES_NEEDED_MAX = 150
AGE_RETRY_DAYS = 60  # ask again about a title no review was found for
NEEDS_ID_HOURS = 48
RUNS_KEPT = 60
MAX_FAILURES_PER_NIGHT = 3


class UnknownProfile(LookupError):
    pass


def _iso(stamp: Optional[float] = None) -> str:
    when = datetime.datetime.fromtimestamp(stamp or time.time(), datetime.timezone.utc)
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


def _genres(details: Dict) -> set:
    return {g.get("id") for g in details.get("genres") or []} | set(details.get("genre_ids") or [])


class SuggestionService(ThemeService):
    item_model = SuggestionItem
    added_via = "suggestions"

    # ------------------------------------------------------------- profiles

    async def profiles(self) -> Dict[str, str]:
        return rules.profiles(await self.settings.get("suggestion_profiles"))

    async def _audience(self, user: str) -> str:
        audience = (await self.profiles()).get(user)
        if not audience:
            raise UnknownProfile(user)
        return audience

    # ----------------------------------------------------------------- read

    async def _user_rows(self, user: Optional[str] = None, kind: Optional[str] = None):
        query = select(SuggestionRow)
        if user:
            query = query.where(SuggestionRow.user_id == user)
        if kind:
            query = query.where(SuggestionRow.kind == kind)
        rows = (await self.db.execute(query)).scalars().all()
        # The AI row is shown first whichever was stored last.
        return sorted(rows, key=lambda r: (r.kind != "ai", r.position or 0, r.id))

    async def _items(self, row_ids: List[int]) -> Dict[int, List[SuggestionItem]]:
        out: Dict[int, List[SuggestionItem]] = {rid: [] for rid in row_ids}
        if row_ids:
            found = await self.db.execute(
                select(SuggestionItem)
                .where(SuggestionItem.row_id.in_(row_ids))
                .order_by(SuggestionItem.position, SuggestionItem.id)
            )
            for item in found.scalars().all():
                out[item.row_id].append(item)
        return out

    async def active(self, user: str) -> Dict:
        audience = (await self.profiles()).get(user)
        rows = await self._user_rows(user) if audience else []
        items = await self._items([r.id for r in rows])
        # Checked again on the way out: an age corrected upwards takes the title
        # off the screen at once, not at the next build.
        ages = await self._ages() if audience == "kids" else None
        return {
            "generated_at": _iso(max((r.created_at for r in rows), default=None)),
            "user": user,
            "audience": audience,
            "rows": [
                {
                    "id": r.slug,
                    "kind": r.kind,
                    "title": r.title,
                    "reason": r.reason,
                    "because": {
                        "type": r.because_type,
                        "title": r.because_title,
                        "tmdb_id": r.because_tmdb_id,
                    } if r.kind == "because" else None,
                    "items": [
                        self._item_json(i) for i in items[r.id]
                        if ages is None or rules.known_young(ages.get((i.type, i.tmdb_id)))
                    ],
                }
                for r in rows
            ],
        }

    # ----------------------------------------------------------------- ages

    async def _ages(self) -> Dict[tuple, SuggestionAge]:
        found = await self.db.execute(select(SuggestionAge))
        return {(a.type, a.tmdb_id): a for a in found.scalars().all()}

    def _put_age(self, ages: Dict, key: tuple, title, min_age, source, replace: bool) -> SuggestionAge:
        """Record an age. A review beats an estimate or a blank; between two
        reviews the later one wins only when ``replace``, else the higher."""
        known = 1 if min_age is not None and rules.is_review(source) else 0
        age = ages.get(key)
        if age is None:
            age = SuggestionAge(type=key[0], tmdb_id=key[1], known=0, updated_at=time.time())
            self.db.add(age)
            ages[key] = age
        elif age.known and (not known or (not replace and min_age <= age.min_age)):
            return age
        age.title, age.min_age, age.source = title, min_age, str(source or "")[:500]
        age.known, age.updated_at = known, time.time()
        return age

    async def harvest_ages(self) -> None:
        """Take in the ages the themed rows' picker looked up. An episode's age
        only counts for its show when its source says it is the show's."""
        ages = await self._ages()
        found = await self.db.execute(
            select(ThemeItem)
            .join(ThemeRow, ThemeRow.id == ThemeItem.row_id)
            .where(ThemeRow.audience == "kids", ThemeItem.min_age.is_not(None))
        )
        for item in found.scalars().all():
            age = rules.clean_age(item.min_age)
            if age is None:
                continue
            kind = item.type
            if kind == "episode":
                if "(the show)" not in str(item.min_age_source or ""):
                    continue
                kind = "series"
            self._put_age(ages, (kind, item.tmdb_id), item.title, age, item.min_age_source, False)
        await self.db.commit()

    async def submit_ages(self, body) -> Dict:
        entries = body.get("ages") if isinstance(body, dict) else None
        if not isinstance(entries, list):
            raise DraftError('expected {"ages": [...]}')
        semaphore = asyncio.Semaphore(CHECK_CONCURRENCY)

        async def check(raw):
            if not isinstance(raw, dict):
                return "not an entry"
            kind, tmdb_id = raw.get("type"), raw.get("tmdb_id")
            title = str(raw.get("title") or "").strip()
            if kind not in ("movie", "series"):
                return "type must be movie or series"
            if not isinstance(tmdb_id, int) or isinstance(tmdb_id, bool) or not title:
                return "needs a tmdb_id and a title"
            if raw.get("min_age") is not None and rules.clean_age(raw["min_age"]) is None:
                return "min_age is not a believable number"
            if not str(raw.get("source") or "").strip():
                return "needs a source"
            async with semaphore:
                try:
                    details = await self._details(kind, tmdb_id)
                except Exception as e:
                    return f"could not check the title ({type(e).__name__})"
            if not details or not checks.result_matches(details, title, None):
                return "the title does not match that id"
            return None

        problems = await asyncio.gather(*(check(r) for r in entries))
        ages = await self._ages()
        accepted, refused = [], []
        for raw, problem in zip(entries, problems):
            title = raw.get("title") if isinstance(raw, dict) else None
            if problem:
                refused.append({"title": title, "reason": problem})
                continue
            age = self._put_age(
                ages, (raw["type"], raw["tmdb_id"]), title,
                rules.clean_age(raw.get("min_age")), raw.get("source"), True,
            )
            accepted.append(
                {"type": age.type, "tmdb_id": age.tmdb_id, "title": title,
                 "min_age": age.min_age, "known": bool(age.known)}
            )
        await self.db.commit()
        return {"stored": len(accepted), "accepted": accepted, "refused": refused}

    # ------------------------------------------------------------ allowance

    async def _adds(self, user: Optional[str] = None) -> List[SuggestionAdd]:
        query = select(SuggestionAdd)
        if user:
            query = query.where(SuggestionAdd.user_id == user)
        return list((await self.db.execute(query)).scalars().all())

    async def allowance(self, user: str) -> Dict[str, int]:
        return rules.allowance_left(
            await self._adds(user),
            time.time(),
            int(await self.settings.get("suggestion_new_per_week", rules.NEW_PER_WEEK)),
            int(await self.settings.get(
                "suggestion_because_new_per_week", rules.BECAUSE_NEW_PER_WEEK)),
        )

    async def _promised(self, user: str) -> set:
        """New titles this profile already has an allowance line for."""
        return {(a.type, a.tmdb_id) for a in await self._adds(user) if a.state in ("queued", "added")}

    async def _settle_adds(self) -> None:
        """Bring the allowance lines in step with what happened to the titles."""
        queued = [a for a in await self._adds() if a.state == "queued"]
        if not queued:
            return
        pairs = await self._current_items()
        states = {(r.user_id, i.type, i.tmdb_id): i.add_state for r, i in pairs}
        items = [SuggestionItem(type=a.type, tmdb_id=a.tmdb_id) for a in queued]
        in_library = await self._library_folders(items)
        for add, item in zip(queued, items):
            key = (add.user_id, add.type, add.tmdb_id)
            if (item.media_type, add.tmdb_id) in in_library:
                add.state = "added"
            elif key not in states:
                add.state = "released"
            elif states[key] == "failed":
                add.state = "failed"
        await self.db.commit()

    # ---------------------------- hooks for the shared id matching and adder

    async def _current_items(self) -> List[tuple]:
        profiles = await self.profiles()
        rows = [r for r in await self._user_rows() if r.user_id in profiles]
        items = await self._items([r.id for r in rows])
        return [(r, i) for r in rows for i in items[r.id]]

    async def needs_ids(self) -> bool:
        """Only a title that is in the library is worth asking Jellyfin about,
        and not for ever: the 6-hourly pass picks up stragglers."""
        fresh = time.time() - NEEDS_ID_HOURS * 3600
        waiting = [
            i for r, i in await self._current_items()
            if not i.jellyfin_id and r.created_at > fresh
        ]
        folders = await self._library_folders(waiting)
        return any((i.media_type, i.tmdb_id) in folders for i in waiting)

    async def pending_adds(self) -> List[SuggestionItem]:
        """New titles waiting to go in. Only one with an allowance line is ever
        added, whatever else is in the rows."""
        promised = {(a.user_id, a.type, a.tmdb_id) for a in await self._adds() if a.state == "queued"}
        if not promised:
            return []
        pairs = [
            (r, i) for r, i in await self._current_items()
            if (r.user_id, i.type, i.tmdb_id) in promised
            and not i.jellyfin_id
            and i.add_state != "failed"
        ]
        folders = await self._library_folders([i for _, i in pairs])
        out, seen = [], set()
        for _, item in sorted(pairs, key=lambda p: (p[1].position, p[0].id)):
            key = (item.media_type, item.tmdb_id)
            if key not in folders and key not in seen:
                seen.add(key)
                out.append(item)
        return out

    async def add_missing(self, library, limit: int) -> List[Dict]:
        done = await super().add_missing(library, limit)
        await self._settle_adds()
        return done

    # ------------------------------------------------- what a profile watched

    async def _details(self, kind: str, tmdb_id: int) -> Dict:
        if kind == "series":
            return await self._show(tmdb_id)
        cache = self.__dict__.setdefault("_movie_cache", {})
        if tmdb_id not in cache:
            cache[tmdb_id] = await self.tmdb.get_movie_details(tmdb_id)
        return cache[tmdb_id]

    async def _open_lookup(self) -> JellyfinLookup:
        lookup = self.lookup or await JellyfinLookup.from_settings(self.settings)
        if lookup is None:
            raise JellyfinDown("not configured")
        return lookup

    async def _view(self, lookup, user: str) -> Dict:
        """Everything about a profile that the rules need, read once:
        history (titles with a film database id), seen keys, the library."""
        if not await lookup.load():
            raise JellyfinDown("no title list")
        rows = await self.db.execute(
            select(LibraryItem.folder_path, LibraryItem.media_type, LibraryItem.tmdb_id)
        )
        folders, by_folder = {}, {}
        for folder, media_type, tmdb_id in rows.all():
            folders[(media_type, tmdb_id)] = folder
            by_folder[str(folder or "").rstrip("/")] = tmdb_id
        history = []
        for jellyfin_id, h in (await lookup.history(user)).items():
            info = lookup.titles.get(jellyfin_id)
            if not info:
                continue  # gone from the library since
            # The id jf-resolve filed the folder under is more reliable than the
            # one Jellyfin guessed from the name.
            tmdb_id = by_folder.get(info["folder"] or "-") or info["tmdb_id"]
            if tmdb_id:
                history.append(
                    {**h, "type": info["type"], "title": info["title"], "year": info["year"],
                     "tmdb_id": int(tmdb_id), "key": (info["type"], int(tmdb_id))}
                )
        return {
            "history": history,
            "seen": {h["key"] for h in history if h["started"]},
            "folders": folders,
            "visible": await lookup.visible_ids(user),
        }

    async def _in_library(self, lookup, view: Dict, key: tuple) -> tuple:
        """(is it in the library, Jellyfin's id or None)"""
        media_type = "movie" if key[0] == "movie" else "tv"
        folder = view["folders"].get((media_type, key[1]))
        jellyfin_id = await lookup.title_id(media_type, key[1], folder)
        return bool(folder or jellyfin_id), jellyfin_id

    def _sources(self, history: List[Dict], audience: str, ages: Dict, today) -> List[Dict]:
        """Titles from the history that may start a row."""
        out = []
        for h in history:
            if h["played"] < (rules.MIN_EPISODES if h["type"] == "series" else 1):
                continue
            if not rules.christmas_season(today) and rules.is_christmas(h["title"]):
                continue
            young = rules.known_young(ages.get(h["key"]))
            # Kids: must be known to suit them. Adults: the children's titles
            # that get played on a parent's profile do not describe the parent.
            if young == (audience == "kids"):
                out.append(h)
        return out

    @staticmethod
    def _childrens(details: Dict, kind: str) -> bool:
        genres = _genres(details)
        return rules.GENRE_KIDS_TV in genres or (kind == "movie" and {16, 10751} <= genres)

    async def _recommended(self, source: Dict, pages: int) -> List[Dict]:
        """Film database suggestions for a title as [{key, title, year, ...}]."""
        media_type = "movie" if source["type"] == "movie" else "tv"
        out, seen = [], {source["key"]}
        for page in range(1, pages + 1):
            try:
                data = await self.tmdb.get_recommendations(source["tmdb_id"], media_type, page)
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 404:
                    break  # the title was taken out of the film database
                raise
            for r in data.get("results") or []:
                kind = {"tv": "series", "movie": "movie"}.get(r.get("media_type") or media_type)
                if not kind or not r.get("id") or r.get("adult") or (kind, r["id"]) in seen:
                    continue
                seen.add((kind, r["id"]))
                out.append(
                    {"key": (kind, int(r["id"])), "title": r.get("title") or r.get("name") or "",
                     "year": checks._year_of(r), "overview": r.get("overview") or "",
                     "date": r.get("release_date"),
                     "genres": _genres(r), "votes": r.get("vote_count") or 0,
                     "score": r.get("vote_average") or 0}
                )
            if page >= (data.get("total_pages") or 1):
                break
        return out

    # -------------------------------------------------------- nightly build

    async def _nights_used(self, user: str, today: datetime.date) -> Dict[tuple, int]:
        runs = await self.db.execute(
            select(SuggestionRun).where(SuggestionRun.user_id == user, SuggestionRun.ok == 1)
        )
        nights = set()
        for run in runs.scalars().all():
            day = checks.brisbane_today(
                datetime.datetime.fromtimestamp(run.created_at, datetime.timezone.utc)
            )
            # Today's own earlier build does not count against running it again.
            if 0 < (today - day).days <= rules.SOURCE_REST_DAYS:
                for key in json.loads(run.sources or "[]"):
                    kind, _, tmdb_id = key.partition(":")
                    nights.add(((kind, int(tmdb_id)), day))
        return Counter(key for key, _ in nights)

    async def build(self, user: str, dry_run: bool = False,
                    today: Optional[datetime.date] = None) -> Dict:
        """Rebuild one profile's "because you watched" rows. Everything is worked
        out first and written in one go; on any failure nothing is touched."""
        audience = await self._audience(user)
        today = today or checks.brisbane_today()
        report = {"user": user, "audience": audience, "stored": False, "rows": [],
                  "new_titles": [], "notes": []}
        lookup = None
        try:
            lookup = await self._open_lookup()
            if not dry_run:
                await self.harvest_ages()
                await self._settle_adds()
            plan = await self._plan(lookup, user, audience, today, report)
        except Exception as e:
            await self.db.rollback()
            detail = f"{type(e).__name__}: {e}"[:300]
            log_service.warning(f"Suggestions: build failed, previous rows kept: {detail}")
            report["notes"].append(f"Not stored: {detail}. The previous rows were kept.")
            if not dry_run:
                self.db.add(SuggestionRun(user_id=user, created_at=time.time(), ok=0, detail=detail))
                await self.db.commit()
            return report
        finally:
            if lookup is not None and self.lookup is None:
                await lookup.close()

        for source, items in plan:
            report["rows"].append(
                {"title": f"Because you watched {source['title']}",
                 "items": [f"{i['title']} ({i['year']})" + ("" if i["jellyfin_id"] else " [new]")
                           for i in items]}
            )
            report["new_titles"] += [i["title"] for i in items if i["new"]]
        if not plan:
            report["notes"].append("No title in the history gave a full enough row; previous rows kept.")
        if dry_run:
            return report

        now = time.time()
        if plan:
            await self._drop_rows(user, "because")
            for position, (source, items) in enumerate(plan):
                row = SuggestionRow(
                    user_id=user, kind="because", position=position, created_at=now,
                    slug=f"because-{source['type']}-{source['tmdb_id']}",
                    title=f"Because you watched {source['title']}"[:255],
                    because_type=source["type"], because_title=source["title"][:255],
                    because_tmdb_id=source["tmdb_id"], source="nightly",
                )
                await self._save_row(row, items)
        self.db.add(
            SuggestionRun(
                user_id=user, created_at=now, ok=1, detail=f"{len(plan)} row(s)",
                sources=json.dumps([f"{s['type']}:{s['tmdb_id']}" for s, _ in plan]),
            )
        )
        old = await self.db.execute(
            select(SuggestionRun.id).where(SuggestionRun.user_id == user)
            .order_by(SuggestionRun.id.desc()).offset(RUNS_KEPT)
        )
        await self.db.execute(
            delete(SuggestionRun).where(SuggestionRun.id.in_(list(old.scalars().all())))
        )
        await self.db.commit()
        await self._settle_adds()
        report["stored"] = bool(plan)
        return report

    async def _plan(self, lookup, user, audience, today, report) -> List[tuple]:
        """[(source, [item, ...])] in display order."""
        view = await self._view(lookup, user)
        ages = await self._ages()
        used = set()
        for items in (await self._items([r.id for r in await self._user_rows(user, "ai")])).values():
            used |= {(i.type, i.tmdb_id) for i in items}
        allowance = (await self.allowance(user))["because"]
        promised = await self._promised(user)
        ordered = rules.order_sources(
            self._sources(view["history"], audience, ages, today),
            await self._nights_used(user, today),
        )
        chosen, plan, tried = [], [], set()
        while len(plan) < rules.ROWS[audience] and len(tried) < MAX_SOURCES_TRIED:
            source = rules.next_source(ordered, tried, chosen)
            if source is None:
                break
            tried.add(source["key"])
            if any(rules.same_franchise(source, c) for c in chosen):
                continue
            try:
                details = await self._details(source["type"], source["tmdb_id"])
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 404:
                    continue
                raise
            source = {**source, "genres": _genres(details),
                      "collection": (details.get("belongs_to_collection") or {}).get("id")}
            if any(rules.same_franchise(source, c) for c in chosen):
                continue
            if not rules.christmas_season(today) and rules.is_christmas("", details.get("overview")):
                continue
            if audience == "adults" and self._childrens(details, source["type"]):
                continue
            items = await self._fill(
                lookup, source, view, ages, used, audience, today, allowance, promised
            )
            if sum(1 for i in items if i["jellyfin_id"]) < rules.MIN_READY[audience]:
                continue
            allowance -= sum(1 for i in items if i["new"])
            used |= {(i["type"], i["tmdb_id"]) for i in items}
            promised |= {(i["type"], i["tmdb_id"]) for i in items if i["new"]}
            chosen.append(source)
            plan.append((source, items))
        report["sources_tried"] = len(tried)
        # Shown most recent first, whatever order they were settled in.
        plan.sort(key=lambda p: p[0]["last_watched"] or "", reverse=True)
        return plan

    async def _at_home(self, key: tuple, release_date, today) -> bool:
        """Is this film out for home viewing? Asks only about recent ones."""
        if key[0] != "movie" or checks.home_release_problem(release_date, None, today):
            return key[0] != "movie"
        if (today - checks.parse_date(release_date)).days > checks.RECENT_FILM_DAYS:
            return True
        releases = await self.tmdb.get_release_dates(key[1])
        return checks.home_release_problem(release_date, releases, today) is None

    async def _fill(self, lookup, source, view, ages, used, audience, today,
                    allowance, promised) -> List[Dict]:
        """The titles for one row, in the film database's order."""
        have, new = [], []
        for rank, c in enumerate(await self._recommended(source, RECOMMENDATION_PAGES)):
            key = c["key"]
            if key in view["seen"] or key in used:
                continue
            if not rules.christmas_season(today) and rules.is_christmas(c["title"], c["overview"]):
                continue
            if audience == "kids" and not rules.known_young(ages.get(key)):
                continue
            if audience == "adults" and (
                rules.GENRE_KIDS_TV in c["genres"]
                or not rules.fits_tone(source["genres"], c["genres"])
            ):
                continue
            item = {"type": key[0], "tmdb_id": key[1], "title": c["title"], "year": c["year"],
                    "copy_state": "", "jellyfin_id": None, "new": False, "rank": rank}
            in_library, jellyfin_id = await self._in_library(lookup, view, key)
            if in_library:
                # A profile's own age limit can hide a title the library has,
                # and the library can hold a fake of a film still in cinemas.
                if jellyfin_id in view["visible"] and await self._at_home(key, c["date"], today):
                    have.append({**item, "jellyfin_id": jellyfin_id})
            elif key in promised or rules.worth_adding(
                key[0], c["votes"], c["score"], audience
            ):
                new.append(item)

        accepted = []
        for item in new[:NEW_TRIED_PER_ROW]:
            if len(accepted) >= NEW_PER_ROW:
                break
            key = (item["type"], item["tmdb_id"])
            if key not in promised and allowance <= 0:
                continue
            age = ages.get(key)
            result = await self.check_item(
                {**item, "min_age": age.min_age if age else None,
                 "min_age_source": age.source if age else None},
                audience,
            )
            if not result["ok"] or result["item"]["tmdb_id"] != item["tmdb_id"]:
                continue
            item["copy_state"] = result["item"]["copy_state"]
            if key not in promised:
                item["new"] = True
                allowance -= 1
            accepted.append(item)
        have = have[: rules.ITEMS_PER_ROW - len(accepted)]
        return sorted(have + accepted, key=lambda i: i["rank"])

    async def _drop_rows(self, user: str, kind: str) -> None:
        ids = [r.id for r in await self._user_rows(user, kind)]
        if ids:
            await self.db.execute(delete(SuggestionItem).where(SuggestionItem.row_id.in_(ids)))
            await self.db.execute(delete(SuggestionRow).where(SuggestionRow.id.in_(ids)))

    async def _save_row(self, row: SuggestionRow, items: List[Dict]) -> None:
        """Store a row, and an allowance line for each title that is ``new``."""
        self.db.add(row)
        await self.db.flush()
        for position, i in enumerate(items):
            self.db.add(
                SuggestionItem(
                    row_id=row.id, position=position, type=i["type"], title=i["title"][:255],
                    year=i["year"], tmdb_id=i["tmdb_id"], copy_state=i["copy_state"],
                    jellyfin_id=i["jellyfin_id"],
                )
            )
            if i["new"]:
                self.db.add(
                    SuggestionAdd(
                        user_id=row.user_id, type=i["type"], tmdb_id=i["tmdb_id"],
                        title=i["title"][:255], kind=row.kind, state="queued",
                        created_at=row.created_at,
                    )
                )

    async def due(self, now: Optional[datetime.datetime] = None) -> List[str]:
        """Profiles whose nightly build has not happened yet. Worked out from
        the stored runs, so a restart at 03:30 only delays it."""
        now = now or datetime.datetime.now(datetime.timezone.utc)
        slot = rules.last_build_slot(now).timestamp()
        out = []
        for user in await self.profiles():
            found = await self.db.execute(
                select(SuggestionRun).where(
                    SuggestionRun.user_id == user, SuggestionRun.created_at >= slot
                )
            )
            runs = list(found.scalars().all())
            if any(r.ok for r in runs) or len(runs) >= MAX_FAILURES_PER_NIGHT:
                continue
            if runs and max(r.created_at for r in runs) > now.timestamp() - 3600:
                continue  # give whatever is down an hour
            out.append(user)
        return out

    # ----------------------------------------------------------- weekly job

    async def brief(self, user: str) -> Dict:
        """What the weekly job needs to know about one profile."""
        audience = await self._audience(user)
        await self.harvest_ages()
        lookup = await self._open_lookup()
        try:
            view = await self._view(lookup, user)
            ages = await self._ages()

            def describe(h):
                out = {k: h[k] for k in ("type", "title", "year", "tmdb_id", "last_watched")}
                out.update(
                    times_watched=h["times"], favourite=h["favourite"], finished=h["played"] > 0
                )
                if h["type"] == "series":
                    out["episodes_watched"] = h["played"]
                if audience == "kids":
                    age = ages.get(h["key"])
                    out["min_age"] = age.min_age if age and age.known else None
                return out

            history = sorted(view["history"], key=lambda h: h["last_watched"] or "", reverse=True)
            out = {
                "user": user,
                "audience": audience,
                "watched": [describe(h) for h in history if h["started"]],
                "favourites_not_watched": [describe(h) for h in history if not h["started"]],
                "rows": (await self.active(user))["rows"],
                "new_titles_per_week": int(
                    await self.settings.get("suggestion_new_per_week", rules.NEW_PER_WEEK)
                ),
                "new_titles_left": (await self.allowance(user))["ai"],
            }
            if audience == "kids":
                needed = await self._ages_needed(lookup, view, ages)
                out["ages_needed_total"] = len(needed)
                out["ages_needed"] = needed[:AGES_NEEDED_MAX]
            return out
        finally:
            if self.lookup is None:
                await lookup.close()

    async def _ages_needed(self, lookup, view: Dict, ages: Dict) -> List[Dict]:
        """Titles held back from the kids rows only because nobody has looked
        their age up, most useful first."""
        today = checks.brisbane_today()
        retry = time.time() - AGE_RETRY_DAYS * 86400

        def unknown(key):
            age = ages.get(key)
            if age is None:
                return True
            if age.known:
                return False
            # An estimate is worth a proper look now; a blank only later.
            return age.min_age is not None or age.updated_at < retry

        def in_season(title, overview=""):
            return rules.christmas_season(today) or not rules.is_christmas(title, overview)

        watched = sorted(
            (h for h in view["history"]
             if h["played"] >= (rules.MIN_EPISODES if h["type"] == "series" else 1)
             and in_season(h["title"])),
            key=lambda h: h["last_watched"] or "", reverse=True,
        )
        sources, bases = [], []
        for h in watched[:40]:
            age = ages.get(h["key"])
            if age is not None and age.known and not rules.known_young(age):
                continue
            try:
                details = await self._details(h["type"], h["tmdb_id"])
            except httpx.HTTPStatusError:
                continue
            if not (_genres(details) & rules.CHILD_GENRES) or not in_season("", details.get("overview")):
                continue  # a grown-up's film on her profile
            bases.append(h)
            if unknown(h["key"]):
                sources.append(
                    {"type": h["type"], "title": h["title"], "year": h["year"],
                     "tmdb_id": h["tmdb_id"], "why": "watched", "in_library": True}
                )
        votes, found = Counter(), {}
        for h in bases[:15]:
            for c in await self._recommended(h, 2):
                key = c["key"]
                if (key in view["seen"] or not unknown(key) or not c["genres"] & rules.CHILD_GENRES
                        or not in_season(c["title"], c["overview"])):
                    continue
                votes[key] += 1
                found[key] = c
        candidates = []
        for key, count in votes.items():
            in_library, jellyfin_id = await self._in_library(lookup, view, key)
            if in_library and jellyfin_id not in view["visible"]:
                continue
            c = found[key]
            if not in_library and not rules.worth_adding(key[0], c["votes"], c["score"], "kids"):
                continue
            candidates.append(
                ((not in_library, -count,
                  key[0] == "series" and rules.GENRE_KIDS_TV not in c["genres"], -c["votes"]),
                 {"type": key[0], "title": c["title"], "year": c["year"], "tmdb_id": key[1],
                  "why": "could be suggested", "in_library": in_library})
            )
        candidates.sort(key=lambda c: c[0])
        return sources + [c for _, c in candidates]

    async def submit_suggestions(self, body, source: str = "draft") -> Dict:
        """Check the weekly picks and store each profile's "ai" rows.

        A profile sends either one row ({"title", "reason", "items"}) or several
        ({"rows": [{"id", "title", "reason", "items"}, ...]}), in display order."""
        wanted = body.get("profiles") if isinstance(body, dict) else None
        if not isinstance(wanted, dict) or not wanted:
            raise DraftError('expected {"profiles": {"<user id>": {"title": ..., "items": [...]}}}')
        profiles, plan = await self.profiles(), {}
        for name, row in wanted.items():
            user = rules.user_key(name)
            if user not in profiles:
                raise DraftError(f"unknown profile {str(name)[:40]!r}")
            sent = row.get("rows") if isinstance(row, dict) and "rows" in row else [row]
            if not isinstance(sent, list) or not sent or len(sent) > rules.AI_ROWS:
                raise DraftError(f"profile {user} needs 1 to {rules.AI_ROWS} rows")
            for r in sent:
                if not isinstance(r, dict) or not isinstance(r.get("items"), list) or not r["items"]:
                    raise DraftError(f"profile {user} has a row with no items list")
            plan[user] = sent
        await self.harvest_ages()
        await self._settle_adds()
        report = {"stored": False, "profiles": {}, "notes": []}
        lookup = None
        try:
            lookup = await self._open_lookup()
            for user, sent in plan.items():
                try:
                    rep = await self._draft_rows(lookup, user, profiles[user], sent, source)
                except Exception as e:
                    await self.db.rollback()
                    detail = f"{type(e).__name__}: {e}"[:300]
                    log_service.warning(f"Suggestions: draft failed for a profile: {detail}")
                    rep = {"stored": False, "kept": [], "dropped": [],
                           "notes": [f"Not stored: {detail}. The previous row was kept."]}
                report["profiles"][user] = rep
        finally:
            if lookup is not None and self.lookup is None:
                await lookup.close()
        reports = report["profiles"].values()
        report["stored"] = all(r["stored"] for r in reports)
        report["totals"] = {
            "kept": sum(len(r["kept"]) for r in reports),
            "dropped": sum(len(r["dropped"]) for r in reports),
        }
        return report

    async def _draft_rows(self, lookup, user, audience, sent, source) -> Dict:
        view = await self._view(lookup, user)
        ages = await self._ages()
        semaphore = asyncio.Semaphore(CHECK_CONCURRENCY)

        async def run(raw):
            if not isinstance(raw, dict):
                return {"ok": False, "reason": "not an item"}
            if raw.get("type") not in ("movie", "series"):
                return {"ok": False, "reason": "type must be movie or series"}
            if audience == "kids":
                given = rules.clean_age(raw.get("min_age"))
                stored = ages.get((raw["type"], raw.get("tmdb_id")))
                if given is None and raw.get("min_age") is not None:
                    return {"ok": False, "reason": "kids age check: not a believable age"}
                if given is None and stored is not None and stored.known:
                    raw = {**raw, "min_age": stored.min_age, "min_age_source": stored.source}
                elif given is not None and not rules.is_review(raw.get("min_age_source")) and not (
                    stored is not None and stored.known
                ):
                    return {"ok": False, "reason": "kids age check: the age does not come from a review"}
            async with semaphore:
                try:
                    result = await self.check_item(raw, audience)
                except Exception as e:
                    return {"ok": False, "reason": f"check failed ({type(e).__name__})"}
            if audience == "kids" and given is None and result["ok"]:
                # The age came from our own store under the id in the draft; if
                # that id was wrong, it is some other title's age.
                if result["item"]["tmdb_id"] != raw["tmdb_id"]:
                    return {"ok": False, "reason": "kids age check: no age for this title"}
            return result

        # Every row's titles together: one allowance and no title twice.
        raws = [(n, raw) for n, r in enumerate(sent) for raw in r["items"]]
        results = await asyncio.gather(*(run(raw) for _, raw in raws))
        misses = sum(1 for r in results if r.get("copy_miss"))
        checked = misses + sum(1 for r in results if r["ok"])
        promised = await self._promised(user)
        left = (await self.allowance(user))["ai"]
        rows, kept, dropped, taken = [[] for _ in sent], [], [], set()

        for (n, raw), result in zip(raws, results):
            items = rows[n]

            def drop(reason):
                dropped.append(
                    {"title": raw.get("title") if isinstance(raw, dict) else None,
                     "reason": reason, "row": n}
                )

            if not result["ok"]:
                drop(result["reason"])
                continue
            item = result["item"]
            key = (item["type"], item["tmdb_id"])
            if audience == "kids":
                age = self._put_age(
                    ages, key, item["title"], item["min_age"], item["min_age_source"], False
                )
                if not rules.known_young(age):
                    drop(f"kids age check: the age on record is {age.min_age:g} ({age.source})")
                    continue
            if key in taken:
                drop("already in one of these rows")
                continue
            if key in view["seen"]:
                drop("already watched or started")
                continue
            if len(items) >= checks.MAX_ITEMS_PER_ROW:
                drop(f"row already has {checks.MAX_ITEMS_PER_ROW} titles")
                continue
            in_library, jellyfin_id = await self._in_library(lookup, view, key)
            if jellyfin_id and jellyfin_id not in view["visible"]:
                drop("hidden from this profile by its own age limit in Jellyfin")
                continue
            new = not in_library and key not in promised
            if new and left <= 0:
                drop("not in the library, and this week's allowance of new titles is used up")
                continue
            left -= 1 if new else 0
            taken.add(key)
            items.append({**item, "jellyfin_id": jellyfin_id, "new": new})
            notes = result["notes"] + ([] if in_library else ["new to the library"])
            kept.append(
                {k: v for k, v in {**item, "notes": notes, "row": n}.items()
                 if v not in (None, [], "")}
            )
        # Ages the job looked up are worth keeping even when the row is not.
        await self.db.commit()

        titles = [str(r.get("title") or "Picked for You").strip()[:255] for r in sent]
        good = [n for n, items in enumerate(rows) if len(items) >= MIN_AI_ITEMS]
        rep = {"stored": False, "title": titles[0],
               "rows": [{"title": titles[n], "kept": len(rows[n]), "stored": False}
                        for n in range(len(sent))],
               "kept": kept, "dropped": dropped, "notes": []}
        if checked >= COPY_OUTAGE_MIN_ITEMS and misses / checked > COPY_OUTAGE_SHARE:
            rep["notes"].append(
                f"Not stored: {misses} of {checked} titles had no playable copy, which means "
                f"the copy sources are not answering. The previous row was kept."
            )
        elif not good:
            rep["notes"].append(
                f"Not stored: no row had {MIN_AI_ITEMS} titles that passed the checks. "
                f"The previous rows were kept."
            )
        else:
            await self._drop_rows(user, "ai")
            taken = {(i["type"], i["tmdb_id"]) for n in good for i in rows[n]}
            # No title twice on one screen: the weekly pick wins.
            for old in (await self._items(
                [r.id for r in await self._user_rows(user, "because")]
            )).values():
                for i in old:
                    if (i.type, i.tmdb_id) in taken:
                        await self.db.delete(i)
            now, slugs = time.time(), set()
            for n in good:
                slug = "picked-" + checks.slugify(str(sent[n].get("id") or titles[n]))
                if titles[n] == "Picked for You":
                    slug = "picked-for-you"
                # The TV app keys rows on this, so never the same one twice.
                slug = slug if slug not in slugs else f"{slug}-{n}"
                slugs.add(slug)
                await self._save_row(
                    SuggestionRow(
                        user_id=user, kind="ai", position=n, slug=slug, title=titles[n],
                        reason=str(sent[n].get("reason") or "").strip() or None,
                        source=source, created_at=now,
                    ),
                    rows[n],
                )
                rep["rows"][n]["stored"] = True
            await self.db.commit()
            await self._settle_adds()
            rep["stored"] = True
        rep["new_titles"] = (
            sum(1 for n in good for i in rows[n] if i["new"]) if rep["stored"] else 0
        )
        rep["new_titles_left"] = (await self.allowance(user))["ai"]
        return rep
