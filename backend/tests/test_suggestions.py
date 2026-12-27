"""Personal suggestions: what may and may not appear in a profile's rows.

Locked down here:
* a title counts once however often it was replayed; episodes count for the show;
* watched and started titles are never suggested, and nothing appears twice
  across a profile's rows;
* the weekly cap on new titles holds across restarts and is enforced again at
  the moment of adding;
* kids: no age, or an age that is an estimate, keeps a title out, both as a
  suggestion and as the title a row is based on;
* Jellyfin or the film database failing leaves the previous rows in place;
* a profile that is not set up gets no rows;
* the themed rows are untouched by any of it.

Everything outside is faked; the database is a real temporary SQLite file and
the Jellyfin history code runs for real against canned replies. Titles invented.

Run on its own (other test files stub the backend package):
  pytest backend/tests/test_suggestions.py -q --asyncio-mode=auto
"""

import datetime
import os
import tempfile
import time

os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///" + tempfile.mkdtemp() + "/t.db"

import httpx  # noqa: E402
import pytest  # noqa: E402
from sqlalchemy import select  # noqa: E402

from backend import database  # noqa: E402
from backend.models.library_item import LibraryItem  # noqa: E402
from backend.models.suggestion import (  # noqa: E402
    SuggestionAdd, SuggestionAge, SuggestionItem, SuggestionRow, SuggestionRun,
)
from backend.models.theme import ThemeCatalogue, ThemeItem, ThemeRow  # noqa: E402
from backend.services import suggestion_checks as rules  # noqa: E402
from backend.services.jellyfin_lookup import JellyfinLookup  # noqa: E402
from backend.services import suggestion_service  # noqa: E402
from backend.services.suggestion_service import DraftError, SuggestionService  # noqa: E402
from backend.services.theme_service import ThemeService  # noqa: E402

GROWNUP = "a" * 32
CHILD = "b" * 32
JULY = datetime.date(2026, 7, 10)
REVIEW = "Common Sense Media age 5+, looked up 1 Jan"


# ------------------------------------------------------------------- the fakes
# Film N is "Film word" with film database id N and Jellyfin id mN; show N is sN.

WORDS = ["amber", "birch", "cedar", "delta", "ember", "fjord", "grove", "heron", "inlet",
         "jetty", "kayak", "lotus", "maple", "noble", "ocean", "pearl", "quilt", "raven",
         "slate", "tiger", "umber", "vivid", "wheat", "xenon", "yacht", "zebra"]


def name(n, kind="movie"):
    word = WORDS[n % 26] + WORDS[(n // 26) % 26]
    return f"{word.title()} {'Film' if kind == 'movie' else 'Show'}"


class World:
    """Jellyfin, the film database and the copy sources in one place."""

    def __init__(self):
        self.library = set()       # ("movie"|"series", id) that Jellyfin has
        self.hidden = set()        # hidden from CHILD by her age limit
        self.played = {}           # user -> [jellyfin items]
        self.resumable = {}
        self.favourites = {}
        self.recommends = {}       # ("movie"|"tv", id) -> [(kind, id), ...]
        self.details = {}          # (kind, id) -> extra fields
        self.jellyfin_up = True
        self.tmdb_up = True
        self.no_copy = set()
        self.home = {}             # film id -> home releases
        self.requests = []

    # -- Jellyfin over (fake) http
    def handler(self, request):
        self.requests.append(request)
        if not self.jellyfin_up:
            return httpx.Response(500)
        q = request.url.params
        if request.url.path == "/Users":
            return httpx.Response(200, json=[
                {"Id": GROWNUP, "Policy": {"IsAdministrator": True}},
                {"Id": CHILD, "Policy": {"IsAdministrator": True, "MaxParentalRating": 15}},
            ])
        kinds, user = q["IncludeItemTypes"], q["userId"]
        if not q.get("Filters"):
            keys = sorted(self.library - (self.hidden if user == CHILD else set()))
            return httpx.Response(200, json={"Items": [
                {"Id": f"{k[0]}{n}", "Type": "Movie" if k == "movie" else "Series",
                 "Name": name(n, k), "ProductionYear": 2015, "ProviderIds": {"Tmdb": str(n)}}
                for k, n in keys]})
        source = {"IsPlayed": self.played, "IsResumable": self.resumable,
                  "IsFavorite": self.favourites}[q["Filters"]]
        wanted = [i for i in source.get(user, []) if i["Type"] in kinds.split(",")]
        start = int(q["StartIndex"])
        return httpx.Response(200, json={"Items": wanted[start:start + int(q["Limit"])]})

    def lookup(self):
        return JellyfinLookup(
            "http://jf", "k", client=httpx.AsyncClient(transport=httpx.MockTransport(self.handler)))

    def watch_film(self, user, n, day, times=1, state="played"):
        self.library.add(("movie", n))
        getattr(self, state).setdefault(user, []).append(
            {"Id": f"m{n}", "Type": "Movie",
             "UserData": {"PlayCount": times, "LastPlayedDate": f"2026-07-{day:02d}T10:00:00Z"}})

    def watch_show(self, user, n, day, episodes=3, times=1, state="played"):
        self.library.add(("series", n))
        for e in range(episodes):
            getattr(self, state).setdefault(user, []).append(
                {"Id": f"s{n}e{e}{state}", "SeriesId": f"s{n}", "Type": "Episode",
                 "UserData": {"PlayCount": times, "LastPlayedDate": f"2026-07-{day:02d}T1{e % 10}:00:00Z"}})

    # -- the film database
    def _record(self, kind, n):
        if not self.tmdb_up:
            raise httpx.ConnectError("down")
        base = ({"id": n, "title": name(n), "release_date": "2015-05-05"} if kind == "movie"
                else {"id": n, "name": name(n, "series"), "first_air_date": "2015-05-05"})
        return {**base, "vote_count": 900, "vote_average": 7.5, **self.details.get((kind, n), {})}

    async def get_movie_details(self, n):
        return self._record("movie", n)

    async def get_tv_details(self, n):
        return self._record("series", n)

    async def get_recommendations(self, n, media_type, page=1):
        if not self.tmdb_up:
            raise httpx.ConnectError("down")
        kind = "movie" if media_type == "movie" else "series"
        return {"total_pages": 1, "results": [
            self._record(kind, i) for i in self.recommends.get((media_type, n), [])]}

    async def search_movies(self, query, page=1):
        return {"results": []}

    search_tv = search_movies

    async def get_release_dates(self, n):
        return {"results": [{"release_dates": [
            {"type": 3, "release_date": "2026-07-01"}, *self.home.get(n, [])]}]}

    async def get_imdb_id(self, n, media_type):
        return f"tt{n}"

    # -- the copy check
    async def check(self, media_type, imdb_id, title, year=None, season=None, episode=None):
        return ("none", "no copy found") if title in self.no_copy else ("cached", "1")


class Settings:
    def __init__(self, **values):
        self.values = {"suggestion_profiles": {GROWNUP: "adults", CHILD: "kids"}, **values}

    async def get(self, key, default=None):
        return self.values.get(key, default)


class Library:
    def __init__(self, db):
        self.db, self.added = db, []

    async def add_to_library(self, tmdb_id, media_type, quality_versions, user_id=1, added_via=""):
        self.added.append((media_type, tmdb_id, added_via))
        self.db.add(LibraryItem(tmdb_id=tmdb_id, media_type=media_type, title="x",
                                folder_path=f"/lib/{media_type}{tmdb_id}"))
        await self.db.commit()


@pytest.fixture
async def db():
    async with database.engine.begin() as c:
        await c.run_sync(database.Base.metadata.drop_all)
    await database.init_db()
    async with database.AsyncSessionLocal() as session:
        yield session


@pytest.fixture
def world():
    return World()


@pytest.fixture(autouse=True)
def small_numbers(monkeypatch):
    """The tests are about the rules, not today's tuning, so the row counts and
    allowances are fixed here at sizes the little test world can fill."""
    monkeypatch.setattr(rules, "ROWS", {"adults": 3, "kids": 3})
    monkeypatch.setattr(rules, "ITEMS_PER_ROW", 20)
    monkeypatch.setattr(rules, "NEW_PER_WEEK", 10)
    monkeypatch.setattr(rules, "BECAUSE_NEW_PER_WEEK", 4)
    monkeypatch.setattr(suggestion_service, "AGES_NEEDED_MAX", 60)


def service(db, world, **settings):
    """A brand new service each time, as after a restart."""
    return SuggestionService(db, world, Settings(**settings), copy_checker=world, lookup=world.lookup())


def in_library(world, *ids, kind="movie"):
    world.library |= {(kind, n) for n in ids}


async def ages(db, *entries):
    for kind, n, age, source in entries:
        db.add(SuggestionAge(type=kind, tmdb_id=n, title="t", min_age=age, source=source,
                             known=1 if rules.is_review(source) else 0, updated_at=time.time()))
    await db.commit()


async def rows(db, world, user=GROWNUP, **settings):
    return (await service(db, world, **settings).active(user))["rows"]


def ids(row):
    return [i["tmdb_id"] for i in row["items"]]


async def adds(db, **where):
    found = (await db.execute(select(SuggestionAdd))).scalars().all()
    return [a for a in found if all(getattr(a, k) == v for k, v in where.items())]


# ------------------------------------------------------------------ pure rules


def test_user_id_forms():
    dashed = "0123ABCD-0319-4AA6-A228-3A80457D65F0"
    assert rules.user_key(dashed) == "0123abcd03194aa6a2283a80457d65f0"
    assert rules.user_key("a" * 32) == "a" * 32
    for bad in ("", None, "a" * 31, "g" * 32, "a" * 33, "aaaa-" + "a" * 28, "a" * 32 + "\n/x"):
        assert rules.user_key(bad) is None


def test_profiles_setting_ignores_nonsense():
    assert rules.profiles({GROWNUP: "adults", CHILD: "babies", "someone": "kids"}) == {GROWNUP: "adults"}
    assert rules.profiles(None) == rules.profiles("adults") == {}


def test_what_counts_as_a_review():
    for ok in (REVIEW, "Common Sense Media age 3+, looked up 23 Dec 2026 (the show)",
               "Australian Council on Children and the Media: not suitable under 6"):
        assert rules.is_review(ok)
    for no in ("", None, "my own estimate", "Common Sense Media ages, not looked up",
               "assistant's recollection of Common Sense Media ages",
               "Australian classification G, no frightening content noted", "rated PG"):
        assert not rules.is_review(no)


def test_believable_ages():
    assert rules.clean_age(5) == 5 and rules.clean_age("6") == 6 and rules.clean_age(0) == 0
    for bad in (None, True, "PG", float("nan"), float("inf"), -1, 99):
        assert rules.clean_age(bad) is None


def test_christmas_only_in_season():
    d = datetime.date
    assert rules.christmas_season(d(2026, 11, 1)) and rules.christmas_season(d(2026, 12, 26))
    assert not rules.christmas_season(d(2026, 12, 27)) and not rules.christmas_season(d(2027, 1, 5))
    for title in ("The Grinch", "The Santa Clause", "Last Christmas", "Elf", "Noelle"):
        assert rules.is_christmas(title), title
    assert rules.is_christmas("The Night Before", "Friends on Christmas Eve.")
    assert not rules.is_christmas("Lords of Dogtown", "Skaters in Santa Monica, led by Noel.")
    assert not rules.is_christmas("Self/less", "A dying man.")


def test_near_duplicates():
    def same(a, b, ca=None, cb=None):
        return rules.same_franchise({"title": a, "collection": ca}, {"title": b, "collection": cb})
    assert same("Harry Potter", "Harry Potter and the Goblet of Fire")
    assert same("Barbie: Mermaid Power", "Barbie Presents: Thumbelina")
    assert same("The Grinch", "Grinch")
    assert same("Quantum", "Skyfall", 645, 645)
    assert not same("The Boys", "The Rookie")
    assert not same("Home Again", "Home Alone")
    assert not same("Quantum", "Skyfall", 645, 646)


def test_allowance():
    now = time.time()

    def add(kind, state="added", days=1.0):
        return SuggestionAdd(kind=kind, state=state, created_at=now - days * 86400)
    assert rules.allowance_left([], now, 10, 4) == {"ai": 10, "because": 4}
    assert rules.allowance_left([add("because")] * 4, now, 10, 4) == {"ai": 6, "because": 0}
    assert rules.allowance_left([add("ai")] * 9, now, 10, 4) == {"ai": 1, "because": 1}
    assert rules.allowance_left([add("ai")] * 12, now, 10, 4) == {"ai": 0, "because": 0}
    assert rules.allowance_left([add("ai", "queued")] * 10, now, 10, 4)["ai"] == 0
    assert rules.allowance_left([add("ai", "failed"), add("ai", "released")], now, 10, 4)["ai"] == 10
    # The weekly job a few minutes early still gets its new week.
    assert rules.allowance_left([add("ai", days=6.99)] * 10, now, 10, 4)["ai"] == 10
    assert rules.allowance_left([add("ai", days=6.0)] * 10, now, 10, 4)["ai"] == 0


def test_build_slot_is_half_past_three_in_brisbane():
    utc = datetime.timezone.utc
    slot = rules.last_build_slot(datetime.datetime(2026, 7, 10, 17, 29, tzinfo=utc))
    assert slot.astimezone(utc) == datetime.datetime(2026, 7, 9, 17, 30, tzinfo=utc)
    slot = rules.last_build_slot(datetime.datetime(2026, 7, 10, 17, 30, tzinfo=utc))
    assert slot.astimezone(utc) == datetime.datetime(2026, 7, 10, 17, 30, tzinfo=utc)


# ------------------------------------------------------------- reading history


async def test_history_counts_a_replayed_title_once_and_pages(world, monkeypatch):
    monkeypatch.setattr(JellyfinLookup, "HISTORY_PAGE", 4)
    world.watch_show(GROWNUP, 1, day=3, episodes=9, times=5)
    world.watch_film(GROWNUP, 2, day=5, times=40)
    world.watch_film(GROWNUP, 3, day=6, state="resumable")
    world.favourites[GROWNUP] = [{"Id": "s7", "Type": "Series"}]
    lookup = world.lookup()
    history = await lookup.history(GROWNUP)
    assert set(history) == {"s1", "m2", "m3", "s7"}
    assert history["s1"]["played"] == 9 and history["s1"]["times"] == 45
    assert history["m2"]["played"] == 1 and history["m2"]["times"] == 40
    assert history["m3"] == {"played": 0, "started": True, "times": 1, "favourite": False,
                             "last_watched": "2026-07-06T10:00:00Z"}
    assert history["s7"]["favourite"] and not history["s7"]["started"]
    # Never the played state of a series: it takes Jellyfin 9-19 s.
    for r in world.requests:
        q = r.url.params
        assert r.method == "GET"
        if "Series" in q["IncludeItemTypes"]:
            assert q["Filters"] == "IsFavorite" and q["EnableUserData"] == "false"


async def test_a_heavily_replayed_title_gets_no_priority(db, world):
    # Film 1 was replayed 200 times but longest ago; four others are newer.
    world.watch_film(GROWNUP, 1, day=1, times=200)
    for n, day in ((2, 9), (3, 8), (4, 7)):
        world.watch_film(GROWNUP, n, day=day)
    for n in (1, 2, 3, 4):
        pool = range(n * 100, n * 100 + 10)
        in_library(world, *pool)
        world.recommends[("movie", n)] = list(pool)
    await service(db, world).build(GROWNUP, today=JULY)
    assert [r["because"]["tmdb_id"] for r in await rows(db, world)] == [2, 3, 4]


# -------------------------------------------------------------- the nightly rows


def big_world(world, user=GROWNUP):
    """One film and two shows watched, each with plenty to recommend."""
    world.watch_film(user, 1, day=9)
    world.watch_show(user, 2, day=8)
    world.watch_show(user, 3, day=7)
    in_library(world, *range(100, 130))
    in_library(world, *range(200, 230), kind="series")
    world.recommends[("movie", 1)] = list(range(100, 130))
    world.recommends[("tv", 2)] = list(range(200, 215))
    world.recommends[("tv", 3)] = list(range(205, 230))


async def test_rows_mix_films_and_shows_in_the_contract_shape(db, world):
    big_world(world)
    report = await service(db, world).build(GROWNUP, today=JULY)
    assert report["stored"]
    out = await service(db, world).active(GROWNUP)
    assert out["user"] == GROWNUP and out["audience"] == "adults"
    first = out["rows"][0]
    assert first["id"] == "because-movie-1" and first["kind"] == "because"
    assert first["title"] == f"Because you watched {name(1)}" and first["reason"] is None
    assert first["because"] == {"type": "movie", "title": name(1), "tmdb_id": 1}
    assert len(first["items"]) == 20
    assert first["items"][0] == {"type": "movie", "title": name(100), "year": 2015,
                                 "tmdb_id": 100, "jellyfin_id": "m100", "ready": True}
    assert [r["because"]["type"] for r in out["rows"]] == ["movie", "series", "series"]


async def test_watched_and_started_titles_and_repeats_are_left_out(db, world):
    big_world(world)
    world.watch_film(GROWNUP, 100, day=1)
    world.watch_film(GROWNUP, 101, day=1, state="resumable")
    world.watch_show(GROWNUP, 200, day=1, episodes=1)
    world.watch_show(GROWNUP, 201, day=1, episodes=1, state="resumable")
    world.recommends[("movie", 1)].insert(0, 1)  # the source itself
    await service(db, world).build(GROWNUP, today=JULY)
    out = await rows(db, world)
    shown = [(i["type"], i["tmdb_id"]) for r in out for i in r["items"]]
    assert len(shown) == len(set(shown)) and len(out) == 3
    assert not {("movie", 1), ("movie", 100), ("movie", 101),
                ("series", 200), ("series", 201)} & set(shown)


async def test_near_duplicate_sources_do_not_both_get_a_row(db, world):
    big_world(world)
    world.details[("series", 2)] = {"belongs_to_collection": {"id": 5}}
    world.details[("series", 3)] = {"belongs_to_collection": {"id": 5}}
    await service(db, world).build(GROWNUP, today=JULY)
    assert [r["because"]["tmdb_id"] for r in await rows(db, world)] == [1, 2]


async def test_sources_rotate_after_a_few_nights(db, world):
    for n in range(1, 7):
        world.watch_film(GROWNUP, n, day=10 - n)
        pool = range(n * 100, n * 100 + 10)
        in_library(world, *pool)
        world.recommends[("movie", n)] = list(pool)
    seen = []
    for night in range(5):
        await service(db, world).build(GROWNUP)
        seen.append([r["because"]["tmdb_id"] for r in await rows(db, world)])
        for run in (await db.execute(select(SuggestionRun))).scalars().all():
            run.created_at -= 86400  # a night passes
        await db.commit()
    assert seen == [[1, 2, 3]] * 4 + [[4, 5, 6]]


async def test_childrens_titles_on_a_parents_profile_do_not_start_a_row(db, world):
    big_world(world)
    world.details[("series", 2)] = {"genres": [{"id": 10762}]}
    await ages(db, ("movie", 1, 4, REVIEW))
    await service(db, world).build(GROWNUP, today=JULY)
    assert [r["because"]["tmdb_id"] for r in await rows(db, world)] == [3]


async def test_christmas_titles_stay_out_of_season(db, world):
    big_world(world)
    world.details[("movie", 100)] = {"overview": "It is Christmas Eve."}
    world.details[("series", 2)] = {"overview": "A Christmas market."}
    await service(db, world).build(GROWNUP, today=JULY)
    out = await rows(db, world)
    assert [r["because"]["tmdb_id"] for r in out] == [1, 3] and 100 not in ids(out[0])
    await service(db, world).build(GROWNUP, today=datetime.date(2026, 12, 20))
    out = await rows(db, world)
    assert [r["because"]["tmdb_id"] for r in out] == [1, 2, 3] and 100 in ids(out[0])


async def test_a_film_still_in_cinemas_is_not_suggested_though_the_library_has_it(db, world):
    big_world(world)
    for n in (100, 101):
        world.details[("movie", n)] = {"release_date": "2026-07-01"}
    world.home[101] = [{"type": 4, "release_date": "2026-07-08"}]
    await service(db, world).build(GROWNUP, today=JULY)
    shown = ids((await rows(db, world))[0])
    assert 100 not in shown and 101 in shown


def test_comedy_and_horror_keep_their_tone():
    comedy, drama, horror, action = 35, 18, 27, 28
    assert not rules.fits_tone({comedy, action}, {action})
    assert rules.fits_tone({comedy, action}, {comedy})
    assert rules.fits_tone({comedy, drama}, {drama})  # a police show with jokes
    assert not rules.fits_tone({horror}, {drama}) and rules.fits_tone({drama}, {action})


# -------------------------------------------------------------- the weekly cap


def world_with_new(world):
    """Four films watched, each recommending ten owned and six new titles."""
    for n in range(1, 5):
        world.watch_film(GROWNUP, n, day=10 - n)
        owned, new = range(n * 100, n * 100 + 10), range(n * 100 + 50, n * 100 + 56)
        in_library(world, *owned)
        world.recommends[("movie", n)] = list(owned) + list(new)


async def test_weekly_cap_survives_restarts(db, world):
    world_with_new(world)
    for _ in range(5):  # five nights, a new service each time
        await service(db, world).build(GROWNUP, today=JULY)
        library = Library(db)
        await service(db, world).add_missing(library, 50)
        for _, n, _ in library.added:
            world.library.add(("movie", n))
    assert len(await adds(db, state="added")) == rules.BECAUSE_NEW_PER_WEEK
    # The nightly rows leave the rest for the weekly pick, which stops at ten.
    picks = {"title": "Picked for You", "items": [
        {"type": "movie", "title": name(n), "tmdb_id": n} for n in range(500, 520)]}
    rep = (await service(db, world).submit_suggestions({"profiles": {GROWNUP: picks}}))["profiles"][GROWNUP]
    assert len(rep["kept"]) == 6 and rep["new_titles"] == 6 and rep["new_titles_left"] == 0
    assert "allowance" in rep["dropped"][0]["reason"]
    again = (await service(db, world).submit_suggestions({"profiles": {GROWNUP: {"items": [
        {"type": "movie", "title": name(n), "tmdb_id": n} for n in range(600, 610)]}}}))
    assert not again["stored"]
    assert len([a for a in await adds(db) if a.state in ("queued", "added")]) == 10


async def test_nothing_is_added_without_an_allowance_line(db, world):
    world_with_new(world)
    await service(db, world).build(GROWNUP, today=JULY)
    assert len(await service(db, world).pending_adds()) == 4
    first, *others = await adds(db)
    for a in others:
        await db.delete(a)
    await db.commit()
    assert [i.tmdb_id for i in await service(db, world).pending_adds()] == [first.tmdb_id]
    await db.delete(first)
    await db.commit()
    assert await service(db, world).pending_adds() == []


async def test_new_titles_need_a_copy_and_a_decent_score(db, world):
    world_with_new(world)
    world.no_copy = {name(150)}
    world.details[("movie", 151)] = {"vote_count": 3}
    report = await service(db, world).build(GROWNUP, today=JULY)
    assert name(152) in report["new_titles"]
    assert not {name(150), name(151)} & set(report["new_titles"])


async def test_a_title_dropped_before_it_was_added_gives_its_allowance_back(db, world):
    world_with_new(world)
    await service(db, world).build(GROWNUP, today=JULY)
    for n in range(1, 5):
        world.recommends[("movie", n)] = world.recommends[("movie", n)][:10]
    await service(db, world).build(GROWNUP, today=JULY)
    assert {a.state for a in await adds(db)} == {"released"}
    assert (await service(db, world).allowance(GROWNUP))["because"] == 4


async def test_adding_is_marked_and_the_title_becomes_ready(db, world):
    world_with_new(world)
    await service(db, world).build(GROWNUP, today=JULY)
    library = Library(db)
    await service(db, world).add_missing(library, 2)
    assert len(library.added) == 2 and {a[2] for a in library.added} == {"suggestions"}
    assert await service(db, world).needs_ids()
    world.library |= {("movie", n) for _, n, _ in library.added}
    await service(db, world).reconcile()
    assert not await service(db, world).needs_ids()
    ready = {i["tmdb_id"] for r in await rows(db, world) for i in r["items"] if i["ready"]}
    assert {n for _, n, _ in library.added} <= ready


# ------------------------------------------------------------------ kids ages


async def test_kids_rows_need_a_known_age_for_the_source_and_every_title(db, world):
    big_world(world, CHILD)
    await ages(
        db, ("movie", 1, 5, REVIEW), ("series", 2, 5, "my own estimate"),
        *[("movie", n, 4, REVIEW) for n in range(100, 108)],
        ("movie", 108, 4, "estimated from the trailer"), ("movie", 109, 9, REVIEW),
        *[("series", n, 4, REVIEW) for n in range(200, 230)],
    )
    world.hidden = {("movie", 100)}
    await service(db, world).build(CHILD, today=JULY)
    out = await rows(db, world, CHILD)
    # Show 2 has only an estimate and show 3 no age at all: no row for either.
    assert [r["because"]["tmdb_id"] for r in out] == [1]
    # 108 estimate, 109 too old, 110+ unknown, 100 hidden by her age limit.
    assert ids(out[0]) == list(range(101, 108))
    # Not merely hidden on the way out: they were never stored.
    stored = (await db.execute(select(SuggestionItem.tmdb_id))).scalars().all()
    assert sorted(stored) == list(range(101, 108))


async def test_an_age_corrected_upwards_takes_the_title_off_at_once(db, world):
    big_world(world, CHILD)
    await ages(db, ("movie", 1, 5, REVIEW), *[("movie", n, 4, REVIEW) for n in range(100, 108)])
    await service(db, world).build(CHILD, today=JULY)
    reply = await service(db, world).submit_ages({"ages": [
        {"type": "movie", "tmdb_id": 101, "title": name(101), "min_age": 10, "source": REVIEW}]})
    assert reply["stored"] == 1
    assert 101 not in ids((await rows(db, world, CHILD))[0])


async def test_ages_are_refused_when_title_and_id_disagree(db, world):
    reply = await service(db, world).submit_ages({"ages": [
        {"type": "movie", "tmdb_id": 101, "title": name(102), "min_age": 4, "source": REVIEW},
        {"type": "movie", "tmdb_id": 103, "title": name(103), "min_age": float("nan"), "source": REVIEW},
        {"type": "movie", "tmdb_id": 104, "title": name(104), "min_age": 4},
        {"type": "episode", "tmdb_id": 105, "title": name(105), "min_age": 4, "source": REVIEW},
        {"type": "movie", "tmdb_id": 106, "title": name(106), "min_age": 4, "source": "a guess"},
        {"type": "movie", "tmdb_id": 107, "title": name(107), "min_age": None, "source": "nothing found"},
        "nonsense",
    ]})
    assert [r["title"] for r in reply["refused"]] == [name(102), name(103), name(104), name(105), None]
    assert [(a["title"], a["known"]) for a in reply["accepted"]] == [(name(106), False), (name(107), False)]


async def test_ages_come_across_from_the_themed_rows(db, world):
    db.add(ThemeCatalogue(id=1, created_at=1, state="old"))
    db.add(ThemeRow(id=1, catalogue_id=1, audience="kids", slug="a", title="a", starts="x", ends="x"))
    for kind, n, age, source in (
        ("movie", 1, 5, REVIEW), ("movie", 2, 5, "own recollection, not looked up"),
        ("episode", 3, 3, REVIEW), ("episode", 4, 3, REVIEW + " (the show)"),
        ("movie", 5, 5, REVIEW), ("movie", 5, 7, REVIEW),
    ):
        db.add(ThemeItem(row_id=1, type=kind, title="t", tmdb_id=n, min_age=age, min_age_source=source))
    await db.commit()
    await service(db, world).harvest_ages()
    got = {k: (a.min_age, a.known) for k, a in (await service(db, world)._ages()).items()}
    assert got == {("movie", 1): (5, 1), ("movie", 2): (5, 0), ("series", 4): (3, 1), ("movie", 5): (7, 1)}


async def test_brief_lists_the_missing_ages_most_useful_first(db, world):
    big_world(world, CHILD)
    child = {"genres": [{"id": 10751}], "genre_ids": [10751]}
    for key in (("movie", 1), ("series", 2), ("movie", 100), ("movie", 101), ("movie", 102)):
        world.details[key] = child
    await ages(db, ("movie", 1, 5, REVIEW), ("movie", 101, 5, REVIEW),
               ("movie", 102, None, "nothing found"))
    brief = await service(db, world).brief(CHILD)
    assert brief["audience"] == "kids" and brief["new_titles_left"] == 10
    # Show 2 (watched, no age) first; show 3 is not a children's title; 101 is
    # known and 102 was looked up in vain.
    assert [(a["type"], a["tmdb_id"], a["why"]) for a in brief["ages_needed"]] == [
        ("series", 2, "watched"), ("movie", 100, "could be suggested")]
    watched = {w["tmdb_id"]: w for w in brief["watched"]}
    assert len(brief["watched"]) == 3 and watched[1]["min_age"] == 5
    assert "ages_needed" not in await service(db, world).brief(GROWNUP)


# ------------------------------------------------------------------- failures


@pytest.mark.parametrize("broken", ["jellyfin_up", "tmdb_up"])
async def test_previous_rows_are_kept_when_something_is_down(db, world, broken):
    big_world(world)
    await service(db, world).build(GROWNUP, today=JULY)
    before = await rows(db, world)
    setattr(world, broken, False)
    report = await service(db, world).build(GROWNUP, today=JULY)
    assert not report["stored"] and "previous rows were kept" in report["notes"][0]
    assert await rows(db, world) == before and len(before) == 3
    draft = await service(db, world).submit_suggestions(
        {"profiles": {GROWNUP: {"items": [{"type": "movie", "title": name(120), "tmdb_id": 120}]}}})
    assert not draft["stored"] and await rows(db, world) == before


async def test_an_empty_history_keeps_the_previous_rows(db, world):
    big_world(world)
    await service(db, world).build(GROWNUP, today=JULY)
    world.played.clear()
    assert not (await service(db, world).build(GROWNUP, today=JULY))["stored"]
    assert len(await rows(db, world)) == 3


async def test_dry_run_stores_nothing(db, world):
    world_with_new(world)
    report = await service(db, world).build(GROWNUP, dry_run=True, today=JULY)
    assert len(report["rows"]) == 3 and report["new_titles"]
    for table in (SuggestionRow, SuggestionItem, SuggestionAdd, SuggestionRun, SuggestionAge):
        assert (await db.execute(select(table))).first() is None


async def test_a_build_is_due_once_a_night_and_retried_when_it_failed(db, world):
    now = datetime.datetime.now(datetime.timezone.utc)
    only = {"suggestion_profiles": {GROWNUP: "adults"}}
    slot = rules.last_build_slot(now).timestamp()
    assert await service(db, world, **only).due(now) == [GROWNUP]
    db.add(SuggestionRun(user_id=GROWNUP, created_at=slot - 60, ok=1))
    await db.commit()
    assert await service(db, world, **only).due(now) == [GROWNUP]  # that was last night's
    failed = SuggestionRun(user_id=GROWNUP, created_at=now.timestamp(), ok=0)
    db.add(failed)
    await db.commit()
    assert await service(db, world, **only).due(now) == []  # wait an hour
    later = now + datetime.timedelta(minutes=61)
    if rules.last_build_slot(later).timestamp() == slot:
        assert await service(db, world, **only).due(later) == [GROWNUP]
    failed.ok = 1
    await db.commit()
    assert await service(db, world, **only).due(now) == []


# --------------------------------------------------- profiles and the AI row


async def test_unknown_profile_gives_empty_rows(db, world):
    big_world(world)
    await service(db, world).build(GROWNUP, today=JULY)
    out = await service(db, world).active("c" * 32)
    assert out["rows"] == [] and out["user"] == "c" * 32
    assert await rows(db, world, suggestion_profiles=None) == []


async def test_draft_drops_what_it_should_and_goes_first(db, world):
    big_world(world)
    await service(db, world).build(GROWNUP, today=JULY)
    picks = [{"type": "movie", "title": name(n), "tmdb_id": n} for n in (100, 101, 102, 102, 1)]
    picks += [{"type": "movie", "title": "No Such Film", "tmdb_id": 103},
              {"type": "episode", "title": name(2, "series"), "tmdb_id": 2}]
    reply = await service(db, world).submit_suggestions({"profiles": {GROWNUP: {
        "title": "Picked for You", "reason": "Because", "items": picks}}}, source="weekly")
    rep = reply["profiles"][GROWNUP]
    assert reply["stored"] and [k["tmdb_id"] for k in rep["kept"]] == [100, 101, 102]
    assert [d["reason"] for d in rep["dropped"]] == [
        "already in one of these rows", "already watched or started",
        "film not found in the film database", "type must be movie or series"]
    out = await rows(db, world)
    assert out[0]["id"] == "picked-for-you" and out[0]["kind"] == "ai" and out[0]["because"] is None
    assert ids(out[0]) == [100, 101, 102] and ids(out[1])[0] == 103  # no repeats
    # The next night's build leaves the pick alone and still does not repeat it.
    await service(db, world).build(GROWNUP, today=JULY)
    out = await rows(db, world)
    assert ids(out[0]) == [100, 101, 102] and not set(ids(out[0])) & set(ids(out[1]))


async def test_a_profile_can_send_several_picked_rows(db, world):
    in_library(world, *range(100, 130))
    world.watch_film(GROWNUP, 104, day=1)

    def row(title, *numbers, **more):
        return {"title": title, **more, "items": [
            {"type": "movie", "title": name(n), "tmdb_id": n} for n in numbers]}
    sent = {"rows": [row("Picked for You", 100, 101, 102), row("Dry Comedies", 102, 103, 104, 105, 106),
                     row("Too Short", 107, 108), row("Dry Comedies", 109, 110, 111)]}
    reply = await service(db, world).submit_suggestions({"profiles": {GROWNUP: sent}})
    rep = reply["profiles"][GROWNUP]
    assert reply["stored"] and [r["stored"] for r in rep["rows"]] == [True, True, False, True]
    out = await rows(db, world)
    assert [r["title"] for r in out] == ["Picked for You", "Dry Comedies", "Dry Comedies"]
    assert out[0]["id"] == "picked-for-you" and len({r["id"] for r in out}) == 3
    assert [ids(r) for r in out] == [[100, 101, 102], [103, 105, 106], [109, 110, 111]]
    # A new set replaces the whole old one; a set with nothing usable replaces nothing.
    await service(db, world).submit_suggestions({"profiles": {GROWNUP: {"rows": [row("New", 112, 113, 114)]}}})
    assert [r["title"] for r in await rows(db, world)] == ["New"]
    bad = await service(db, world).submit_suggestions({"profiles": {GROWNUP: {"rows": [row("Bad", 104)]}}})
    assert not bad["stored"] and [r["title"] for r in await rows(db, world)] == ["New"]
    for nonsense in ({"rows": []}, {"rows": [{"title": "x"}]}, {"rows": [row("x", 100)] * 9}):
        with pytest.raises(DraftError):
            await service(db, world).submit_suggestions({"profiles": {GROWNUP: nonsense}})


async def test_kids_draft_needs_reviewed_ages(db, world):
    in_library(world, *range(100, 110))
    world.hidden = {("movie", 109)}
    await ages(db, ("movie", 105, 6, REVIEW), ("movie", 106, 9, REVIEW))

    def pick(n, age=None, source=None):
        return {"type": "movie", "title": name(n), "tmdb_id": n, "min_age": age, "min_age_source": source}
    reply = await service(db, world).submit_suggestions({"profiles": {CHILD: {"items": [
        pick(100, 4, REVIEW), pick(101, 7, REVIEW), pick(105), pick(102, 4, "my estimate"),
        pick(103), pick(104, 8, REVIEW), pick(106, 4, REVIEW), pick(109, 4, REVIEW)]}}})
    rep = reply["profiles"][CHILD]
    assert [k["tmdb_id"] for k in rep["kept"]] == [100, 101, 105]
    assert len(rep["dropped"]) == 5
    assert all("age" in d["reason"] for d in rep["dropped"])
    assert ids((await rows(db, world, CHILD))[0]) == [100, 101, 105]


async def test_a_failed_draft_keeps_the_previous_pick(db, world):
    in_library(world, *range(100, 130))
    good = {"items": [{"type": "movie", "title": name(n), "tmdb_id": n} for n in range(100, 105)]}
    assert (await service(db, world).submit_suggestions({"profiles": {GROWNUP: good}}))["stored"]
    before = await rows(db, world)
    world.no_copy = {name(n) for n in range(110, 130)}
    bad = {"items": [{"type": "movie", "title": name(n), "tmdb_id": n} for n in range(105, 125)]}
    reply = await service(db, world).submit_suggestions({"profiles": {GROWNUP: bad}})
    assert not reply["stored"] and "copy sources" in reply["profiles"][GROWNUP]["notes"][0]
    assert await rows(db, world) == before


# ------------------------------------------------- the themed rows stay as-is


async def test_themed_rows_are_untouched_and_not_mixed_up(db, world):
    db.add(ThemeCatalogue(id=1, created_at=1, state="current"))
    db.add(ThemeRow(id=1, catalogue_id=1, audience="adults", slug="a", title="a",
                    starts="2020-01-01", ends="2099-01-01", position=0, enabled=1))
    db.add(ThemeItem(id=1, row_id=1, type="movie", title="t", tmdb_id=150, position=0))
    await db.commit()
    themes = ThemeService(db, world, Settings(), lookup=world.lookup())
    before = (await themes.active("adults"))["rows"]
    world_with_new(world)
    await service(db, world).build(GROWNUP, today=JULY)
    await service(db, world).add_missing(Library(db), 1)
    assert (await themes.active("adults"))["rows"] == before
    item = await db.get(ThemeItem, 1)
    assert not item.add_state and [c.state for c in (
        await db.execute(select(ThemeCatalogue))).scalars().all()] == ["current"]
    # The themed adder still marks its own titles, under its own name.
    item.tmdb_id = 777
    await db.commit()
    library = Library(db)
    await themes.add_missing(library, 5)
    assert library.added == [("movie", 777, "themes")] and item.add_state == "added"


async def test_the_slow_adder_does_themes_first_then_suggestions_never_both(db, world, monkeypatch):
    from backend.services import scheduler_service as sched

    world_with_new(world)
    await service(db, world).build(GROWNUP, today=JULY)
    db.add(ThemeCatalogue(id=1, created_at=1, state="current"))
    db.add(ThemeRow(id=1, catalogue_id=1, audience="adults", slug="a", title="a",
                    starts="2020-01-01", ends="2099-01-01", position=0, enabled=1))
    db.add(ThemeItem(id=1, row_id=1, type="movie", title="t", tmdb_id=777, position=0))
    await db.commit()
    library = Library(db)

    async def lookup(settings):
        return world.lookup()

    class Loaded(Settings):
        async def load_cache(self):
            pass

    monkeypatch.setattr(sched, "SettingsManager", lambda _: Loaded(tmdb_api_key="k"))
    monkeypatch.setattr(sched, "LibraryService", lambda *_: library)
    monkeypatch.setattr(JellyfinLookup, "from_settings", lookup)
    job = sched.SchedulerService()
    job._last_theme_add = -1e9
    await job._run_theme_tick()
    assert library.added == [("movie", 777, "themes")]
    await job._run_theme_tick()  # five minutes later: still waiting
    assert len(library.added) == 1
    job._last_theme_add = -1e9
    await job._run_theme_tick()
    assert [a[2] for a in library.added] == ["themes", "suggestions", "suggestions"]
    assert len(await adds(db, state="added")) == 2


async def test_the_film_database_key_never_reaches_a_log_or_a_stored_error(world):
    from backend.services.tmdb_service import TMDBService

    tmdb = TMDBService("s3cretkey")
    tmdb.client = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404)))
    with pytest.raises(httpx.HTTPStatusError) as caught:
        await tmdb.get_recommendations(1, "movie")
    assert "s3cretkey" not in f"{caught.value} {caught.value!r}"
    assert caught.value.response.status_code == 404
