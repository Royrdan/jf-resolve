"""Themed rows: the draft checks and the "which rows are on today" rule.

What is locked down here (rules decided 23 Dec 2026):
* a row shows only while  starts <= today <= ends  on the BRISBANE calendar,
  both ends inclusive, and never when switched off;
* a title the film database does not have is dropped, never swapped for a
  near miss ("Moana" must not become "Moana 2");
* an episode is found by its NAME. The season and episode numbers in a draft
  are not trusted and are replaced by the film database's numbers;
* a kids title is dropped when its minimum age is missing or is 8 or more;
* a title with no playable copy is dropped;
* the reply says what was kept and what was dropped and why;
* the catalogue that was replaced is kept and can be put back;
* missing titles are added a few at a time and nothing is ever removed.

The film database, the copy sources, Jellyfin and the library are faked; the
database is a real (temporary) SQLite file.

Run on its own (other test files stub the backend package):
  pytest backend/tests/test_themes.py -q --asyncio-mode=auto
"""

import datetime
import os
import tempfile

os.environ["DATABASE_URL"] = (
    "sqlite+aiosqlite:///" + tempfile.mkdtemp() + "/t.db"
)

import pytest  # noqa: E402

from backend import database  # noqa: E402
from backend.models.library_item import LibraryItem  # noqa: E402
from backend.services import theme_checks as checks  # noqa: E402
from backend.services.theme_service import DraftError, ThemeService  # noqa: E402

UTC = datetime.timezone.utc


# ----------------------------------------------------------------- pure rules


def test_brisbane_date_is_ten_hours_ahead_of_utc():
    # 13:59 UTC on the 27th is 23:59 on the 27th in Brisbane...
    assert checks.brisbane_today(
        datetime.datetime(2026, 12, 27, 13, 59, tzinfo=UTC)
    ) == datetime.date(2026, 12, 27)
    # ...and one minute later it is already the 28th there.
    assert checks.brisbane_today(
        datetime.datetime(2026, 12, 27, 14, 0, tzinfo=UTC)
    ) == datetime.date(2026, 12, 28)
    # A naive time is read as UTC (the container clock), not as local time.
    assert checks.brisbane_today(
        datetime.datetime(2026, 11, 30, 14, 0)
    ) == datetime.date(2026, 12, 1)


def test_row_is_active_on_both_end_dates_and_not_outside():
    d = datetime.date
    assert not checks.row_is_active("2026-12-01", "2026-12-27", d(2026, 11, 30))
    assert checks.row_is_active("2026-12-01", "2026-12-27", d(2026, 12, 1))
    assert checks.row_is_active("2026-12-01", "2026-12-27", d(2026, 12, 14))
    assert checks.row_is_active("2026-12-01", "2026-12-27", d(2026, 12, 27))
    assert not checks.row_is_active("2026-12-01", "2026-12-27", d(2026, 12, 28))
    # A one-day row, and a row over New Year.
    assert checks.row_is_active("2026-12-25", "2026-12-25", d(2026, 12, 25))
    assert checks.row_is_active("2026-12-28", "2027-01-05", d(2027, 1, 1))
    # Unreadable dates never show.
    assert not checks.row_is_active("soon", "2026-12-27", d(2026, 12, 14))
    assert not checks.row_is_active(None, None, d(2026, 12, 14))


def test_kids_age_rule():
    assert checks.kids_age_problem({"min_age": 3}) is None
    assert checks.kids_age_problem({"min_age": 7}) is None
    assert checks.kids_age_problem({"min_age": 7.5}) is None
    assert checks.kids_age_problem({"min_age": "6"}) is None
    assert "8 or more" in checks.kids_age_problem({"min_age": 8})
    assert "8 or more" in checks.kids_age_problem({"min_age": 12})
    assert "no minimum age" in checks.kids_age_problem({})
    assert "no minimum age" in checks.kids_age_problem({"min_age": None})
    assert "not a number" in checks.kids_age_problem({"min_age": "PG"})
    # True must not slip through as the number 1.
    assert checks.kids_age_problem({"min_age": True}) is not None


def test_title_match_is_strict_about_sequels():
    assert checks.titles_match("Moana", "Moana")
    assert checks.titles_match("The Polar Express", "Polar Express")
    assert checks.titles_match("Wallace & Gromit", "Wallace and Gromit")
    assert checks.titles_match("Pokémon", "Pokemon")
    assert not checks.titles_match("Moana", "Moana 2")
    assert not checks.titles_match("Frozen", "Frozen Fever")
    assert not checks.titles_match("", "Moana")


def test_pick_result_never_returns_a_near_miss():
    results = [
        {"id": 2, "title": "Moana 2", "release_date": "2024-11-27", "popularity": 900},
        {"id": 1, "title": "Moana", "release_date": "2016-11-23", "popularity": 100},
        {"id": 3, "title": "Moana", "release_date": "2026-07-10", "popularity": 300},
    ]
    assert checks.pick_result(results, "Moana", 2016)["id"] == 1
    assert checks.pick_result(results, "Moana", 2026)["id"] == 3
    assert checks.pick_result(results, "Moana", 2017)["id"] == 1  # one year out is fine
    assert checks.pick_result(results, "Moana", 1999) is None
    assert checks.pick_result(results, "Moana 3", None) is None
    assert checks.pick_result([], "Moana", None) is None


BLUEY = [
    {"season_number": 0, "episode_number": 3, "name": "Christmas Swim"},  # special shelf
    {"season_number": 1, "episode_number": 51, "name": "Verandah Santa"},
    {"season_number": 2, "episode_number": 51, "name": "Christmas Swim"},
    {"season_number": 2, "episode_number": 52, "name": "Easter"},
    {"season_number": 3, "episode_number": 1, "name": "Pups Save Christmas / Pups Get a Rubble"},
    {"season_number": 3, "episode_number": 2, "name": "A Cat-tabulous Christmas!"},
    {"season_number": 4, "episode_number": 9, "name": "The Pilot"},
    {"season_number": 5, "episode_number": 2, "name": "The Pilot"},
]


def test_episode_is_matched_by_name_not_by_the_numbers_given():
    # The draft says season 3 episode 26; the name says otherwise.
    found = checks.match_episode("Christmas Swim", BLUEY, hint=(3, 26))
    assert (found["season_number"], found["episode_number"]) == (2, 51)
    # Case, punctuation and a leading article do not matter.
    assert checks.match_episode("verandah santa!", BLUEY)["episode_number"] == 51
    assert checks.match_episode("Pilot", BLUEY) is not None
    # Half of a double bill.
    assert checks.match_episode("Pups Save Christmas", BLUEY)["season_number"] == 3
    # Slightly different spelling, one clear winner.
    assert checks.match_episode("A CAT-Tabulous Christmas", BLUEY)["episode_number"] == 2
    # Not in the show at all: nothing, even though the numbers given exist.
    assert checks.match_episode("Sleepytime", BLUEY, hint=(2, 51)) is None
    assert checks.match_episode("", BLUEY, hint=(2, 51)) is None


def test_same_episode_name_twice_uses_the_numbers_only_to_choose():
    assert checks.match_episode("The Pilot", BLUEY, hint=(5, 2))["season_number"] == 5
    # No usable hint: the earliest real season, never the specials shelf.
    assert checks.match_episode("The Pilot", BLUEY, hint=(9, 9))["season_number"] == 4
    assert checks.match_episode("Christmas Swim", BLUEY)["season_number"] == 2


# ------------------------------------------------------------ service, faked

MOVIES = {
    51052: {"id": 51052, "title": "Arthur Christmas", "release_date": "2011-11-10"},
    508965: {"id": 508965, "title": "Klaus", "release_date": "2019-11-08"},
    562: {"id": 562, "title": "Die Hard", "release_date": "1988-07-15"},
    900001: {"id": 900001, "title": "Still In Cinemas", "release_date": "2020-12-20"},
    900002: {"id": 900002, "title": "Big Cinema Film", "release_date": "2026-12-16"},
    900003: {"id": 900003, "title": "Next Year's Film", "release_date": "2031-01-01"},
}
# Film database release kinds: 3 = cinema, 4 = digital.
RELEASES = {
    900002: {"results": [{"iso_3166_1": "US", "release_dates": [
        {"type": 3, "release_date": "2026-12-16T00:00:00.000Z"}]}]},
}
SHOWS = {
    82728: {
        "id": 82728, "name": "Bluey", "first_air_date": "2018-10-01",
        "number_of_seasons": 2,
        "seasons": [{"season_number": 0}, {"season_number": 1}, {"season_number": 2}],
        "_episodes": {
            0: [(1, "The Sign (Extended)")],
            1: [(51, "Verandah Santa")],
            2: [(51, "Christmas Swim"), (52, "Easter")],
        },
    },
}


class FakeTMDB:
    def __init__(self):
        self.calls = []

    async def get_movie_details(self, tmdb_id):
        self.calls.append(("movie", tmdb_id))
        if tmdb_id not in MOVIES:
            raise RuntimeError("404")
        return MOVIES[tmdb_id]

    async def get_tv_details(self, tmdb_id):
        if tmdb_id not in SHOWS:
            raise RuntimeError("404")
        return SHOWS[tmdb_id]

    async def get_season_details(self, tmdb_id, season):
        return {
            "episodes": [
                {"season_number": season, "episode_number": n, "name": name}
                for n, name in SHOWS[tmdb_id]["_episodes"][season]
            ]
        }

    async def search_movies(self, query, page=1):
        self.calls.append(("search", query))
        q = checks.normalise(query)
        return {"results": [m for m in MOVIES.values() if q in checks.normalise(m["title"])]}

    async def search_tv(self, query, page=1):
        q = checks.normalise(query)
        return {"results": [s for s in SHOWS.values() if q in checks.normalise(s["name"])]}

    async def get_imdb_id(self, tmdb_id, media_type):
        return f"tt{tmdb_id}"

    async def get_release_dates(self, tmdb_id):
        return RELEASES.get(tmdb_id, {"results": []})


class FakeCopies:
    """Everything has a copy except what is listed in ``missing``."""

    def __init__(self, missing=()):
        self.missing = set(missing)
        self.asked = []

    async def check(self, media_type, imdb_id, title, year=None, season=None, episode=None):
        self.asked.append((media_type, title, season, episode))
        if title in self.missing or "*" in self.missing:
            return "none", "no copy found"
        return "cached", "1 copy(ies) ready"


class FakeLookup:
    """Stands in for Jellyfin: knows the ids it is given, nothing else."""

    def __init__(self, titles=None, episodes=None, up=True):
        self.titles = titles or {}
        self.episodes = episodes or {}
        self.up = up

    async def load(self):
        return self.up

    async def title_id(self, media_type, tmdb_id, folder_path=None):
        return self.titles.get((media_type, tmdb_id))

    async def episode_id(self, series_id, season, episode):
        return self.episodes.get((series_id, season, episode))

    async def close(self):
        pass


class FakeSettings:
    def __init__(self, values=None):
        self.values = values or {}

    async def get(self, key, default=None):
        return self.values.get(key, default)


class FakeLibrary:
    def __init__(self, db, fail=()):
        self.db, self.fail, self.added = db, set(fail), []

    async def add_to_library(self, tmdb_id, media_type, quality_versions, user_id=1, added_via="search"):
        if tmdb_id in self.fail:
            raise RuntimeError("boom")
        self.added.append((media_type, tmdb_id, added_via))
        self.db.add(
            LibraryItem(tmdb_id=tmdb_id, media_type=media_type, title="x", folder_path=f"/lib/{tmdb_id}")
        )
        await self.db.commit()


@pytest.fixture
async def db():
    async with database.engine.begin() as c:
        await c.run_sync(database.Base.metadata.drop_all)
    await database.init_db()
    async with database.AsyncSessionLocal() as session:
        yield session


def service(db, missing=(), lookup=None):
    return ThemeService(
        db, FakeTMDB(), FakeSettings(), copy_checker=FakeCopies(missing),
        lookup=lookup or FakeLookup(),
    )


def movie(title, year=None, age=5, **more):
    item = {"type": "movie", "title": title, "min_age": age, "min_age_source": "test"}
    if year:
        item["year"] = year
    item.update(more)
    return item


def episode(show, name, season=None, ep=None, age=4):
    return {"type": "episode", "title": show, "episode_title": name, "season": season,
            "episode": ep, "min_age": age, "min_age_source": "test"}


def draft(kids=None, adults=None, starts="2026-12-01", ends="2026-12-27"):
    def rows(items, title):
        return {"rows": [{"id": checks.slugify(title), "title": title, "reason": "test",
                          "starts": starts, "ends": ends, "items": items}]}
    body = {"audiences": {}}
    if kids is not None:
        body["audiences"]["kids"] = rows(kids, "Kids Christmas")
    if adults is not None:
        body["audiences"]["adults"] = rows(adults, "Grown-up Christmas")
    return body


def reasons(report, audience):
    out = {}
    rep = report["audiences"][audience]
    for row in rep["rows"] + rep["dropped_rows"]:
        for d in row.get("dropped") or []:
            out[d.get("episode_title") or d["title"]] = d["reason"]
    return out


async def test_draft_keeps_good_titles_and_says_why_others_were_dropped(db):
    svc = service(db, missing={"Still In Cinemas"})
    report = await svc.submit_draft(draft(kids=[
        movie("Arthur Christmas", 2011),
        movie("A Film That Does Not Exist", 2026),
        movie("Klaus", 2019, age=8),                 # too old for the kids set
        {"type": "movie", "title": "Die Hard"},      # no age at all
        movie("Still In Cinemas", 2020),             # real, but nothing to play
        episode("Bluey", "Christmas Swim", 3, 26),   # wrong numbers
        episode("Bluey", "An Episode Nobody Made", 2, 51),
        episode("Bluey", "The Sign (Extended)"),     # only on the specials shelf
        movie("Arthur Christmas", 2011),             # twice
    ]))
    assert report["stored"] is True
    kept = report["audiences"]["kids"]["rows"][0]["kept"]
    assert [(k["type"], k["title"]) for k in kept] == [
        ("movie", "Arthur Christmas"), ("episode", "Bluey")]
    why = reasons(report, "kids")
    assert "not found in the film database" in why["A Film That Does Not Exist"]
    assert "8 or more" in why["Klaus"]
    assert "no minimum age" in why["Die Hard"]
    assert "no playable copy" in why["Still In Cinemas"]
    assert "no episode named" in why["An Episode Nobody Made"]
    assert "special" in why["The Sign (Extended)"]
    assert "already in this row" in why["Arthur Christmas"]
    assert report["totals"]["kept"] == 2 and report["totals"]["dropped"] == 7


async def test_episode_numbers_in_the_draft_are_replaced_by_the_real_ones(db):
    svc = service(db)
    report = await svc.submit_draft(draft(kids=[episode("Bluey", "christmas swim", 3, 26)]))
    kept = report["audiences"]["kids"]["rows"][0]["kept"][0]
    assert (kept["tmdb_id"], kept["season"], kept["episode"]) == (82728, 2, 51)
    assert kept["episode_title"] == "Christmas Swim"
    assert any("S3E26 -> S2E51" in n for n in kept["notes"])
    # The copy check was asked about the REAL episode, not the one in the draft.
    assert svc.copy_checker.asked == [("tv", "Bluey", 2, 51)]
    served = await svc.active("kids", datetime.date(2026, 12, 20))
    item = served["rows"][0]["items"][0]
    assert (item["season"], item["episode"], item["episode_title"]) == (2, 51, "Christmas Swim")


async def test_a_wrong_film_database_id_is_not_believed(db):
    svc = service(db)
    # The id given is Die Hard's; the title says Arthur Christmas.
    report = await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011, tmdb_id=562)]))
    kept = report["audiences"]["kids"]["rows"][0]["kept"][0]
    assert kept["tmdb_id"] == 51052
    assert any("corrected 562 -> 51052" in n for n in kept["notes"])


async def test_kids_rule_is_not_applied_to_adults_and_costs_no_lookups(db):
    svc = service(db)
    report = await svc.submit_draft(draft(
        kids=[movie("Die Hard", 1988, age=15), movie("Arthur Christmas", 2011)],
        adults=[{"type": "movie", "title": "Die Hard", "year": 1988}],
    ))
    assert [k["title"] for k in report["audiences"]["adults"]["rows"][0]["kept"]] == ["Die Hard"]
    assert "8 or more" in reasons(report, "kids")["Die Hard"]
    # Die Hard was looked up once (for adults), never for the kids row.
    assert svc.tmdb.calls.count(("search", "Die Hard")) == 1


async def test_active_rows_follow_the_dates_and_the_off_switch(db):
    svc = service(db)
    body = draft(kids=[movie("Arthur Christmas", 2011)])
    body["audiences"]["kids"]["rows"].append(
        {"title": "New Year", "starts": "2026-12-28", "ends": "2027-01-03",
         "items": [movie("Klaus", 2019)]})
    await svc.submit_draft(body)

    async def titles(day, audience="kids"):
        return [r["title"] for r in (await svc.active(audience, day))["rows"]]

    d = datetime.date
    assert await titles(d(2026, 11, 30)) == []
    assert await titles(d(2026, 12, 1)) == ["Kids Christmas"]
    assert await titles(d(2026, 12, 27)) == ["Kids Christmas"]
    assert await titles(d(2026, 12, 28)) == ["New Year"]
    assert await titles(d(2027, 1, 4)) == []
    assert await titles(d(2026, 12, 20), "adults") == []

    row = (await svc.overview())["rows"][0]
    await svc.set_row_enabled(row["row_id"], False)
    assert await titles(d(2026, 12, 20)) == []
    await svc.set_row_enabled(row["row_id"], True)
    assert await titles(d(2026, 12, 20)) == ["Kids Christmas"]


async def test_reply_shape_and_ready_only_with_a_jellyfin_id(db):
    lookup = FakeLookup(
        titles={("movie", 51052): "jf-arthur", ("tv", 82728): "jf-bluey"},
        episodes={("jf-bluey", 2, 51): "jf-swim"},
    )
    svc = service(db, lookup=lookup)
    await svc.submit_draft(draft(kids=[
        movie("Arthur Christmas", 2011), movie("Klaus", 2019),
        episode("Bluey", "Christmas Swim"), episode("Bluey", "Verandah Santa"),
    ]))
    out = await svc.active("kids", datetime.date(2026, 12, 20))
    assert set(out) == {"generated_at", "audience", "rows"}
    assert out["audience"] == "kids" and out["generated_at"].endswith("Z")
    row = out["rows"][0]
    assert set(row) == {"id", "title", "reason", "starts", "ends", "items"}
    assert row["id"] == "kids-christmas"
    got = [(i["title"], i.get("episode_title"), i["jellyfin_id"], i["ready"]) for i in row["items"]]
    assert got == [
        ("Arthur Christmas", None, "jf-arthur", True),
        ("Klaus", None, None, False),               # not in Jellyfin yet
        ("Bluey", "Christmas Swim", "jf-swim", True),  # the EPISODE's id, not the show's
        ("Bluey", "Verandah Santa", None, False),
    ]
    assert row["items"][0] == {"type": "movie", "title": "Arthur Christmas", "year": 2011,
                               "tmdb_id": 51052, "jellyfin_id": "jf-arthur", "ready": True}

    # Klaus turns up in Jellyfin later; the next pass picks it up.
    lookup.titles[("movie", 508965)] = "jf-klaus"
    await svc.reconcile()
    items = (await svc.active("kids", datetime.date(2026, 12, 20)))["rows"][0]["items"]
    assert items[1]["jellyfin_id"] == "jf-klaus" and items[1]["ready"] is True

    # Jellyfin not answering must not blank the ids we already have.
    lookup.up = False
    await svc.reconcile()
    items = (await svc.active("kids", datetime.date(2026, 12, 20)))["rows"][0]["items"]
    assert [i["ready"] for i in items] == [True, True, True, False]


async def test_a_title_taken_out_stays_out_of_the_row_and_of_next_weeks(db):
    svc = service(db)
    await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011), movie("Klaus", 2019)]))
    klaus = (await svc.overview())["rows"][0]["items"][1]
    await svc.set_item_removed(klaus["item_id"], True)
    day = datetime.date(2026, 12, 20)
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Arthur Christmas"]
    # Next week's draft lists it again: it is still out.
    await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011), movie("Klaus", 2019)]))
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Arthur Christmas"]


async def test_previous_catalogue_is_kept_and_can_be_put_back(db):
    svc = service(db)
    day = datetime.date(2026, 12, 20)
    await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011)]))
    assert (await svc.overview())["has_previous"] is False
    assert await svc.undo() is False  # nothing to go back to yet

    await svc.submit_draft(draft(kids=[movie("Klaus", 2019)]))
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Klaus"]
    assert (await svc.overview())["has_previous"] is True

    assert await svc.undo() is True
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Arthur Christmas"]
    assert await svc.undo() is True  # undo of the undo
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Klaus"]


async def test_an_audience_missing_from_a_draft_keeps_its_rows(db):
    svc = service(db)
    day = datetime.date(2026, 12, 20)
    await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011)],
                                 adults=[{"type": "movie", "title": "Die Hard"}]))
    await svc.submit_draft(draft(kids=[movie("Klaus", 2019)]))
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Klaus"]
    assert [i["title"] for i in (await svc.active("adults", day))["rows"][0]["items"]] == ["Die Hard"]


async def test_a_draft_where_nothing_passes_leaves_last_weeks_in_place(db):
    svc = service(db)
    day = datetime.date(2026, 12, 20)
    await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011)]))
    report = await svc.submit_draft(draft(kids=[movie("Nothing Real", 2026)]))
    assert report["stored"] is False
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Arthur Christmas"]
    with pytest.raises(DraftError):
        await svc.submit_draft({"rows": []})
    with pytest.raises(DraftError):
        await svc.submit_draft({"audiences": {"teens": {"rows": []}}})


async def test_copy_sources_being_down_does_not_wipe_the_catalogue(db):
    svc = service(db)
    day = datetime.date(2026, 12, 20)
    await svc.submit_draft(draft(kids=[movie("Arthur Christmas", 2011)]))
    down = service(db, missing={"*"})
    items = [movie("Arthur Christmas", 2011), movie("Klaus", 2019), movie("Die Hard", 1988),
             movie("Still In Cinemas", 2020)] + [episode("Bluey", n) for n in
             ("Christmas Swim", "Verandah Santa", "Easter")]
    items.append({"type": "series", "title": "Bluey", "min_age": 4})
    report = await down.submit_draft(draft(kids=items))
    assert report["stored"] is False
    assert "not answering" in report["notes"][0]
    assert [i["title"] for i in (await svc.active("kids", day))["rows"][0]["items"]] == ["Arthur Christmas"]


async def test_a_row_is_capped_at_thirty_titles(db):
    for n in range(40):
        MOVIES[700000 + n] = {"id": 700000 + n, "title": f"Filler Film Number {n:02d}",
                              "release_date": "2020-01-01"}
    try:
        svc = service(db)
        report = await svc.submit_draft(draft(kids=[
            movie(f"Filler Film Number {n:02d}", 2020) for n in range(40)]))
        row = report["audiences"]["kids"]["rows"][0]
        assert len(row["kept"]) == 30 and len(row["dropped"]) == 10
        assert "already has 30" in row["dropped"][0]["reason"]
    finally:
        for n in range(40):
            del MOVIES[700000 + n]


async def test_missing_titles_go_in_a_few_at_a_time_and_nothing_is_removed(db):
    lookup = FakeLookup(titles={("movie", 51052): "jf-arthur"})
    svc = service(db, lookup=lookup)
    db.add(LibraryItem(tmdb_id=51052, media_type="movie", title="Arthur Christmas",
                       folder_path="/lib/arthur"))
    await db.commit()
    await svc.submit_draft(draft(
        kids=[movie("Arthur Christmas", 2011), movie("Klaus", 2019),
              episode("Bluey", "Christmas Swim"), episode("Bluey", "Verandah Santa")],
        adults=[{"type": "movie", "title": "Die Hard"}, {"type": "movie", "title": "Klaus"}],
    ))
    library = FakeLibrary(db)
    # Arthur is already there; Bluey is ONE add for two episodes; Klaus is one
    # add though it is in two rows.
    assert sorted((i.media_type, i.tmdb_id) for i in await svc.pending_adds()) == [
        ("movie", 562), ("movie", 508965), ("tv", 82728)]

    first = await svc.add_missing(library, 2)
    assert len(first) == 2 and len(library.added) == 2
    assert all(a[2] == "themes" for a in library.added)
    second = await svc.add_missing(library, 2)
    assert len(second) == 1 and len(library.added) == 3
    assert await svc.add_missing(library, 2) == []          # nothing left to add
    assert len({(m, t) for m, t, _ in library.added}) == 3  # nothing added twice
    assert not hasattr(library, "remove_from_library")      # no clean-up path exists


async def test_a_title_that_keeps_failing_to_add_is_given_up_on(db):
    svc = service(db)
    await svc.submit_draft(draft(kids=[movie("Klaus", 2019), movie("Arthur Christmas", 2011)]))
    library = FakeLibrary(db, fail={508965})
    for _ in range(3):
        await svc.add_missing(library, 1)
    # Klaus failed three times and is out of the queue; Arthur gets its turn.
    assert [i.tmdb_id for i in await svc.pending_adds()] == [51052]
    states = {i["title"]: i["add_state"] for i in (await svc.overview())["rows"][0]["items"]}
    assert states["Klaus"] == "failed"
    await svc.add_missing(library, 1)
    assert library.added == [("movie", 51052, "themes")]


# ------------------------------------------------------- Jellyfin id lookup


async def test_jellyfin_lookup_asks_as_an_admin_user_and_matches_folder_then_id():
    """Asked with the key alone Jellyfin answers from an incomplete list (newly
    added titles are missing), so the listing must carry an administrator's
    userId. Titles match on the folder jf-resolve made, then on the film
    database id; episodes on season + episode number."""
    import httpx

    from backend.services.jellyfin_lookup import JellyfinLookup

    seen = []

    def handler(request):
        seen.append((request.url.path, dict(request.url.params)))
        assert request.headers["X-Emby-Token"] == "k"
        if request.url.path == "/Users":
            return httpx.Response(200, json=[
                # The child's profile IS an administrator here, with a rating
                # limit. Listing as her hides every grown-up title.
                {"Id": "kid", "Policy": {"IsAdministrator": True, "MaxParentalRating": 15}},
                {"Id": "boss", "Policy": {"IsAdministrator": True, "MaxParentalRating": None,
                                          "BlockUnratedItems": [], "EnableAllFolders": True}},
            ])
        if request.url.path == "/Items":
            return httpx.Response(200, json={"Items": [
                {"Id": "m1", "Type": "Movie", "ProviderIds": {"Tmdb": "51052"},
                 "Path": "/lib/movies/Arthur Christmas (2011)/Arthur Christmas (2011) - auto.strm"},
                {"Id": "m2-other-copy", "Type": "Movie", "ProviderIds": {"Tmdb": "562"},
                 "Path": "/elsewhere/Die Hard/Die Hard.mkv"},
                {"Id": "m2", "Type": "Movie", "ProviderIds": {"Tmdb": "562"},
                 "Path": "/lib/movies/Die Hard (1988)/Die Hard (1988) - auto.strm"},
                {"Id": "s1", "Type": "Series", "ProviderIds": {"Tmdb": "82728"},
                 "Path": "/lib/shows/Bluey (2018)"},
            ]})
        if request.url.path == "/Shows/s1/Episodes":
            return httpx.Response(200, json={"Items": [
                {"Id": "special", "ParentIndexNumber": 0, "IndexNumber": 51},
                {"Id": "e51", "ParentIndexNumber": 2, "IndexNumber": 51},
                {"Id": "e52", "ParentIndexNumber": 2, "IndexNumber": 52},
            ]})
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    lookup = JellyfinLookup("http://jf/", "k", client=client)
    assert await lookup.load() is True
    items_call = next(p for path, p in seen if path == "/Items")
    assert items_call["userId"] == "boss"

    assert await lookup.title_id("movie", 51052) == "m1"
    # Two Jellyfin entries share Die Hard's id: the folder decides.
    assert await lookup.title_id("movie", 562, "/lib/movies/Die Hard (1988)") == "m2"
    assert await lookup.title_id("tv", 82728, "/lib/shows/Bluey (2018)/") == "s1"
    assert await lookup.title_id("movie", 82728) is None   # a show is not a film
    assert await lookup.title_id("movie", 999) is None
    assert await lookup.episode_id("s1", 2, 51) == "e51"   # not the special
    assert await lookup.episode_id("s1", 2, 99) is None
    assert len([1 for path, _ in seen if path == "/Items"]) == 1  # listed once
    await client.aclose()


async def test_jellyfin_lookup_reports_failure_instead_of_an_empty_library():
    import httpx

    from backend.services.jellyfin_lookup import JellyfinLookup

    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    lookup = JellyfinLookup("http://jf", "k", client=client)
    assert await lookup.load() is False
    assert await lookup.title_id("movie", 51052) is None
    await client.aclose()


def test_pick_user_wants_someone_who_sees_everything():
    from backend.services.jellyfin_lookup import pick_user

    kid = {"Id": "kid", "Policy": {"IsAdministrator": True, "MaxParentalRating": 15}}
    unrated = {"Id": "u", "Policy": {"IsAdministrator": True, "BlockUnratedItems": ["Movie"]}}
    some_folders = {"Id": "f", "Policy": {"IsAdministrator": True, "EnableAllFolders": False}}
    guest = {"Id": "guest", "Policy": {"IsAdministrator": False}}
    boss = {"Id": "boss", "Policy": {"IsAdministrator": True, "MaxParentalRating": None}}
    assert pick_user([kid, unrated, some_folders, guest, boss]) == "boss"
    assert pick_user([kid, guest]) == "guest"       # no limits beats administrator
    assert pick_user([kid, unrated, some_folders]) is None  # nobody: no answer
    assert pick_user([]) is None


async def test_a_listing_that_would_blank_many_ids_is_not_believed(db):
    for n in range(12):
        MOVIES[710000 + n] = {"id": 710000 + n, "title": f"Ready Film Number {n:02d}",
                              "release_date": "2020-01-01"}
    try:
        full = {("movie", 710000 + n): f"jf-{n}" for n in range(12)}
        lookup = FakeLookup(titles=dict(full))
        svc = service(db, lookup=lookup)
        await svc.submit_draft(draft(adults=[
            {"type": "movie", "title": f"Ready Film Number {n:02d}"} for n in range(12)]))
        day = datetime.date(2026, 12, 20)

        async def ready():
            return sum(i["ready"] for i in (await svc.active("adults", day))["rows"][0]["items"])

        assert await ready() == 12
        # A bad listing (wrong user) shows only 3 of the 12: nothing is blanked.
        lookup.titles = {k: v for k, v in list(full.items())[:3]}
        await svc.reconcile()
        assert await ready() == 12
        # One title really gone from Jellyfin: that one is blanked.
        lookup.titles = {k: v for k, v in list(full.items())[1:]}
        await svc.reconcile()
        assert await ready() == 11
    finally:
        for n in range(12):
            del MOVIES[710000 + n]


def test_home_release_rule():
    d = datetime.date
    cinema = {"results": [{"release_dates": [{"type": 3, "release_date": "2026-12-16T00:00:00.000Z"}]}]}
    digital_later = {"results": [{"release_dates": [
        {"type": 3, "release_date": "2026-12-16"}, {"type": 4, "release_date": "2027-02-01"}]}]}
    digital = {"results": [{"release_dates": [{"type": 3, "release_date": "2026-10-01"}]},
                           {"release_dates": [{"type": 4, "release_date": "2026-12-01"}]}]}
    today = d(2026, 12, 23)
    assert "only in cinemas" in checks.home_release_problem("2026-12-16", cinema, today)
    assert "only in cinemas" in checks.home_release_problem("2026-12-16", digital_later, today)
    assert checks.home_release_problem("2026-10-01", digital, today) is None
    assert checks.home_release_problem("2026-12-16", digital_later, d(2027, 2, 1)) is None
    # An old film is not asked for a home release entry.
    assert checks.home_release_problem("1946-12-20", {"results": []}, today) is None
    # Not out at all yet.
    assert "not released yet" in checks.home_release_problem("2027-03-01", cinema, today)
    assert checks.home_release_problem(None, cinema, today) is not None
    # The film database could not be asked: not held against the film.
    assert checks.home_release_problem("2026-12-16", None, today) is None


async def test_a_film_still_in_cinemas_is_dropped_even_when_copies_are_listed(db):
    """Measured 23 Dec 2026: Avengers: Doomsday (out 16 Dec) passed the copy
    check on camera recordings and fakes labelled as proper releases."""
    svc = service(db)  # the fake copy source says everything has a copy
    report = await svc.submit_draft(draft(adults=[
        {"type": "movie", "title": "Die Hard"},
        {"type": "movie", "title": "Big Cinema Film", "year": 2026},
        {"type": "movie", "title": "Next Year's Film"},
    ]))
    why = reasons(report, "adults")
    assert "only in cinemas" in why["Big Cinema Film"]
    assert "not released yet" in why["Next Year's Film"]
    assert [k["title"] for k in report["audiences"]["adults"]["rows"][0]["kept"]] == ["Die Hard"]
    # Neither was even asked about copies.
    assert [a[1] for a in svc.copy_checker.asked] == ["Die Hard"]


def test_camera_recordings_with_glued_tags_are_recognised():
    from backend.services.theme_service import _CINEMA_COPY

    for name in ("Avengers Doomsday (2026) 1080p HDCAMRip - x264 - 2.6GB.mkv",
                 "Film.2026.HD-CAM.x264", "Film 2026 CAMRip", "Film.2026.HDTSRip.x264",
                 "Film 2026 HQCAM", "Film.2026.TELESYNC.x264"):
        assert _CINEMA_COPY.search(name), name
    for name in ("Avengers.Doomsday.2026.1080p.WEB.h264-GRP", "Cameron.Diaz.Film.1080p.BluRay",
                 "Camp.Rock.2008.1080p.WEB-DL", "The.Holdovers.2023.1080p.AMZN.WEB-DL.DDP5.1"):
        assert not _CINEMA_COPY.search(name), name
