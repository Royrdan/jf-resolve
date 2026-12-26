"""Auto-populate must not add a TV show that has no episode past the release
buffer yet (it would land in Jellyfin as an empty show), and both nightly 3:00
jobs must tolerate starting late instead of being dropped by APScheduler.

Run: pytest backend/tests/test_populate_buffer.py
"""

import asyncio
import datetime
import importlib
import sys


def _import_real():
    stubs = {k: v for k, v in sys.modules.items()
             if k == "backend" or k.startswith("backend.")}
    for k in stubs:
        del sys.modules[k]
    try:
        pop = importlib.import_module("backend.services.populate_service")
        sched = importlib.import_module("backend.services.scheduler_service")
    finally:
        sys.modules.update(stubs)
    return pop, sched


populate_service, scheduler_service = _import_real()


class FakeSettings:
    def __init__(self, values):
        self.values = values

    async def get(self, key, default=None):
        return self.values.get(key, default)


class FakeTMDB:
    def __init__(self, shows):
        self.shows = shows

    async def get_popular(self, media_type, page=1):
        if media_type == "movie":
            return {"results": []}
        return {"results": [{"id": i} for i in self.shows]}

    async def get_tv_details(self, tmdb_id):
        return {"first_air_date": self.shows[tmdb_id]}


class FakeLibrary:
    def __init__(self):
        self.added = []

    async def is_in_library(self, tmdb_id, media_type):
        return False

    async def add_to_library(self, tmdb_id, media_type, **kw):
        self.added.append(tmdb_id)


def _days_ago(n):
    return (datetime.date.today() - datetime.timedelta(days=n)).isoformat()


def _run(shows, **settings):
    values = {"populate_sources": ["popular"], "populate_limit": 10,
              "release_buffer_days": 7, "filter_unreleased": True}
    values.update(settings)
    lib = FakeLibrary()
    svc = populate_service.PopulateService(None, FakeTMDB(shows), lib, FakeSettings(values))
    asyncio.run(svc.run_auto_populate())
    return lib.added


def test_skips_show_whose_first_episode_is_inside_buffer():
    added = _run({1: _days_ago(3), 2: _days_ago(30), 3: None})
    assert added == [2]


def test_buffer_edge_day_is_added():
    assert _run({1: _days_ago(9), 2: _days_ago(6)}) == [1]


def test_filter_off_adds_everything():
    assert _run({1: _days_ago(1), 2: None}, filter_unreleased=False) == [1, 2]


def test_nightly_jobs_tolerate_late_start():
    src = open(scheduler_service.__file__).read()
    assert src.count("misfire_grace_time=3600") == 2
    # Both nightly jobs carry the pair together. (A third job, the themed-rows
    # tick, also coalesces but has its own shorter grace time.)
    assert src.count("misfire_grace_time=3600,\n                coalesce=True") == 2
