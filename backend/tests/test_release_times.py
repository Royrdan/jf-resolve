"""Episodes appear at their real release moment, not on the bare US date.

Run: pytest backend/tests/test_release_times.py
"""

import asyncio
import importlib
import sys
from datetime import date, datetime, timezone

_stubs = {k: v for k, v in sys.modules.items() if k == "backend" or k.startswith("backend.")}
for _k in _stubs:
    del sys.modules[_k]
rt = importlib.import_module("backend.services.release_times")
sys.modules.update(_stubs)

HBO = [{"name": "HBO Max"}]


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def clock(now, tvmaze=(), networks=None, **kw):
    c = rt.ReleaseClock(5, "tt1", networks, now=now, **kw)
    c._tvmaze = list(tvmaze)
    return c


def out(c, day, season=1, number=3):
    return asyncio.run(c.is_out(season, {"episode_number": number, "air_date": day}))


def ep(day, airtime, stamp, season=1, number=3):
    return {"season": season, "number": number, "airdate": day, "airtime": airtime, "airstamp": stamp}


def test_harry_potter_ep3_is_11am_monday_brisbane():
    # TVmaze has no time for it, only the placeholder 12:00 UTC.
    blank = [ep("2027-01-03", "", "2027-01-03T12:00:00+00:00")]
    c = clock(utc(2027, 1, 4, 0, 59), blank, HBO)
    assert not out(c, "2027-01-03")
    assert c.upcoming == [utc(2027, 1, 4, 1, 0)]
    assert out(clock(utc(2027, 1, 4, 1, 0), blank, HBO), "2027-01-03")


def test_other_streaming_is_midnight_pacific_both_seasons():
    assert rt.usual_time(date(2027, 1, 3), [{"name": "Netflix"}]) == utc(2027, 1, 3, 8)
    assert rt.usual_time(date(2027, 7, 3)) == utc(2027, 7, 3, 7)


def test_exact_time_wins():
    e = [ep("2027-01-03", "21:00", "2027-01-04T02:00:00+00:00")]
    assert not out(clock(utc(2027, 1, 4, 1, 59), e, HBO), "2027-01-03")
    assert out(clock(utc(2027, 1, 4, 2, 0), e, HBO), "2027-01-03")


def test_different_season_numbering_matches_by_date_only_if_unambiguous():
    a = ep("2027-01-03", "20:00", "2027-01-04T01:00:00+00:00", season=9, number=1)
    b = dict(a, number=2)
    assert rt.match_tvmaze([a], 1, 3, date(2027, 1, 3)) == utc(2027, 1, 4, 1)
    assert rt.match_tvmaze([a, b], 1, 3, date(2027, 1, 3)) is None


def test_far_dates_undated_filter_off_and_buffer():
    now = utc(2027, 1, 4)
    assert out(clock(now), "2026-12-25")
    assert not out(clock(now), "2027-02-07")
    assert out(clock(now), None)
    assert out(clock(now, released_only=False), "2027-02-07")
    assert not out(clock(now, buffer_days=7), "2026-12-30")


def test_upcoming_file(tmp_path, monkeypatch):
    monkeypatch.setattr(rt, "UPCOMING_PATH", tmp_path / "u.json")
    c = clock(utc(2027, 1, 3), networks=HBO)
    assert not out(c, "2027-01-03")
    c.save_upcoming()
    assert rt.due_items(utc(2027, 1, 4, 0, 59)) == []
    assert rt.due_items(utc(2027, 1, 4, 1, 1)) == [5]
    later = clock(utc(2027, 1, 4, 1, 1), networks=HBO)
    assert out(later, "2027-01-03")
    later.save_upcoming()
    assert rt.load_upcoming() == {}
