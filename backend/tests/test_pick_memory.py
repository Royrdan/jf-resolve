"""Resume serves the same copy; bad copies are dropped; spares are tidied up.

End-to-end through the real /resolve route with TorBox, ffprobe, Jellyfin, TMDB and
the source search faked. The scenario is 2026-12-22: first play good (4K), resume
1h40m later served an unlabelled Ukrainian dub from the pre-flight leftovers.

Run on its own (other test files stub the backend package):
  pytest backend/tests/test_pick_memory.py -q --asyncio-mode=auto
"""

import os
import tempfile
import time

os.environ["DATABASE_URL"] = (
    "sqlite+aiosqlite:///" + tempfile.mkdtemp() + "/t.db"
)

import httpx  # noqa: E402
import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402

from backend import database  # noqa: E402
from backend.api import stream  # noqa: E402
from backend.api.auth import get_current_user  # noqa: E402
from backend.services import pick_memory as pm  # noqa: E402
from backend.services import resolve_progress  # noqa: E402
from backend.services.stream_validator import ProbeResult  # noqa: E402
from backend.services.torbox_service import TorBoxService  # noqa: E402

H = {n: c * 40 for n, c in zip(("uhd", "dub", "yts", "bone", "mine"), "abcde")}
NAMES = {
    "uhd": "Some Film (2026) [2160p] [4K] [WEB] [5.1] [YTS]",
    "dub": "Some.Film.2026.1080p.WEBRip.x264.AAC.Zzflix",
    "yts": "Some Film (2026) [1080p] [WEBRip] [5.1] [YTS]",
    "bone": "Some Film 2026 1080p WEB-DL HEVC x265 5.1 BONE",
}
SIZES = {"uhd": 4500, "dub": 3100, "yts": 1900, "bone": 1500}
KEY, TITLE = "movie:1:None:None:auto:0", "movie:1"
URL = "/api/stream/resolve/movie/1?quality=auto&index=0&imdb_id=tt1"


class World:
    def __init__(self):
        self.library = {}    # short name -> torrent id
        self.search = ["uhd", "dub", "yts", "bone"]
        self.langs = {"uhd": "", "dub": "", "yts": "", "bone": "eng"}
        self.broken = {}     # short name -> reason
        self.dead = set()
        self.deleted = []
        self.plays = []      # (start, stop)
        self.next_id = 100
        self.settings = {
            "torbox_api_key": "k", "tmdb_api_key": "k", "rd_direct_enabled": True,
            "series_preferred_quality": "4k", "stremthru_enabled": True,
            "stremthru_url": "http://st", "tracker_scrape_enabled": False,
            "jellyfin_server_url": "http://jf", "jellyfin_api_key": "k",
            "stremio_manifest_urls": [],
        }

    def add(self, n):
        if n not in self.library:
            self.next_id += 1
            self.library[n] = self.next_id


def short(infohash):
    return next(n for n, h in H.items() if h == infohash)


@pytest.fixture
async def world(monkeypatch):
    w = World()
    async with database.engine.begin() as c:
        await c.run_sync(database.Base.metadata.drop_all)
    await database.init_db()
    for d in (stream.RESOLVE_CACHE, pm._protected, pm._feedback_seen,
              pm._feedback_locks, pm._item_keys, TorBoxService.recently_resolved):
        d.clear()

    def files(n):
        return [{"id": 0, "name": f"{NAMES[n]}/{NAMES[n]}.mkv", "size": SIZES[n] * 10**6}]

    async def get_library(self):
        return [{"id": t, "hash": H[n], "name": NAMES[n], "files": files(n)}
                for n, t in w.library.items()]

    async def list_files(self, tid):
        return files(next(n for n, t in w.library.items() if t == tid))

    async def check_cached(self, h):
        return {"files": files(short(h))}

    async def check_batch(self, hs):
        return set(hs)

    async def create(self, h):
        w.add(short(h))
        return w.library[short(h)]

    async def request_dl(self, tid, fid):
        n = next(n for n, t in w.library.items() if t == tid)
        return f"https://cdn/{n}"

    async def delete_torrent(self, tid):
        n = next(n for n, t in w.library.items() if t == tid)
        w.deleted.append(n)
        del w.library[n]
        return True

    for name, fn in dict(get_library=get_library, list_files=list_files,
                         check_cached=check_cached, check_cached_batch=check_batch,
                         create_torrent=create, request_dl=request_dl,
                         delete_torrent=delete_torrent).items():
        monkeypatch.setattr(TorBoxService, name, fn)

    async def validate(self, url):
        n = url.rsplit("/", 1)[-1]
        if n in w.broken:
            return ProbeResult(ok=False, reason=w.broken[n])
        return ProbeResult(ok=True, audio_codec="aac", audio_langs=[w.langs[n]],
                           sub_langs=["eng"], default_audio_lang=w.langs[n])

    monkeypatch.setattr(stream.StreamValidator, "validate", validate)
    monkeypatch.setattr(stream.StreamValidator, "available", staticmethod(lambda: True))

    async def get(self, key, default=None):
        return w.settings.get(key, default)

    async def noop(self, *a, **k):
        return None

    monkeypatch.setattr(stream.SettingsManager, "get", get)
    monkeypatch.setattr(stream.SettingsManager, "load_cache", noop)

    async def details(self, _id):
        return {"title": "Some Film", "release_date": "2026-12-01"}

    monkeypatch.setattr(stream.TMDBService, "get_movie_details", details)

    async def streams(self, *a, **k):
        return [{"infoHash": H[n], "fileIdx": 0, "title": NAMES[n], "name": NAMES[n]}
                for n in w.search]

    monkeypatch.setattr(stream.StremThruService, "get_movie_streams", streams)

    async def head(self, url, **k):
        n = str(url).rsplit("/", 1)[-1]
        return httpx.Response(404 if n in w.dead else 200,
                              request=httpx.Request("HEAD", url))

    monkeypatch.setattr(httpx.AsyncClient, "head", head)

    async def judge(cache_key, pick, settings):
        return pm.judge(w.plays, pick.picked_at, time.time(), bool(pick.confirmed))

    monkeypatch.setattr(pm, "_judge_from_jellyfin", judge)
    w.scheduled = []
    monkeypatch.setattr(pm, "schedule_cleanup",
                        lambda svc, added: w.scheduled.append((svc, set(added))))

    app = FastAPI()
    app.include_router(stream.router)
    app.dependency_overrides[get_current_user] = lambda: None
    async with httpx.AsyncClient(app=app, base_url="http://t") as client:
        async def play(expire=True):
            if expire:
                stream.RESOLVE_CACHE.clear()
            pm._feedback_seen.update(
                {k: (0.0, v[1]) for k, v in pm._feedback_seen.items()}
            )
            r = await client.get(URL, follow_redirects=False)
            return r.headers["location"].rsplit("/", 1)[-1] if r.status_code == 302 else r.status_code

        w.play = play
        yield w


async def tidy(w):
    for svc, added in w.scheduled:
        await pm.record_added(added)
    TorBoxService.recently_resolved.clear()
    return await pm.delete_spares(w.scheduled[-1][0]) if w.scheduled else []


async def test_resume_opens_the_same_copy_even_with_better_ranked_leftovers(world):
    first = await world.play()
    for n in ("uhd", "dub", "yts", "bone"):
        world.add(n)
    assert [await world.play() for _ in range(3)] == [first] * 3


async def test_labelled_english_beats_unlabelled_4k(world):
    assert await world.play() == "bone"


async def test_unlabelled_is_still_served_when_nothing_is_labelled(world):
    world.langs["bone"] = ""
    assert await world.play() == "uhd"


async def test_does_not_drop_below_1080p_for_a_label(world, monkeypatch):
    monkeypatch.setitem(NAMES, "bone", "Some Film 2026 480p WEB-DL x265 BONE")
    assert await world.play() == "uhd"


async def test_library_starts_at_the_best_copy_every_time(world):
    """The original bug: the failover index skipped the best copy."""
    world.langs = {n: "eng" for n in world.langs}
    for n in ("uhd", "dub", "yts", "bone"):
        world.add(n)
    world.settings["remember_picks_enabled"] = False
    assert [await world.play() for _ in range(3)] == ["uhd"] * 3


async def test_unlabelled_library_copy_served_when_search_is_empty(world):
    world.add("uhd")
    world.search = []
    assert await world.play() == "uhd"


async def test_only_our_unused_spares_are_deleted(world):
    H_mine = "yts"
    world.add(H_mine)  # the user's own torrent, there before the play
    served = await world.play()
    await tidy(world)
    assert served in world.library and H_mine in world.library
    assert served not in world.deleted and H_mine not in world.deleted
    assert set(world.library) == {served, H_mine}


async def test_failed_library_read_never_leads_to_deleting(world, monkeypatch):
    async def empty(self):
        return []

    world.add("yts")
    monkeypatch.setattr(TorBoxService, "get_library", empty)
    await world.play()
    assert world.scheduled == []


async def test_proven_bad_pick_is_blocked_for_good(world):
    assert await world.play() == "bone"
    world.broken["bone"] = "foreign_audio (audio=['ukr'])"
    second = await world.play()
    assert second != "bone"
    world.broken.clear()
    world.scheduled and await tidy(world)
    assert await world.play() == second
    assert H["bone"] in (await pm.get_rejected(TITLE))[0]


async def test_slow_copy_is_skipped_once_not_blocked(world):
    assert await world.play() == "bone"
    world.broken["bone"] = "probe_failed"
    assert await world.play() != "bone"
    assert await pm.get_rejected(TITLE) == (set(), set())
    await tidy(world)
    assert "bone" in world.library  # may still be playing on a TV


async def test_dead_link_is_blocked(world):
    assert await world.play() == "bone"
    world.broken["bone"], world.dead = "probe_failed", {"bone"}
    assert await world.play() != "bone"
    assert H["bone"] in (await pm.get_rejected(TITLE))[0]


async def test_opened_and_closed_twice_moves_on_but_keeps_the_torrent(world):
    assert await world.play() == "bone"
    t = time.time()
    world.plays = [(t + .001, t + .002)]
    assert await world.play(expire=False) == "bone"
    world.plays.append((t + .003, t + .004))
    second = await world.play(expire=False)
    assert second != "bone"
    # The loading page says so, and a second request does not change the wording.
    assert board()["message"] == "Different copy found — starting playback"
    assert await world.play(expire=False) == second
    assert board()["message"] == "Different copy found — starting playback"
    await tidy(world)
    assert "bone" in world.library


def board():
    return next(iter(resolve_progress._BOARD.values()))


async def open_twice(w):
    t = time.time()
    w.plays = [(t + .001, t + .002), (t + .003, t + .004)]


async def test_only_copy_comes_back_and_says_so(world):
    world.search = ["bone"]
    assert await world.play() == "bone"
    await open_twice(world)
    assert await world.play(expire=False) == "bone"
    assert board()["message"] == "No other copy found — playing the same one"


async def test_copies_take_turns_once_all_were_skipped(world):
    first = await world.play()
    seen = [first]
    for _ in range(12):
        await open_twice(world)
        nxt = await world.play(expire=False)
        assert nxt != seen[-1]
        assert board()["message"] == "Different copy found — starting playback"
        seen.append(nxt)
        if len(seen) > 2 and nxt == first:
            break
    assert seen[-1] == first and len(set(seen)) == len(seen) - 1


async def test_skipped_copy_is_the_last_resort(world):
    world.search = ["bone"]
    assert await world.play() == "bone"
    await pm.reject(TITLE, H["bone"], "opened and closed twice", hard=False)
    assert await world.play() == "bone"


def test_judge():
    now = 10_000.0
    short = [(now - 90, now - 60), (now - 50, now - 10)]
    assert pm.judge(short, 0, now, False)[0] == "reject"
    assert pm.judge(short[:1], 0, now, False)[0] == "recheck"
    assert pm.judge(short, now, now, False)[0] == "ok"          # before this pick
    assert pm.judge(short, 0, now, True)[0] == "reject"         # even if watched before
    assert pm.judge([(0, 4000)] + short, 0, now, False)[0] == "reject"
    assert pm.judge([(0, 4000)], 0, now, False)[0] == "good"
    # Harry Potter, 27 Dec: open 66 s, then 43 s, third open 17 s later
    hp = [(now - 135, now - 69), (now - 60, now - 17)]
    assert pm.judge(hp, 0, now, True)[0] == "reject"
    assert pm.judge([(now - 301, now - 200), (now - 60, now - 17)], 0, now, True)[0] == "recheck"
    assert pm.judge([(0, 10), (20, 30)], 0, now, False)[0] == "ok"  # long ago


def test_completed_plays_from_the_real_log():
    """Jellyfin's own entries from 2026-12-22, repeats included."""
    def e(t, kind):
        return {"Date": f"2026-12-22T10:{t}Z", "Type": kind, "ItemId": "i", "UserId": "u"}
    go, end = "VideoPlayback", "VideoPlaybackStopped"
    log = [e("01:37.0171167", go), e("01:39.1553118", end), e("01:47.1698935", go),
           e("02:17.4051573", end), e("02:17.4761881", end), e("02:17.5650523", go),
           e("02:23.0199254", go), e("02:38.0093438", end)]
    assert [round(b - a) for a, b in pm.completed_plays(log[::-1], "i")] == [2, 30, 20]


def test_identity_from_strm_url():
    base = "http://192.168.30.147:8766/api/stream/resolve/"
    assert pm.identity_from_url(base + "movie/5?quality=auto") == ("movie", "5", "None", "None")
    assert pm.identity_from_url(base + "tv/5?season=2&episode=7") == ("tv", "5", "2", "7")
    assert pm.identity_from_url("/media/x.mkv") is None
