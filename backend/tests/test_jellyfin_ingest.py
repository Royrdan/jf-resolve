"""Tests for the Jellyfin ingest add-on hand-off in LibraryService.add_to_library.

Why it exists: a brand-new show folder makes Jellyfin's file watcher refresh the
whole "shows" root (~1,900 series, walked one by one), so a new show's episodes
can take an hour to appear. The "JfResolve Ingest" Jellyfin add-on fixes that:
jf-resolve calls  POST /JfResolveIngest/Begin?path=<folder>  BEFORE creating the
folder (the watcher then ignores it) and  POST /JfResolveIngest/Complete?path=...
AFTER the files are written (the add-on creates and fills just that show).

Properties locked down here:
* setting off (default) -> no calls at all, behaviour exactly as before;
* setting on -> Begin happens before the folder exists, Complete after the
  .strm files exist, both with the show's folder path and the API key;
* any add-on failure (connection refused, HTTP 500, timeout) never breaks the
  add — files are still written and the item is still returned;
* if Begin failed, Complete is not called (the normal watcher path takes over).

Run (needs requirements.txt + pytest):  pytest backend/tests/test_jellyfin_ingest.py
"""

import asyncio
import importlib
import sys
from pathlib import Path


def _import_real():
    # Other test files stub `backend.*` packages in sys.modules at collection
    # time; import the real modules with those stubs set aside, then put the
    # stubs back so those tests keep working.
    # Some also replace `httpx` itself with a stub.
    stubs = {k: v for k, v in sys.modules.items()
             if k == "backend" or k.startswith("backend.")
             or (k == "httpx" and not hasattr(v, "MockTransport"))}
    for k in stubs:
        del sys.modules[k]
    try:
        real_httpx = importlib.import_module("httpx")
        ingest = importlib.import_module("backend.services.jellyfin_ingest")
        library = importlib.import_module("backend.services.library_service")
    finally:
        sys.modules.update(stubs)
    return real_httpx, ingest, library.LibraryService


httpx, jellyfin_ingest, LibraryService = _import_real()


class FakeSettings:
    def __init__(self, values):
        self.values = values

    async def get(self, key, default=None):
        return self.values.get(key, default)


class FakeTMDB:
    async def get_tv_details(self, tmdb_id):
        return {"name": "Test Show", "first_air_date": "2020-01-01",
                "number_of_seasons": 1, "number_of_episodes": 2}

    async def get_movie_details(self, tmdb_id):
        return {"title": "Test Movie", "release_date": "2021-05-05"}

    async def get_imdb_id(self, tmdb_id, media_type):
        return "tt1234567"

    def is_anime(self, details):
        return False


class FakeDB:
    def add(self, item):
        self.item = item

    async def commit(self):
        pass

    async def refresh(self, item):
        pass


def make_service(tmp_path, monkeypatch, extra_settings, handler, events):
    settings = {
        "jellyfin_tv_path": str(tmp_path / "shows"),
        "jellyfin_movie_path": str(tmp_path / "movies"),
        "jellyfin_server_url": "http://jf.test:8096",
        "jellyfin_api_key": "KEY123",
        "trigger_jellyfin_scan": False,
    }
    settings.update(extra_settings)
    svc = LibraryService(FakeDB(), FakeTMDB(), FakeSettings(settings))

    async def not_in_library(tmdb_id, media_type):
        return False

    async def qualities(media_type, q):
        return q

    async def fake_create(item, details, quality_versions):
        folder = Path(item.folder_path)
        events.append(("create_start", folder.exists()))
        season = folder / "Season 01"
        season.mkdir(parents=True)
        (season / "Test Show (2020) - S01E01.strm").write_text("x")
        events.append(("files_written", True))

    monkeypatch.setattr(svc, "is_in_library", not_in_library)
    monkeypatch.setattr(svc, "_resolve_movie_qualities", qualities)
    monkeypatch.setattr(svc, "_create_strm_files", fake_create)

    transport = httpx.MockTransport(handler)
    real_client = httpx.AsyncClient

    def client_factory(*args, **kwargs):
        kwargs["transport"] = transport
        return real_client(*args, **kwargs)

    monkeypatch.setattr(jellyfin_ingest.httpx, "AsyncClient", client_factory)
    return svc


def recording_handler(events, tmp_path, status=200, fail_on=None):
    def handler(request: httpx.Request):
        step = request.url.path.rsplit("/", 1)[-1]
        path = request.url.params.get("path")
        folder_exists = Path(path).exists() if path else None
        events.append((step, path, folder_exists, request.headers.get("X-Emby-Token")))
        if fail_on == step:
            if status is None:
                raise httpx.ConnectError("refused", request=request)
            return httpx.Response(status)
        return httpx.Response(200 if step == "Begin" else 202, json={})
    return handler


def run(coro):
    return asyncio.run(coro)


def test_setting_off_makes_no_calls(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch, {}, recording_handler(events, tmp_path), events)
    item = run(svc.add_to_library(1, "tv", ["1080p"]))
    assert item.title == "Test Show"
    assert [e[0] for e in events] == ["create_start", "files_written"]


def test_begin_before_folder_and_complete_after_files(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch, {"jellyfin_ingest_plugin": True},
                       recording_handler(events, tmp_path), events)
    run(svc.add_to_library(1, "tv", ["1080p"]))
    folder = str(tmp_path / "shows" / "Test Show (2020)")
    steps = [e[0] for e in events]
    assert steps == ["Begin", "create_start", "files_written", "Complete"]
    begin, complete = events[0], events[-1]
    assert begin[1] == folder and begin[2] is False and begin[3] == "KEY123"
    assert complete[1] == folder and complete[2] is True and complete[3] == "KEY123"


def test_movie_also_uses_ingest(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch, {"jellyfin_ingest_plugin": True},
                       recording_handler(events, tmp_path), events)
    run(svc.add_to_library(2, "movie", ["1080p"]))
    assert [e[0] for e in events] == ["Begin", "create_start", "files_written", "Complete"]
    assert events[0][1] == str(tmp_path / "movies" / "Test Movie (2021)")


def test_begin_connection_refused_still_writes_files_and_skips_complete(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch, {"jellyfin_ingest_plugin": True},
                       recording_handler(events, tmp_path, status=None, fail_on="Begin"), events)
    item = run(svc.add_to_library(1, "tv", ["1080p"]))
    assert item.title == "Test Show"
    assert [e[0] for e in events] == ["Begin", "create_start", "files_written"]
    assert (tmp_path / "shows" / "Test Show (2020)" / "Season 01").is_dir()


def test_begin_http_500_still_writes_files(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch, {"jellyfin_ingest_plugin": True},
                       recording_handler(events, tmp_path, status=500, fail_on="Begin"), events)
    run(svc.add_to_library(1, "tv", ["1080p"]))
    assert [e[0] for e in events] == ["Begin", "create_start", "files_written"]


def test_complete_failure_does_not_break_add(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch, {"jellyfin_ingest_plugin": True},
                       recording_handler(events, tmp_path, status=404, fail_on="Complete"), events)
    item = run(svc.add_to_library(1, "tv", ["1080p"]))
    assert item.title == "Test Show"
    assert [e[0] for e in events] == ["Begin", "create_start", "files_written", "Complete"]


def test_missing_url_or_key_makes_no_calls(tmp_path, monkeypatch):
    events = []
    svc = make_service(tmp_path, monkeypatch,
                       {"jellyfin_ingest_plugin": True, "jellyfin_api_key": ""},
                       recording_handler(events, tmp_path), events)
    run(svc.add_to_library(1, "tv", ["1080p"]))
    assert [e[0] for e in events] == ["create_start", "files_written"]
