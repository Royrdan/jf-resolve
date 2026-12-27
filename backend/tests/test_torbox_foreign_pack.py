"""TorBox library lookup must skip foreign-dub packs by torrent name.

Regression (2026-11-18): Peppa Pig S05E08/E09 played Ukrainian from the library
pack "Свинка Пеппа  Peppa Pig [S05] (2018) SATRip | UKR". Its file paths carry no
language marker and its audio tracks carry NO language tag at all, so the ffprobe
gate saw them as neutral and passed them. The torrent name was the only signal.

Run: /tmp/jfrtest-venv/bin/pytest backend/tests/test_torbox_foreign_pack.py -q --asyncio-mode=auto
"""

import asyncio
import importlib.util
import os
import sys
import types


def _load():
    pkg = types.ModuleType("backend"); pkg.__path__ = []
    svc = types.ModuleType("backend.services"); svc.__path__ = [os.path.join(os.path.dirname(__file__), "..", "services")]
    logm = types.ModuleType("backend.services.log_service")

    class _L:
        def __getattr__(self, n):
            return lambda *a, **k: None

    logm.log_service = _L()
    sys.modules.update({
        "backend": pkg, "backend.services": svc,
        "backend.services.log_service": logm,
    })

    def load(name, path):
        spec = importlib.util.spec_from_file_location(name, path)
        m = importlib.util.module_from_spec(spec)
        m.__package__ = "backend.services"
        sys.modules[name] = m
        spec.loader.exec_module(m)
        return m

    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for mod in ("zilean_service", "stream_validator", "rd_service", "stremio_service"):
        load(f"backend.services.{mod}", os.path.join(here, f"services/{mod}.py"))
    return load("backend.services.torbox_service", os.path.join(here, "services/torbox_service.py"))


T = _load()

UKR_PACK = {
    "id": 149108192,
    "name": "Свинка Пеппа  Peppa Pig [S05] (2018) SATRip | UKR",
    "files": [{"id": 9, "name": "Peppa Pig SATRip/Peppa Pig S05 SATRip/S05E09.Simple Science.SATRip.mkv", "size": 1}],
}
ENG_PACK = {
    "id": 1,
    "name": "Peppa Pig Season 05",
    "files": [{"id": 7, "name": "Peppa Pig Season 05/Peppa Pig - S05E09 - Simple Science.mkv", "size": 1}],
}
MULTI_PACK = {"id": 2, "name": "Peppa.Pig.S05.MULTi.1080p.WEB-DL.x264-jdox", "files": []}


def _svc(library):
    s = T.TorBoxService.__new__(T.TorBoxService)
    served = []

    async def get_library():
        return library

    async def request_dl(tid, fid):
        served.append(tid)
        return f"https://cdn/{tid}/{fid}"

    s.get_library = get_library
    s.request_dl = request_dl
    return s, served


def test_foreign_only_pack_skipped_english_served():
    s, served = _svc([UKR_PACK, ENG_PACK])
    url = asyncio.run(s.find_episode_stream("Peppa Pig", 5, 9, "auto"))
    assert url == "https://cdn/1/7"
    assert served == [1]


def test_foreign_only_pack_alone_defers_to_walk():
    s, served = _svc([UKR_PACK])
    assert asyncio.run(s.find_episode_stream("Peppa Pig", 5, 9, "auto")) is None
    assert served == []


def test_name_classifier():
    assert T.is_foreign_only_release(UKR_PACK["name"])
    assert not T.is_foreign_only_release(ENG_PACK["name"])
    assert not T.is_foreign_only_release(MULTI_PACK["name"])  # English present; ffprobe gate decides


# Regression (2026-12-02): Bluey S02E51 played Mandarin. The pack ships every
# episode in an English-dub folder AND a Chinese-dub folder, same filename.
_BLUEY_ROOT = "Bluey.S01-S3.1080p.bilibili.WEBRip.2.0.x264-APEXFORCE/" * 3
BLUEY_PACK = {
    "id": 3,
    "name": "Bluey.S01-S3.1080p.bilibili.WEBRip.2.0.x264-APEXFORCE",
    "files": [
        {"id": 11, "size": 1, "name": _BLUEY_ROOT + "中文配音 (中文字幕)/第二季 (Season 2)/Bluey.S02E51.1080p.bilibili.WEBRip.2.0.x264-APEXFORCE.mp4"},
        {"id": 12, "size": 1, "name": _BLUEY_ROOT + "英文配音 (中文 + 英文字幕)/第二季 (Season 2)/Bluey.S02E51.1080p.bilibili.WEBRip.2.0.x264-APEXFORCE.mp4"},
    ],
}


def test_multilang_pack_serves_english_dub_folder():
    s, served = _svc([BLUEY_PACK])
    assert asyncio.run(s.find_episode_stream("Bluey", 2, 51, "auto")) == "https://cdn/3/12"


def test_pick_file_id_skips_chinese_dub_folder():
    s = T.TorBoxService.__new__(T.TorBoxService)
    assert s._pick_file_id(BLUEY_PACK["files"], 2, 51, None) == 12


def test_dub_path_marker_ignores_subtitle_note():
    assert T.FOREIGN_DUB_PATH.search("中文配音 (中文字幕)")
    assert not T.FOREIGN_DUB_PATH.search("英文配音 (中文 + 英文字幕)")


def test_same_tier_prefers_bigger_file():
    small = {"id": 4, "name": "Bluey.S01-S3.1080p.bilibili.WEBRip.2.0.x264-APEXFORCE",
             "files": [{"id": 41, "size": 47 << 20, "name": "x/英文配音/Bluey.S02E51.1080p.bilibili.WEBRip.mp4"}]}
    big = {"id": 5, "name": "Bluey.2018.S02.1080p.BluRay.H264-REACTANT",
           "files": [{"id": 51, "size": 646 << 20, "name": "Bluey.2018.S02.1080p.BluRay.H264-REACTANT/Bluey.2018.S02E51.1080p.BluRay.H264-REACTANT.mkv"}]}
    s, served = _svc([small, big])
    assert asyncio.run(s.find_episode_stream("Bluey", 2, 51, "auto")) == "https://cdn/5/51"


def test_uaflix_release_is_foreign_only():
    """2026-12-22: "Unbearable Christmas" resumed in another language. Its audio
    was tagged `und` and the group name (Uaflix, Ukrainian) was the only signal."""
    from backend.services.stremio_service import is_foreign_only_release

    assert is_foreign_only_release(
        "Unbearable.Christmas.2026.1080p.WEBRip.x264.AAC.Uaflix"
    )
    assert not is_foreign_only_release(
        "Unbearable Christmas (2026) [2160p] [4K] [WEB] [5.1] [YTS.GG - YTS.BZ]"
    )
    assert not is_foreign_only_release(
        "Unbearable Christmas 2026 1080p WEB-DL HEVC x265 5.1 BONE"
    )


def _paged(pages):
    s = T.TorBoxService("k")

    async def _request(method, path, params=None, **k):
        return pages[params["offset"] // 1000]

    s._request = _request
    s._envelope = lambda r: r
    return s


def test_library_reads_every_page():
    """TorBox stops at 1000 per call; the hidden rest looked like our own spares."""
    pages = [[{"id": i} for i in range(1000)], [{"id": i} for i in range(1000, 1924)]]
    assert len(asyncio.run(_paged(pages).get_library())) == 1924


def test_library_is_never_partial():
    pages = [[{"id": i} for i in range(1000)], None]
    assert asyncio.run(_paged(pages).get_library()) == []
