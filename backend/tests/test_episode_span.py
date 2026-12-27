"""Double-episode files ("S01E07E08") must answer for BOTH episodes.

Regression (2026-12-27): The Cat in the Hat S01E08 was "not found" although every
pack had it, inside "...S01E07E08...mkv". Only the first number was recognised.
"""

import pytest

from test_torbox_foreign_pack import T
from backend.services.episode_span import episode_span, in_span

PACK = [
    {"id": n, "size": 1, "name": f"Pack/The.Cat.in.the.Hat.S01E{a:02d}E{a + 1:02d}.1080p.NF.WEB-DL.mkv"}
    for n, a in enumerate(range(1, 21, 2))
]


@pytest.mark.parametrize("name", [
    "Show.S01E07E08.1080p.mkv", "Show S01E07-E08.mkv", "Show.S01E07-08.720p.mkv",
    "Show.1x07-08.mkv", "Show.S01E07-S01E08.mkv", "s01e07.e08.mkv",
])
def test_double_names(name):
    assert episode_span(name) == (1, 7, 8)


@pytest.mark.parametrize("name", [
    "Show.S01E07.1080p.mkv", "Show.S01E07-1080p.mkv", "Show.S01E07-720p.mkv",
    "Show.S01E01-E26.mkv", "Show.S01E07 - 10 Things.mkv", "Show.S01E07.S02E08.mkv",
    "Show.S01E01-E02/1-07.mkv", "",
])
def test_not_double(name):
    assert episode_span(name) is None


def test_in_span():
    assert in_span("Show.S01E07E08.mkv", 1, 8)
    assert not in_span("Show.S01E07E08.mkv", 1, 9)
    assert not in_span("Show.S01E07E08.mkv", 2, 8)


def test_picker_finds_both_halves():
    s = T.TorBoxService("k")
    assert s._pick_file_id(PACK, 1, 7, None) == 3
    assert s._pick_file_id(PACK, 1, 8, None) == 3
    assert s._pick_file_id(PACK, 1, 40, None) is None


def test_single_episode_file_wins():
    s = T.TorBoxService("k")
    files = PACK + [{"id": 99, "size": 1, "name": "Show.S01E08.1080p.mkv"}]
    assert s._pick_file_id(files, 1, 8, None) == 99
