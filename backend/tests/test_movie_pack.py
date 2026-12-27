"""A movie must never be served from another film's file in a collection.

Run: pytest backend/tests/test_movie_pack.py -q
"""

import asyncio

from test_torbox_foreign_pack import T

WES = " (1080p DS4K BluRay x265 10-bit HDR AAC 7.1) [WeSLeY].mkv"
ROOT = "Harry Potter Complete Franchise (2001-2011)/"
HP = [
    {"id": 1, "size": 945, "name": ROOT + "1. Harry Potter and the Philosopher's Stone (2001) Theatrical Cut" + WES},
    {"id": 7, "size": 848, "name": ROOT + "2. Harry Potter and the Chamber of Secrets (2002)" + WES},
    {"id": 3, "size": 986, "name": ROOT + "3. Harry Potter and the Prisoner of Azkaban (2004)" + WES},
    {"id": 2, "size": 918, "name": ROOT + "7. Harry Potter and the Deathly Hallows - Part 1 (2010)" + WES},
    {"id": 5, "size": 933, "name": ROOT + "8. Harry Potter and the Deathly Hallows - Part 2 (2011)" + WES},
]
DESC = ROOT[:-1] + "\n" + HP[0]["name"].split("/")[1] + "\n👤 11 💾 8.81 GB ⚙️ 1337x"


def pick(files, title, year, hint=None):
    s = T.TorBoxService("x")
    s.movie = (title, year)
    return s._pick_file_id(files, None, None, hint)


def F(*names):
    return [{"id": i, "size": 100 + i, "name": "Pack/" + n} for i, n in enumerate(names)]


def test_right_film_from_pack():
    assert pick(HP, "Harry Potter and the Philosopher's Stone", 2001) == 1
    assert pick(HP, "Harry Potter and the Chamber of Secrets", 2002) == 7
    assert pick(HP, "Harry Potter and the Deathly Hallows: Part 1", 2010) == 2
    assert pick(HP, "Harry Potter and the Deathly Hallows: Part 2", 2011) == 5


def test_description_line_alone_is_enough():
    assert pick(HP, None, None, DESC) == 1


def test_other_region_title_uses_year():
    assert pick(HP, "Harry Potter and the Sorcerer's Stone", 2001) == 1


def test_missing_film_is_refused():
    assert pick(HP, "Harry Potter and the Goblet of Fire", 2005) is None
    assert pick(F("HP1.mkv", "HP2.mkv", "HP3.mkv"), "Harry Potter", 2001) is None


def test_sequels():
    assert pick(F("Cars.mkv", "Cars 2.mkv", "Cars 3.mkv"), "Cars", 2006) == 0
    assert pick(F("Cars.mkv", "Cars 2.mkv", "Cars 3.mkv"), "Cars 2", 2011) == 1


def test_single_movie_still_largest():
    files = F("abc-clip.mkv", "00800.m2ts")
    files[0]["size"] = 5
    assert pick(files, "Some Film", 2020) == 1


def test_library_lookup_picks_the_film():
    s = T.TorBoxService("x")
    pack = {"id": 9, "hash": "h", "name": "Frozen Frozen II Collection 2013-2019 1080p",
            "files": [
                {"id": 0, "size": 200 << 20, "name": "p/Frozen (2013) 1080p.mkv"},
                {"id": 1, "size": 900 << 20, "name": "p/Frozen II (2019) 1080p.mkv"}]}

    async def lib():
        return [pack]

    async def dl(tid, fid):
        return f"file:{fid}"
    s._library, s.request_dl = lib, dl
    assert asyncio.run(s.find_movie_stream("Frozen", 2013)) == "file:0"
    assert asyncio.run(s.find_movie_stream("Frozen II", 2019)) == "file:1"


def test_short_titles_need_whole_words():
    assert not T.names_movie("Frog.and.Toad.2023.x265", "65")
    assert not T.names_movie("Teletubbies.2022.x264", "X")
    assert T.names_movie("X.2022.2160p.WEB.x265", "X")
    assert T.names_movie("Spider-Man.No.Way.Home.2021", "Spiderman: No Way Home")
