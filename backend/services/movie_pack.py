"""Find one movie's file inside a torrent that may hold a whole franchise.

"Largest file" is right for a single-movie torrent (movie + extras) and wrong
for a collection: Harry Potter 1 played film 3 because film 3 was the biggest
of the 8 files in the pack (2026-12-27).
"""

import re
from typing import Callable, Dict, List, Optional

_YEAR = re.compile(r"(?<!\d)(?:19|20)\d{2}(?!\d)")
_SEQUEL = {"2", "3", "4", "5", "6", "7", "8", "9", "10",
           "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x"}


def _words(text: str) -> List[str]:
    text = re.sub(r"['’`]", "", text.lower()).replace("&", " and ")
    return re.findall(r"[^\W_]+", text)


def _label(path: str) -> str:
    """File name plus its own folder, without the torrent's root folder."""
    parts = [p for p in path.split("/") if p]
    if len(parts) > 1:
        parts = parts[1:]
    return " ".join(parts[-2:])


def _find(words: List[str], title: List[str]) -> int:
    """Index just past ``title`` as a consecutive run in ``words``, or -1."""
    n = len(title)
    for i in range(len(words) - n + 1):
        if words[i:i + n] == title:
            return i + n
    return -1


def names_movie(name: str, title: str) -> bool:
    """Whole-word title match, so "65" is not "x265" and "X" is not everything.
    Long titles may also be glued or split ("Spiderman" / "Spider-Man")."""
    want = _words(title)
    glued = "".join(want)
    have = _words(name)
    return bool(want) and (
        _find(have, want) >= 0 or (len(glued) >= 8 and glued in "".join(have))
    )


def movie_files(
    files: List[Dict],
    title: Optional[str],
    year: Optional[int],
    name_of: Callable[[Dict], str],
    size_of: Callable[[Dict], int],
) -> List[Dict]:
    """The files that can be this movie. [] means a pack without it."""
    want = _words(title or "")
    if len(files) < 2 or not want:
        return files

    in_title = set(_YEAR.findall(title))
    info = []
    for f in files:
        label = _label(name_of(f))
        years = {int(y) for y in _YEAR.findall(label) if y not in in_title}
        info.append((f, _words(label), years))

    if year:
        dated = [(f, w, y) for f, w, y in info if int(year) in y]
        titled = [f for f, w, _ in dated if _find(w, want) >= 0]
        if titled:
            return titled
        # Other-region title ("Sorcerer's Stone"): the year alone settles it,
        # but only when the pack dates its files individually.
        if dated and len(set().union(*(y for _, _, y in info))) > 1:
            return [f for f, _, _ in dated]

    # No year in the file name: go by title, but "Cars 2" is not "Cars".
    titled = []
    for f, w, years in info:
        end = _find(w, want)
        if end < 0 or (end < len(w) and w[end] in _SEQUEL):
            continue
        if year and years and min(abs(y - int(year)) for y in years) > 1:
            continue
        titled.append(f)
    if titled:
        return titled

    # Nothing names this movie. Several full-length files, or files from
    # different years, make it a collection: refuse rather than guess.
    biggest = max(size_of(f) for f in files)
    full_length = [f for f in files if size_of(f) >= biggest * 0.4]
    big_years = set().union(*(y for f, _, y in info if f in full_length))
    if len(full_length) >= 3 or len(big_years) > 1:
        return []
    return files


def hinted_file(
    files: List[Dict],
    hint: Optional[str],
    name_of: Callable[[Dict], str],
    normalise: Callable[[str], str],
) -> Optional[Dict]:
    """The file named by the source's description.

    Addons put several lines in it (pack name, file name, seeders), so each
    line is compared on its own."""
    lines = {normalise(x.split("/")[-1]) for x in (hint or "").splitlines()}
    lines.add(normalise(hint or ""))
    lines.discard("")
    for f in files:
        if normalise(name_of(f).split("/")[-1]) in lines:
            return f
    return None
