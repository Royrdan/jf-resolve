"""Files that hold several episodes: "S01E07E08", "S01E07-E08", "S01E07-08", "1x07-08".

Kids' shows are often listed as one entry per short but released as double
episodes, so matching only the first number leaves every second one "missing".
"""

import re
from typing import Optional, Tuple

# More than this is a pack label ("S01E01-E26"), not one file.
MAX_SPAN = 4

_SPAN = re.compile(
    r"(?<![a-z0-9])(?:s0*(\d{1,2})[\s._\-]*e0*(\d{1,3})(?!\d)|0*(\d{1,2})x0*(\d{1,3})(?!\d))"
    r"((?:"
    r"[\s._]*[-&+]?[\s._]*(?:s\d{1,2}[\s._]*)?e\d{1,3}(?!\d)"  # E08, -E08, .E08, -S01E08
    r"|-\d{1,2}(?![\dpi])"                                    # -08, but not -1080p / -720p
    r")+)",
    re.IGNORECASE,
)


def episode_span(name: str) -> Optional[Tuple[int, int, int]]:
    """(season, first, last) when the file name covers several episodes, else None."""
    for m in _SPAN.finditer((name or "").replace("\\", "/").rsplit("/", 1)[-1]):
        season = int(m.group(1) or m.group(3))
        first = int(m.group(2) or m.group(4))
        tail = m.group(5)
        if any(int(s) != season for s in re.findall(r"s(\d{1,2})", tail, re.I)):
            continue
        last = int(re.findall(r"(\d{1,3})(?!\d)", tail)[-1])
        if first < last < first + MAX_SPAN:
            return season, first, last
    return None


def in_span(name: str, season: int, episode: int) -> bool:
    span = episode_span(name)
    return bool(span and span[0] == season and span[1] <= episode <= span[2])
