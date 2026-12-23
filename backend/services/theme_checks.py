"""Pure rules for themed rows. No network, no database — everything here is a
plain function so the rules can be tested exactly as they run.

The rules (decided 23 Dec 2026):
* a row is active when  starts <= today <= ends  on the BRISBANE calendar;
* a title must be found in the film database under (nearly) the name given;
* an episode is found by its NAME inside the show. The season and episode numbers
  in a draft are never trusted — they are only a tie-break when the same name
  appears twice — and are replaced by the film database's numbers;
* a kids title needs a minimum age and it must be under 8.
"""

import datetime
import difflib
import re
import unicodedata
from typing import Dict, Iterable, List, Optional, Tuple

AUDIENCES = ("kids", "adults")
ITEM_TYPES = ("movie", "series", "episode")
MAX_ITEMS_PER_ROW = 30
KIDS_MAX_AGE = 8  # a kids title must be suitable BELOW this age

# Brisbane has no daylight saving, so a fixed offset is exact (and needs no
# timezone database inside the container).
BRISBANE = datetime.timezone(datetime.timedelta(hours=10))


def brisbane_today(now: Optional[datetime.datetime] = None) -> datetime.date:
    """Today's date in Brisbane. ``now`` is for tests; naive values are UTC."""
    if now is None:
        now = datetime.datetime.now(datetime.timezone.utc)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=datetime.timezone.utc)
    return now.astimezone(BRISBANE).date()


def parse_date(value) -> Optional[datetime.date]:
    try:
        return datetime.date.fromisoformat(str(value).strip()[:10])
    except (ValueError, TypeError):
        return None


def row_is_active(starts, ends, today: datetime.date) -> bool:
    """Both ends inclusive. A row with an unreadable date is never active."""
    s, e = parse_date(starts), parse_date(ends)
    if s is None or e is None:
        return False
    return s <= today <= e


def slugify(text: str) -> str:
    text = normalise(text).replace(" ", "-")
    return text[:100] or "row"


def normalise(text) -> str:
    """Lower-case, no accents, no punctuation, '&' as 'and', single spaces."""
    text = unicodedata.normalize("NFKD", str(text or ""))
    text = "".join(c for c in text if not unicodedata.combining(c))
    text = text.lower().replace("&", " and ")
    text = re.sub(r"['’`]", "", text)
    text = re.sub(r"[\W_]+", " ", text)
    return text.strip()


def _strip_article(text: str) -> str:
    return re.sub(r"^(the|a|an) ", "", text)


def _similarity(a: str, b: str) -> float:
    return difflib.SequenceMatcher(None, a, b).ratio()


def titles_match(wanted: str, found: str) -> bool:
    """Is ``found`` (a film database name) the title the draft asked for?

    Exact after normalising, or the same apart from a leading article, or very
    nearly the same spelling. Deliberately NOT "one contains the other": that
    would accept "Moana 2" for "Moana".
    """
    a, b = normalise(wanted), normalise(found)
    if not a or not b:
        return False
    if a == b or _strip_article(a) == _strip_article(b):
        return True
    return min(len(a), len(b)) >= 8 and _similarity(a, b) >= 0.92


def _year_of(result: Dict) -> Optional[int]:
    date = result.get("release_date") or result.get("first_air_date") or ""
    try:
        return int(date[:4])
    except (ValueError, TypeError):
        return None


def _names_of(result: Dict) -> List[str]:
    keys = ("title", "name", "original_title", "original_name")
    return [result[k] for k in keys if result.get(k)]


def result_matches(result: Dict, title: str, year: Optional[int]) -> bool:
    """One film database record against the draft's title (and year, +/- 1)."""
    if not any(titles_match(title, n) for n in _names_of(result)):
        return False
    if year:
        found = _year_of(result)
        if found is not None and abs(found - int(year)) > 1:
            return False
    return True


def pick_result(results: Iterable[Dict], title: str, year: Optional[int]) -> Optional[Dict]:
    """The search result that is this title, or None. Never "the closest one":
    a title the film database does not have must be dropped, not swapped."""
    matches = [r for r in results if result_matches(r, title, year)]
    if not matches:
        return None

    def rank(r):
        exact = any(normalise(n) == normalise(title) for n in _names_of(r))
        year_exact = bool(year) and _year_of(r) == int(year)
        return (exact, year_exact, r.get("popularity") or 0)

    return max(matches, key=rank)


def _episode_names(name: str) -> List[str]:
    """A film database episode name, plus its halves when it is a double bill
    listed as "First Story / Second Story" (common on kids shows)."""
    whole = normalise(name)
    names = [whole] if whole else []
    if "/" in str(name):
        names += [n for n in (normalise(p) for p in str(name).split("/")) if n]
    return names


def match_episode(
    wanted_name: str,
    episodes: Iterable[Dict],
    hint: Tuple[Optional[int], Optional[int]] = (None, None),
) -> Optional[Dict]:
    """Find an episode by NAME among a show's episodes.

    ``episodes`` are dicts with season_number, episode_number, name. Returns the
    matching dict or None. ``hint`` is the (season, episode) the draft claimed;
    it is used only to choose between several episodes with the same name.
    """
    wanted = normalise(wanted_name)
    if not wanted:
        return None
    episodes = [e for e in episodes if e.get("name")]

    def choose(candidates: List[Dict]) -> Optional[Dict]:
        if not candidates:
            return None
        if len(candidates) == 1:
            return candidates[0]
        for e in candidates:
            if (e.get("season_number"), e.get("episode_number")) == tuple(hint):
                return e
        # Same name more than once and the hint does not settle it: prefer a
        # real season over the specials shelf, then the earliest.
        return min(
            candidates,
            key=lambda e: (
                e.get("season_number") == 0,
                e.get("season_number") or 0,
                e.get("episode_number") or 0,
            ),
        )

    exact = [e for e in episodes if wanted in _episode_names(e["name"])]
    if exact:
        return choose(exact)

    bare = _strip_article(wanted)
    loose = [
        e for e in episodes
        if any(_strip_article(n) == bare for n in _episode_names(e["name"]))
    ]
    if loose:
        return choose(loose)

    # Near-miss spelling ("A CAT-Tabulous Christmas" / "A Cat-tabulous
    # Christmas!"). Only when ONE episode is clearly the closest.
    if len(wanted) < 6:
        return None
    scored = sorted(
        (
            (max(_similarity(wanted, n) for n in _episode_names(e["name"])), i, e)
            for i, e in enumerate(episodes)
        ),
        key=lambda t: -t[0],
    )
    if not scored or scored[0][0] < 0.9:
        return None
    best = [e for score, _, e in scored if score == scored[0][0]]
    return choose(best)


def kids_age_problem(item: Dict) -> Optional[str]:
    """Why a kids item fails the age rule, or None when it passes."""
    age = item.get("min_age")
    if age is None or isinstance(age, bool):
        return "no minimum age given"
    try:
        age = float(age)
    except (ValueError, TypeError):
        return f"minimum age {age!r} is not a number"
    if age >= KIDS_MAX_AGE:
        return f"minimum age {age:g} is {KIDS_MAX_AGE} or more"
    if age < 0:
        return f"minimum age {age:g} is not a real age"
    return None


# The film database's release kinds: 1 premiere, 2 limited cinema, 3 cinema,
# 4 digital, 5 disc, 6 television.
HOME_RELEASE_TYPES = (4, 5, 6)
RECENT_FILM_DAYS = 150


def home_release_problem(
    release_date, release_dates: Optional[Dict], today: datetime.date
) -> Optional[str]:
    """Why a film cannot be watched at home yet, or None.

    A copy being listed is not proof: a film in cinemas has camera recordings
    and fakes labelled as proper releases (measured: Avengers: Doomsday, out 16
    Dec 2026, had "1080p AMZN WEB-DL" copies on 23 Dec). So for a film first
    released within the last RECENT_FILM_DAYS days the film database must show
    a digital, disc or television release dated today or earlier. Older films
    are not asked (their records often lack those entries).

    ``release_dates`` is the film database's release_dates payload; None means
    it could not be fetched, which is not held against the film.
    """
    first = parse_date(release_date)
    if first is None:
        return "no release date in the film database"
    if first > today:
        return f"not released yet (due {first.isoformat()})"
    if (today - first).days > RECENT_FILM_DAYS or release_dates is None:
        return None
    for country in release_dates.get("results") or []:
        for release in country.get("release_dates") or []:
            when = parse_date(release.get("release_date"))
            if release.get("type") in HOME_RELEASE_TYPES and when and when <= today:
                return None
    return "still only in cinemas (no home release in the film database yet)"


def item_key(item_type: str, tmdb_id, season=None, episode=None) -> tuple:
    """Identity of a title inside a row (for de-duplicating and carrying over)."""
    if item_type == "episode":
        return ("episode", int(tmdb_id), season, episode)
    return (item_type, int(tmdb_id), None, None)
