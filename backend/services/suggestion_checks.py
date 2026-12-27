"""Pure rules for personal suggestions. No network, no database."""

import datetime
import re
from typing import Dict, Iterable, List, Optional

from . import theme_checks as checks

AUDIENCES = checks.AUDIENCES
WEEK_SECONDS = 6.5 * 86400  # see allowance_left
NEW_PER_WEEK = 40
BECAUSE_NEW_PER_WEEK = 15
# "Because you watched" rows. Fewer for kids, where reviewed ages run out first.
ROWS = {"adults": 8, "kids": 6}
AI_ROWS = 8
ITEMS_PER_ROW = 30
# A row with fewer library titles than this goes to another source instead. Lower
# for kids, where every title also needs a reviewed age.
MIN_READY = {"adults": 10, "kids": 5}
MIN_EPISODES = 2  # one episode is a look, not a show somebody watches

SOURCE_MAX_NIGHTS = 4  # a title carries a row this many nights...
SOURCE_REST_DAYS = 14  # ...out of any this many days, then gives way

NEW_MIN_SCORE = 6.3
NEW_MIN_VOTES = {("adults", "movie"): 500, ("adults", "series"): 150}
NEW_MIN_VOTES_KIDS = 20

COMEDY, DRAMA, HORROR = 35, 18, 27
GENRE_KIDS_TV = 10762
CHILD_GENRES = {16, 10751, 10762}  # animation, family, kids


def worth_adding(kind: str, votes: float, score: float, audience: str) -> bool:
    """Good enough to add to the library? (A title already there is not asked.)
    Small children's shows are rated by few people, so their bar is lower."""
    return score >= NEW_MIN_SCORE and votes >= NEW_MIN_VOTES.get(
        (audience, kind), NEW_MIN_VOTES_KIDS
    )


def fits_tone(source_genres: set, genres: set) -> bool:
    """The film database answers a silly comedy with superhero films. Somebody
    who watched a plain comedy (no drama in it) gets comedies, and a horror
    film brings horror; anything else is left to the film database."""
    if COMEDY in source_genres and DRAMA not in source_genres:
        return COMEDY in genres
    if HORROR in source_genres:
        return HORROR in genres
    return True


def user_key(value) -> Optional[str]:
    """A Jellyfin user id as 32 lower-case hex, or None if it is not one."""
    text = str(value or "").strip().lower()
    if re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", text):
        text = text.replace("-", "")
    return text if re.fullmatch(r"[0-9a-f]{32}", text) else None


def profiles(setting) -> Dict[str, str]:
    """The ``suggestion_profiles`` setting: {jellyfin user id: kids|adults}.
    Anything unreadable is left out, so a typo means no rows, not wrong rows."""
    if not isinstance(setting, dict):
        return {}
    out = {}
    for user, audience in setting.items():
        key = user_key(user)
        if key and audience in AUDIENCES:
            out[key] = audience
    return out


# Wording that says nobody looked a review up. An official classification (G,
# PG) is not a review either: "the rating alone is not enough".
_NOT_A_REVIEW = re.compile(
    r"estimat|guess|recollect|memory|not looked up|no review|unreviewed|assum|"
    r"approx|unsourced|unknown|not found|classification|\brating\b|\brated\b|"
    r"hand-written",
    re.IGNORECASE,
)


def is_review(source) -> bool:
    text = str(source or "").strip()
    return bool(text) and not _NOT_A_REVIEW.search(text)


def clean_age(value) -> Optional[float]:
    """A believable minimum age, or None. Catches True, text and not-a-number."""
    if value is None or isinstance(value, bool):
        return None
    try:
        age = float(value)
    except (ValueError, TypeError):
        return None
    return age if 0 <= age <= 21 else None


def known_young(age) -> bool:
    """Does a SuggestionAge record clear the kids rule?"""
    return bool(
        age is not None and age.known and age.min_age is not None
        and checks.kids_age_problem({"min_age": age.min_age}) is None
    )


_CHRISTMAS = r"christmas|xmas|\bsanta(?:s\b|['’]s\b| claus)|\breindeer\b"
_CHRISTMAS_TITLE = re.compile(
    _CHRISTMAS + r"|\bsanta\b(?! (?:monica|fe|barbara|clarita|cruz|maria|ana)\b)|"
    r"\bnoel(?:le)?\b|\bnutcracker\b|\bgrinch\b|\bnativity\b|\bkringles?\b|"
    r"\bhanukkah\b|^elf$",
    re.IGNORECASE,
)
# Stricter for a description, where "Santa" may be a beach and Noel a person.
_CHRISTMAS_TEXT = re.compile(_CHRISTMAS, re.IGNORECASE)


def is_christmas(title, overview="") -> bool:
    return bool(
        _CHRISTMAS_TITLE.search(str(title or "").strip())
        or _CHRISTMAS_TEXT.search(str(overview or ""))
    )


def christmas_season(today: datetime.date) -> bool:
    """1 November to 26 December. Outside it a Christmas title neither starts a
    row nor appears in one: nobody wants those rows through January."""
    return today.month == 11 or (today.month == 12 and today.day <= 26)


def same_franchise(a: Dict, b: Dict) -> bool:
    """Are two sources near-duplicates? {"title", "collection"} each.

    The same film series, or one name starting the other ("Harry Potter" the
    show and the film), or the same first two words, or the same long first
    word ("Barbie: Mermaid Power", "Barbie Presents: Thumbelina"). Leans towards
    yes: a wrong yes only means some other title gets the row.
    """
    if a.get("collection") and a.get("collection") == b.get("collection"):
        return True

    def words(t):
        return checks._strip_article(checks.normalise(t)).split()

    x, y = words(a.get("title")), words(b.get("title"))
    if not x or not y:
        return False
    n = min(len(x), len(y), 2)
    return x[:n] == y[:n] or (x[0] == y[0] and len(x[0]) >= 5)


def order_sources(pool: List[Dict], nights_used: Dict[tuple, int]) -> List[Dict]:
    """Most recently watched first, with titles that have had their run moved to
    the back so the rows do not freeze."""
    recent = sorted(pool, key=lambda h: h["last_watched"] or "", reverse=True)
    return sorted(recent, key=lambda h: nights_used.get(h["key"], 0) >= SOURCE_MAX_NIGHTS)


def next_source(ordered: List[Dict], tried: set, chosen: List[Dict]) -> Optional[Dict]:
    """The next title to try. Each row prefers the other kind than the
    one before, so films and shows are mixed whenever the profile watches both."""
    left = [h for h in ordered if h["key"] not in tried]
    if chosen:
        other = [h for h in left if h["type"] != chosen[-1]["type"]]
        return (other or left or [None])[0]
    return left[0] if left else None


def allowance_left(adds: Iterable, now: float, total: int, because: int) -> Dict[str, int]:
    """How many new titles a profile may still be given, per kind of row.

    ``adds`` are its SuggestionAdd lines. The nightly rows may use at most
    ``because`` of the ``total`` so that the weekly pick always has room. The
    week is a rolling 6.5 days: with a full 7 the weekly job, starting a minute
    earlier than last time, would still find last week's titles counted.
    """
    counted = [
        a for a in adds
        if a.state in ("queued", "added") and a.created_at > now - WEEK_SECONDS
    ]
    left = max(0, total - len(counted))
    used = sum(1 for a in counted if a.kind == "because")
    return {"ai": left, "because": min(left, max(0, because - used))}


def last_build_slot(now: datetime.datetime) -> datetime.datetime:
    """The most recent 03:30 Brisbane time, as an aware time."""
    here = now.astimezone(checks.BRISBANE)
    slot = here.replace(hour=3, minute=30, second=0, microsecond=0)
    return slot if slot <= here else slot - datetime.timedelta(days=1)
