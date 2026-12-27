"""Personal suggestion rows ("Picked for You", "Because you watched X").

Separate tables from the themed rows, so nothing here can disturb those. The
contract with the TV app and the weekly job is in services/suggestion_service.py.
A profile is always a Jellyfin user id: 32 hex characters, lower case, no dashes.
"""

from sqlalchemy import Column, Float, Integer, String, Text, UniqueConstraint

from ..database import Base


class SuggestionRow(Base):
    __tablename__ = "suggestion_rows"

    id = Column(Integer, primary_key=True)
    user_id = Column(String(32), nullable=False, index=True)
    kind = Column(String(10), nullable=False)  # ai | because
    slug = Column(String(120), nullable=False)  # the row "id" in the contract
    title = Column(String(255), nullable=False)
    reason = Column(Text)
    position = Column(Integer, default=0)
    because_type = Column(String(10))  # movie | series
    because_title = Column(String(255))
    because_tmdb_id = Column(Integer)
    source = Column(String(40))  # who sent it: 'nightly' or the draft's label
    created_at = Column(Float, nullable=False)  # unix seconds


class SuggestionItem(Base):
    """Same item columns as ThemeItem where the shared code reads them."""

    __tablename__ = "suggestion_items"

    id = Column(Integer, primary_key=True)
    row_id = Column(Integer, nullable=False, index=True)
    position = Column(Integer, default=0)
    type = Column(String(10), nullable=False)  # movie | series
    title = Column(String(255), nullable=False)
    year = Column(Integer)
    tmdb_id = Column(Integer, nullable=False, index=True)
    copy_state = Column(String(20), default="")
    jellyfin_id = Column(String(40))
    add_state = Column(String(12), default="")  # '' | added | failed
    add_attempts = Column(Integer, default=0)
    add_error = Column(Text)

    # Never an episode; the shared id matching reads these on every item.
    season = None
    episode = None

    @property
    def media_type(self) -> str:
        return "movie" if self.type == "movie" else "tv"


class SuggestionAge(Base):
    """What a review says about a title's age. ``known`` = 0 for an estimate, or
    for "looked up, nothing found" (min_age empty)."""

    __tablename__ = "suggestion_ages"
    __table_args__ = (UniqueConstraint("type", "tmdb_id"),)

    id = Column(Integer, primary_key=True)
    type = Column(String(10), nullable=False)
    tmdb_id = Column(Integer, nullable=False, index=True)
    title = Column(String(255))
    min_age = Column(Float)
    source = Column(Text)
    known = Column(Integer, default=0)
    updated_at = Column(Float, nullable=False)


class SuggestionAdd(Base):
    """The weekly allowance. One line per new title promised to a profile, kept
    in the database so the cap holds across restarts."""

    __tablename__ = "suggestion_adds"

    id = Column(Integer, primary_key=True)
    user_id = Column(String(32), nullable=False, index=True)
    type = Column(String(10), nullable=False)
    tmdb_id = Column(Integer, nullable=False)
    title = Column(String(255))
    kind = Column(String(10), nullable=False)  # ai | because
    # 'queued' and 'added' use up allowance; 'failed' (could not be added) and
    # 'released' (dropped from its row before it was added) do not.
    state = Column(String(12), nullable=False, default="queued")
    created_at = Column(Float, nullable=False)


class SuggestionRun(Base):
    """One nightly build for one profile: when, how it went, which titles the
    rows were based on (so they can be rotated)."""

    __tablename__ = "suggestion_runs"

    id = Column(Integer, primary_key=True)
    user_id = Column(String(32), nullable=False, index=True)
    created_at = Column(Float, nullable=False)
    ok = Column(Integer, nullable=False)
    detail = Column(Text)
    sources = Column(Text)  # JSON: ["movie:51052", ...]
