"""Themed rows ("Christmas Movie Night", "Catch up before the new one", ...).

One catalogue holds the rows for both audiences (kids, adults). A new draft makes
a new catalogue and the one it replaces is kept as ``previous`` so it can be put
back (undo). The contract with the TV app is in services/theme_service.py.
"""

from sqlalchemy import Column, Float, Integer, String, Text

from ..database import Base


class ThemeCatalogue(Base):
    __tablename__ = "theme_catalogues"

    id = Column(Integer, primary_key=True)
    created_at = Column(Float, nullable=False)  # unix seconds
    source = Column(String(40), default="draft")
    # 'current' (served), 'previous' (kept for undo), 'old' (history only)
    state = Column(String(12), nullable=False, index=True)
    report = Column(Text)  # JSON: what the checks kept and dropped, and why


class ThemeRow(Base):
    __tablename__ = "theme_rows"

    id = Column(Integer, primary_key=True)
    catalogue_id = Column(Integer, nullable=False, index=True)
    audience = Column(String(10), nullable=False, index=True)  # kids | adults
    slug = Column(String(120), nullable=False)  # the row "id" in the contract
    title = Column(String(255), nullable=False)
    reason = Column(Text, default="")
    starts = Column(String(10), nullable=False)  # YYYY-MM-DD, Brisbane date
    ends = Column(String(10), nullable=False)  # YYYY-MM-DD, inclusive
    position = Column(Integer, default=0)
    enabled = Column(Integer, default=1)  # 0 = switched off on the web screen


class ThemeItem(Base):
    __tablename__ = "theme_items"

    id = Column(Integer, primary_key=True)
    row_id = Column(Integer, nullable=False, index=True)
    position = Column(Integer, default=0)
    type = Column(String(10), nullable=False)  # movie | series | episode
    title = Column(String(255), nullable=False)  # for an episode: the show
    year = Column(Integer)
    tmdb_id = Column(Integer, nullable=False, index=True)  # episode: the show's
    season = Column(Integer)
    episode = Column(Integer)
    episode_title = Column(String(255))
    min_age = Column(Float)
    min_age_source = Column(Text)
    copy_state = Column(String(20), default="")  # cached | uncached | unverified
    jellyfin_id = Column(String(40))  # Jellyfin's own item id, once it exists
    removed = Column(Integer, default=0)  # 1 = taken out on the web screen
    # '' not needed / waiting, 'added' by the drip, 'failed' after 3 tries
    add_state = Column(String(12), default="")
    add_attempts = Column(Integer, default=0)
    add_error = Column(Text)

    @property
    def media_type(self) -> str:
        """The library's word for it: an episode lives inside a 'tv' item."""
        return "movie" if self.type == "movie" else "tv"
