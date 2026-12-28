"""What we remember about the copies we have served (see services/pick_memory.py)."""

from sqlalchemy import Column, Float, Integer, String, UniqueConstraint

from ..database import Base


class StreamPick(Base):
    """The copy last served for one item, so a resume opens the same one."""

    __tablename__ = "stream_picks"

    id = Column(Integer, primary_key=True)
    cache_key = Column(String(255), unique=True, nullable=False, index=True)
    infohash = Column(String(64), nullable=False, index=True)
    file_id = Column(Integer)
    name = Column(String(1024), default="")
    picked_at = Column(Float, nullable=False)  # unix seconds
    confirmed = Column(Integer, default=0)  # 1 = somebody watched it properly


class RejectedCopy(Base):
    """A copy that must not be picked for a title again.

    hard=1: proven bad (dead, foreign, undecodable) - never used.
    hard=0: opened three times within 5 minutes - used only if nothing else is left.
    """

    __tablename__ = "rejected_copies"
    __table_args__ = (UniqueConstraint("state_key", "infohash"),)

    id = Column(Integer, primary_key=True)
    state_key = Column(String(255), nullable=False, index=True)
    infohash = Column(String(64), nullable=False)
    hard = Column(Integer, default=1)
    reason = Column(String(255), default="")
    created_at = Column(Float, nullable=False)


class AddedTorrent(Base):
    """A torrent jf-resolve itself put in the TorBox library while testing.
    ONLY rows in this table may ever be deleted from TorBox."""

    __tablename__ = "added_torrents"

    infohash = Column(String(64), primary_key=True)
    added_at = Column(Float, nullable=False)
