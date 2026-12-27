"""Personal suggestions API. See services/suggestion_service.py for the rules."""

from contextlib import asynccontextmanager
from typing import Any, Dict

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from ..api.auth import get_current_user
from ..database import get_db
from ..models.user import User
from ..services.jellyfin_lookup import JellyfinDown
from ..services.settings_manager import SettingsManager
from ..services.suggestion_checks import user_key
from ..services.suggestion_service import SuggestionService, UnknownProfile, write_lock
from ..services.theme_service import CopyChecker, DraftError
from ..services.tmdb_service import TMDBService

router = APIRouter(prefix="/api/suggestions", tags=["suggestions"])


def profile_id(user: str = Query(..., max_length=40)) -> str:
    key = user_key(user)
    if key is None:
        raise HTTPException(status_code=422, detail="user must be a Jellyfin user id")
    return key


@asynccontextmanager
async def _service(db: AsyncSession, writes: bool = False):
    """The service with the film database open, and errors in plain words."""
    if writes and write_lock.locked():
        raise HTTPException(status_code=409, detail="Suggestions are being worked on; try again shortly")
    settings = SettingsManager(db)
    await settings.load_cache()
    api_key = await settings.get("tmdb_api_key")
    if not api_key:
        raise HTTPException(status_code=400, detail="TMDB API key not configured")
    tmdb = TMDBService(api_key)
    try:
        service = SuggestionService(db, tmdb, settings, copy_checker=CopyChecker(settings))
        if writes:
            async with write_lock:
                yield service
        else:
            yield service
    except DraftError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except UnknownProfile:
        # Not 404: this app answers any 404 with its web page, not with the reason.
        raise HTTPException(status_code=422, detail="This profile is not set up for suggestions")
    except JellyfinDown as e:
        raise HTTPException(status_code=503, detail=f"Jellyfin did not answer: {e}")
    finally:
        await tmdb.close()


@router.get("/active")
async def active_rows(user: str = Depends(profile_id), db: AsyncSession = Depends(get_db)):
    """One profile's rows for the TV app. No login: read-only, home network only."""
    return await SuggestionService(db, settings=SettingsManager(db)).active(user)


@router.get("/brief")
async def brief(
    user: str = Depends(profile_id),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """What the weekly job needs to know about a profile (takes some seconds)."""
    async with _service(db) as service:
        return await service.brief(user)


@router.post("/ages")
async def submit_ages(
    body: Dict[str, Any] = Body(...),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Store minimum ages that were looked up."""
    async with _service(db) as service:
        return await service.submit_ages(body)


@router.post("/draft")
async def submit_draft(
    body: Dict[str, Any] = Body(...),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Check the weekly picks and store what passes. Slow (minutes)."""
    async with _service(db, writes=True) as service:
        source = str(body.get("source") or "draft")[:40]
        return await service.submit_suggestions(body, source=source)


@router.post("/rebuild")
async def rebuild(
    user: str = Depends(profile_id),
    dry_run: bool = False,
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Run one profile's nightly build now. ``dry_run`` stores nothing."""
    async with _service(db, writes=True) as service:
        return await service.build(user, dry_run=dry_run)
