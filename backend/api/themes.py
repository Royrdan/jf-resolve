"""Themed rows API. See services/theme_service.py for the contract."""

import asyncio
from typing import Any, Dict

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from ..api.auth import get_current_user
from ..database import get_db
from ..models.user import User
from ..services.settings_manager import SettingsManager
from ..services.theme_service import CopyChecker, DraftError, ThemeService
from ..services.tmdb_service import TMDBService

router = APIRouter(prefix="/api/themes", tags=["themes"])

# One draft at a time: a draft takes minutes (hundreds of lookups) and two at
# once would each replace the other's result.
_draft_lock = asyncio.Lock()


@router.get("/active")
async def active_rows(
    audience: str = Query(..., pattern="^(kids|adults)$"),
    db: AsyncSession = Depends(get_db),
):
    """Today's rows for the TV app. No login: read-only, home network only."""
    return await ThemeService(db).active(audience)


@router.post("/draft")
async def submit_draft(
    body: Dict[str, Any] = Body(...),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Check a draft catalogue and store what passes. Slow (minutes)."""
    if _draft_lock.locked():
        raise HTTPException(status_code=409, detail="Another draft is being checked")
    settings = SettingsManager(db)
    await settings.load_cache()
    api_key = await settings.get("tmdb_api_key")
    if not api_key:
        raise HTTPException(status_code=400, detail="TMDB API key not configured")
    async with _draft_lock:
        tmdb = TMDBService(api_key)
        try:
            service = ThemeService(db, tmdb, settings, copy_checker=CopyChecker(settings))
            source = str(body.get("source") or "draft")[:40]
            return await service.submit_draft(body, source=source)
        except DraftError as e:
            raise HTTPException(status_code=400, detail=str(e))
        finally:
            await tmdb.close()


@router.get("/overview")
async def overview(
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Every row in the current catalogue, for the web screen."""
    return await ThemeService(db).overview()


@router.post("/rows/{row_id}/enabled")
async def set_row_enabled(
    row_id: int,
    body: Dict[str, Any] = Body(...),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Switch a row on or off."""
    if not await ThemeService(db).set_row_enabled(row_id, bool(body.get("enabled"))):
        raise HTTPException(status_code=404, detail="Row not found")
    return {"ok": True}


@router.post("/items/{item_id}/removed")
async def set_item_removed(
    item_id: int,
    body: Dict[str, Any] = Body(...),
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Take a title out of its row (or put it back). The library is untouched."""
    if not await ThemeService(db).set_item_removed(item_id, bool(body.get("removed"))):
        raise HTTPException(status_code=404, detail="Title not found")
    return {"ok": True}


@router.post("/undo")
async def undo(
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Put the previous catalogue back."""
    settings = SettingsManager(db)
    await settings.load_cache()
    if not await ThemeService(db, settings=settings).undo():
        raise HTTPException(status_code=404, detail="No previous catalogue to go back to")
    return {"ok": True}


@router.post("/refresh")
async def refresh_ids(
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Ask Jellyfin again which titles it has (read-only; not a library scan)."""
    settings = SettingsManager(db)
    await settings.load_cache()
    return await ThemeService(db, settings=settings).reconcile()
