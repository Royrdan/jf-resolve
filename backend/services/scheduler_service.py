"""Background scheduler for automated tasks"""

import asyncio
import time
from datetime import datetime
from typing import Optional

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import AsyncSessionLocal
from .library_service import LibraryService
from . import release_times
from .log_service import log_service
from .populate_service import PopulateService
from .settings_manager import SettingsManager
from .theme_service import ThemeService
from .tmdb_service import TMDBService


class SchedulerService:
    """Manages scheduled background tasks"""

    def __init__(self):
        self.scheduler = AsyncIOScheduler()
        self.is_running = False
        self._last_theme_add = 0.0  # monotonic time of the last themed-rows add
        self._last_theme_ids = 0.0  # monotonic time of the last Jellyfin id pass

    async def start(self):
        """Start the scheduler"""
        if self.is_running:
            return

        log_service.info("Starting background scheduler")
        self.scheduler.start()
        self.is_running = True

        # Schedule initial job configuration check
        await self.configure_jobs()

        log_service.info("Background scheduler started successfully")

    async def stop(self):
        """Stop the scheduler"""
        if not self.is_running:
            return

        log_service.info("Stopping background scheduler")
        try:
            # Shutdown scheduler in executor to avoid blocking
            loop = asyncio.get_event_loop()
            await asyncio.wait_for(
                loop.run_in_executor(None, self.scheduler.shutdown, False), timeout=2.0
            )
        except asyncio.TimeoutError:
            log_service.error("Scheduler shutdown timed out, forcing stop")
        except Exception as e:
            log_service.error(f"Error stopping scheduler: {e}")
        finally:
            self.is_running = False
            log_service.info("Background scheduler stopped")

    async def configure_jobs(self):
        """Configure scheduled jobs based on current settings"""
        try:
            async with AsyncSessionLocal() as db:
                settings = SettingsManager(db)
                await settings.load_cache()

                # Configure auto-populate job
                await self._configure_auto_populate_job(settings)

                # Configure series update job
                await self._configure_series_update_job(settings)

                # Themed rows: Jellyfin ids + slow drip of missing titles
                self._configure_theme_job()
        except Exception as e:
            # On first run, database might not exist yet - just skip configuration
            log_service.info(
                f"Skipping scheduler configuration (database not ready): {e}"
            )

    async def _configure_auto_populate_job(self, settings: SettingsManager):
        """Configure or remove auto-populate job based on settings"""
        job_id = "auto_populate"

        # Remove existing job if present
        if self.scheduler.get_job(job_id):
            self.scheduler.remove_job(job_id)

        # Check if enabled
        enabled = await settings.get("auto_populate_enabled", False)
        if not enabled:
            log_service.info("Auto-populate is disabled")
            return

        # Get frequency
        frequency = await settings.get("populate_frequency", "daily")
        trigger = self._get_cron_trigger(frequency)

        if trigger:
            self.scheduler.add_job(
                self._run_auto_populate,
                trigger=trigger,
                id=job_id,
                name="Auto-populate library",
                replace_existing=True,
                # Both nightly jobs fire at 3:00. APScheduler drops a job that
                # starts more than misfire_grace_time (default 1s) late, so the
                # second one was silently skipped every night ("was missed by
                # 0:00:01"). Allow an hour of lateness; coalesce a backlog to one run.
                misfire_grace_time=3600,
                coalesce=True,
            )
            log_service.info(f"Auto-populate scheduled: {frequency}")
        else:
            log_service.error(f"Invalid auto-populate frequency: {frequency}")

    async def _configure_series_update_job(self, settings: SettingsManager):
        """Configure or remove series update job based on settings"""
        job_id = "series_update"

        # Remove existing job if present
        if self.scheduler.get_job(job_id):
            self.scheduler.remove_job(job_id)

        # Check if enabled
        enabled = await settings.get("series_update_enabled", False)
        if not enabled:
            if self.scheduler.get_job("due_episodes"):
                self.scheduler.remove_job("due_episodes")
            log_service.info("Series update is disabled")
            return

        # Get frequency
        frequency = await settings.get("series_update_frequency", "daily")
        trigger = self._get_cron_trigger(frequency)

        if trigger:
            self.scheduler.add_job(
                self._run_series_update,
                trigger=trigger,
                id=job_id,
                name="Update TV series",
                replace_existing=True,
                # Both nightly jobs fire at 3:00. APScheduler drops a job that
                # starts more than misfire_grace_time (default 1s) late, so the
                # second one was silently skipped every night ("was missed by
                # 0:00:01"). Allow an hour of lateness; coalesce a backlog to one run.
                misfire_grace_time=3600,
                coalesce=True,
            )
            log_service.info(f"Series update scheduled: {frequency}")
        else:
            log_service.error(f"Invalid series update frequency: {frequency}")

        self.scheduler.add_job(
            self._run_due_episodes,
            trigger=IntervalTrigger(minutes=self.DUE_TICK_MINUTES),
            id="due_episodes",
            name="Add episodes at their release time",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=240,
        )

    DUE_TICK_MINUTES = 10

    async def _run_due_episodes(self):
        """Refresh only the shows whose next episode has just come out. The
        nightly update (or the add itself) wrote down those moments."""
        due = release_times.due_items()
        if not due:
            return
        async with AsyncSessionLocal() as db:
            settings = SettingsManager(db)
            await settings.load_cache()
            tmdb_key = await settings.get("tmdb_api_key")
            if not tmdb_key:
                return
            tmdb = TMDBService(tmdb_key)
            try:
                library = LibraryService(db, tmdb, settings)
                for item_id in due:
                    try:
                        # Rewrites or clears this show's next moment itself.
                        await library.refresh_item(item_id)
                    except ValueError:
                        release_times.forget(item_id)  # no longer in the library
                    except Exception as e:
                        # Left in the file, so the next tick tries again.
                        await db.rollback()
                        log_service.error(f"Due episode refresh failed for item {item_id}: {e!r}")
            finally:
                await tmdb.close()

    THEME_TICK_MINUTES = 5

    def _configure_theme_job(self):
        """Themed rows housekeeping, every few minutes. Always scheduled; it
        does nothing until a catalogue exists. Adding titles is governed by the
        settings read inside the run (theme_add_enabled, theme_add_batch,
        theme_add_interval_minutes), so they take effect without a restart."""
        self.scheduler.add_job(
            self._run_theme_tick,
            trigger=IntervalTrigger(minutes=self.THEME_TICK_MINUTES),
            id="theme_tick",
            name="Themed rows: Jellyfin ids and slow adds",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=240,
        )

    async def _run_theme_tick(self):
        """1. Ask Jellyfin which themed titles it has now (read-only), while any
           is still waiting for its id.
        2. Add a FEW missing titles through the normal add path, then wait:
           theme_add_batch titles (default 2) no more often than every
           theme_add_interval_minutes (default 10), so Jellyfin is never flooded.
        Never removes anything and never asks for a library scan."""
        async with AsyncSessionLocal() as db:
            try:
                settings = SettingsManager(db)
                await settings.load_cache()
                themes = ThemeService(db, settings=settings)
                if await themes._current() is None:
                    return
                # The Jellyfin listing costs it ~3.4 s, so only ask while a
                # title is still waiting for its id, plus a full re-check a few
                # times a day in case something was renamed or removed there.
                if (
                    await themes.needs_ids()
                    or time.monotonic() - self._last_theme_ids > 6 * 3600
                ):
                    await themes.reconcile()
                    self._last_theme_ids = time.monotonic()

                if not await settings.get("theme_add_enabled", True):
                    return
                interval = float(await settings.get("theme_add_interval_minutes", 10))
                if time.monotonic() - self._last_theme_add < interval * 60 - 5:
                    return
                if not await themes.pending_adds():
                    return
                tmdb_key = await settings.get("tmdb_api_key")
                if not tmdb_key:
                    return
                batch = int(await settings.get("theme_add_batch", 2))
                tmdb = TMDBService(tmdb_key)
                try:
                    library = LibraryService(db, tmdb, settings)
                    self._last_theme_add = time.monotonic()
                    done = await themes.add_missing(library, batch)
                    log_service.info(f"Themed rows: add batch {done}")
                finally:
                    await tmdb.close()
            except Exception as e:
                log_service.error(f"Themed rows tick failed: {e!r}")

    def _get_cron_trigger(self, frequency: str) -> Optional[CronTrigger]:
        """Convert frequency string to cron trigger"""
        # All jobs run at 3 AM to avoid peak usage times
        hour = 3
        minute = 0

        if frequency == "daily":
            # Every day at 3 AM
            return CronTrigger(hour=hour, minute=minute)
        elif frequency == "3days":
            # Every 3 days at 3 AM (days divisible by 3)
            return CronTrigger(day="*/3", hour=hour, minute=minute)
        elif frequency == "weekly":
            # Every Monday at 3 AM
            return CronTrigger(day_of_week="mon", hour=hour, minute=minute)
        elif frequency == "monthly":
            # First day of every month at 3 AM
            return CronTrigger(day=1, hour=hour, minute=minute)
        else:
            return None

    async def _run_auto_populate(self):
        """Execute auto-populate task"""
        log_service.info("Running scheduled auto-populate")

        async with AsyncSessionLocal() as db:
            try:
                settings = SettingsManager(db)
                await settings.load_cache()

                tmdb_key = await settings.get("tmdb_api_key")
                if not tmdb_key:
                    log_service.error(
                        "Auto-populate skipped: TMDB API key not configured"
                    )
                    return

                tmdb = TMDBService(tmdb_key)
                try:
                    library = LibraryService(db, tmdb, settings)
                    populate_service = PopulateService(db, tmdb, library, settings)

                    result = await populate_service.run_auto_populate()
                    log_service.info(
                        f"Auto-populate completed: {result.get('message')}"
                    )
                finally:
                    await tmdb.close()

            except Exception as e:
                log_service.error(f"Auto-populate failed: {e}")

    async def _run_series_update(self):
        """Execute series update task"""
        log_service.info("Running scheduled series update")

        async with AsyncSessionLocal() as db:
            try:
                settings = SettingsManager(db)
                await settings.load_cache()

                tmdb_key = await settings.get("tmdb_api_key")
                if not tmdb_key:
                    log_service.error(
                        "Series update skipped: TMDB API key not configured"
                    )
                    return

                tmdb = TMDBService(tmdb_key)
                try:
                    library = LibraryService(db, tmdb, settings)
                    populate_service = PopulateService(db, tmdb, library, settings)

                    result = await populate_service.run_series_update()
                    log_service.info(
                        f"Series update completed: {result.get('message')}"
                    )
                finally:
                    await tmdb.close()

            except Exception as e:
                log_service.error(f"Series update failed: {e}")


# Global scheduler instance
scheduler_service = SchedulerService()
