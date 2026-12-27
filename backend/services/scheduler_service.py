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
from .log_service import log_service
from .populate_service import PopulateService
from .settings_manager import SettingsManager
from .suggestion_service import SuggestionService, write_lock
from .theme_service import CopyChecker, ThemeService
from .tmdb_service import TMDBService


class SchedulerService:
    """Manages scheduled background tasks"""

    def __init__(self):
        self.scheduler = AsyncIOScheduler()
        self.is_running = False
        self._last_theme_add = 0.0  # monotonic time of the last themed-rows add
        self._last_theme_ids = 0.0  # monotonic time of the last Jellyfin id pass
        self._last_suggestion_ids = 0.0  # the same for personal suggestions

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
        # Personal suggestions: checks often whether tonight's build (03:30
        # Brisbane) is still to be done, so a restart only delays it.
        self.scheduler.add_job(
            self._run_suggestion_builds,
            trigger=IntervalTrigger(minutes=10),
            id="suggestion_build",
            name="Personal suggestions: nightly build",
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
                if await themes._current() is not None:
                    self._last_theme_ids = await self._tend_rows(
                        db, settings, themes, self._last_theme_ids, "Themed rows"
                    )
            except Exception as e:
                log_service.error(f"Themed rows tick failed: {e!r}")
        # After the themed rows and in a session of its own: same slow adder,
        # same waiting time between adds, themed titles first.
        async with AsyncSessionLocal() as db:
            try:
                settings = SettingsManager(db)
                await settings.load_cache()
                suggestions = SuggestionService(db, settings=settings)
                if await suggestions._current_items():
                    self._last_suggestion_ids = await self._tend_rows(
                        db, settings, suggestions, self._last_suggestion_ids, "Suggestions"
                    )
            except Exception as e:
                log_service.error(f"Suggestions tick failed: {e!r}")

    async def _tend_rows(self, db, settings, rows, last_ids: float, name: str) -> float:
        """Jellyfin ids, then one slow add. Returns when ids were last asked for."""
        # The Jellyfin listing costs it ~3.4 s, so only ask while a title is
        # still waiting for its id, plus a full re-check a few times a day in
        # case something was renamed or removed there.
        if await rows.needs_ids() or time.monotonic() - last_ids > 6 * 3600:
            await rows.reconcile()
            last_ids = time.monotonic()

        if not await settings.get("theme_add_enabled", True):
            return last_ids
        interval = float(await settings.get("theme_add_interval_minutes", 10))
        if time.monotonic() - self._last_theme_add < interval * 60 - 5:
            return last_ids
        if not await rows.pending_adds():
            return last_ids
        tmdb_key = await settings.get("tmdb_api_key")
        if not tmdb_key:
            return last_ids
        batch = int(await settings.get("theme_add_batch", 2))
        tmdb = TMDBService(tmdb_key)
        try:
            library = LibraryService(db, tmdb, settings)
            self._last_theme_add = time.monotonic()
            done = await rows.add_missing(library, batch)
            log_service.info(f"{name}: add batch {done}")
        finally:
            await tmdb.close()
        return last_ids

    async def _run_suggestion_builds(self):
        """Tonight's "because you watched" rows, for each profile still due."""
        if write_lock.locked():
            return  # a draft is being checked; next time round
        async with AsyncSessionLocal() as db:
            try:
                settings = SettingsManager(db)
                await settings.load_cache()
                due = await SuggestionService(db, settings=settings).due()
                tmdb_key = await settings.get("tmdb_api_key")
                if not due or not tmdb_key:
                    return
                tmdb = TMDBService(tmdb_key)
                try:
                    async with write_lock:
                        for user in due:
                            service = SuggestionService(
                                db, tmdb, settings, copy_checker=CopyChecker(settings)
                            )
                            report = await service.build(user)
                            log_service.info(
                                f"Suggestions: {report['audience']} build, "
                                f"{len(report['rows'])} row(s), "
                                f"{len(report['new_titles'])} new title(s) {report['notes']}"
                            )
                finally:
                    await tmdb.close()
            except Exception as e:
                log_service.error(f"Suggestions build failed: {e!r}")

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
