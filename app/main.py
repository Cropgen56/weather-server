from __future__ import annotations

import asyncio
import logging
import os

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.gzip import GZipMiddleware
from dotenv import load_dotenv

from app.routes import router
from app.services.cache import GridCache, build_redis_cache_from_env
from app.services.gfs_loader import refresh_latest_grid_async

logger = logging.getLogger(__name__)


def setup_logging() -> None:
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def create_app() -> FastAPI:
    load_dotenv()
    setup_logging()

    app = FastAPI(title="NOAA GFS Weather API", version="1.0.0")
    app.add_middleware(GZipMiddleware, minimum_size=1024)
    allowed_origins = [origin.strip() for origin in os.getenv("CORS_ALLOW_ORIGINS", "*").split(",") if origin.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=allowed_origins or ["*"],
        allow_credentials=False,
        allow_methods=["GET"],
        allow_headers=["*"],
    )
    app.include_router(router)

    app.state.grid_cache = GridCache()
    app.state.redis_cache = build_redis_cache_from_env()
    app.state.grid_ready_event = asyncio.Event()
    app.state.gfs_refresh_lock = asyncio.Lock()

    refresh_hours = int(os.getenv("GFS_REFRESH_INTERVAL_HOURS", "6"))
    warmup_retry_minutes = int(os.getenv("GFS_WARMUP_RETRY_MINUTES", "5"))
    skip_startup_refresh = os.getenv("GFS_SKIP_STARTUP_REFRESH", "false").strip().lower() in {"1", "true", "yes", "on"}

    scheduler = AsyncIOScheduler(timezone="UTC")

    async def _refresh_task() -> None:
        # One refresh at a time (avoid duplicate 500MB downloads from startup + warmup + interval).
        async with app.state.gfs_refresh_lock:
            ok = await refresh_latest_grid_async(app.state.grid_cache)
            if ok:
                app.state.grid_ready_event.set()

    async def _warmup_retry_task() -> None:
        # If initial refresh fails, retry sooner than the 6-hour cadence.
        if app.state.grid_cache.get_grid() is not None:
            return
        if app.state.gfs_refresh_lock.locked():
            logger.info("Warmup skipped: GFS refresh already in progress.")
            return
        logger.info("Grid is empty; running warmup retry refresh.")
        await _refresh_task()

    @app.on_event("startup")
    async def _on_startup() -> None:
        if skip_startup_refresh:
            logger.warning("GFS startup refresh is disabled by GFS_SKIP_STARTUP_REFRESH=true")
            return

        # Kick off initial load.
        asyncio.create_task(_refresh_task())

        # Pass async callables directly — AsyncIOScheduler runs them on the event loop.
        # Do NOT use asyncio.create_task inside a lambda (scheduler thread has no loop).
        scheduler.add_job(
            _refresh_task,
            trigger="interval",
            hours=refresh_hours,
            id="gfs-grid-refresh",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            _warmup_retry_task,
            trigger="interval",
            minutes=warmup_retry_minutes,
            id="gfs-grid-warmup-retry",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.start()

    @app.on_event("shutdown")
    async def _on_shutdown() -> None:
        scheduler.shutdown(wait=False)

    return app


app = create_app()

