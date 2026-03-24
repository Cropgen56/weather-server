from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from threading import Lock
from typing import Any, Optional

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class WeatherGrid:
    """
    In-memory representation of the India subset grid.

    Arrays are 2D with shape: (n_lat, n_lon).
    """

    lats: Any  # numpy.ndarray
    lons: Any  # numpy.ndarray
    temperature_c: Any  # numpy.ndarray
    humidity: Any  # numpy.ndarray
    wind_speed: Any  # numpy.ndarray
    pressure_hpa: Any | None = None  # numpy.ndarray
    precipitation_mm: Any | None = None  # numpy.ndarray
    cloud_cover_pct: Any | None = None  # numpy.ndarray
    timestamp: str = ""  # forecast valid time (ISO-ish), kept for backward compatibility
    model_run_time: str = ""  # model cycle start time (ISO UTC)
    valid_time: str = ""  # forecast valid time (ISO UTC)
    forecast_hour: int = 0


class GridCache:
    """
    Thread-safe swap cache for the currently loaded grid.
    """

    def __init__(self) -> None:
        self._lock = Lock()
        self._grid: Optional[WeatherGrid] = None
        self._forecast_grids: dict[int, WeatherGrid] = {}
        self._updated_at: Optional[str] = None

    def get_grid(self) -> Optional[WeatherGrid]:
        with self._lock:
            return self._grid

    def set_grid(self, grid: WeatherGrid, *, updated_at: str) -> None:
        with self._lock:
            # Atomic pointer swap under a lock; readers will always see either old or new grid.
            self._grid = grid
            self._forecast_grids = {0: grid}
            self._updated_at = updated_at

    def get_forecast_grid(self, forecast_hour: int) -> Optional[WeatherGrid]:
        with self._lock:
            return self._forecast_grids.get(forecast_hour)

    def get_all_forecast_grids(self) -> dict[int, WeatherGrid]:
        with self._lock:
            return dict(self._forecast_grids)

    def set_forecast_grids(self, forecast_grids: dict[int, WeatherGrid], *, updated_at: str) -> None:
        with self._lock:
            self._forecast_grids = dict(forecast_grids)
            self._grid = self._forecast_grids.get(0) or next(iter(self._forecast_grids.values()), None)
            self._updated_at = updated_at

    def get_updated_at(self) -> Optional[str]:
        with self._lock:
            return self._updated_at


class RedisResponseCache:
    def __init__(self, redis_url: str) -> None:
        # Import lazily so Redis remains optional.
        from redis.asyncio import Redis  # type: ignore

        self._redis = Redis.from_url(redis_url, decode_responses=True)

    def make_key(self, *, run_id: str, forecast_hour: int, lat_idx: int, lon_idx: int) -> str:
        return f"weather:{run_id}:f{forecast_hour:03d}:{lat_idx}:{lon_idx}"

    async def get_json(self, key: str) -> Optional[dict[str, Any]]:
        try:
            raw = await self._redis.get(key)
            if raw is None:
                return None
            return json.loads(raw)
        except Exception:  # noqa: BLE001
            logger.exception("Redis get failed (key=%s)", key)
            return None

    async def set_json(self, key: str, value: dict[str, Any], ttl_seconds: int) -> None:
        try:
            await self._redis.set(key, json.dumps(value), ex=ttl_seconds)
        except Exception:  # noqa: BLE001
            logger.exception("Redis set failed (key=%s)", key)


def build_redis_cache_from_env() -> Optional[RedisResponseCache]:
    redis_url = os.getenv("REDIS_URL")
    if not redis_url:
        return None
    return RedisResponseCache(redis_url)

