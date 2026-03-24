from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

import numpy as np
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from app.services.cache import RedisResponseCache, WeatherGrid
from app.services import mongo_store
from app.services.gfs_loader import default_gfs_cache_dir
from app.utils.constants import DEFAULT_FORECAST_DAYS, INDIA_LAT_MAX, INDIA_LAT_MIN, INDIA_LON_MAX, INDIA_LON_MIN, MAX_FORECAST_DAYS

logger = logging.getLogger(__name__)

router = APIRouter()


class CurrentWeatherResponse(BaseModel):
    temperature: float
    humidity: float
    wind_speed: float
    pressure_hpa: float | None = None
    precipitation_mm: float | None = None
    cloud_cover_pct: float | None = None
    model_run_time: str
    valid_time: str
    forecast_hour: int


class ForecastPoint(BaseModel):
    forecast_hour: int
    valid_time: str
    temperature: float
    humidity: float
    wind_speed: float
    pressure_hpa: float | None = None
    precipitation_mm: float | None = None
    cloud_cover_pct: float | None = None


class ForecastResponse(BaseModel):
    model_run_time: str
    requested_days: int
    step_hours: int
    points: list[ForecastPoint]


def _normalize_lon_to_grid(lon: float, grid_lons: np.ndarray) -> float:
    # If grid uses 0..360 convention, and user passed negative lon, normalize.
    if grid_lons.size == 0:
        return lon
    if grid_lons.max() > 180 and lon < 0:
        return lon + 360
    if grid_lons.max() <= 180 and lon > 180:
        return lon - 360
    return lon


def _nearest_indices(grid: WeatherGrid, *, lat: float, lon: float) -> tuple[int, int]:
    lon_norm = _normalize_lon_to_grid(lon, grid.lons)
    lat_idx = int(np.abs(grid.lats - lat).argmin())
    lon_idx = int(np.abs(grid.lons - lon_norm).argmin())
    return lat_idx, lon_idx


def _get_grid_cache(request: Request) -> Any:
    return request.app.state.grid_cache


def _get_redis_cache(request: Request) -> RedisResponseCache | None:
    return getattr(request.app.state, "redis_cache", None)


def _validate_lat_lon(*, lat: float, lon: float) -> None:
    if not (-90.0 <= lat <= 90.0) or not (-180.0 <= lon <= 180.0):
        raise HTTPException(status_code=400, detail="Invalid lat/lon range.")
    if not (INDIA_LAT_MIN <= lat <= INDIA_LAT_MAX) or not (INDIA_LON_MIN <= lon <= INDIA_LON_MAX):
        raise HTTPException(
            status_code=400,
            detail=f"Supported region is lat {INDIA_LAT_MIN}..{INDIA_LAT_MAX}, lon {INDIA_LON_MIN}..{INDIA_LON_MAX}.",
        )


def _run_id_from_grid(grid: WeatherGrid) -> str:
    return grid.model_run_time or grid.timestamp


def _effective_step_hours(sorted_hours: list[int]) -> int:
    if len(sorted_hours) < 2:
        return 24
    deltas = [b - a for a, b in zip(sorted_hours, sorted_hours[1:]) if b - a > 0]
    if not deltas:
        return 24
    return min(deltas)


async def _wait_for_initial_grid(request: Request) -> None:
    wait_seconds = int(os.getenv("WEATHER_WAIT_FOR_READY_SECONDS", "45"))
    if wait_seconds <= 0:
        return
    ready_event = getattr(request.app.state, "grid_ready_event", None)
    if ready_event is None:
        return
    try:
        await asyncio.wait_for(ready_event.wait(), timeout=wait_seconds)
    except asyncio.TimeoutError:
        return


@router.get("/health")
async def health(request: Request) -> dict[str, Any]:
    grid_cache = _get_grid_cache(request)
    latest_grid = grid_cache.get_grid()
    return {
        "status": "ok",
        "service": "weather-api",
        "grid_loaded": latest_grid is not None,
        "updated_at": grid_cache.get_updated_at(),
    }


@router.get("/ready")
async def ready(request: Request) -> dict[str, Any]:
    grid_cache = _get_grid_cache(request)
    forecast_grids = grid_cache.get_all_forecast_grids()
    if not forecast_grids:
        raise HTTPException(status_code=503, detail="Service is starting. Forecast grids are not ready yet.")
    return {
        "status": "ready",
        "forecast_points": len(forecast_grids),
        "updated_at": grid_cache.get_updated_at(),
    }


@router.get("/cache")
async def cache_location() -> dict[str, Any]:
    """
    Shows where downloaded NOAA GRIB files are stored on disk (project folder by default).
    Open this path in Finder or your IDE to see the `.grib2` file.
    """
    cache_dir = os.getenv("GFS_CACHE_DIR", default_gfs_cache_dir())
    files: list[dict[str, Any]] = []
    if os.path.isdir(cache_dir):
        for name in sorted(os.listdir(cache_dir)):
            path = os.path.join(cache_dir, name)
            try:
                size = os.path.getsize(path) if os.path.isfile(path) else None
            except OSError:
                size = None
            files.append({"name": name, "path": path, "bytes": size})
    return {
        "gfs_cache_dir": cache_dir,
        "directory_exists": os.path.isdir(cache_dir),
        "files": files,
        "mongodb_gridfs_enabled": mongo_store.mongodb_enabled(),
        "hint": "Default is weather-api/data/gfs_cache/. With MONGODB_URI, GRIB is also stored in GridFS (collection prefix MONGODB_GRIDFS_COLLECTION).",
    }


@router.get("/current", response_model=CurrentWeatherResponse)
async def get_current_weather(
    request: Request,
    lat: float = Query(..., description="Latitude in degrees (India supported: 6..38)."),
    lon: float = Query(..., description="Longitude in degrees (India supported: 68..98)."),
) -> CurrentWeatherResponse:
    _validate_lat_lon(lat=lat, lon=lon)

    grid_cache = _get_grid_cache(request)
    grid: WeatherGrid | None = grid_cache.get_forecast_grid(0) or grid_cache.get_grid()
    if grid is None:
        await _wait_for_initial_grid(request)
        grid = grid_cache.get_forecast_grid(0) or grid_cache.get_grid()
        if grid is None:
            raise HTTPException(status_code=503, detail="Weather model is not ready yet. Try again shortly.")

    lat_idx, lon_idx = _nearest_indices(grid, lat=lat, lon=lon)

    redis_cache = _get_redis_cache(request)
    if redis_cache is not None:
        ttl = int(os.getenv("WEATHER_CACHE_TTL_SECONDS", "1800"))
        key = redis_cache.make_key(
            run_id=_run_id_from_grid(grid),
            forecast_hour=grid.forecast_hour,
            lat_idx=lat_idx,
            lon_idx=lon_idx,
        )
        cached = await redis_cache.get_json(key)
        if cached is not None:
            return CurrentWeatherResponse(**cached)

    temperature = float(grid.temperature_c[lat_idx, lon_idx])
    humidity = float(grid.humidity[lat_idx, lon_idx])
    wind_speed = float(grid.wind_speed[lat_idx, lon_idx])

    pressure_hpa = float(grid.pressure_hpa[lat_idx, lon_idx]) if grid.pressure_hpa is not None else None
    precipitation_mm = float(grid.precipitation_mm[lat_idx, lon_idx]) if grid.precipitation_mm is not None else None
    cloud_cover_pct = float(grid.cloud_cover_pct[lat_idx, lon_idx]) if grid.cloud_cover_pct is not None else None

    response = CurrentWeatherResponse(
        temperature=temperature,
        humidity=humidity,
        wind_speed=wind_speed,
        pressure_hpa=pressure_hpa,
        precipitation_mm=precipitation_mm,
        cloud_cover_pct=cloud_cover_pct,
        model_run_time=grid.model_run_time or grid.timestamp,
        valid_time=grid.valid_time or grid.timestamp,
        forecast_hour=grid.forecast_hour,
    )

    if redis_cache is not None:
        ttl = int(os.getenv("WEATHER_CACHE_TTL_SECONDS", "1800"))
        key = redis_cache.make_key(
            run_id=_run_id_from_grid(grid),
            forecast_hour=grid.forecast_hour,
            lat_idx=lat_idx,
            lon_idx=lon_idx,
        )
        await redis_cache.set_json(key, response.model_dump(), ttl_seconds=ttl)

    return response


@router.get("/forecast", response_model=ForecastResponse)
async def get_forecast(
    request: Request,
    lat: float = Query(..., description="Latitude in degrees (India supported: 6..38)."),
    lon: float = Query(..., description="Longitude in degrees (India supported: 68..98)."),
    days: int = Query(
        DEFAULT_FORECAST_DAYS,
        ge=1,
        le=MAX_FORECAST_DAYS,
        description="Forecast length in days (max 15).",
    ),
) -> ForecastResponse:
    _validate_lat_lon(lat=lat, lon=lon)
    grid_cache = _get_grid_cache(request)
    forecast_grids: dict[int, WeatherGrid] = grid_cache.get_all_forecast_grids()
    if not forecast_grids:
        await _wait_for_initial_grid(request)
        forecast_grids = grid_cache.get_all_forecast_grids()
        if not forecast_grids:
            raise HTTPException(status_code=503, detail="Weather model is not ready yet. Try again shortly.")

    max_requested_hour = days * 24
    sorted_hours = sorted(forecast_grids)
    points: list[ForecastPoint] = []
    for forecast_hour in sorted_hours:
        if forecast_hour > max_requested_hour:
            break
        grid = forecast_grids[forecast_hour]
        lat_idx, lon_idx = _nearest_indices(grid, lat=lat, lon=lon)
        pressure_hpa = float(grid.pressure_hpa[lat_idx, lon_idx]) if grid.pressure_hpa is not None else None
        precipitation_mm = float(grid.precipitation_mm[lat_idx, lon_idx]) if grid.precipitation_mm is not None else None
        cloud_cover_pct = float(grid.cloud_cover_pct[lat_idx, lon_idx]) if grid.cloud_cover_pct is not None else None
        points.append(
            ForecastPoint(
                forecast_hour=forecast_hour,
                valid_time=grid.valid_time or grid.timestamp,
                temperature=float(grid.temperature_c[lat_idx, lon_idx]),
                humidity=float(grid.humidity[lat_idx, lon_idx]),
                wind_speed=float(grid.wind_speed[lat_idx, lon_idx]),
                pressure_hpa=pressure_hpa,
                precipitation_mm=precipitation_mm,
                cloud_cover_pct=cloud_cover_pct,
            )
        )

    if not points:
        raise HTTPException(status_code=503, detail="Forecast data is not ready yet. Try again shortly.")

    sample_grid = forecast_grids[sorted_hours[0]]
    return ForecastResponse(
        model_run_time=sample_grid.model_run_time or sample_grid.timestamp,
        requested_days=days,
        step_hours=_effective_step_hours(sorted_hours),
        points=points,
    )


@router.get("/weather", response_model=CurrentWeatherResponse)
async def get_weather(
    request: Request,
    lat: float = Query(..., description="Latitude in degrees (India supported: 6..38)."),
    lon: float = Query(..., description="Longitude in degrees (India supported: 68..98)."),
) -> CurrentWeatherResponse:
    # Backward-compatible alias for old clients.
    return await get_current_weather(request=request, lat=lat, lon=lon)

