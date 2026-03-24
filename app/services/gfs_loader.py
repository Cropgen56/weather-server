from __future__ import annotations

import asyncio
import logging
import os
import tempfile
import threading
from pathlib import Path
from urllib.parse import urlencode
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import numpy as np
import requests
import xarray as xr

from app.services.cache import WeatherGrid
from app.services import mongo_store
from app.services.processor import kelvin_to_celsius, wind_speed_from_uv
from app.utils.constants import (
    DEFAULT_GFS_BASE_URL,
    DEFAULT_FORECAST_HOUR,
    FORECAST_STEP_HOURS,
    GFS_CYCLES_HOURS,
    INDIA_LAT_MAX,
    INDIA_LAT_MIN,
    INDIA_LON_MAX,
    INDIA_LON_MIN,
    MAX_FORECAST_HOUR,
)

logger = logging.getLogger(__name__)

# Prevent two threads from downloading the same GRIB at once (e.g. race before asyncio lock).
_grib_download_lock = threading.Lock()


def _gfs_source_mode() -> str:
    # Modes:
    # - aws_full: direct S3 object URL (existing behavior)
    # - nomads_india: NOAA NOMADS filtered GRIB for India-only subregion/variables
    return os.getenv("GFS_SOURCE_MODE", "aws_full").strip().lower()


def _http_timeout() -> tuple[int, int]:
    """(connect, read) — read is max seconds waiting for the next byte chunk (large GRIB needs a high value)."""
    connect = int(os.getenv("GFS_HTTP_CONNECT_TIMEOUT", "60"))
    read = int(os.getenv("GFS_HTTP_READ_TIMEOUT", "600"))
    return (connect, read)


def default_gfs_cache_dir() -> str:
    """
    Default GRIB/cache directory: inside the project at weather-api/data/gfs_cache/
    (so files are easy to find in Finder / IDE). Override with env GFS_CACHE_DIR.
    """
    return str(Path(__file__).resolve().parent.parent.parent / "data" / "gfs_cache")


@dataclass(frozen=True, slots=True)
class GfsRun:
    run_date: str  # YYYYMMDD
    cycle_hour: str  # "00", "06", ...


def _run_to_model_time(run: GfsRun) -> str:
    dt = datetime.strptime(f"{run.run_date}{run.cycle_hour}", "%Y%m%d%H").replace(tzinfo=timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


def _to_iso_utc(value: Any) -> str:
    # Handles numpy datetime64 and python datetime.
    if isinstance(value, np.datetime64):
        s = np.datetime_as_string(value, unit="s")
        return f"{s}Z"
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return str(value)


def _snap_to_latest_cycle_block(dt_utc: datetime) -> datetime:
    # GFS cycles are 00/06/12/18 UTC => every 6 hours.
    hour_block = (dt_utc.hour // 6) * 6
    return dt_utc.replace(hour=hour_block, minute=0, second=0, microsecond=0)


def _candidate_runs(
    *,
    now_utc: datetime,
    lag_minutes: int,
    max_back_cycles: int,
    max_back_hours: int | None = None,
) -> list[GfsRun]:
    """
    Generate candidate runs ordered from most recent to older.

    Example: if we fail at the latest cycle, we try the previous 6-hour cycles.
    """
    safe_time = now_utc - timedelta(minutes=lag_minutes)
    snapped = _snap_to_latest_cycle_block(safe_time)
    candidates: list[GfsRun] = []
    if max_back_hours is not None:
        max_back_cycles = max(0, max_back_hours // 6)

    for i in range(max_back_cycles + 1):
        candidate_dt = snapped - timedelta(hours=6 * i)
        candidates.append(GfsRun(run_date=candidate_dt.strftime("%Y%m%d"), cycle_hour=f"{candidate_dt.hour:02d}"))
    return candidates


def _url_is_reachable(url: str, *, timeout_s: int = 15) -> bool:
    """
    Cheap existence check for a public S3 object.

    Uses HTTP HEAD first; if that fails, falls back to a tiny ranged GET.
    """
    user_agent = os.getenv(
        "GFS_USER_AGENT",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    )

    # 1) HEAD: no body transfer.
    try:
        head = requests.head(
            url,
            headers={"User-Agent": user_agent, "Accept": "*/*"},
            timeout=timeout_s,
            allow_redirects=True,
        )
        if head.status_code in (200, 206):
            return True
        if head.status_code == 404:
            return False
        # Other status codes (403/429/500/etc): fall back to ranged GET.
    except requests.RequestException:
        pass

    # 2) Fallback: ranged GET.
    resp = None
    try:
        resp = requests.get(url, stream=True, timeout=timeout_s, headers={"User-Agent": user_agent, "Accept": "*/*", "Range": "bytes=0-1"})
        if resp.status_code in (200, 206):
            return True
        if resp.status_code == 404:
            return False
        return False
    except requests.RequestException:
        return False
    finally:
        try:
            if resp is not None:
                resp.close()
        except Exception:  # noqa: BLE001
            pass


def determine_latest_available_run(
    now_utc: Optional[datetime] = None,
    *,
    lag_minutes: int = 90,
    max_back_cycles: int = 4,
    max_back_hours: int | None = None,
    forecast_hour: int = DEFAULT_FORECAST_HOUR,
    base_url: str = DEFAULT_GFS_BASE_URL,
) -> GfsRun:
    """
    Find the most recent GFS run that is actually present in the S3 bucket.
    """
    now = now_utc or datetime.now(timezone.utc)
    candidates = _candidate_runs(
        now_utc=now,
        lag_minutes=lag_minutes,
        max_back_cycles=max_back_cycles,
        max_back_hours=max_back_hours,
    )

    for candidate in candidates:
        url = build_gfs_url(candidate, forecast_hour=forecast_hour, base_url=base_url)
        logger.info("Checking GFS availability: %s", url)
        if _url_is_reachable(url):
            logger.info("Using available GFS run: %s %s", candidate.run_date, candidate.cycle_hour)
            return candidate

    # If we can't find any candidate, fail loudly so the service returns 503.
    raise RuntimeError("No reachable GFS run found in recent candidate cycles.")

def build_gfs_url(
    run: GfsRun,
    *,
    forecast_hour: int = DEFAULT_FORECAST_HOUR,
    base_url: str = DEFAULT_GFS_BASE_URL,
) -> str:
    fhr = f"{forecast_hour:03d}"
    # Example:
    # https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20260319/00/atmos/gfs.t00z.pgrb2.0p25.f000
    return (
        f"{base_url}/gfs.{run.run_date}/{run.cycle_hour}/atmos/"
        f"gfs.t{run.cycle_hour}z.pgrb2.0p25.f{fhr}"
    )


def build_nomads_india_url(run: GfsRun, *, forecast_hour: int = DEFAULT_FORECAST_HOUR) -> str:
    fhr = f"{forecast_hour:03d}"
    filename = f"gfs.t{run.cycle_hour}z.pgrb2.0p25.f{fhr}"

    params = {
        "file": filename,
        "lev_2_m_above_ground": "on",
        "lev_10_m_above_ground": "on",
        "lev_surface": "on",
        "lev_mean_sea_level": "on",
        "var_TMP": "on",
        "var_RH": "on",
        "var_UGRD": "on",
        "var_VGRD": "on",
        "var_PRMSL": "on",
        "var_APCP": "on",
        "subregion": "",
        "leftlon": str(INDIA_LON_MIN),
        "rightlon": str(INDIA_LON_MAX),
        "toplat": str(INDIA_LAT_MAX),
        "bottomlat": str(INDIA_LAT_MIN),
        "dir": f"/gfs.{run.run_date}/{run.cycle_hour}/atmos",
    }
    return f"https://nomads.ncep.noaa.gov/cgi-bin/filter_gfs_0p25.pl?{urlencode(params)}"


def _build_download_url(run: GfsRun, *, forecast_hour: int, base_url: str) -> str:
    if _gfs_source_mode() == "nomads_india":
        return build_nomads_india_url(run, forecast_hour=forecast_hour)
    return build_gfs_url(run, forecast_hour=forecast_hour, base_url=base_url)


def _fallback_to_aws_full_enabled() -> bool:
    return os.getenv("GFS_FALLBACK_TO_AWS_ON_NOMADS_ERROR", "true").strip().lower() in {"1", "true", "yes", "on"}


def download_grib(
    url: str,
    *,
    cache_dir: str,
    grib_key: str,
    retries: Optional[int] = None,
) -> str:
    if retries is None:
        retries = int(os.getenv("GFS_DOWNLOAD_RETRIES", "5"))

    os.makedirs(cache_dir, exist_ok=True)
    local_path = os.path.join(cache_dir, f"{grib_key}.grib2")
    min_grib_bytes = int(os.getenv("GFS_MIN_GRIB_BYTES", "1000000"))

    if os.path.exists(local_path) and os.path.getsize(local_path) > min_grib_bytes:
        return local_path

    # Optional: reuse GRIB previously stored in MongoDB GridFS (no HTTP download).
    if mongo_store.load_grib_to_path(grib_key=grib_key, dest_path=local_path):
        return local_path

    user_agent = os.getenv(
        "GFS_USER_AGENT",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    )
    headers = {"User-Agent": user_agent, "Accept": "*/*"}
    timeout = _http_timeout()

    with _grib_download_lock:
        last_exc: Optional[Exception] = None
        for attempt in range(1, retries + 1):
            tmp_path: Optional[str] = None
            resp = None
            try:
                logger.info("Downloading GFS GRIB (attempt %s/%s): %s", attempt, retries, url)
                resp = requests.get(url, stream=True, headers=headers, timeout=timeout)
                resp.raise_for_status()

                fd, tmp_path = tempfile.mkstemp(dir=cache_dir, suffix=".grib2.tmp")
                content_length = resp.headers.get("Content-Length")
                total_bytes = int(content_length) if content_length and content_length.isdigit() else None

                downloaded = 0
                last_log_at = 0
                try:
                    with os.fdopen(fd, "wb") as f:
                        for chunk in resp.iter_content(chunk_size=1024 * 1024):
                            if chunk:
                                f.write(chunk)
                                downloaded += len(chunk)
                                if downloaded - last_log_at >= 5 * 1024 * 1024:
                                    last_log_at = downloaded
                                    if total_bytes:
                                        pct = (downloaded / total_bytes) * 100
                                        logger.info(
                                            "Downloading... %.1f%% (%s / %s MB)",
                                            pct,
                                            downloaded // (1024 * 1024),
                                            total_bytes // (1024 * 1024),
                                        )
                                    else:
                                        logger.info("Downloading... %s MB", downloaded // (1024 * 1024))

                    os.replace(tmp_path, local_path)
                finally:
                    if tmp_path and os.path.exists(tmp_path):
                        try:
                            os.unlink(tmp_path)
                        except OSError:
                            pass
                    if resp is not None:
                        try:
                            resp.close()
                        except Exception:  # noqa: BLE001
                            pass

                logger.info("Download complete: %s bytes (%s)", downloaded, local_path)
                mongo_store.save_grib_from_path(grib_key=grib_key, src_path=local_path, source_url=url)
                return local_path
            except requests.HTTPError as exc:
                if exc.response is not None and exc.response.status_code == 404:
                    raise
                last_exc = exc
                logger.warning("Download failed (attempt %s/%s): %s", attempt, retries, exc)
                if tmp_path and os.path.exists(tmp_path):
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:  # noqa: BLE001
                        pass
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                logger.warning("Download failed (attempt %s/%s): %s", attempt, retries, exc)
                if tmp_path and os.path.exists(tmp_path):
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:  # noqa: BLE001
                        pass

        raise RuntimeError(f"Failed to download GFS GRIB from {url}") from last_exc


def _subset_to_india(da: xr.DataArray) -> xr.DataArray:
    lat_name = "latitude" if "latitude" in da.coords else ("lat" if "lat" in da.coords else None)
    lon_name = "longitude" if "longitude" in da.coords else ("lon" if "lon" in da.coords else None)
    if lat_name is None or lon_name is None:
        raise ValueError("Latitude/longitude coordinates not found in dataset")

    lat_vals = da[lat_name].values
    if lat_vals[0] <= lat_vals[-1]:
        lat_slice = slice(INDIA_LAT_MIN, INDIA_LAT_MAX)
    else:
        lat_slice = slice(INDIA_LAT_MAX, INDIA_LAT_MIN)

    # Longitude subset assumes data is already in -180..180 or 0..360; India bounds are positive.
    lon_slice = slice(INDIA_LON_MIN, INDIA_LON_MAX)
    return da.sel({lat_name: lat_slice, lon_name: lon_slice})


def _to_2d(da: xr.DataArray) -> xr.DataArray:
    # Reduce any non-grid dimensions (time, step, etc.) by taking the first index.
    grid_dims = {"latitude", "longitude", "lat", "lon"}
    other_dims = [d for d in da.dims if d not in grid_dims]
    for d in other_dims:
        da = da.isel({d: 0})
    return da


def _extract_timestamp(ds: xr.Dataset) -> str:
    # Prefer common CF time coordinates.
    for key in ("valid_time", "forecast_time", "time"):
        if key in ds.coords:
            val = ds.coords[key].values
            if isinstance(val, np.ndarray) and val.size > 0:
                return _to_iso_utc(val.flat[0])
            return _to_iso_utc(val)

    # Fallback: use "forecast_reference_time" + "step" if present.
    if "forecast_reference_time" in ds.coords and "step" in ds.coords:
        ref = ds.coords["forecast_reference_time"].values
        step = ds.coords["step"].values
        if isinstance(ref, np.ndarray) and ref.size > 0:
            ref0 = ref.flat[0]
            if isinstance(step, np.ndarray) and step.size > 0:
                # step can be in hours or timedeltas; best effort.
                return _to_iso_utc(ref0)  # Keeps it robust.

    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _open_var_dataset(
    grib_path: str,
    *,
    short_name: str,
    level: int,
    indexpath: str,
) -> xr.Dataset:
    # For 2m/10m GFS parameters:
    # - typeOfLevel = heightAboveGround
    # - level = 2 or 10
    backend_kwargs = {
        "filter_by_keys": {"typeOfLevel": "heightAboveGround", "level": level, "shortName": short_name},
        "indexpath": indexpath,
    }
    return xr.open_dataset(grib_path, engine="cfgrib", backend_kwargs=backend_kwargs)


def _open_var_dataset_with_fallbacks(
    grib_path: str,
    *,
    candidates: list[dict[str, Any]],
    indexpath_prefix: str,
) -> xr.Dataset:
    last_exc: Exception | None = None
    for i, keys in enumerate(candidates):
        indexpath = f"{indexpath_prefix}_{i}.idx"
        try:
            return xr.open_dataset(
                grib_path,
                engine="cfgrib",
                backend_kwargs={"filter_by_keys": keys, "indexpath": indexpath},
            )
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            continue
    raise RuntimeError(f"No cfgrib candidate matched GRIB message filters: {candidates}") from last_exc


def _load_india_arrays(
    grib_path: str,
    *,
    cache_dir: str,
    model_run_time: str = "",
    forecast_hour: int = 0,
) -> WeatherGrid:
    # Load each required variable separately so cfgrib only indexes a subset of GRIB messages.
    var_specs = {
        "temperature_k": {"short_name": "2t", "level": 2},
        "humidity": {"short_name": "2r", "level": 2},
        "u10": {"short_name": "10u", "level": 10},
        "v10": {"short_name": "10v", "level": 10},
    }
    optional_var_specs: dict[str, list[dict[str, Any]]] = {
        "pressure_hpa": [
            {"typeOfLevel": "surface", "shortName": "sp"},
            {"typeOfLevel": "meanSea", "shortName": "prmsl"},
        ],
        "precipitation_mm": [
            {"shortName": "tp"},
        ],
        "cloud_cover_pct": [
            {"typeOfLevel": "atmosphere", "shortName": "tcc"},
            {"typeOfLevel": "unknown", "shortName": "tcc"},
        ],
    }

    lats: Optional[np.ndarray] = None
    lons: Optional[np.ndarray] = None
    timestamp: Optional[str] = None

    arrays: dict[str, np.ndarray] = {}

    for out_key, spec in var_specs.items():
        logger.info("Loading variable %s (shortName=%s level=%s)", out_key, spec["short_name"], spec["level"])
        # cfgrib indexes are tied to the GRIB file content; include the GRIB basename
        # to avoid reusing stale indexes across refreshes.
        indexpath = os.path.join(cache_dir, f"cfgrib_index_{out_key}_{os.path.basename(grib_path)}.idx")
        ds = _open_var_dataset(grib_path, short_name=spec["short_name"], level=spec["level"], indexpath=indexpath)

        # Immediately subset to India after loading variable subset.
        if not ds.data_vars:
            raise ValueError(f"No data vars found after cfgrib filter for {out_key}")
        da = next(iter(ds.data_vars.values()))
        da = _subset_to_india(da)
        da = _to_2d(da)

        if timestamp is None:
            timestamp = _extract_timestamp(ds)

        if "latitude" in da.coords:
            lats_here = da["latitude"].values
            lons_here = da["longitude"].values
        else:
            lats_here = da["lat"].values  # type: ignore[index]
            lons_here = da["lon"].values  # type: ignore[index]

        if lats is None:
            lats, lons = lats_here, lons_here
        else:
            # Ensure all variables share the same grid before caching.
            if not np.allclose(lats, lats_here) or not np.allclose(lons, lons_here):
                raise ValueError("Grid mismatch across loaded variables")

        arrays[out_key] = da.astype(np.float32).values
        logger.info("Loaded %s grid subset (shape=%s)", out_key, arrays[out_key].shape)

    optional_arrays: dict[str, np.ndarray | None] = {}
    for out_key, candidates in optional_var_specs.items():
        try:
            indexpath_prefix = os.path.join(cache_dir, f"cfgrib_index_{out_key}_{os.path.basename(grib_path)}")
            ds = _open_var_dataset_with_fallbacks(grib_path, candidates=candidates, indexpath_prefix=indexpath_prefix)
            da = next(iter(ds.data_vars.values()))
            da = _subset_to_india(_to_2d(da))
            optional_arrays[out_key] = da.astype(np.float32).values
            logger.info("Loaded optional %s grid subset (shape=%s)", out_key, optional_arrays[out_key].shape)
        except Exception:  # noqa: BLE001
            optional_arrays[out_key] = None
            logger.info("Optional variable not available in this GRIB: %s", out_key)

    assert lats is not None and lons is not None
    assert timestamp is not None

    temperature_c = kelvin_to_celsius(arrays["temperature_k"])
    humidity = arrays["humidity"]
    wind_speed = wind_speed_from_uv(arrays["u10"], arrays["v10"])

    valid_time = timestamp
    pressure = optional_arrays["pressure_hpa"]
    pressure_hpa = (pressure / 100.0).astype(np.float32) if pressure is not None else None
    precipitation = optional_arrays["precipitation_mm"]
    precipitation_mm = (precipitation * 1000.0).astype(np.float32) if precipitation is not None else None

    return WeatherGrid(
        lats=lats,
        lons=lons,
        temperature_c=temperature_c,
        humidity=humidity,
        wind_speed=wind_speed,
        pressure_hpa=pressure_hpa,
        precipitation_mm=precipitation_mm,
        cloud_cover_pct=optional_arrays["cloud_cover_pct"],
        timestamp=valid_time,
        model_run_time=model_run_time,
        valid_time=valid_time,
        forecast_hour=forecast_hour,
    )


def fetch_latest_grid_sync() -> WeatherGrid:
    base_url = os.getenv("GFS_BASE_URL", DEFAULT_GFS_BASE_URL)
    forecast_hour_str = os.getenv("GFS_FORECAST_HOUR", str(DEFAULT_FORECAST_HOUR))
    forecast_hour = int(forecast_hour_str)
    lag_minutes = int(os.getenv("GFS_LAG_MINUTES", "90"))
    max_back_cycles = int(os.getenv("GFS_MAX_BACK_CYCLES", "4"))
    availability_base_url = os.getenv("GFS_AVAILABILITY_BASE_URL", DEFAULT_GFS_BASE_URL)
    # Default: scan ~30 days worth of 6-hour cycles (archive window is rolling).
    max_back_hours_env = os.getenv("GFS_MAX_BACK_HOURS", str(30 * 24))
    max_back_hours = int(max_back_hours_env)
    grib_cache_dir = os.getenv("GFS_CACHE_DIR", default_gfs_cache_dir())

    run = determine_latest_available_run(
        lag_minutes=lag_minutes,
        max_back_cycles=max_back_cycles,
        max_back_hours=max_back_hours,
        forecast_hour=forecast_hour,
        base_url=availability_base_url,
    )
    url = _build_download_url(run, forecast_hour=forecast_hour, base_url=base_url)
    grib_key = mongo_store.make_grib_key(run.run_date, run.cycle_hour, forecast_hour)
    try:
        grib_path = download_grib(url, cache_dir=grib_cache_dir, grib_key=grib_key)
    except Exception:
        if _gfs_source_mode() == "nomads_india" and _fallback_to_aws_full_enabled():
            fallback_url = build_gfs_url(run, forecast_hour=forecast_hour, base_url=base_url)
            logger.warning("NOMADS download failed; falling back to AWS full file: %s", fallback_url)
            grib_path = download_grib(fallback_url, cache_dir=grib_cache_dir, grib_key=grib_key)
        else:
            raise
    return _load_india_arrays(
        grib_path,
        cache_dir=grib_cache_dir,
        model_run_time=_run_to_model_time(run),
        forecast_hour=forecast_hour,
    )


def fetch_latest_forecast_grids_sync() -> dict[int, WeatherGrid]:
    base_url = os.getenv("GFS_BASE_URL", DEFAULT_GFS_BASE_URL)
    lag_minutes = int(os.getenv("GFS_LAG_MINUTES", "90"))
    max_back_cycles = int(os.getenv("GFS_MAX_BACK_CYCLES", "4"))
    availability_base_url = os.getenv("GFS_AVAILABILITY_BASE_URL", DEFAULT_GFS_BASE_URL)
    max_back_hours = int(os.getenv("GFS_MAX_BACK_HOURS", str(30 * 24)))
    grib_cache_dir = os.getenv("GFS_CACHE_DIR", default_gfs_cache_dir())
    max_forecast_hour = int(os.getenv("GFS_MAX_FORECAST_HOUR", str(MAX_FORECAST_HOUR)))
    step_hours = int(os.getenv("GFS_FORECAST_STEP_HOURS", str(FORECAST_STEP_HOURS)))
    if step_hours <= 0:
        step_hours = FORECAST_STEP_HOURS

    run = determine_latest_available_run(
        lag_minutes=lag_minutes,
        max_back_cycles=max_back_cycles,
        max_back_hours=max_back_hours,
        forecast_hour=DEFAULT_FORECAST_HOUR,
        base_url=availability_base_url,
    )
    model_run_time = _run_to_model_time(run)
    forecast_grids: dict[int, WeatherGrid] = {}
    for forecast_hour in range(0, max_forecast_hour + 1, step_hours):
        url = _build_download_url(run, forecast_hour=forecast_hour, base_url=base_url)
        grib_key = mongo_store.make_grib_key(run.run_date, run.cycle_hour, forecast_hour)
        try:
            grib_path = download_grib(url, cache_dir=grib_cache_dir, grib_key=grib_key)
        except Exception:
            if _gfs_source_mode() == "nomads_india" and _fallback_to_aws_full_enabled():
                fallback_url = build_gfs_url(run, forecast_hour=forecast_hour, base_url=base_url)
                logger.warning("NOMADS download failed; falling back to AWS full file: %s", fallback_url)
                grib_path = download_grib(fallback_url, cache_dir=grib_cache_dir, grib_key=grib_key)
            else:
                raise
        forecast_grids[forecast_hour] = _load_india_arrays(
            grib_path,
            cache_dir=grib_cache_dir,
            model_run_time=model_run_time,
            forecast_hour=forecast_hour,
        )
    return forecast_grids


async def refresh_latest_grid_async(grid_cache: Any) -> bool:
    """
    Background job wrapper:
    - fetch+process the latest dataset
    - swap it into the shared cache atomically
    """
    updated_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    try:
        forecast_grids = await asyncio.to_thread(fetch_latest_forecast_grids_sync)
    except Exception:  # noqa: BLE001
        logger.exception("Failed to refresh GFS grid")
        return False

    # Safe replacement: only swap after a successful load.
    grid_cache.set_forecast_grids(forecast_grids, updated_at=updated_at)
    first_grid = forecast_grids.get(0) or next(iter(forecast_grids.values()))
    logger.info(
        "GFS grids refreshed successfully (run=%s, points=%s)",
        first_grid.model_run_time or first_grid.timestamp,
        len(forecast_grids),
    )
    return True

