# NOAA GFS Weather API (India)

FastAPI service that serves India-only current weather and 15-day forecasts using NOAA GFS data from AWS Open Data.

## Production Endpoints

- `GET /health` - liveness endpoint (process up, includes cache metadata)
- `GET /ready` - readiness endpoint (returns `503` until forecast grids are loaded)
- `GET /current?lat=&lon=`
- `GET /forecast?lat=&lon=&days=15`

## End-to-End Flow

1. **App startup**
   - FastAPI starts and creates:
     - in-memory grid cache (`GridCache`)
     - optional Redis response cache (`REDIS_URL`)
   - A background refresh is triggered immediately.

2. **Find latest available GFS run**
   - Service scans recent 6-hour cycles (`00/06/12/18`) in S3.
   - It picks the first reachable run URL:
     - `https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{date}/{cycle}/atmos/gfs.t{cycle}z.pgrb2.0p25.f000`

3. **Download GRIB2**
   - GRIB is streamed to local cache dir (`GFS_CACHE_DIR`, default **`weather-api/data/gfs_cache/`**).
   - Source modes:
     - `GFS_SOURCE_MODE=aws_full` (default): full global S3 GRIB files
     - `GFS_SOURCE_MODE=nomads_india`: NOAA NOMADS filtered India-only download (much smaller)
   - If **`MONGODB_URI`** is set, the same file is also stored in **MongoDB GridFS** (optional persistence).
   - On startup, the service tries **local file → MongoDB GridFS → HTTP download** (so restarts can skip re-downloading when Mongo has the GRIB).
   - `cfgrib` still reads from a **local path**; Mongo is used as durable storage, not as a direct GRIB reader.
   - To see cache path and files: `GET /cache`

4. **Load required variables only**
   - `cfgrib` loads:
     - `2t` (temperature at 2m)
     - `2r` (relative humidity at 2m)
     - `10u`, `10v` (wind components at 10m)
     - optional if present: pressure, precipitation, cloud cover

5. **India subsetting (performance-critical)**
   - Data is immediately cropped to:
     - Latitude: `6..38`
     - Longitude: `68..98`

6. **Processing**
   - Temperature: Kelvin -> Celsius
   - Wind speed: `sqrt(u10^2 + v10^2)`
   - Final grid is atomically swapped into memory.

7. **API request flow**
   - `GET /current?lat=&lon=`
     - Uses latest model run at `f000` and nearest India grid point.
     - Returns weather values plus `model_run_time`, `valid_time`, `forecast_hour`.
   - `GET /forecast?lat=&lon=&days=15`
     - Returns time series points up to requested days (max 15) from `f000..f360`.
   - If Redis is enabled, point responses are cached by `(run_id, forecast_hour, lat_idx, lon_idx)`.

## Reliability Behavior

- Regular refresh every `GFS_REFRESH_INTERVAL_HOURS` (default `6`).
- **Warmup retry fix**: if startup load fails and cache is empty, service retries every `GFS_WARMUP_RETRY_MINUTES` (default `5`) until grid is ready.
- During warmup, API returns:
  - `503 {"detail":"Weather model is not ready yet. Try again shortly."}`

## Run Locally

```bash
cd weather-api
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```

## Deploy on VPS (recommended with systemd + nginx)

1) Copy code to server and create env file:

```bash
cp .env.example .env
```

2) Install dependencies and run once:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
```

3) Create systemd service `/etc/systemd/system/weather-api.service`:

```ini
[Unit]
Description=Weather API (FastAPI + Uvicorn)
After=network.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/opt/weather-api
EnvironmentFile=/opt/weather-api/.env
ExecStart=/opt/weather-api/.venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
Restart=always
RestartSec=5
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

4) Start and enable:

```bash
sudo systemctl daemon-reload
sudo systemctl enable weather-api
sudo systemctl start weather-api
sudo systemctl status weather-api
```

5) Put nginx in front (reverse proxy to `127.0.0.1:8000`) and terminate TLS with Let's Encrypt.

## Example Request

```bash
curl "http://localhost:8000/current?lat=28.6&lon=77.2"
curl "http://localhost:8000/forecast?lat=28.6&lon=77.2&days=15"
```

## Key Environment Variables

- `GFS_BASE_URL` (default NOAA bucket URL)
- `GFS_SOURCE_MODE` (`aws_full` or `nomads_india`)
- `GFS_AVAILABILITY_BASE_URL` (run-availability check source, default NOAA bucket URL)
- `GFS_FORECAST_HOUR` (default `0`)
- `GFS_LAG_MINUTES` (default `90`)
- `GFS_MAX_BACK_HOURS` (default `720`)
- `GFS_REFRESH_INTERVAL_HOURS` (default `6`)
- `GFS_WARMUP_RETRY_MINUTES` (default `5`)
- `GFS_CACHE_DIR` (default `weather-api/data/gfs_cache/`)
- `GFS_MAX_FORECAST_HOUR` (default `360`)
- `GFS_FORECAST_STEP_HOURS` (default `3`)
- `MONGODB_URI` (optional) — enable GridFS storage for downloaded GRIB files
- `MONGODB_DB_NAME` (optional) — database name if not in URI
- `MONGODB_GRIDFS_COLLECTION` (optional, default `gfs_grib_fs`) — GridFS collection prefix
- `REDIS_URL` (optional)
- `WEATHER_CACHE_TTL_SECONDS` (default `1800`)
- `GFS_HTTP_CONNECT_TIMEOUT` (default `60`) — seconds to establish TCP
- `GFS_HTTP_READ_TIMEOUT` (default `600`) — max seconds **between chunks** while streaming a large GRIB (raise this if you see `Read timed out`)
- `GFS_DOWNLOAD_RETRIES` (default `5`)
- `GFS_MIN_GRIB_BYTES` (default `1000000`, minimum valid cached GRIB size)
- `CORS_ALLOW_ORIGINS` (default `*`, comma-separated origins for browsers)

## India-Only Lightweight Setup (for VPS)

Use this for current weather + 7-day forecast with low storage:

```env
GFS_SOURCE_MODE=nomads_india
GFS_MAX_FORECAST_HOUR=168
GFS_FORECAST_STEP_HOURS=24
```

Then restart:

```bash
sudo systemctl restart weather-api
```

# weather-server
# weather-server
