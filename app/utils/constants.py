from __future__ import annotations

# India region bounds to subset the GFS grid for performance.
INDIA_LAT_MIN = 6.0
INDIA_LAT_MAX = 38.0
INDIA_LON_MIN = 68.0
INDIA_LON_MAX = 98.0

# NOAA GFS Open Data base URL on AWS.
DEFAULT_GFS_BASE_URL = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"

# GFS cycles available every 6 hours.
GFS_CYCLES_HOURS = (0, 6, 12, 18)

# Default forecast hour to retrieve from the grib file naming (f000 = analysis).
DEFAULT_FORECAST_HOUR = 0

# India-only API horizon/step defaults.
DEFAULT_FORECAST_DAYS = 15
MAX_FORECAST_DAYS = 15
FORECAST_STEP_HOURS = 3
MAX_FORECAST_HOUR = 360

