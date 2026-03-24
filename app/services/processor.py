from __future__ import annotations

import numpy as np


def kelvin_to_celsius(temperature_k: np.ndarray) -> np.ndarray:
    return temperature_k - 273.15


def wind_speed_from_uv(u10: np.ndarray, v10: np.ndarray) -> np.ndarray:
    # Units: typical GFS u/v are m/s, so wind speed is m/s.
    return np.sqrt(np.square(u10) + np.square(v10))

