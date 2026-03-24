"""
Optional persistence of downloaded NOAA GRIB2 files in MongoDB GridFS.

Set MONGODB_URI to enable. cfgrib still needs a local file path, so we stream
GridFS → disk when loading, and disk → GridFS after a fresh HTTP download.
"""

from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)


def mongodb_enabled() -> bool:
    return bool(os.getenv("MONGODB_URI", "").strip())


def _db_from_env() -> Any:
    from pymongo import MongoClient

    uri = os.getenv("MONGODB_URI", "").strip()
    if not uri:
        raise RuntimeError("MONGODB_URI not set")
    client = MongoClient(uri)
    db_name = os.getenv("MONGODB_DB_NAME", "").strip()
    if db_name:
        return client[db_name]
    return client.get_default_database()


def _gridfs():
    import gridfs

    db = _db_from_env()
    # Prefix for .files / .chunks collections (e.g. gfs_grib_fs.files)
    collection = os.getenv("MONGODB_GRIDFS_COLLECTION", "gfs_grib_fs")
    return gridfs.GridFS(db, collection=collection)


def load_grib_to_path(*, grib_key: str, dest_path: str) -> bool:
    """
    If a GRIB with this filename exists in GridFS, write it to dest_path.
    Returns True if found and written with reasonable size.
    """
    if not mongodb_enabled():
        return False
    try:
        fs = _gridfs()
        doc = fs.find_one({"filename": grib_key})
        if doc is None:
            return False
        with open(dest_path, "wb") as out:
            while True:
                chunk = doc.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
        size = os.path.getsize(dest_path)
        logger.info("Loaded GRIB from MongoDB GridFS key=%s -> %s (%s bytes)", grib_key, dest_path, size)
        return size > 1_000_000
    except Exception:  # noqa: BLE001
        logger.exception("MongoDB GridFS read failed for key=%s", grib_key)
        return False


def save_grib_from_path(*, grib_key: str, src_path: str, source_url: str) -> bool:
    """Upload local GRIB to GridFS, replacing any existing file with the same filename."""
    if not mongodb_enabled():
        return False
    try:
        fs = _gridfs()
        existing = fs.find_one({"filename": grib_key})
        if existing is not None:
            fs.delete(existing._id)

        with open(src_path, "rb") as f:
            fs.put(
                f,
                filename=grib_key,
                metadata={"source_url": source_url, "kind": "noaa_gfs_grib2"},
            )
        logger.info("Saved GRIB to MongoDB GridFS key=%s", grib_key)
        return True
    except Exception:  # noqa: BLE001
        logger.exception("MongoDB GridFS upload failed for key=%s", grib_key)
        return False


def make_grib_key(run_date: str, cycle_hour: str, forecast_hour: int) -> str:
    """Stable id for one NOAA GRIB object."""
    return f"gfs_{run_date}_{cycle_hour}_f{forecast_hour:03d}"
