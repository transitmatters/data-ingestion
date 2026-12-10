"""The GTFS feed cache that local backfills share with every other TransitMatters repo.

Most of s3://tm-gtfs is in Glacier Instant Retrieval, billed per GB read, and downloading to a laptop
also pays S3 egress. A full backfill that misses this cache re-downloads ~200 GB of feeds: in Dec 2026
that cost ~$17 and filled the disk. So local backfills refuse to run without it.
"""

import os
import sys

SETUP_HINT = (
    "Set GTFS_DATA_DIR to the shared TransitMatters GTFS cache (e.g. export GTFS_DATA_DIR=~/transitmatters-gtfs). "
    "Without it this backfill downloads every feed it needs from s3://tm-gtfs, which is mostly Glacier "
    "Instant Retrieval: a full run costs ~$17 and ~200 GB of disk."
)


def shared_feeds_dir() -> str | None:
    """$GTFS_DATA_DIR/sqlite_feeds, created if needed, or None when GTFS_DATA_DIR isn't set."""
    gtfs_data_dir = os.environ.get("GTFS_DATA_DIR")
    if not gtfs_data_dir:
        return None
    path = os.path.join(os.path.expanduser(gtfs_data_dir), "sqlite_feeds")
    os.makedirs(path, exist_ok=True)
    return path


def require_shared_feeds_dir() -> str:
    """The shared feed cache for a local backfill. Exits with setup instructions when it isn't configured."""
    path = shared_feeds_dir()
    if path is None:
        sys.exit(SETUP_HINT)
    return path
