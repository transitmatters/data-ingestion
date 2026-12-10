import os

import pytest

from ..gtfs import local_cache


def test_shared_feeds_dir_is_under_gtfs_data_dir(monkeypatch, tmp_path):
    monkeypatch.setenv("GTFS_DATA_DIR", str(tmp_path / "transitmatters-gtfs"))

    path = local_cache.require_shared_feeds_dir()

    assert path == os.path.join(tmp_path, "transitmatters-gtfs", "sqlite_feeds")
    assert os.path.isdir(path)


def test_backfills_refuse_to_run_without_the_shared_cache(monkeypatch):
    monkeypatch.delenv("GTFS_DATA_DIR", raising=False)

    assert local_cache.shared_feeds_dir() is None
    with pytest.raises(SystemExit, match="GTFS_DATA_DIR"):
        local_cache.require_shared_feeds_dir()
