import os
from contextlib import contextmanager

import pytest

from teleutils.core.orchestrators import (
    list_databricks_files,
    list_files,
    list_minio_files,
)


@pytest.fixture
def volume(tmp_path, monkeypatch):
    root = "/Volumes/catalog/schema/volume"
    original_scandir = os.scandir

    @contextmanager
    def scan(path):
        relative = path.removeprefix(root).lstrip("/")
        with original_scandir(tmp_path / relative) as entries:
            yield (Entry(entry, path) for entry in entries)

    class Entry:
        def __init__(self, entry, parent):
            self._entry = entry
            self.name = entry.name
            self.path = f"{parent}/{entry.name}"

        def is_symlink(self):
            return self._entry.is_symlink()

        def is_dir(self, *, follow_symlinks):
            return self._entry.is_dir(follow_symlinks=follow_symlinks)

        def is_file(self, *, follow_symlinks):
            return self._entry.is_file(follow_symlinks=follow_symlinks)

    monkeypatch.setattr("teleutils.core.orchestrators.config.os.scandir", scan)
    return root, tmp_path


def test_listing_datasets_and_recursive_filter(volume):
    root, path = volume
    (path / "records.parquet").mkdir()
    (path / "records.parquet" / "part-1.parquet").write_text("data")
    (path / "nested").mkdir()
    (path / "nested" / "other.parquet").write_text("data")
    (path / "readme.txt").write_text("data")
    assert list_databricks_files(root, "*.parquet") == [f"{root}/records.parquet"]
    assert list_databricks_files(root, "*.parquet", True) == [
        f"{root}/nested/other.parquet",
        f"{root}/records.parquet",
    ]
    assert list_databricks_files(root, "part*", True) == []


def test_listing_errors_are_not_hidden(volume, monkeypatch):
    root, path = volume
    with pytest.raises(FileNotFoundError):
        list_databricks_files(f"{root}/missing")
    with pytest.raises(ValueError, match="dataset"):
        list_databricks_files(f"{root}/records.parquet/sub")
    (path / "link").symlink_to(path)
    with pytest.raises(ValueError, match="Link simbólico"):
        list_databricks_files(root, recursive=True)

    def denied(_path):
        raise PermissionError("negado")

    monkeypatch.setattr("teleutils.core.orchestrators.config.os.scandir", denied)
    with pytest.raises(PermissionError, match="negado"):
        list_databricks_files(root)


@pytest.mark.parametrize(
    "args,error",
    [
        ((123,), TypeError),
        (("/Volumes/c/s",), ValueError),
        (("/Volumes/c/s/v", "dir/*.txt"), ValueError),
        (("/Volumes/c/s/v", "", 1), TypeError),
    ],
)
def test_invalid_listing_arguments(args, error):
    with pytest.raises(error):
        list_databricks_files(*args)


def test_legacy_minio_listing_warns_and_forwards(monkeypatch):
    calls = []

    def fake(*args, **kwargs):
        calls.append((args, kwargs))
        return ["s3a://bucket/file"]

    assert callable(list_minio_files)
    monkeypatch.setattr("teleutils.core.orchestrators.config.list_minio_files", fake)
    with pytest.warns(DeprecationWarning, match="list_minio_files"):
        assert list_files("bucket", "*.gz", True, secure=True) == ["s3a://bucket/file"]
    assert calls == [
        (
            ("bucket", "*.gz", True),
            {"endpoint": None, "access_key": None, "secret_key": None, "secure": True},
        )
    ]
