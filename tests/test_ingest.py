"""Загрузка месяца в bronze: ключи, идемпотентность, уборка временного файла."""
import os

from common import config, ingest


def test_bronze_key_and_url():
    assert config.bronze_key("2023-01") == "bronze/yellow/yellow_tripdata_2023-01.parquet"
    assert config.tlc_url("2023-01").endswith("/trip-data/yellow_tripdata_2023-01.parquet")


def test_existing_month_is_not_downloaded(monkeypatch):
    monkeypatch.setattr(ingest, "ensure_bucket", lambda: None)
    monkeypatch.setattr(ingest, "object_exists", lambda key: True)

    def no_download(*a, **kw):
        raise AssertionError("месяц уже в бакете — качать нельзя")

    monkeypatch.setattr(ingest.requests, "get", no_download)
    assert ingest.download_month_to_bronze("2023-01") == "bronze/yellow/yellow_tripdata_2023-01.parquet"


class FakeResponse:
    def __init__(self, chunks):
        self.chunks = chunks

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        return iter(self.chunks)


def test_new_month_uploaded_and_temp_file_removed(monkeypatch):
    uploaded = {}
    monkeypatch.setattr(ingest, "ensure_bucket", lambda: None)
    monkeypatch.setattr(ingest, "object_exists", lambda key: False)
    monkeypatch.setattr(ingest.requests, "get", lambda url, **kw: FakeResponse([b"PAR1", b"data"]))

    def upload(path, key):
        uploaded["key"] = key
        uploaded["path"] = path
        uploaded["body"] = open(path, "rb").read()

    monkeypatch.setattr(ingest, "upload_file", upload)
    ingest.download_month_to_bronze("2023-02")

    assert uploaded["key"] == "bronze/yellow/yellow_tripdata_2023-02.parquet"
    assert uploaded["body"] == b"PAR1data"
    assert not os.path.exists(uploaded["path"])
