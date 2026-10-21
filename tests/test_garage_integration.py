"""Talks to the real Garage container."""

import uuid
from pathlib import Path

from airline_lake.config import load_config
from airline_lake.storage import ObjectStore

FIXTURE = Path("tests/fixtures/flights_tiny.csv")

def test_garage_roundtrip(tmp_path):
    store = ObjectStore(load_config().storage)
    key = f"_test/{uuid.uuid4().hex}/flights_tiny.csv"   # new key every run
    try:
        info = store.put_file(FIXTURE, key)
        assert info.size_bytes == FIXTURE.stat().st_size

        back = tmp_path / "back.csv"            # "/" joins paths with Path
        store.get_file(key, back)
        assert back.read_bytes() == FIXTURE.read_bytes()
    finally:
        store._s3.delete_object(Bucket=store.bucket, Key=key)

    