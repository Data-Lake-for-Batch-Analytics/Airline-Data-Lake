"""The only module allowed to talk to Garage.

Why a wrapper? If every module called boto3 directly, swapping MinIO for
Garage or any other AWS solution would have meant editing every file and every function call. With an adapter it is one file.
The rest of the code never imports boto3.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from airline_lake.config import StorageConfig
from airline_lake.errors import StorageError
from airline_lake.identity import file_sha256


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size_bytes: int
    sha256: str | None = None


def make_s3_client(storage: StorageConfig):
    """Build a boto3 client pointed at Garage instead of Amazon."""

    return boto3.client(
        "s3",
        endpoint_url=storage.endpoint,
        region_name=storage.region,  # Garage rejects any region except its own
        aws_access_key_id=storage.access_key,
        aws_secret_access_key=storage.secret_key,
        config=Config(
            # "path" style = http://localhost:3900/bucket/key
            s3={"addressing_style": "path"},
            # Fail fast with a readable message.
            connect_timeout=5,
            read_timeout=30,
            retries={"max_attempts": 2},
        ),
    )


class ObjectStore:
    def __init__(self, config: StorageConfig):
        self.bucket = config.bucket
        self._s3 = make_s3_client(config)

    def put_file(self, local_path: Path, key: str) -> ObjectInfo:
        """Upload a new object and verify its bytes by reading its SHA-256 back.

        Refuse missing local files, existing keys, and checksum mismatches.
        The existence check is not an atomic lock: callers should use unique
        run keys and avoid concurrent writers to the same key.
        """
        local_path = Path(local_path)
        if not local_path.is_file():
            raise StorageError(f"Cannot upload {local_path}: no such file")
        if self.stat(key) is not None:
            raise StorageError(f"Refusing to overwrite {key}: already exists in garage")
        local_hash = file_sha256(local_path)
        self._s3.upload_file(str(local_path), self.bucket, key)
        stored_hash = self.sha256(key)
        if local_hash != stored_hash:
            raise StorageError(
                f"Upload of {key} did not verify: local sha256: {local_hash}, "
                f"Garage has: {stored_hash}"
            )
        return ObjectInfo(key=key, size_bytes=local_path.stat().st_size, sha256=local_hash)

    def get_file(self, key: str, local_path: Path) -> None:
        """Download an object to a local file."""
        local_path = Path(local_path)  # accept a string too
        local_path.parent.mkdir(parents=True, exist_ok=True)  # make var/tmp/ if missing
        self._s3.download_file(self.bucket, key, str(local_path))

    def stat(self, key: str) -> ObjectInfo | None:
        """Size of an object, or None if it does not exist."""
        try:
            response = self._s3.head_object(Bucket=self.bucket, Key=key)
        except ClientError as error:
            if error.response["Error"]["Code"] == "404":
                return None  # missing key
            raise
        return ObjectInfo(key=key, size_bytes=response["ContentLength"])

    def list_objects(self, prefix: str = "") -> list[ObjectInfo]:
        """Every object whose key starts with `prefix` (all keys by default)."""
        results = []
        paginator = self._s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):  # an empty page has no "Contents"
                results.append(ObjectInfo(key=obj["Key"], size_bytes=obj["Size"]))
        return results

    def uri(self, key: str) -> str:
        """s3://bucket/key - the form DuckDB reads."""
        return f"s3://{self.bucket}/{key}"

    def sha256(self, key: str) -> str:
        """SHA-256 of an object's bytes as stored in Garage, read in 1 MB chunks."""
        digest = hashlib.sha256()
        try:
            body = self._s3.get_object(Bucket=self.bucket, Key=key)["Body"]
        except ClientError as error:
            code = error.response["Error"]["Code"]
            raise StorageError(f"Could not read {key} to hash it: {code}") from None
        for chunk in body.iter_chunks(1024 * 1024):
            digest.update(chunk)
        return digest.hexdigest()


# Object paths are kept here so every stage uses the same layout.
def raw_key(year: int, month: int, batch_id: str) -> str:
    """Locate the original input by period and content-based batch ID."""
    return f"raw/source=bts/year={year:04d}/month={month:02d}/batch={batch_id}/source.csv"


def layer_prefix(layer: str, table: str, year: int, month: int, run_id: str) -> str:
    """Folder for one run's bronze / silver / gold output."""
    return f"{layer}/table={table}/year={year:04d}/month={month:02d}/run={run_id}/"


def quarantine_key(run_id: str, stage: str) -> str:
    """Keep each stage's rejected rows separate within the same run.

    The caller must name the stage, for example "bronze" or "silver".
    There is no default because a path should tell us which stage rejected it.
    """
    return f"quarantine/run={run_id}/stage={stage}/rejected.jsonl"


def report_key(run_id: str) -> str:
    """Locate the manifest for a completed run."""
    return f"reports/run={run_id}/manifest.json"
