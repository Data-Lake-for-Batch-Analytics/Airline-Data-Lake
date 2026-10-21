"""The only module allowed to talk to Garage.

Why a wrapper? If every module called boto3 directly, swapping MinIO for
Garage or any other AWS solution would have meant editing every file and every function call. With an adapter it is one file.
The rest of the code never imports boto3.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from airline_lake.config import StorageConfig
from airline_lake.errors import StorageError
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size_bytes: int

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
        """Upload a local file."""
        local_path = Path(local_path)
        self._s3.upload_file(str(local_path), self.bucket, key)
        stored = self.stat(key)                      # what Garage says it has
        expected = local_path.stat().st_size         # what we sent
        if stored is None or stored.size_bytes != expected:
            raise StorageError(f"Upload of {key} did not verify: sent {expected} bytes, "
                            f"Garage has {stored.size_bytes if stored else 'nothing'}")
        return stored
    
    def get_file(self, key: str, local_path: Path) -> None:
        """Download an object to a local file."""
        local_path = Path(local_path)                          # accept a string too
        local_path.parent.mkdir(parents=True, exist_ok=True)   # make var/tmp/ if missing
        self._s3.download_file(self.bucket, key, str(local_path))

    def stat(self, key: str) -> ObjectInfo | None:
        """Size of an object, or None if it does not exist."""
        try:
            response = self._s3.head_object(Bucket = self.bucket, Key = key)
        except ClientError as error:
            if error.response["Error"]["Code"] == "404":
                return None # missing key
            raise
        return ObjectInfo(key=key, size_bytes=response["ContentLength"])
            

    def list_objects(self, prefix: str = "") -> list[ObjectInfo]:
        """Every object whose key starts with `prefix` (all keys by default)."""
        results = []
        paginator = self._s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):   # an empty page has no "Contents"
                results.append(ObjectInfo(key=obj["Key"], size_bytes=obj["Size"]))
        return results

    def uri(self, key: str) -> str:
        """s3://bucket/key - the form DuckDB reads."""
        return f"s3://{self.bucket}/{key}"    