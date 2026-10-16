"""IDs that let us trace any result back to the file it came from.

  * file_sha256 - a fingerprint of the file's exact bytes. Rename the file and
    the fingerprint is unchanged; change one character and it is different.

  * batch_id - fingerprint of (where the data came from + the file
    fingerprint). Same file from the same source = same batch_id, always.

  * run_id - a fresh random ID for every *attempt* to process a batch.
    Retrying a failed batch gives a new run_id but the same batch_id.

  * record_id - batch_id plus the row's position in the file. Lets a rejected
    row point back to "row x of that file".
"""

from __future__ import annotations

from pathlib import Path
import hashlib
import uuid


def file_sha256(path: Path) -> str:
    """Return the SHA-256 of a file as 64 hex characters."""
    with open(path, "rb") as f:
        digest = hashlib.file_digest(f, "sha256")
        return digest.hexdigest()


def make_batch_id(source_id: str, sha256: str) -> str:
    """SHA-256 of f"{source_id}|{sha256}"."""
    key = f"{source_id}|{sha256}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def new_run_id() -> str:
    """A random UUID as a string."""
    return uuid.uuid4().hex


def make_record_id(batch_id: str, ordinal: int) -> str:
    """batch_id plus the 1-based data-row number (the header is not counted)."""
    if ordinal < 1:
        raise ValueError(f"ordinal must be >= 1, got {ordinal}")
    return f"{batch_id}:{ordinal}"
