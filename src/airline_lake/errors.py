"""The kinds of failure the pipeline can report

Each has a short, stable `code` that gets written to the catalog and the run
report, and an `exit_code` the command line returns.

Add a new class only when you find a failure that fits none
of these.
"""


class LakeError(Exception):
    """Base class. Catch this in the CLI to turn any failure into a clean message."""

    code = "ERROR"
    exit_code = 1


class ConfigError(LakeError):
    """A setting or secret is missing or wrong."""

    code = "CONFIG"
    exit_code = 2


class InputError(LakeError):
    """The file cannot be used at all: unreadable, empty, missing a required
    column, or contains dates outside the requested month."""

    code = "INPUT"
    exit_code = 2


class PeriodConflictError(LakeError):
    """A *different* file was already published for this month."""

    code = "PERIOD_CONFLICT"
    exit_code = 2


class StorageError(LakeError):
    """Garage could not be reached, or an upload/download failed or did not verify."""
    code = "STORAGE"


class ReferenceError_(LakeError):  # trailing underscore: ReferenceError is a Python built-in
    """A carrier/airport lookup file is missing, malformed, or has duplicate keys."""

    code = "REFERENCE"


class ReconciliationError(LakeError):
    """The row counts do not add up"""

    code = "RECONCILIATION"


class BatchLockedError(LakeError):
    """Another batch holds the pipeline lock. Only one batch instance can run at a time."""

    code = "LOCKED"
