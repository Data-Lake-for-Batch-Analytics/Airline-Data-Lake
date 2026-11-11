"""The two small data holders that every pipeline stage uses.

* RunContext is created once at the start of a run and never changes.
* StageResult - what one stage hands to the next: the files it
  wrote, how many rows went where, and any warnings.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from airline_lake.config import ProjectConfig


@dataclass(frozen=True)
class RunContext:
    config: ProjectConfig
    run_id: str  # new random ID for every attempt, including retries
    batch_id: str  # identifies the input file by its contents
    year: int
    month: int
    code_version: str  # git commit of the code that ran
    schema_version: int


@dataclass(frozen=True)
class OutputFile:
    """One object written to Garage, with the facts needed to verify it later."""

    layer: str  # raw | bronze | silver | gold | quarantine | reports | references
    dataset: str  # e.g. flights, monthly_carrier
    key: str  # path inside the bucket
    sha256: str
    size_bytes: int
    row_count: int | None = None


@dataclass
class StageResult:
    stage: str
    files: list[OutputFile] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)  # e.g. {"bronze_records": 540123}
    reject_reasons: dict[str, int] = field(default_factory=dict)  # reason code -> rows
    warnings: list[str] = field(default_factory=list)

    # Silver returns the exact reference versions for the pipeline/catalog report.
    reference_hashes: dict[str, str] = field(default_factory=dict)