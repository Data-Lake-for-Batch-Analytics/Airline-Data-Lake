"""Runs the stages in order for one monthly file.

STATUS: grows a little with every build step.

Returns a small JSON-able summary the CLI prints: run_id, batch_id, status,
counts, report location.
"""

from __future__ import annotations

from pathlib import Path

from airline_lake.config import ProjectConfig


def run_batch(config: ProjectConfig, csv_path: Path, period: str) -> dict:
    raise NotImplementedError