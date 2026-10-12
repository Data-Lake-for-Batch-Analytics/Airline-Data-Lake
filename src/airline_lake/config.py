"""Loads settings from config/project.yml and secrets from .env.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from dotenv import load_dotenv

from airline_lake.errors import ConfigError


@dataclass(frozen=True)
class SourceConfig:
    id: str
    schema: Path
    incoming_dir: Path
    reference_dir: Path


@dataclass(frozen=True)
class StorageConfig:
    endpoint: str
    region: str
    bucket: str
    access_key_env: str
    secret_key_env: str

    @property
    def access_key(self) -> str:
        return _read_secret(self.access_key_env)

    @property
    def secret_key(self) -> str:
        return _read_secret(self.secret_key_env)

    @property
    def use_tls(self) -> bool:
        return self.endpoint.startswith("https://")

    @property
    def host_and_port(self) -> str:
        """Endpoint without http:// - the form DuckDB wants."""
        return self.endpoint.split("://", 1)[-1].rstrip("/")


@dataclass(frozen=True)
class CatalogConfig:
    path: Path
    lock_path: Path


@dataclass(frozen=True)
class RuntimeConfig:
    temp_dir: Path
    chunk_rows: int
    duckdb_memory_limit: str
    duckdb_threads: int


@dataclass(frozen=True)
class ProjectConfig:
    source: SourceConfig
    storage: StorageConfig
    catalog: CatalogConfig
    runtime: RuntimeConfig


def _read_secret(env_name: str) -> str:
    value = os.environ.get(env_name, "")
    if not value:
        raise ConfigError(
            f"Environment variable {env_name} is not set. "
            "Run `bash scripts/make-env.sh` from the repository root."
        )
    return value


def load_config(path: str | Path = "config/project.yml") -> ProjectConfig:
    """Read project.yml (and .env, if present) and return validated settings."""
    load_dotenv(".env")

    path = Path(path)
    if not path.is_file():
        raise ConfigError(
            f"Config file not found: {path}. Run commands from the repository root."
        )

    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        src, sto, cat, run = raw["source"], raw["storage"], raw["catalog"], raw["runtime"]
        config = ProjectConfig(
            source=SourceConfig(
                id=src["id"],
                schema=Path(src["schema"]),
                incoming_dir=Path(src["incoming_dir"]),
                reference_dir=Path(src["reference_dir"]),
            ),
            storage=StorageConfig(
                endpoint=sto["endpoint"],
                region=sto["region"],
                bucket=sto["bucket"],
                access_key_env=sto["access_key_env"],
                secret_key_env=sto["secret_key_env"],
            ),
            catalog=CatalogConfig(path=Path(cat["path"]), lock_path=Path(cat["lock_path"])),
            runtime=RuntimeConfig(
                temp_dir=Path(run["temp_dir"]),
                chunk_rows=int(run["chunk_rows"]),
                duckdb_memory_limit=str(run["duckdb_memory_limit"]),
                duckdb_threads=int(run["duckdb_threads"]),
            ),
        )
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path} is not valid YAML: {exc}") from exc
    except (KeyError, TypeError) as exc:
        raise ConfigError(f"{path} is missing a required setting: {exc}") from exc

    if not config.storage.endpoint.startswith(("http://", "https://")):
        raise ConfigError("storage.endpoint must start with http:// or https://")
    if config.runtime.chunk_rows <= 0:
        raise ConfigError("runtime.chunk_rows must be a positive number")
    return config
