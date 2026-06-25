"""Execution profile and path resolution from INI configuration."""

from __future__ import annotations

import configparser
from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_path(base: Path, value: str) -> Path:
    path = Path(value)
    if path.is_absolute():
        return path
    return (base / path).resolve()


@dataclass(frozen=True)
class ExecutionProfile:
    name: str
    project_root: Path
    data_base_path: Path
    schemas_base_path: Path
    metadata_path: Path
    spark_conf: dict[str, str]

    def resolve_data_path(self, relative_path: str) -> str:
        return str(self.data_base_path / relative_path)

    def resolve_schema_path(self, schema_path: str) -> str:
        path = Path(schema_path)
        if path.is_absolute():
            return str(path)
        candidate = self.project_root / schema_path
        if candidate.exists():
            return str(candidate)
        return str(self.schemas_base_path / Path(schema_path).name)


def load_profile(profile_name: str, conf_path: Path | None = None) -> ExecutionProfile:
    if profile_name not in {"local", "databricks"}:
        raise ValueError(f"Unknown profile: {profile_name}")

    config_path = conf_path or (PROJECT_ROOT / "conf" / f"{profile_name}.conf")
    if not config_path.exists():
        raise FileNotFoundError(f"Profile config not found: {config_path}")

    parser = configparser.ConfigParser()
    parser.read(config_path, encoding="utf-8")

    paths = parser["paths"] if parser.has_section("paths") else {}
    spark_section = parser["spark"] if parser.has_section("spark") else {}

    data_base = _resolve_path(PROJECT_ROOT, paths.get("data_base_path", "data"))
    schemas_base = _resolve_path(PROJECT_ROOT, paths.get("schemas_base_path", "schemas"))
    metadata = _resolve_path(PROJECT_ROOT, paths.get("metadata_path", "metadata/dataflows.json"))

    spark_conf = {key: value for key, value in spark_section.items()}

    return ExecutionProfile(
        name=profile_name,
        project_root=PROJECT_ROOT,
        data_base_path=data_base,
        schemas_base_path=schemas_base,
        metadata_path=metadata,
        spark_conf=spark_conf,
    )
