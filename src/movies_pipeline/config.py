"""Carregamento e validação da configuração do pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class PipelineConfig:
    azure: dict[str, str]
    paths: dict[str, str]
    databricks: dict[str, str]
    pipeline: dict[str, Any]


def load_config(path: str | Path) -> PipelineConfig:
    config_path = Path(path)
    with config_path.open(encoding="utf-8") as stream:
        raw = yaml.safe_load(stream)

    required_sections = {"azure", "paths", "databricks", "pipeline"}
    missing = required_sections - set(raw or {})
    if missing:
        raise ValueError(f"Seções ausentes na configuração: {sorted(missing)}")

    required_paths = {"source", "bronze", "silver", "gold"}
    missing_paths = required_paths - set(raw["paths"])
    if missing_paths:
        raise ValueError(f"Caminhos ausentes: {sorted(missing_paths)}")

    return PipelineConfig(**{name: raw[name] for name in required_sections})

