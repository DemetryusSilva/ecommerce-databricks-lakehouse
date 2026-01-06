from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict

import yaml


@dataclass(frozen=True)
class Settings:
    base_path: str
    catalog: str
    schema: str
    tables: Dict[str, Dict[str, str]]


def load_settings(path: str | None = None) -> Settings:
    cfg_path = path or os.getenv("ECOMMERCE_SETTINGS", "src/config/settings.yaml")
    with open(cfg_path, "r", encoding="utf-8") as f:
        raw: Dict[str, Any] = yaml.safe_load(f)

    base_path = raw["storage"]["base_path"]
    catalog = raw["databricks"]["catalog"]
    schema = raw["databricks"]["schema"]
    tables = raw["tables"]

    # Expand ~ for local runs
    base_path = str(Path(base_path).expanduser())
    return Settings(base_path=base_path, catalog=catalog, schema=schema, tables=tables)
