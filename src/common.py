import argparse
from datetime import date
from pathlib import Path
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "config" 
ENVIRONMENTS = ("local", "databricks")

def _read_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)

def merge_config(base: dict, overrides: dict) -> dict:
    """Overrides win. Nested sections are merged key by key, not replaced whole"""
    merged = dict(base)
    for key,value in overrides.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = merge_config(merged[key], value)
        else:
            merged[key] = value

    return merged

def load_config(env: str = "local") -> dict:
    if env not in ENVIRONMENTS:
        raise ValueError(f"Unknown environment {env!r}; expected one of {ENVIRONMENTS}")
    config = _read_yaml(CONFIG_DIR / "pipeline.yaml")
    if env != "local":
        config = merge_config(config, _read_yaml(CONFIG_DIR / f"{env}.yaml"))
    return config

def add_env_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--env", choices=ENVIRONMENTS, default="local", help="Where the pipeline runs")

def layer_path(config: dict, layer:str) -> Path:
    paths = config["paths"]
    return PROJECT_ROOT / paths["lake_root"] / paths[layer]

def target_month(run_date:date, lag_months: int) -> tuple[int,int]:
    index = run_date.year * 12 + (run_date.month - 1) - lag_months
    return index // 12, index % 12 + 1