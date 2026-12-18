"""Load and merge Prism YAML configs; resolve table names."""
from pathlib import Path
import yaml

# loads the yaml path instead of loading in every single file manually
def load_yaml(path) -> dict:
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}")
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if data is None:
        data = {}           # tolerate empty files (handles 0-byte prism_base.yml)
    if not isinstance(data, dict):
        raise ValueError(f"Config must be a YAML mapping: {path}")
    return data


# this deep merges the 2 configs
def _deep_merge(base: dict, override: dict) -> dict:
    result = dict(base)
    for k, v in override.items():
        if k in result and isinstance(result[k], dict) and isinstance(v, dict):
            result[k] = _deep_merge(result[k], v)
        else:
            result[k] = v
    return result

# this loads the 2 config files and then merges them 
def load_merged_config(config_path, base_name="prism_base.yml") -> dict:
    """Load <env>.yml and deep-merge it over configs/prism_base.yml."""
    config_path = Path(config_path).resolve()
    base_path = config_path.parent.parent / base_name
    base = load_yaml(base_path) if base_path.exists() else {}
    override = load_yaml(config_path)
    merged = _deep_merge(base, override)
    merged["_meta"] = {
        "config_path": str(config_path),
        "base_path": str(base_path) if base_path.exists() else None,
    }
    return merged


def table_name(config: dict, schema_key: str, table: str) -> str:
    return f"{config['catalog']}.{config['schemas'][schema_key]}.{table}"


def bronze_table(config: dict, dataset: str) -> str:
    return table_name(config, "bronze", dataset)


def silver_table(config: dict, table: str) -> str:
    return table_name(config, "silver", table)


def gold_table(config: dict, table: str) -> str:
    return table_name(config, "gold", table)


def ops_table(config: dict, table: str) -> str:
    return table_name(config, "ops", table)