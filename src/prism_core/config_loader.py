"""Load and merge Prism YAML configs; resolve table names.

Two config sources get merged:
    - configs/prism_base.yml     (optional; shared defaults — may be empty/missing)
    - configs/client360/dev.yml  (env-specific; the working config today)

The env config overrides the base config on every key. Result is what every
layer reads from (`load_merged_config`).

The dq_rules.yml file (loaded separately by `load_dq_rules`) is a peer of
dev.yml — same directory — and holds per-layer DQ rule content.
"""
from pathlib import Path
import yaml


def load_yaml(path) -> dict:
    """Load a YAML file into a dict; tolerate empty files (returns {}).

    Empty file → yaml.safe_load returns None → we coerce to {} so callers can
    always treat the result as a dict without a None-check. That matters
    because prism_base.yml may legitimately be empty.

    Raises:
        FileNotFoundError — file doesn't exist
        ValueError — file exists but contains a non-mapping (e.g. a list)
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}")
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    # Empty file → safe_load returns None → coerce to {} so downstream key
    # access works. This is the main reason load_yaml exists instead of
    # calling yaml.safe_load directly.
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise ValueError(f"Config must be a YAML mapping: {path}")
    return data


def _deep_merge(base: dict, override: dict) -> dict:
    """Recursively merge override over base; override wins on conflicts.

    Dict values are merged recursively — so if base has
    {synthetic_data: {seed: 42, scale: {clients: 10000}}}
    and override has {synthetic_data: {scale: {clients: 20000}}}
    the result keeps seed=42 but bumps clients to 20000.

    Non-dict values replace wholesale (e.g. override 'catalog: prism_dev'
    fully replaces whatever was in base).
    """
    result = dict(base)                    # shallow copy so we don't mutate the input
    for k, v in override.items():
        # Both sides are dicts → recurse to merge nested keys.
        if k in result and isinstance(result[k], dict) and isinstance(v, dict):
            result[k] = _deep_merge(result[k], v)
        # Otherwise override wins outright (scalar, list, or base had no value).
        else:
            result[k] = v
    return result


def load_merged_config(config_path, base_name="prism_base.yml") -> dict:
    """Load <env>.yml and deep-merge it over configs/prism_base.yml.

    Returns the merged config dict with an extra `_meta` block recording the
    config_path actually used. `_meta` is internal — consumers should ignore it
    when walking dataset keys; it's a debugging aid.

    The base file is looked up two levels up from the env file:
        configs/client360/dev.yml
        └── parent:   configs/client360/
        └── parent²:  configs/          ← prism_base.yml lives here
    """
    config_path = Path(config_path).resolve()
    base_path = config_path.parent.parent / base_name
    # Load base if present (missing is fine — that's why override-only configs work).
    base = load_yaml(base_path) if base_path.exists() else {}
    override = load_yaml(config_path)
    merged = _deep_merge(base, override)
    # _meta records which files were read. Notebooks read `_meta.config_path` to
    # load dq_rules.yml relative to it (same directory as dev.yml).
    merged["_meta"] = {
        "config_path": str(config_path),
        "base_path": str(base_path) if base_path.exists() else None,
    }
    return merged


# ─────────────────────────────────────────────────────────────────────────────
# Table name resolution helpers — build `catalog.schema.table` from config.
# ─────────────────────────────────────────────────────────────────────────────
def table_name(config: dict, schema_key: str, table: str) -> str:
    """Resolve a fully-qualified table name from config's catalog + schemas map.

    Example:
        table_name(config, 'bronze', 'txn_ledger')
        → 'prism_dev.bronze.txn_ledger'
    """
    return f"{config['catalog']}.{config['schemas'][schema_key]}.{table}"


def bronze_table(config: dict, dataset: str) -> str:
    """Convenience wrapper — bronze_<dataset> → fully-qualified name."""
    return table_name(config, "bronze", dataset)


def silver_table(config: dict, table: str) -> str:
    """Convenience wrapper — silver.<table> → fully-qualified name."""
    return table_name(config, "silver", table)


def gold_table(config: dict, table: str) -> str:
    """Convenience wrapper — gold.<table> → fully-qualified name."""
    return table_name(config, "gold", table)


def ops_table(config: dict, table: str) -> str:
    """Convenience wrapper — ops.<table> → fully-qualified name.

    Used by dq_engine / ops.py for ops.dq_results, ops.dq_quarantine, etc.
    """
    return table_name(config, "ops", table)


# ─────────────────────────────────────────────────────────────────────────────
# load_dq_rules — loads the sibling dq_rules.yml next to the env config.
# ─────────────────────────────────────────────────────────────────────────────
def load_dq_rules(config_path, layer: str = "bronze") -> dict:
    """Load dq_rules.yml from the env config directory and return cfg[layer].

    Lookup location: dq_rules.yml sits alongside dev.yml / prod.yml
    (i.e. configs/client360/dq_rules.yml).

    Returns the layer block: {common: [...], business_keys: {...}, <dataset>: [...]}.
    The layer block is what dq_engine consumes — it doesn't need anything else
    from dq_rules.yml (silver/gold blocks are for other layer validations).

    Raises:
        FileNotFoundError — dq_rules.yml doesn't exist next to the config
        ValueError — the requested layer block isn't in the file
    """
    config_path = Path(config_path).resolve()
    dq_path = config_path.parent / "dq_rules.yml"
    if not dq_path.exists():
        raise FileNotFoundError(f"DQ rules file not found: {dq_path}")
    data = load_yaml(dq_path)
    # Loud failure if layer is missing — don't silently return {} and skip all DQ.
    if layer not in data:
        raise ValueError(
            f"Layer '{layer}' not found in {dq_path}. "
            f"Available layers: {sorted(data.keys())}"
        )
    return data[layer]