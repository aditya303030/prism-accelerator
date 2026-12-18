"""Shared bootstrap for Prism Databricks notebooks.

Usage (cell 1 of any production/dev notebook):

    from prism_core.notebook_bootstrap import bootstrap
    ctx = bootstrap(dbutils)
    config = ctx["config"]
"""
import importlib
import sys
from pathlib import Path

_MARKER_CONFIG = "configs/client360/dev.yml"


def find_repo_root(start_path=None) -> Path:
    start = Path(start_path or Path.cwd()).resolve()
    for candidate in (start, *start.parents):
        if (candidate / _MARKER_CONFIG).is_file() and (candidate / "src" / "prism_core").is_dir():
            return candidate
    raise FileNotFoundError(
        f"Could not locate repo root (looking for {_MARKER_CONFIG} and src/prism_core)."
    )


def _ensure_widget(dbutils, name: str, default, label: str):
    if name not in dbutils.widgets.getAll():
        dbutils.widgets.text(name, str(default), label)


def bootstrap(
    dbutils,
    config_default: str = "configs/client360/dev.yml",
    default_mode: str = None,
    default_batch: str = None,
    reload_modules: bool = True,
) -> dict:
    repo_root = find_repo_root()
    src_dir = str(repo_root / "src")
    if src_dir not in sys.path:
        sys.path.insert(0, src_dir)

    _ensure_widget(dbutils, "config_path", config_default, "Config path")
    config_path_rel = dbutils.widgets.get("config_path").strip()

    from prism_core.config_loader import load_merged_config
    config = load_merged_config(repo_root / config_path_rel)

    synth = config.get("synthetic_data", {})
    if default_mode is None:
        default_mode = synth.get("generation_mode", "full")
    if default_batch is None:
        default_batch = synth.get("incremental", {}).get("batch_id", "")

    _ensure_widget(dbutils, "generation_mode", default_mode, "Generation mode: full/incremental")
    _ensure_widget(dbutils, "batch_id", default_batch, "Batch ID (incremental only)")
    _ensure_widget(dbutils, "run_id", "", "Optional run ID (blank = auto)")

    if reload_modules:
        try:
            import prism_core.ingestion.schemas as _schemas
            import prism_core.ingestion.schema_validation as _sv
            import prism_core.ingestion.autoloader as _al
            import prism_core.ingestion.audit as _au
            import prism_core.ingestion.writer as _wr
            import prism_core.ingestion.pipeline as _pl
            import prism_core.ingestion.source_files as _sf
            for m in (_schemas, _sv, _al, _au, _wr, _pl, _sf):
                importlib.reload(m)
        except ImportError:
            pass

    return {
        "repo_root": repo_root,
        "config_path": str(repo_root / config_path_rel),
        "config": config,
        "generation_mode": dbutils.widgets.get("generation_mode").strip().lower(),
        "batch_id": dbutils.widgets.get("batch_id").strip() or None,
        "run_id": dbutils.widgets.get("run_id").strip() or None,
    }