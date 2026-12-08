"""Select exactly one synthetic-data generation run for validation and ingestion."""

import re

_TIMESTAMP_PATTERN = re.compile(r"_(\d{8}_\d{6})\.parquet$", re.IGNORECASE)
DEFAULT_INCREMENTAL_STATIC_DATASETS = {
    "ref_advisor",
    "ref_branch",
    "cust_security_master",
}


def _timestamp_from_filename(filename):
    match = _TIMESTAMP_PATTERN.search(filename)
    if not match:
        raise ValueError(
            "Parquet filename must end with YYYYMMDD_HHMMSS.parquet: "
            f"{filename}"
        )
    return match.group(1)


def discover_current_run_files(
    dbutils,
    config,
    generation_mode=None,
    static_datasets=DEFAULT_INCREMENTAL_STATIC_DATASETS,
):
    """Return selected file paths and per-dataset Auto Loader glob patterns.

    `synthetic_data.generation_mode` must match the generator invocation:
    `full` for `--mode full`, or `incremental` for `--mode incremental`.
    """
    mode = generation_mode or config.get("synthetic_data", {}).get("generation_mode")
    if mode not in {"full", "incremental"}:
        raise ValueError(
            "Set synthetic_data.generation_mode to 'full' or 'incremental' "
            "and keep it aligned with generate_synthetic_data.py --mode."
        )

    root = config["storage"]["landing_zone"].rstrip("/")
    subdir = config["ingestion"]["source_subdirectory"].strip("/")
    datasets = config["ingestion"]["source_datasets"]
    batch_id = config.get("synthetic_data", {}).get("incremental", {}).get("batch_id")

    if mode == "incremental" and not batch_id:
        raise ValueError("Incremental generation requires synthetic_data.incremental.batch_id.")

    candidates_by_dataset = {}
    all_candidates = []

    for dataset in datasets:
        folder = f"{root}/{subdir}/{dataset}"
        try:
            files = [
                item for item in dbutils.fs.ls(folder)
                if item.path.lower().endswith(".parquet")
            ]
        except Exception as exc:
            raise FileNotFoundError(
                f"Cannot list source folder for dataset '{dataset}': {folder}: {exc}"
            ) from exc

        if mode == "incremental":
            files = [item for item in files if f"_{batch_id}_" in item.name]

        if not files:
            if mode == "incremental" and dataset in static_datasets:
                candidates_by_dataset[dataset] = []
                continue
            raise FileNotFoundError(
                f"No Parquet files found for dataset '{dataset}' in {mode} mode. "
                f"Folder: {folder}; batch_id: {batch_id!r}"
            )

        for item in files:
            _timestamp_from_filename(item.name)
        candidates_by_dataset[dataset] = files
        all_candidates.extend(files)

    if not all_candidates:
        raise FileNotFoundError("No current-run Parquet files found.")

    timestamps = {_timestamp_from_filename(item.name) for item in all_candidates}
    if mode == "incremental":
        if len(timestamps) != 1:
            raise ValueError(
                f"Batch ID '{batch_id}' matches multiple generation timestamps: "
                f"{sorted(timestamps)}. Use a new unique batch ID."
            )
        run_timestamp = next(iter(timestamps))
    else:
        run_timestamp = max(timestamps)

    files_by_dataset = {}
    patterns_by_dataset = {}
    missing_datasets = []

    for dataset in datasets:
        matching = [
            item for item in candidates_by_dataset[dataset]
            if _timestamp_from_filename(item.name) == run_timestamp
        ]
        files_by_dataset[dataset] = [item.path for item in matching]

        if matching:
            if mode == "incremental":
                patterns_by_dataset[dataset] = f"*_{dataset}_{batch_id}_{run_timestamp}.parquet"
            else:
                patterns_by_dataset[dataset] = f"*_{dataset}_{run_timestamp}.parquet"
        elif not (mode == "incremental" and dataset in static_datasets):
            missing_datasets.append(dataset)

    if missing_datasets:
        raise ValueError(
            f"Generation timestamp {run_timestamp} is missing files for datasets: "
            f"{missing_datasets}. Refusing to validate or ingest a partial run."
        )

    return {
        "generation_mode": mode,
        "batch_id": batch_id if mode == "incremental" else None,
        "run_timestamp": run_timestamp,
        "files_by_dataset": files_by_dataset,
        "patterns_by_dataset": patterns_by_dataset,
    }
