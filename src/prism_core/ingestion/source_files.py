"""Discover Parquet files belonging to exactly one synthetic-data generation run."""

import re


_TIMESTAMP_PATTERN = re.compile(r"_(\d{8}_\d{6})\.parquet$", re.IGNORECASE)

# These reference datasets are intentionally not regenerated in incremental mode.
DEFAULT_INCREMENTAL_STATIC_DATASETS = {
    "ref_advisor",
    "ref_branch",
    "cust_security_master",
}


def _timestamp_from_filename(filename):
    """Extract the generator run timestamp from the end of a Parquet filename."""
    match = _TIMESTAMP_PATTERN.search(filename)
    if not match:
        raise ValueError(
            f"Parquet filename does not end with the expected "
            f"YYYYMMDD_HHMMSS timestamp: {filename}"
        )
    return match.group(1)


def discover_current_run_files(
    dbutils,
    config,
    static_datasets=DEFAULT_INCREMENTAL_STATIC_DATASETS,
):
    """
    Return one unambiguous generation run across all configured datasets.

    If an incremental batch_id is configured, select that batch and require
    exactly one generation timestamp across all matching files. Reference
    datasets may have no files in an incremental run.

    If no batch_id is configured, select the newest timestamp across all
    configured datasets and require every configured dataset to have files
    for that timestamp.

    Returns:
        {
            "batch_id": str | None,
            "run_timestamp": str,
            "files_by_dataset": {dataset_name: [path, ...]}
        }
    """
    root = config["storage"]["landing_zone"].rstrip("/")
    subdir = config["ingestion"]["source_subdirectory"].strip("/")
    datasets = config["ingestion"]["source_datasets"]
    batch_id = (
        config.get("synthetic_data", {})
        .get("incremental", {})
        .get("batch_id")
    )

    candidates_by_dataset = {}
    all_candidates = []

    for dataset in datasets:
        folder = f"{root}/{subdir}/{dataset}"

        try:
            parquet_files = [
                item for item in dbutils.fs.ls(folder)
                if item.path.lower().endswith(".parquet")
            ]
        except Exception as exc:
            raise FileNotFoundError(
                f"Cannot list source folder for dataset '{dataset}': "
                f"{folder}: {exc}"
            ) from exc

        if batch_id:
            parquet_files = [
                item for item in parquet_files
                if f"_{batch_id}_" in item.name
            ]

        if not parquet_files:
            if batch_id and dataset in static_datasets:
                candidates_by_dataset[dataset] = []
                continue

            mode = "incremental batch" if batch_id else "full generation"
            raise FileNotFoundError(
                f"No Parquet files found for dataset '{dataset}' "
                f"for the configured {mode}. Folder: {folder}; "
                f"batch_id: {batch_id!r}"
            )

        # Validate the filename convention before selecting any files.
        for item in parquet_files:
            _timestamp_from_filename(item.name)

        candidates_by_dataset[dataset] = parquet_files
        all_candidates.extend(parquet_files)

    if not all_candidates:
        raise FileNotFoundError(
            "No current-run Parquet files were found for any configured dataset."
        )

    timestamps = {
        _timestamp_from_filename(item.name)
        for item in all_candidates
    }

    if batch_id:
        # Reusing a batch ID across generation runs is ambiguous and must fail.
        if len(timestamps) != 1:
            raise ValueError(
                f"Batch ID '{batch_id}' matches multiple generation timestamps: "
                f"{sorted(timestamps)}. Use a new unique batch_id for each "
                "generation run or remove stale files for this batch."
            )
        run_timestamp = next(iter(timestamps))
    else:
        # A full generation may coexist with older files; choose one newest
        # timestamp globally, not independently per dataset.
        run_timestamp = max(timestamps)

    files_by_dataset = {}
    missing_datasets = []

    for dataset in datasets:
        matching = [
            item.path
            for item in candidates_by_dataset[dataset]
            if _timestamp_from_filename(item.name) == run_timestamp
        ]
        files_by_dataset[dataset] = matching

        if not matching and not (batch_id and dataset in static_datasets):
            missing_datasets.append(dataset)

    if missing_datasets:
        raise ValueError(
            f"Generation timestamp {run_timestamp} is missing files for "
            f"configured datasets: {missing_datasets}. The selected run is "
            "incomplete; refusing to validate or ingest a partial batch."
        )

    return {
        "batch_id": batch_id,
        "run_timestamp": run_timestamp,
        "files_by_dataset": files_by_dataset,
    }
