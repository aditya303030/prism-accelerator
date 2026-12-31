"""Select one complete synthetic-data generation run."""
import json
import re

_TIMESTAMP = re.compile(r"_(\d{8}_\d{6})\.parquet$", re.IGNORECASE)
_BATCH_ID = re.compile(r"^[A-Za-z0-9_-]+$")
STATIC_INCREMENTAL_DATASETS = {"ref_advisor", "ref_branch", "cust_security_master"}


def _timestamp(filename):
    match = _TIMESTAMP.search(filename.rstrip("/"))
    if not match:
        raise ValueError(f"Invalid generated Parquet filename: {filename}")
    return match.group(1)


def _completed_manifest(dbutils, landing_zone, batch_id):
    path = f"{landing_zone.rstrip('/')}/_private/_batch_manifest/{batch_id}.json"
    try:
        manifest = json.loads(dbutils.fs.head(path, 1024 * 1024))
    except Exception as exc:
        raise FileNotFoundError(f"Cannot read batch manifest: {path}") from exc
    if not isinstance(manifest, dict):
        raise ValueError(f"Manifest is not a JSON object: {path}")
    if manifest.get("batch_id") != batch_id:
        raise ValueError(f"Manifest batch ID does not match {batch_id!r}.")
    if manifest.get("status") != "completed":
        raise ValueError(
            f"Batch {batch_id!r} is not complete; status={manifest.get('status')!r}."
        )
    if not manifest.get("run_timestamp"):
        raise ValueError(f"Manifest for {batch_id!r} has no run_timestamp.")
    return manifest


def _latest_completed_manifest(dbutils, landing_zone):
    """Return the most recent completed batch manifest.

    Used when no explicit batch_id is supplied. The generator auto-generates
    timestamp-based batch IDs, so the notebook tasks discover the batch that
    the generator task just wrote in the same job run.
    """
    folder = f"{landing_zone.rstrip('/')}/_private/_batch_manifest"
    try:
        entries = dbutils.fs.ls(folder)
    except Exception as exc:
        raise FileNotFoundError(f"Cannot list batch manifests: {folder}") from exc

    json_files = [f for f in entries if f.name.endswith(".json")]
    if not json_files:
        raise FileNotFoundError(f"No batch manifests found under: {folder}")

    # Newest first; name as tiebreaker (batch names embed timestamps)
    json_files.sort(key=lambda f: (f.modificationTime, f.name), reverse=True)

    for item in json_files:
        # Use FileInfo.path directly (works for both dbfs:/ and /Volumes/... forms)
        path = item.path
        try:
            manifest = json.loads(dbutils.fs.head(path, 1024 * 1024))
        except Exception:
            continue
        if not isinstance(manifest, dict):
            continue
        if (
            manifest.get("status") == "completed"
            and manifest.get("batch_id")
            and manifest.get("run_timestamp")
        ):
            return manifest

    raise FileNotFoundError(f"No completed batch manifest found under: {folder}")


def discover_current_run_files(
    dbutils, config, generation_mode=None, batch_id=None,
    static_datasets=STATIC_INCREMENTAL_DATASETS,
):
    """Return selected file paths and Auto Loader glob patterns for one run.

    Explicit batch_id (widget / job parameter) wins. If batch_id is None in
    incremental mode, the latest completed manifest is discovered
    automatically, matching the generator's auto-timestamp batch IDs.
    """
    synthetic = config.get("synthetic_data", {})
    mode = generation_mode or synthetic.get("generation_mode")
    if mode not in {"full", "incremental"}:
        raise ValueError("generation_mode must be 'full' or 'incremental'.")

    landing = config["storage"]["landing_zone"].rstrip("/")
    subdir = config["ingestion"]["source_subdirectory"].strip("/")
    datasets = config["ingestion"]["source_datasets"]

    if mode == "incremental":
        if batch_id is None:
            manifest = _latest_completed_manifest(dbutils, landing)
            batch_id = manifest["batch_id"]
        else:
            manifest = _completed_manifest(dbutils, landing, batch_id)
        if not isinstance(batch_id, str) or not _BATCH_ID.fullmatch(batch_id):
            raise ValueError(f"Invalid batch_id: {batch_id!r}")
    else:
        batch_id, manifest = None, None

    by_dataset, all_files = {}, []
    for dataset in datasets:
        folder = f"{landing}/{subdir}/{dataset}"
        try:
            candidates = [
                item for item in dbutils.fs.ls(folder)
                if item.path.lower().endswith(".parquet")
            ]
        except Exception as exc:
            raise FileNotFoundError(
                f"Cannot list source folder for {dataset}: {folder}"
            ) from exc

        if mode == "incremental":
            candidates = [f for f in candidates if f"_{batch_id}_" in f.name]
        else:
            # Full-mode files have no batch_id segment; exclude incremental files.
            # All auto-generated + manual batch IDs start with "batch_" so the
            # filename contains "_batch_" only for incremental files.
            candidates = [f for f in candidates if "_batch_" not in f.name]

        if not candidates:
            if mode == "incremental" and dataset in static_datasets:
                by_dataset[dataset] = []
                continue
            raise FileNotFoundError(
                f"No {mode} Parquet files for {dataset}; folder={folder}, "
                f"batch_id={batch_id!r}"
            )

        for item in candidates:
            _timestamp(item.name)
        by_dataset[dataset] = candidates
        all_files.extend(candidates)

    if not all_files:
        raise FileNotFoundError("No current-run Parquet files found.")

    timestamps = {_timestamp(item.name) for item in all_files}
    if mode == "incremental":
        if manifest is None:
            raise ValueError(
                f"Expected a manifest for incremental batch {batch_id!r}, "
                "but no manifest was loaded."
            )

        run_timestamp = manifest["run_timestamp"]
        if timestamps != {run_timestamp}:
            raise ValueError(
                f"Files for {batch_id} do not match manifest timestamp "
                f"{run_timestamp}: {sorted(timestamps)}"
            )
    else:
        run_timestamp = max(timestamps)

    files_by_dataset, patterns, missing = {}, {}, []
    for dataset in datasets:
        matching = [
            item for item in by_dataset[dataset]
            if _timestamp(item.name) == run_timestamp
        ]
        files_by_dataset[dataset] = [item.path for item in matching]
        if matching:
            patterns[dataset] = (
                f"*_{dataset}_{batch_id}_{run_timestamp}.parquet"
                if mode == "incremental"
                else f"*_{dataset}_{run_timestamp}.parquet"
            )
        elif not (mode == "incremental" and dataset in static_datasets):
            missing.append(dataset)

    if missing:
        raise ValueError(
            f"Run {run_timestamp} is missing datasets {missing}; refusing partial run."
        )

    logical_id = batch_id if mode == "incremental" else f"full_{run_timestamp}"
    return {
        "generation_mode": mode,
        "batch_id": batch_id,
        "logical_batch_id": logical_id,
        "run_timestamp": run_timestamp,
        "files_by_dataset": files_by_dataset,
        "patterns_by_dataset": patterns,
        "manifest": manifest,
    }