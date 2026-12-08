"""Auto Loader Bronze ingestion orchestration."""
import logging
from pyspark.sql import functions as F

from prism_core.ingestion.autoloader import create_autoloader_stream
from prism_core.ingestion.schema_validation import validate_source_schema
from prism_core.ingestion.schema_registry import update_schema_registry
from prism_core.ingestion.audit import add_audit_columns, validate_audit_columns
from prism_core.ingestion.writer import (
    get_bronze_table_name, write_to_delta, validate_delta_table,
)

logger = logging.getLogger(__name__)
AUDIT_COLUMNS = ("_ingested_at", "_source_file", "_batch_id", "_record_hash")


def verify_bronze_table(spark, table_name):
    """Verify whole-table Delta format and required audit columns."""
    df = spark.table(table_name)
    missing = [c for c in AUDIT_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"{table_name} is missing audit columns: {missing}")

    metrics = df.agg(
        F.count("*").alias("total_records"),
        *[
            F.coalesce(
                F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)), F.lit(0)
            ).alias(f"null_{c}")
            for c in AUDIT_COLUMNS
        ],
        *(
            [F.coalesce(
                F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)),
                F.lit(0),
            ).alias("rescued_records")]
            if "_rescued_data" in df.columns else []
        ),
    ).first().asDict()

    invalid = {c: metrics[f"null_{c}"] for c in AUDIT_COLUMNS if metrics[f"null_{c}"]}
    if invalid:
        raise ValueError(f"Audit validation failed for {table_name}: {invalid}")

    details = validate_delta_table(spark, table_name)
    return {
        "table_name": table_name,
        "total_records": metrics["total_records"],
        "rescued_records": metrics.get("rescued_records", 0),
        "format": details["format"],
        "audit_columns_valid": True,
    }


def verify_bronze_batch(spark, config, dataset_name, logical_batch_id):
    """Return counts and audit metrics for one logical generator batch."""
    table = get_bronze_table_name(config, dataset_name)
    if not spark.catalog.tableExists(table):
        raise ValueError(f"Bronze table does not exist: {table}")
    df = spark.table(table)
    batch_value = f"{dataset_name}-{logical_batch_id}"
    batch_df = df.filter(F.col("_batch_id") == batch_value)
    rescued = (
        batch_df.filter(F.col("_rescued_data").isNotNull()).count()
        if "_rescued_data" in batch_df.columns else 0
    )
    nulls = batch_df.agg(*[
        F.coalesce(
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)), F.lit(0)
        ).alias(c)
        for c in AUDIT_COLUMNS
    ]).first().asDict()
    invalid = {k: v for k, v in nulls.items() if v}
    if invalid:
        raise ValueError(f"{dataset_name}: null audit values for {batch_value}: {invalid}")
    return {
        "dataset": dataset_name,
        "table_name": table,
        "logical_batch_id": logical_batch_id,
        "batch_id_value": batch_value,
        "batch_records": batch_df.count(),
        "rescued_records": rescued,
        "audit_columns_valid": True,
    }


def ingest_dataset(
    spark, config, dataset_name, file_name_pattern, logical_batch_id=None
):
    """Ingest one dataset, then register its schema after a successful write."""
    landing = config["storage"]["landing_zone"]
    subdir = config["ingestion"]["source_subdirectory"]
    source_path = f"{landing}/{subdir}/{dataset_name}"
    schema_path = f"{config['storage']['schema_location_base']}/{dataset_name}"
    checkpoint_path = f"{config['storage']['checkpoint_base']}/{dataset_name}"
    logical_batch_id = logical_batch_id or f"manual_{dataset_name}"
    table_name = get_bronze_table_name(config, dataset_name)

    stream = create_autoloader_stream(
        spark=spark,
        dataset_name=dataset_name,
        source_path=source_path,
        schema_location=schema_path,
        file_name_pattern=file_name_pattern,
    )

    def process_micro_batch(batch_df, micro_batch_id):
        if batch_df.isEmpty():
            logger.info("Empty micro-batch %s for %s", micro_batch_id, dataset_name)
            return

        schema_report = validate_source_schema(
            df=batch_df, dataset_name=dataset_name, spark=spark, config=config
        )
        logger.info("Schema validation for %s: %s", dataset_name, schema_report)

        if "_rescued_data" in batch_df.columns:
            rescued_count = batch_df.filter(
                F.col("_rescued_data").isNotNull()
            ).count()
            if rescued_count:
                logger.warning(
                    "%s rescued rows detected for %s", rescued_count, dataset_name
                )

        audited = add_audit_columns(
            df=batch_df,
            dataset_name=dataset_name,
            batch_id=logical_batch_id,
        )
        validate_audit_columns(audited)

        write_to_delta(
            df=audited,
            config=config,
            dataset_name=dataset_name,
            micro_batch_id=micro_batch_id,
            logical_batch_id=logical_batch_id,
        )

        # This update is deliberately after the successful Bronze Delta write.
        update_schema_registry(
            spark=spark,
            config=config,
            dataset_name=dataset_name,
            source_schema=batch_df.schema,
        )
        logger.info(
            "Wrote micro-batch %s for %s (generator batch %s)",
            micro_batch_id, dataset_name, logical_batch_id,
        )

    query = (
        stream.writeStream
        .foreachBatch(process_micro_batch)
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return verify_bronze_table(spark, table_name)


def run_bronze_ingestion(spark, config, current_run_files):
    """Ingest the exact run selected by source_files.discover_current_run_files."""
    if config["ingestion"]["file_format"].lower() != "parquet":
        raise ValueError("This pipeline expects Parquet files.")
    if config["ingestion"]["trigger"] != "availableNow":
        raise ValueError("This pipeline currently supports availableNow.")
    if config["ingestion"]["write_mode"] != "append":
        raise ValueError("This pipeline currently supports append mode.")

    mode = current_run_files.get("generation_mode")
    logical_id = current_run_files.get("logical_batch_id")
    if mode not in {"full", "incremental"} or not logical_id:
        raise ValueError("Selected run must include generation_mode and logical_batch_id.")
    if not current_run_files.get("run_timestamp"):
        raise ValueError("Selected run is missing run_timestamp.")

    catalog, bronze_schema = config["catalog"], config["schemas"]["bronze"]
    if not spark.catalog.databaseExists(f"{catalog}.{bronze_schema}"):
        raise ValueError(f"Destination schema does not exist: {catalog}.{bronze_schema}")

    results = []
    patterns = current_run_files.get("patterns_by_dataset", {})
    for dataset in config["ingestion"]["source_datasets"]:
        pattern = patterns.get(dataset)
        if not pattern:
            table = get_bronze_table_name(config, dataset)
            if mode == "incremental":
                if not spark.catalog.tableExists(table):
                    raise ValueError(
                        f"{dataset} has no selected file and no existing Bronze table: {table}"
                    )
                results.append({
                    "dataset": dataset,
                    "table_name": table,
                    "status": "SKIPPED_NO_NEW_SOURCE_FILES",
                    "logical_batch_id": logical_id,
                })
                continue
            raise ValueError(f"Full run has no source pattern for {dataset}.")

        result = ingest_dataset(
            spark=spark,
            config=config,
            dataset_name=dataset,
            file_name_pattern=pattern,
            logical_batch_id=logical_id,
        )
        result.update({
            "dataset": dataset,
            "status": "INGESTED",
            "logical_batch_id": logical_id,
        })
        results.append(result)

    logger.info("Bronze ingestion completed for %s", logical_id)
    return results
