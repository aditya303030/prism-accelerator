
import logging
from pyspark.sql import functions as F

from prism_core.ingestion.autoloader import create_autoloader_stream
from prism_core.ingestion.schema_validation import validate_source_schema
from prism_core.ingestion.schema_registry import update_schema_registry
from prism_core.ingestion.audit import (
    add_audit_columns,
    validate_audit_columns,
)
from prism_core.ingestion.writer import (
    get_bronze_table_name,
    write_to_delta,
    validate_delta_table,
)

logger = logging.getLogger(__name__)


def verify_bronze_table(spark, table_name):
    """
    Verify the resulting Bronze table and return basic
    ingestion quality metrics.
    """

    df = spark.table(table_name)

    audit_columns = [
        "_ingested_at",
        "_source_file",
        "_batch_id",
        "_record_hash"
    ]

    # calculates the total number of records in your DataFrame
    # and the number of null values in each audit column.
    # It then stores those metrics in a Python dictionary
    metrics = df.agg(
        F.count("*").alias("total_records"),
        *[
            # counts all the null values in each audit column
            F.coalesce(
                F.sum(
                    F.when(F.col(column).isNull(), 1).otherwise(0)
                ),
                F.lit(0)
            ).alias(f"null_{column}")
            for column in audit_columns
        ],
        # counts non null values in _resucued_data column
        *(
            [
                F.coalesce(
                    F.sum(
                        F.when(F.col("_rescued_data").isNotNull(), 1)
                        .otherwise(0)
                    ),
                    F.lit(0)
                ).alias("rescued_records")
            ]
            if "_rescued_data" in df.columns
            else []
        )
    ).first().asDict()

    # return a key value pair of column and number of null values in that column
    # by looping through all columns and checking the null counts
    invalid_nulls = {
        column: metrics[f"null_{column}"]
        for column in audit_columns
        if metrics[f"null_{column}"] != 0
    }

    # if there are any nulls throw an error
    if invalid_nulls:
        raise ValueError(
            f"Audit validation failed for {table_name}: {invalid_nulls}"
        )

    table_details = validate_delta_table(spark, table_name)

    return {
        "table_name": table_name,
        "total_records": metrics["total_records"],
        "rescued_records": metrics.get("rescued_records", 0),
        "format": table_details["format"],
        "audit_columns_valid": True,
    }


def ingest_dataset(spark, config, dataset_name, file_name_pattern):
    """
    Ingest one source dataset using Auto Loader.

    Processing order:
    1. Discover and read Parquet files.
    2. Validate the source schema.
    3. Add audit columns.
    4. Validate audit columns.
    5. Write the micro-batch to Delta.
    6. Update the schema registry after a successful Bronze write.
    """

    landing_zone = config["storage"]["landing_zone"]
    source_subdirectory = config["ingestion"]["source_subdirectory"]

    source_path = (
        f"{landing_zone}/{source_subdirectory}/{dataset_name}"
    )

    schema_location = (
        f"{config['storage']['schema_location_base']}/{dataset_name}"
    )

    checkpoint_location = (
        f"{config['storage']['checkpoint_base']}/{dataset_name}"
    )

    table_name = get_bronze_table_name(config, dataset_name)

    logger.info("Starting ingestion for %s", dataset_name)

    source_stream = create_autoloader_stream(
        spark=spark,
        dataset_name=dataset_name,
        source_path=source_path,
        schema_location=schema_location,
        file_name_pattern=file_name_pattern,
    )

    # this function needs access to the variables inside ingest_dataset function
    # that's why it is inside ingest_dataset function
    # this validates, enriches, and writes one auto loader micro-batch
    def process_micro_batch(batch_df, micro_batch_id):
        """
        Validate, enrich, and write one Auto Loader micro-batch.
        """

        if batch_df.isEmpty():
            logger.info(
                "No records found in micro-batch %s for %s",
                micro_batch_id,
                dataset_name
            )
            return

        # validate source schema against the schema registry
        # spark and config are passed because validation retrieves
        # the previously registered schema from the registry table
        schema_report = validate_source_schema(
            df=batch_df,
            dataset_name=dataset_name,
            spark=spark,
            config=config,
        )

        # log the detected schema changes for monitoring
        logger.info(
            "Schema validation report for %s: %s",
            dataset_name,
            schema_report
        )

        # Check whether Auto Loader rescued any data.
        if "_rescued_data" in batch_df.columns:
            rescued_count = (
                batch_df
                .filter(F.col("_rescued_data").isNotNull())
                .count()
            )

            if rescued_count > 0:
                logger.warning(
                    "%s records contain rescued data for %s",
                    rescued_count,
                    dataset_name
                )

        # validate source schema and add audit columns
        audited_df = add_audit_columns(
            df=batch_df,
            dataset_name=dataset_name,
            batch_id=micro_batch_id
        )

        # validate audited columns and write to delta tables
        validate_audit_columns(audited_df)

        write_to_delta(
            df=audited_df,
            config=config,
            dataset_name=dataset_name,
            micro_batch_id=micro_batch_id
        )

        # update the schema registry only after the Bronze write succeeds
        # this records newly discovered columns and updates their metadata
        update_schema_registry(
            spark=spark,
            config=config,
            dataset_name=dataset_name,
            source_schema=batch_df.schema,
        )

        logger.info(
            "Successfully wrote micro-batch %s for %s",
            micro_batch_id,
            dataset_name
        )

    # this configures and starts our Databricks Structured Streaming pipeline using Auto Loader
    query = (
        source_stream.writeStream
        .foreachBatch(process_micro_batch)
        .option("checkpointLocation", checkpoint_location)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()

    logger.info("Completed ingestion for %s", dataset_name)

    return verify_bronze_table(spark, table_name)


def run_bronze_ingestion(spark, config, current_run_files):
    """
    Run Bronze ingestion for all datasets configured in dev.yml.
    Return verification results for every destination table.
    """

    if config["ingestion"]["file_format"].lower() != "parquet":
        raise ValueError("This ingestion pipeline expects Parquet files.")

    if config["ingestion"]["trigger"] != "availableNow":
        raise ValueError("This pipeline currently supports availableNow.")

    if config["ingestion"]["write_mode"] != "append":
        raise ValueError("This pipeline currently supports append mode.")

    configured_mode = config.get("synthetic_data", {}).get("generation_mode")
    selected_mode = current_run_files.get("generation_mode")
    if configured_mode != selected_mode:
        raise ValueError(
            "Generation-mode mismatch: dev.yml specifies "
            f"{configured_mode!r}, but the selected run is {selected_mode!r}."
        )
    if not current_run_files.get("run_timestamp"):
        raise ValueError("The current-run selector is missing run_timestamp.")

    catalog = config["catalog"]
    bronze_schema = config["schemas"]["bronze"]

    # confirm that the destination catalog and schema exist
    # check if catalog.schema exists
    if not spark.catalog.databaseExists(f"{catalog}.{bronze_schema}"):
        raise ValueError(
            f"Destination schema does not exists: {catalog}.{bronze_schema}"
        )

    datasets = config["ingestion"]["source_datasets"]

    results = []

    patterns_by_dataset = current_run_files.get("patterns_by_dataset", {})

    for dataset_name in datasets:
        file_name_pattern = patterns_by_dataset.get(dataset_name)

        # Incremental generation intentionally omits selected static datasets.
        # They are not streamed again; their existing Bronze state is verified.
        if not file_name_pattern:
            table_name = get_bronze_table_name(config, dataset_name)
            if not spark.catalog.tableExists(table_name):
                raise ValueError(
                    f"Dataset '{dataset_name}' has no selected source file and "
                    f"its Bronze table does not exist: {table_name}"
                )
            results.append(verify_bronze_table(spark, table_name))
            logger.info(
                "Skipping %s: no files in selected %s generation run",
                dataset_name,
                current_run_files.get("generation_mode"),
            )
            continue

        result = ingest_dataset(
            spark=spark,
            config=config,
            dataset_name=dataset_name,
            file_name_pattern=file_name_pattern,
        )
        results.append(result)

    logger.info("Bronze ingestion completed for all datasets.")

    return results
