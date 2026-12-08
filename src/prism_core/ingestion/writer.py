"""Write audited micro-batches to Unity Catalog Bronze Delta tables."""


def get_bronze_table_name(config, dataset_name):
    return f"{config['catalog']}.{config['schemas']['bronze']}.{dataset_name}"


def enforce_audit_not_null(spark, table_name):
    for column in ("_ingested_at", "_source_file", "_batch_id", "_record_hash"):
        spark.sql(
            f"ALTER TABLE {table_name} ALTER COLUMN {column} SET NOT NULL"
        )


def write_to_delta(
    df, config, dataset_name, micro_batch_id, logical_batch_id=None
):
    """Append a micro-batch with a transaction identity scoped to one generator run."""
    table_name = get_bronze_table_name(config, dataset_name)
    logical_batch_id = logical_batch_id or "manual"
    app_id = (
        f"prism-{config['catalog']}-{config['schemas']['bronze']}-"
        f"{dataset_name}-{logical_batch_id}"
    )
    (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .option("txnAppId", app_id)
        .option("txnVersion", int(micro_batch_id))
        .saveAsTable(table_name)
    )
    enforce_audit_not_null(df.sparkSession, table_name)
    return table_name


def validate_delta_table(spark, table_name):
    if not spark.catalog.tableExists(table_name):
        raise ValueError(f"Delta table was not created: {table_name}")
    details = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    if details["format"].lower() != "delta":
        raise ValueError(f"{table_name} is not stored in Delta format.")
    return details.asDict()
