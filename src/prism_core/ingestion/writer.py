# this file writes each process micro-batch to its Unity Catalog managed Delta table.


# this builds the 3 part unity catalog table name
def get_bronze_table_name(config, dataset_name):
    """
    Build the three-part Unity Catalog table name.
    
    :param config: Description
    :param dataset_name: Description
    """

    catalog = config["catalog"]
    bronze_schema = config["schemas"]["bronze"]

    return f"{catalog}.{bronze_schema}.{dataset_name}"

def enforce_audit_not_null(spark, table_name):
    """Apply NOT NULL constraints to the four Bronze audit columns."""

    audit_columns = [
        "_ingested_at",
        "_source_file",
        "_batch_id",
        "_record_hash",
    ]

    for column in audit_columns:
        spark.sql(
            f"ALTER TABLE {table_name} "
            f"ALTER COLUMN {column} SET NOT NULL"
        )



def write_to_delta(df, config, dataset_name, micro_batch_id):
    """
    Append a micro-batch to its managed Bronze Delta table.

    Delta transaction identifiers make retries of the same
    micro-batch idempotent.

    :param df: DataFrame containing the audited source records
    :param config: Project configuration dictionary
    :param dataset_name: Name of the source dataset
    :param micro_batch_id: Spark-provided micro-batch ID
    """

    table_name = get_bronze_table_name(config, dataset_name)

    # Build a stable application ID for this dataset.
    transaction_app_id = (
        f"{config['environment']}-"
        f"{config['catalog']}-"
        f"{config['schemas']['bronze']}-"
        f"{dataset_name}"
    )

    (
        df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .option("txnAppId", transaction_app_id)
        .option("txnVersion", int(micro_batch_id))
        .saveAsTable(table_name)
    )

    enforce_audit_not_null(
        df.sparkSession,
        table_name
    )

    return table_name



# this validates if the table was created successfully or not
def validate_delta_table(spark, table_name):
    """
    Verify that the destination table exists and uses Delta format.
    """


    if not spark.catalog.tableExists(table_name):
        raise ValueError(f"Delta table was not created: {table_name}")
    
    table_details = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()

    # if the format of the table is not Delta, raise a ValueError
    if table_details["format"].lower() != "delta":
        raise ValueError(f"{table_name} is not stored in Delta format.")
    
    return table_details.asDict()


