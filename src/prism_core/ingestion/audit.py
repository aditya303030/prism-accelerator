from pyspark.sql import functions as F

# this file will add the 4 audit columns 
# 1. _ingested_at (Timestamp)
# 2. _source_file (String)
# 3. _batch_id (String)
# 4. _record_hash (String) (all Not Null)

AUDIT_COLUMN_TYPES = {
    "_ingested_at": "timestamp",
    "_source_file": "string",
    "_batch_id": "string",
    "_record_hash": "string"
}


# this function adds the audit columns - _source_file, _ingested_at, _batch_id, _record_hash
def add_audit_columns(df, dataset_name, batch_id):
    """
    Append the four required Bronze audit columns.

    The record hash is calculated from the original source columns,
    excluding the audit columns.
    
    :param df: Description
    :param dataset_name: Description
    :param batch_id: Description
    """

    # current columns in the dataframe
    source_columns = df.columns

    # Capture the original file path before adding audit metadata
    df = df.withColumn(
        "_source_file",
        F.col("_metadata.file_path")
    )

    # this will generate a deterministic SHA-256 hash from the source columns
    source_record = F.to_json(
        F.struct(*[F.col(column) for column in source_columns]),
        options={"ignoreNullFields": "false"}
    )

    # adds the _ingested_at, _batch_id, and _record_hash columns as audit columns to the dataset and returns it
    df = (
        df
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(f"{dataset_name}-{batch_id}"))
        .withColumn("_record_hash", F.sha2(source_record, 256))
    )

    return df


# this validates the columns that were audited
def validate_audit_columns(df):
    """
    Verify that all four audit columns exist, have the required
    data types, and contain no null values.
    """

    for column_name, expected_type in AUDIT_COLUMN_TYPES.items():
        if column_name not in df.columns:
            raise ValueError(f"Required audit column is missing: {column_name}")
        
        # retrieves the data type of a specific column in the Spark DataFrame
        actual_type = dict(df.dtypes)[column_name]

        # and then checks if that columns data type matches the expected data type
        if actual_type != expected_type:
            raise TypeError(
                f"{column_name} has type {actual_type}; "
                f"expected {expected_type}"
            )

    # Calculate the number of null values in each audit column.
    # Returns a dictionary mapping each column name to its null count.
    null_counts = df.agg(*[
        F.sum(
            F.when(F.col(column_name).isNull(), 1).otherwise(0)
        ).alias(column_name)
        for column_name in AUDIT_COLUMN_TYPES
    ]).first().asDict()

    # Identify audit columns containing null values.
    # Returns a dictionary mapping each invalid column to its null count.
    invalid_columns = {
        column:count 
        for column, count in null_counts.items()
        if count is not None and count > 0
    }

    if invalid_columns:
        raise ValueError(f"Null values found in required audit columns: {invalid_columns}")
    
    return True


