from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)



def get_schema_registry_table_name(config):
    """
    Return the fully qualified Unity Catalog schema registry table name.
    """

    catalog = config["catalog"]
    ops_schema = config["schemas"]["ops"]

    return f"`{catalog}`.`{ops_schema}`.`schema_registry`"


def ensure_schema_registry_table(spark, config):
    """
    Create the schema registry Delta table if it does not exist.

    It stores the dataset_name, column_name, data_type, first_seen_at, last_seen_at,
    and is_active.
    """

    table_name = get_schema_registry_table_name(config)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            dataset_name STRING NOT NULL,
            column_name STRING NOT NULL,
            data_type STRING NOT NULL,
            first_seen_at TIMESTAMP,
            last_seen_at TIMESTAMP,
            is_active BOOLEAN
        )
        USING DELTA
    """)

    return table_name


def get_registered_schema(spark, config, dataset_name):
    """
    Retrieve the registered columns and data types for a dataset.

    Returns a dictionary containing every column previously
    registered, including inactive columns.
    """

    table_name = ensure_schema_registry_table(spark, config)

    # get rows for a specific dataset and select the below columns:
    # 1. column_name
    # 2. data_type
    # 3. is_active
    rows = (
        spark.table(table_name) # reads an existing table from Unity catalog
        .filter(F.col("dataset_name") == dataset_name) 
        .select(
            "column_name",
            "data_type",
            "is_active"
        )
        # .collect() - executes the spark query, retrieves all resulting rows from 
        # spark cluster and returns them as a list of spark Row objects
        .collect() 
    )

    # for each column, it returns its datatype and active status
    return {
        row["column_name"]: {
            "data_type": row["data_type"],
            "is_active": row["is_active"]
        }
        for row in rows
    }


def update_schema_registry(spark, config, dataset_name, source_schema):
    """
    Synchronize the registry with the successfully processed source schema.

    New columns are inserted.
    Existing columns have their last-seen timestamp updated.
    Previously inactive columns can become active again.
    Missing columns are marked inactive.
    """

    table_name = ensure_schema_registry_table(spark, config)

    # select every field except the _rescued_data column
    fields = [
        field
        for field in source_schema.fields
        if field.name != "_rescued_data"
    ]

    # if fields is empty, raise an error
    if not fields:
        raise ValueError(
            f"{dataset_name}: Cannot register an empty source schema."
        )

    # Prepare the current source schema as a Spark DataFrame
    schema_rows = [
        (
            dataset_name,
            field.name,
            field.dataType.simpleString()
        )
        for field in fields
    ]

    # this will create a dataframe using the schema rows
    source_df = (
        spark.createDataFrame(
            schema_rows,
            schema="""
                dataset_name STRING,
                column_name STRING,
                data_type STRING
            """
        )
        .withColumn("observed_at", F.current_timestamp())
    )

    # Mark previously registered columns that are now missing.
    current_columns = [field.name for field in fields]
    
    # retrieves an existing Delta table using its registered table name
    # .forName retrieves an existing Delta table by its Unity Catalog table name
    # table_name identifies which delta table to retrieve
    registry = DeltaTable.forName(spark, table_name)

    # updates schema_registry delta table by setting is_active = False
    # for columns that are no longer present in the current source dataset
    registry.update(
        condition=(
            (F.col("dataset_name") == dataset_name) # find rows belonging to the dataset currently being processed
            & (~F.col("column_name").isin(current_columns)) # this checks whether a column name is NOT present in current_columns
        ),
        set={
            "is_active": F.lit(False)
        }
    )

    # Insert new columns or update previously registered columns.
    # handles 2 situations (upsert): 
    # 1. a column already exists in the registry -> update its metadata
    # 2. a column doesn't exist in the registry -> insert it as a new record (schema evolution)

    # target = existing schema registry
    # source = newly doscovered source schema information
    (
        registry.alias("target") # temporary name to compare registry with source
        .merge(
            source_df.alias("source"),
            """
            target.dataset_name = source.dataset_name
            AND target.column_name = source.column_name
            """
        )
        # executes when a matching record already exists in the registry
        # The set dictionary defines which target columns should be updated
        .whenMatchedUpdate(
            set={
                "data_type": "source.data_type",
                "last_seen_at": "source.observed_at",
                "is_active": "true",
            }
        )
        # This executes when the incoming source record has no matching record in the registry.
        # this is a completely new column that the registry has never seen before
        # and it changes the schema
        .whenNotMatchedInsert(
            values={
                "dataset_name": "source.dataset_name",
                "column_name": "source.column_name",
                "data_type": "source.data_type",
                "first_seen_at": "source.observed_at",
                "last_seen_at": "source.observed_at",
                "is_active": "true",
            }
        )
        .execute()
    )



def register_existing_bronze_schemas(
    spark,
    bronze_tables,
    registry_table
):
    """
    Register schemas from existing Bronze tables without re-ingesting data.

    Only missing dataset/column combinations are inserted.
    Existing first_seen_at values are preserved.
    """

    # Audit and operational columns are not source-schema columns.
    excluded_columns = {
        "_ingested_at",
        "_source_file",
        "_batch_id",
        "_record_hash",
        "_rescued_data"
    }

    # Read the existing registry.
    if not spark.catalog.tableExists(registry_table):
        raise ValueError(
            f"Schema registry table does not exist: {registry_table}"
        )

    registry_df = spark.table(registry_table)

    for bronze_table in bronze_tables:

        # Read only the table definition; no records are written or changed.
        bronze_df = spark.table(bronze_table)

        dataset_name = bronze_table.split(".")[-1]

        # Extract source columns and their Spark data types.
        schema_rows = [
            (
                dataset_name,
                field.name,
                field.dataType.simpleString()
            )
            for field in bronze_df.schema.fields
            if field.name not in excluded_columns
        ]

        if not schema_rows:
            continue

        source_schema = StructType([
            StructField("dataset_name", StringType(), False),
            StructField("column_name", StringType(), False),
            StructField("data_type", StringType(), False)
        ])

        source_df = spark.createDataFrame(
            schema_rows,
            schema=source_schema
        ).withColumn(
            "registered_at",
            F.current_timestamp()
        )

        # Reject type conflicts rather than silently changing the registry.
        conflicts = (
            source_df.alias("source")
            .join(
                registry_df.alias("target"),
                (
                    (F.col("source.dataset_name") ==
                     F.col("target.dataset_name")) &
                    (F.col("source.column_name") ==
                     F.col("target.column_name"))
                ),
                "inner"
            )
            .filter(
                F.col("source.data_type") != F.col("target.data_type")
            )
        )

        if conflicts.limit(1).count() > 0:
            raise TypeError(
                f"Existing schema registry type conflict for "
                f"{dataset_name}"
            )

        # Insert missing columns and reactivate matching existing columns.
        delta_registry = DeltaTable.forName(spark, registry_table)

        (
            delta_registry.alias("target")
            .merge(
                source_df.alias("source"),
                """
                target.dataset_name = source.dataset_name
                AND target.column_name = source.column_name
                """
            )
            .whenMatchedUpdate(
                set={
                    "last_seen_at": "source.registered_at",
                    "is_active": "true"
                }
            )
            .whenNotMatchedInsert(
                values={
                    "dataset_name": "source.dataset_name",
                    "column_name": "source.column_name",
                    "data_type": "source.data_type",
                    "first_seen_at": "source.registered_at",
                    "last_seen_at": "source.registered_at",
                    "is_active": "true"
                }
            )
            .execute()
        )

        print(
            f"Registered existing Bronze schema: {dataset_name}"
        )
