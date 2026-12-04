from delta.tables import DeltaTable
from pyspark.sql import functions as F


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



