"""Delta-backed registry for observed source schemas."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType


def get_schema_registry_table_name(config):
    return f"`{config['catalog']}`.`{config['schemas']['ops']}`.`schema_registry`"


def _registry_name(config):
    return f"{config['catalog']}.{config['schemas']['ops']}.schema_registry"


def ensure_schema_registry_table(spark, config):
    """Create registry; call only from a write-enabled ingestion path."""
    name = get_schema_registry_table_name(config)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {name} (
            dataset_name STRING NOT NULL,
            column_name STRING NOT NULL,
            data_type STRING NOT NULL,
            first_seen_at TIMESTAMP,
            last_seen_at TIMESTAMP,
            is_active BOOLEAN
        ) USING DELTA
    """)
    return name


def get_registered_schema(spark, config, dataset_name):
    """Read-only lookup. An absent registry means this is an initial schema."""
    name = _registry_name(config)
    if not spark.catalog.tableExists(name):
        return {}
    rows = (
        spark.table(name)
        .filter(F.col("dataset_name") == dataset_name)
        .select("column_name", "data_type", "is_active")
        .collect()
    )
    return {
        row["column_name"]: {
            "data_type": row["data_type"],
            "is_active": row["is_active"],
        }
        for row in rows
    }


def update_schema_registry(spark, config, dataset_name, source_schema):
    """Upsert schema only after Bronze succeeds; reject all type changes."""
    fields = [f for f in source_schema.fields if f.name != "_rescued_data"]
    if not fields:
        raise ValueError(f"{dataset_name}: Cannot register an empty source schema.")

    existing = get_registered_schema(spark, config, dataset_name)
    incoming = {f.name: f.dataType.simpleString() for f in fields}
    conflicts = {
        col: {"registered": existing[col]["data_type"], "incoming": dtype}
        for col, dtype in incoming.items()
        if col in existing and existing[col]["data_type"] != dtype
    }
    if conflicts:
        raise TypeError(f"{dataset_name}: Schema registry type conflicts: {conflicts}")

    name = ensure_schema_registry_table(spark, config)
    rows = [(dataset_name, f.name, f.dataType.simpleString()) for f in fields]
    source = (
        spark.createDataFrame(
            rows,
            schema="dataset_name STRING, column_name STRING, data_type STRING",
        )
        .withColumn("observed_at", F.current_timestamp())
    )
    current_columns = list(incoming)
    registry = DeltaTable.forName(spark, name)

    registry.update(
        condition=(
            (F.col("dataset_name") == dataset_name)
            & (~F.col("column_name").isin(current_columns))
        ),
        set={"is_active": F.lit(False)},
    )

    (
        registry.alias("target")
        .merge(
            source.alias("source"),
            """target.dataset_name = source.dataset_name
               AND target.column_name = source.column_name""",
        )
        .whenMatchedUpdate(set={
            "last_seen_at": "source.observed_at",
            "is_active": "true",
        })
        .whenNotMatchedInsert(values={
            "dataset_name": "source.dataset_name",
            "column_name": "source.column_name",
            "data_type": "source.data_type",
            "first_seen_at": "source.observed_at",
            "last_seen_at": "source.observed_at",
            "is_active": "true",
        })
        .execute()
    )


def register_existing_bronze_schemas(spark, bronze_tables, registry_table):
    """Register existing Bronze schemas without re-ingesting their data."""
    excluded = {
        "_ingested_at", "_source_file", "_batch_id", "_record_hash",
        "_rescued_data",
    }
    if not spark.catalog.tableExists(registry_table):
        raise ValueError(f"Schema registry table does not exist: {registry_table}")
    current_registry = spark.table(registry_table)

    for table in bronze_tables:
        bronze_df = spark.table(table)
        dataset = table.split(".")[-1]
        rows = [
            (dataset, f.name, f.dataType.simpleString())
            for f in bronze_df.schema.fields if f.name not in excluded
        ]
        if not rows:
            continue
        schema = StructType([
            StructField("dataset_name", StringType(), False),
            StructField("column_name", StringType(), False),
            StructField("data_type", StringType(), False),
        ])
        source = spark.createDataFrame(rows, schema).withColumn(
            "registered_at", F.current_timestamp()
        )
        conflicts = (
            source.alias("s")
            .join(
                current_registry.alias("t"),
                (F.col("s.dataset_name") == F.col("t.dataset_name"))
                & (F.col("s.column_name") == F.col("t.column_name")),
                "inner",
            )
            .filter(F.col("s.data_type") != F.col("t.data_type"))
        )
        if conflicts.limit(1).count():
            raise TypeError(f"Existing schema registry type conflict for {dataset}")

        target = DeltaTable.forName(spark, registry_table)
        (
            target.alias("t")
            .merge(
                source.alias("s"),
                "t.dataset_name = s.dataset_name AND t.column_name = s.column_name",
            )
            .whenMatchedUpdate(set={
                "last_seen_at": "s.registered_at", "is_active": "true"
            })
            .whenNotMatchedInsert(values={
                "dataset_name": "s.dataset_name",
                "column_name": "s.column_name",
                "data_type": "s.data_type",
                "first_seen_at": "s.registered_at",
                "last_seen_at": "s.registered_at",
                "is_active": "true",
            })
            .execute()
        )
        print(f"Registered existing Bronze schema: {dataset}")
