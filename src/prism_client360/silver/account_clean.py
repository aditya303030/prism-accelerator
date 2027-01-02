"""Clean Bronze acct_account → Silver account_clean.

Standardization applied:
  - account_type, status, currency: uppercase
  - product: trim/collapse
  - open_date: already DATE — keep
  - advisor_id: keep as-is

Output columns:
  account_id, account_type, product, open_date, status, currency, advisor_id,
  _updated_at, _batch_id, _record_hash, _source_file
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.cleaning import trim_collapse, upper_trim
from prism_core.config_loader import silver_table


# this function cleans the records using the cleaning helper functions from src/prism_core/cleaning.py
def build_account_clean(df: DataFrame) -> DataFrame:
    """Clean a Bronze acct_account DataFrame → Silver account_clean."""
    return (
        df
        .withColumn("account_type", upper_trim("account_type"))
        .withColumn("status",       upper_trim("status"))
        .withColumn("currency",     upper_trim("currency"))
        .withColumn("product",      trim_collapse("product"))
        .withColumn("_updated_at",  F.current_timestamp())
        .select(
            "account_id",
            "account_type",
            "product",
            "open_date",
            "status",
            "currency",
            "advisor_id",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this function writes the clean data into a silver delta table once it has been cleaned using build_account_clean function
def write_account_clean(df: DataFrame, config: dict) -> str:
    """Write Silver account_clean to Delta. Returns the table name."""
    table = silver_table(config, "account_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table