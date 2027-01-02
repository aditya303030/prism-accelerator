"""Clean Bronze cust_holding_snapshot → Silver position_clean.

Joins Silver security_clean to enrich the holdings with canonical asset_class
(security_clean is the single source of truth for asset classification).

Standardization applied:
  - quantity: rounded to 4 decimals
  - price: rounded to 4 decimals
  - market_value, cost_basis: rounded to 2 decimals
  - asset_class: joined from silver.security_clean (uppercase canonical)
  - snapshot_date: already DATE — keep

Output columns:
  snapshot_date, account_id, security_id, quantity, price, market_value,
  cost_basis, asset_class, _updated_at, _batch_id, _record_hash, _source_file
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.config_loader import silver_table


# this function cleans the records using the cleaning helper functions from src/prism_core/cleaning.py
def build_position_clean(
    holdings_df: DataFrame,
    security_clean_df: DataFrame,
) -> DataFrame:
    """Clean Bronze cust_holding_snapshot + join security asset_class.

    Parameters
    ----------
    holdings_df : DataFrame
        Bronze cust_holding_snapshot (filtered + anti-joined).
    security_clean_df : DataFrame
        Silver security_clean — provides security_id → asset_class lookup.
    """
    sec = security_clean_df.select("security_id", "asset_class").distinct()

    return (
        holdings_df
        .join(sec, on="security_id", how="left")
        .withColumn("quantity",     F.round(F.col("quantity"), 4))
        .withColumn("price",        F.round(F.col("price"), 4))
        .withColumn("market_value", F.round(F.col("market_value"), 2))
        .withColumn("cost_basis",   F.round(F.col("cost_basis"), 2))
        .withColumn("_updated_at",  F.current_timestamp())
        .select(
            "snapshot_date",
            "account_id",
            "security_id",
            "quantity",
            "price",
            "market_value",
            "cost_basis",
            "asset_class",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this function writes the clean data into a silver delta table once it has been cleaned using build_position_clean function
def write_position_clean(df: DataFrame, config: dict) -> str:
    """Write Silver position_clean to Delta. Returns the table name."""
    table = silver_table(config, "position_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table