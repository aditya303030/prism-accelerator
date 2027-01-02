"""Clean Bronze txn_ledger → Silver transaction_clean.

Standardization applied:
  - txn_type, channel: uppercase
  - quantity: rounded to 4 decimals
  - amount: rounded to 2 decimals
  - trade_date, settle_date: already DATE — keep
  - security_id: keep (null for cash transactions DEPOSIT/WITHDRAWAL)
  - _net_flow_amount: derived — trailing net-flow contribution per txn:
        DEPOSIT    → +abs(amount)
        WITHDRAWAL → -abs(amount)
        BUY / SELL / DIVIDEND → 0   (not external cash flows)

Output columns:
  txn_id, account_id, security_id, txn_type, quantity, amount, channel,
  trade_date, settle_date, _net_flow_amount,
  _updated_at, _batch_id, _record_hash, _source_file
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.cleaning import upper_trim
from prism_core.config_loader import silver_table


# this function cleans the records using the cleaning helper functions from src/prism_core/cleaning.py
def build_transaction_clean(df: DataFrame) -> DataFrame:
    """Clean a Bronze txn_ledger DataFrame → Silver transaction_clean."""
    return (
        df
        .withColumn("txn_type", upper_trim("txn_type"))
        .withColumn("channel",  upper_trim("channel"))
        .withColumn("quantity", F.round(F.col("quantity"), 4))
        .withColumn("amount",   F.round(F.col("amount"), 2))
        # Net-flow contribution — DEPOSIT positive, WITHDRAWAL negative; others 0
        .withColumn(
            "_net_flow_amount",
            F.when(F.col("txn_type") == "DEPOSIT",    F.abs(F.col("amount")))
            .when(F.col("txn_type") == "WITHDRAWAL",  -F.abs(F.col("amount")))
            .otherwise(F.lit(0.0)),
        )
        .withColumn("_updated_at", F.current_timestamp())
        .select(
            "txn_id",
            "account_id",
            "security_id",
            "txn_type",
            "quantity",
            "amount",
            "channel",
            "trade_date",
            "settle_date",
            "_net_flow_amount",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this function writes the clean data into a silver delta table once it has been cleaned using build_transaction_clean function
def write_transaction_clean(df: DataFrame, config: dict) -> str:
    """Write Silver transaction_clean to Delta. Returns the table name."""
    table = silver_table(config, "transaction_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table