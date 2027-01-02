"""Clean Bronze crm_interaction → Silver crm_interaction_clean.

Standardization applied:
  - interaction_type, channel, sentiment, case_status: uppercase
  - interaction_date: already DATE — keep
  - is_complaint: Boolean — keep
  - notes: trim/collapse

Output columns:
  interaction_id, contact_id, interaction_type, channel, interaction_date,
  sentiment, is_complaint, case_status, notes,
  _updated_at, _batch_id, _record_hash, _source_file
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.cleaning import trim_collapse, upper_trim
from prism_core.config_loader import silver_table


# this function cleans the records using the cleaning helper functions from src/prism_core/cleaning.py
def build_crm_interaction_clean(df: DataFrame) -> DataFrame:
    """Clean a Bronze crm_interaction DataFrame → Silver crm_interaction_clean."""
    return (
        df
        .withColumn("interaction_type", upper_trim("interaction_type"))
        .withColumn("channel",          upper_trim("channel"))
        .withColumn("sentiment",        upper_trim("sentiment"))
        .withColumn("case_status",      upper_trim("case_status"))
        .withColumn("notes",            trim_collapse("notes"))
        .withColumn("_updated_at",      F.current_timestamp())
        .select(
            "interaction_id",
            "contact_id",
            "interaction_type",
            "channel",
            "interaction_date",
            "sentiment",
            "is_complaint",
            "case_status",
            "notes",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this function writes the clean data into a silver delta table once it has been cleaned using build_crm_interaction_clean function
def write_crm_interaction_clean(df: DataFrame, config: dict) -> str:
    """Write Silver crm_interaction_clean to Delta. Returns the table name."""
    table = silver_table(config, "crm_interaction_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table