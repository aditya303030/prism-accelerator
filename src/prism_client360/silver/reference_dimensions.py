"""Clean Bronze reference dimensions → Silver reference tables.

  - cust_security_master → silver.security_clean
  - ref_advisor          → silver.advisor
  - ref_branch           → silver.branch

Curated reference data — no dq_anomalies injected → Silver build reads
without the DQ'd-batch filter.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.cleaning import (
    canonicalize_asset_class,
    normalize_email,
    normalize_state,
    normalize_zip5,
    trim_collapse,
    upper_trim,
)
from prism_core.config_loader import silver_table


# cleans up the cust_security_master and stores it as security_clean
def build_security_clean(df: DataFrame) -> DataFrame:
    """Clean a Bronze cust_security_master DataFrame → Silver security_clean."""
    return (
        df
        .withColumn("ticker",        upper_trim("ticker"))
        .withColumn("cusip",         upper_trim("cusip"))
        .withColumn("security_name", trim_collapse("security_name"))
        .withColumn("asset_class",   canonicalize_asset_class("asset_class"))
        .withColumn("sector",        trim_collapse("sector"))
        .withColumn("currency",      upper_trim("currency"))
        .withColumn("_updated_at",   F.current_timestamp())
        .select(
            "security_id",
            "ticker",
            "cusip",
            "security_name",
            "asset_class",
            "sector",
            "currency",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this cleans up the ref_advisor and stores it as a clean advisor table using the helper cleaning functions
def build_advisor(df: DataFrame) -> DataFrame:
    """Clean a Bronze ref_advisor DataFrame → Silver advisor."""
    return (
        df
        .withColumn("first_name",        trim_collapse("first_name"))
        .withColumn("last_name",         trim_collapse("last_name"))
        .withColumn("full_name",         trim_collapse("full_name"))
        .withColumn("email",             normalize_email("email"))
        .withColumn("employment_status", upper_trim("employment_status"))
        .withColumn("_updated_at",       F.current_timestamp())
        .select(
            "advisor_id",
            "first_name",
            "last_name",
            "full_name",
            "email",
            "branch_id",
            "hire_date",
            "employment_status",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this cleans up the ref_branch table and stores as a clean branch table using helper clean functions
def build_branch(df: DataFrame) -> DataFrame:
    """Clean a Bronze ref_branch DataFrame → Silver branch."""
    return (
        df
        .withColumn("branch_name", trim_collapse("branch_name"))
        .withColumn("region",      trim_collapse("region"))
        .withColumn("city",        trim_collapse("city"))
        .withColumn("state",       normalize_state("state"))
        .withColumn("zip5",        normalize_zip5("zip_code"))
        .withColumn("_updated_at", F.current_timestamp())
        .select(
            "branch_id",
            "branch_name",
            "region",
            "city",
            "state",
            "zip5",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# writes the security_clean table to silver layer
def write_security_clean(df: DataFrame, config: dict) -> str:
    """Write Silver security_clean to Delta. Returns the table name."""
    table = silver_table(config, "security_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table

# writes the advisor clean table to silver layer
def write_advisor(df: DataFrame, config: dict) -> str:
    """Write Silver advisor to Delta. Returns the table name."""
    table = silver_table(config, "advisor")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table

# writes the branch clean table to silver layer
def write_branch(df: DataFrame, config: dict) -> str:
    """Write Silver branch to Delta. Returns the table name."""
    table = silver_table(config, "branch")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table