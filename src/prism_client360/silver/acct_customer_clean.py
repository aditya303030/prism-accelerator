"""Clean Bronze acct_customer → Silver acct_customer_clean.

Standardization applied:
  - full_name: trim/collapse; derive first_name, last_name (for ER blocking + fuzzy)
  - dob: already DATE — keep
  - tax_id_hash: keep (SHA-256 hash)
  - email: lowercase
  - mobile → phone: E.164 (+1XXXXXXXXXX) — handles xNNN extensions, 001- prefix
  - mailing_address → address_line1: expand street suffix
  - city: trim/collapse
  - state: 2-char uppercase
  - zip → zip5: first 5 digits
  - kyc_status, risk_profile: uppercase
  - onboarding_date, updated_at: kept as-is
  - _updated_at: Silver pipeline timestamp

Output columns:
  customer_id, full_name, first_name, last_name, dob, tax_id_hash, email, phone,
  address_line1, city, state, zip5, kyc_status, risk_profile, onboarding_date,
  updated_at, _updated_at, _batch_id, _record_hash, _source_file
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.cleaning import (
    expand_address,
    normalize_e164,
    normalize_email,
    normalize_state,
    normalize_zip5,
    split_full_name,
    trim_collapse,
)
from prism_core.config_loader import silver_table


# this function cleans the records using the cleaning helper functions from src/prism_core/cleaning.py
def build_acct_customer_clean(df: DataFrame) -> DataFrame:
    """Clean a Bronze acct_customer DataFrame → Silver acct_customer_clean.

    Parameters
    ----------
    df : DataFrame
        Bronze acct_customer records (already filtered to DQ'd batches and
        anti-joined against ops.dq_quarantine). Expected columns:
        customer_id, full_name, dob (DATE), tax_id_hash, email, mobile,
        mailing_address, city, state, zip, kyc_status, risk_profile,
        onboarding_date (DATE), updated_at, _batch_id, _record_hash, _source_file.

    Returns
    -------
    DataFrame
        Silver acct_customer_clean with unified ER-ready columns.
    """
    # Derive first_name + last_name from full_name for ER blocking keys
    first_col, _middle_col, last_col = split_full_name("full_name")

    return (
        df
        # full_name — trim/collapse
        .withColumn("full_name", trim_collapse("full_name"))
        # Derive name parts (ER blocking: soundex(last_name), first initial)
        .withColumn("first_name", first_col)
        .withColumn("last_name",  last_col)
        # email — lowercase
        .withColumn("email", normalize_email("email"))
        # mobile → phone: E.164
        .withColumn("phone", normalize_e164("mobile"))
        # mailing_address → address_line1: expand street suffix
        .withColumn("address_line1", expand_address("mailing_address"))
        # city — trim/collapse
        .withColumn("city", trim_collapse("city"))
        # state — 2-char uppercase
        .withColumn("state", normalize_state("state"))
        # zip → zip5
        .withColumn("zip5", normalize_zip5("zip"))
        # enums — uppercase
        .withColumn("kyc_status", F.upper(F.trim(F.col("kyc_status"))))
        .withColumn("risk_profile", F.upper(F.trim(F.col("risk_profile"))))
        # pipeline timestamp
        .withColumn("_updated_at", F.current_timestamp())
        # project Silver schema
        .select(
            "customer_id",
            "full_name",
            "first_name",
            "last_name",
            "dob",
            "tax_id_hash",
            "email",
            "phone",
            "address_line1",
            "city",
            "state",
            "zip5",
            "kyc_status",
            "risk_profile",
            "onboarding_date",
            "updated_at",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )

# this function writes the clean data into a silver delta table once it has been cleaned using build_acct_customer_clean function
def write_acct_customer_clean(df: DataFrame, config: dict) -> str:
    """Write Silver acct_customer_clean to Delta. Returns the table name."""
    table = silver_table(config, "acct_customer_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table