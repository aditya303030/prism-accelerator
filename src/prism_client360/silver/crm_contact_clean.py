"""Clean Bronze crm_contact → Silver crm_contact_clean.

Standardization applied:
  - first_name / middle_name / last_name: trim/collapse whitespace
  - full_name: derived from first + middle + last (concatenated, nulls skipped)
  - dob: 3 string formats (YYYY-MM-DD, M/D/YYYY, M-D-YYYY) → DATE
  - email: lowercase
  - phone: E.164 (+1XXXXXXXXXX) — handles xNNN extensions, 001- prefix,
            parens-no-space, dots, spaces, dashes
  - address_line1: expand street suffix abbreviations (St→Street, etc.)
  - city: trim/collapse
  - state: 2-char uppercase
  - zip → zip5: first 5 digits
  - segment: uppercase
  - created_at, updated_at: kept as-is
  - _updated_at: Silver pipeline timestamp

Output columns:
  contact_id, first_name, middle_name, last_name, full_name, dob, email, phone,
  address_line1, city, state, zip5, segment, advisor_id, created_at, updated_at,
  _updated_at, _batch_id, _record_hash, _source_file
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from prism_core.cleaning import (
    expand_address,
    normalize_e164,
    normalize_email,
    normalize_state,
    normalize_zip5,
    parse_dob_string,
    trim_collapse,
)
from prism_core.config_loader import silver_table


# this function cleans the records using the cleaning helper functions from src/prism_core/cleaning.py
def build_crm_contact_clean(df: DataFrame) -> DataFrame:
    """Clean a Bronze crm_contact DataFrame → Silver crm_contact_clean.

    Parameters
    ----------
    df : DataFrame
        Bronze crm_contact records (already filtered to DQ'd batches and
        anti-joined against ops.dq_quarantine). Expected columns:
        contact_id, first_name, middle_name, last_name, dob (STRING), email,
        phone, address_line1, city, state, zip, segment, advisor_id,
        created_at, updated_at, _batch_id, _record_hash, _source_file.

    Returns
    -------
    DataFrame
        Silver crm_contact_clean with unified ER-ready columns.
    """
    return (
        df
        # Name parts — trim/collapse
        .withColumn("first_name",  trim_collapse("first_name"))
        .withColumn("middle_name", trim_collapse("middle_name"))
        .withColumn("last_name",   trim_collapse("last_name"))
        # full_name — derived (ER uses it for Jaro-Winkler fuzzy against Core full_name)
        .withColumn(
            "full_name",
            F.concat_ws(" ", F.col("first_name"), F.col("middle_name"), F.col("last_name")),
        )
        # dob — parse 3 string formats → DATE
        .withColumn("dob", parse_dob_string("dob"))
        # email — lowercase
        .withColumn("email", normalize_email("email"))
        # phone — E.164
        .withColumn("phone", normalize_e164("phone"))
        # address — expand street suffix
        .withColumn("address_line1", expand_address("address_line1"))
        # city — trim/collapse
        .withColumn("city", trim_collapse("city"))
        # state — 2-char uppercase
        .withColumn("state", normalize_state("state"))
        # zip → zip5 (5 digits)
        .withColumn("zip5", normalize_zip5("zip"))
        # segment — uppercase
        .withColumn("segment", F.upper(F.trim(F.col("segment"))))
        # pipeline timestamp
        .withColumn("_updated_at", F.current_timestamp())
        # project Silver schema
        .select(
            "contact_id",
            "first_name",
            "middle_name",
            "last_name",
            "full_name",
            "dob",
            "email",
            "phone",
            "address_line1",
            "city",
            "state",
            "zip5",
            "segment",
            "advisor_id",
            "created_at",
            "updated_at",
            "_updated_at",
            "_batch_id",
            "_record_hash",
            "_source_file",
        )
    )


# this function writes the clean data into a silver delta table once it has been cleaned using build_crm_contact_clean function
def write_crm_contact_clean(df: DataFrame, config: dict) -> str:
    """Write Silver crm_contact_clean to Delta. Returns the table name."""
    table = silver_table(config, "crm_contact_clean")
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    return table