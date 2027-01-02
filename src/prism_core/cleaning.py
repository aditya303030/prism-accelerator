# this file has relevant generic helper functions for cleaning, normalizing, and standardizing
"""Shared cleaning & standardization helpers for Silver layer.

All helpers accept a column name (str) and return a Spark Column expression —
ready for use in `.withColumn(...)`.

Design principles:
  - Nulls pass through (return null) — never raise on missing values.
  - Empty strings normalize to null (empty ≠ null for downstream joins).
  - Idempotent — running a helper twice yields the same result.
  - Domain-agnostic — reusable by any domain module.
"""
from pyspark.sql import functions as F


# ─────────────────────────────────────────────────────────────────────────────
# String helpers
# ─────────────────────────────────────────────────────────────────────────────
def trim_collapse(col):
    """Trim leading/trailing whitespace and collapse internal runs to one space.

    Null stays null. Empty string → null.
    """
    t = F.trim(F.regexp_replace(F.col(col), r"\s+", " "))
    return F.when(t == "", F.lit(None)).otherwise(t)


def normalize_email(col):
    """Lowercase + trim; empty string → null."""
    c = F.lower(F.trim(F.col(col)))
    return F.when(c == "", F.lit(None)).otherwise(c)


def normalize_state(col):
    """Uppercase + trim. Empty → null. Does not validate 2-letter US codes."""
    c = F.upper(F.trim(F.col(col)))
    return F.when(c == "", F.lit(None)).otherwise(c)


def normalize_zip5(col):
    """Extract first 5 digits of a zip code. Fewer than 5 digits → null.

    Handles:
      "12345"        → "12345"
      "12345-6789"   → "12345"
      "12345 6789"   → "12345"
      "1234"         → null
      null           → null
    """
    digits = F.regexp_replace(F.col(col), r"[^0-9]", "")
    return F.when(F.length(digits) >= 5, F.substring(digits, 1, 5)).otherwise(F.lit(None))


def normalize_e164(col):
    """Normalize a US phone number to E.164 (+1XXXXXXXXXX).

    Steps:
      1. Strip trailing extensions: "xNNN", "ext. NNN", "extension NNN", "#NNN"
      2. Strip all non-digits
      3. Take the last 10 digits (handles +1, 001-, 01- prefixes)
      4. Require at least 10 digits; prepend +1
      5. Otherwise → null

    Examples:
      "427.715.5188x442"       → +14277155188
      "(232)359-5327x87747"    → +12323595327
      "001-200-678-2816"       → +12006782816
      "+1-594-839-6907x8447"   → +15948396907
      "(200)399-3114"          → +12003993114
      "12345"                  → null
    """
    # 1. Strip extensions
    cleaned = F.regexp_replace(
        F.col(col),
        r"(?i)\s*(?:ext(?:ension)?\.?|x|#)\s*\d+\s*$",
        ""
    )
    # 2. Strip non-digits
    digits = F.regexp_replace(cleaned, r"[^0-9]", "")
    # 3. Take last 10 digits when we have at least 10
    ten = F.when(F.length(digits) >= 10, F.substring(digits, -10, 10))
    # 4. Prepend +1
    return F.when(ten.isNotNull(), F.concat(F.lit("+1"), ten)).otherwise(F.lit(None))


def upper_trim(col):
    """Uppercase + trim; empty → null. For enum columns (status, txn_type, ...)."""
    c = F.upper(F.trim(F.col(col)))
    return F.when(c == "", F.lit(None)).otherwise(c)


# ─────────────────────────────────────────────────────────────────────────────
# Date helpers
# ─────────────────────────────────────────────────────────────────────────────
def parse_dob_string(col):
    """Parse a raw DOB string into a DATE.

    Handles the 3 formats produced by the synthetic generator:
      - "YYYY-MM-DD"   (ISO)
      - "M/D/YYYY"     (US slash)
      - "M-D-YYYY"     (US dash)

    Returns null for unparseable / empty values.
    """
    c = F.col(col)
    return (
        F.when(c.isNull() | (F.trim(c) == ""), F.lit(None).cast("date"))
        .when(c.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(c, "yyyy-MM-dd"))
        .when(c.rlike(r"^\d{1,2}/\d{1,2}/\d{4}$"), F.to_date(c, "M/d/yyyy"))
        .when(c.rlike(r"^\d{1,2}-\d{1,2}-\d{4}$"), F.to_date(c, "M-d-yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )


# ─────────────────────────────────────────────────────────────────────────────
# Address helpers
# ─────────────────────────────────────────────────────────────────────────────
_ADDRESS_ABBREV = {
    "St":   "Street",
    "Rd":   "Road",
    "Ave":  "Avenue",
    "Blvd": "Boulevard",
    "Dr":   "Drive",
    "Ln":   "Lane",
    "Ct":   "Court",
    "Apt":  "Apartment",
}


def expand_address(col):
    """Expand common street-suffix abbreviations to their full form.

    Reverses the `vary_address_format` noise from the synthetic generator.
    Case-insensitive whole-word replacement:
      "St" → "Street", "Rd" → "Road", "Ave" → "Avenue", "Blvd" → "Boulevard",
      "Dr" → "Drive", "Ln" → "Lane", "Ct" → "Court", "Apt" → "Apartment"
    """
    expr = F.col(col)
    for abbr, full in _ADDRESS_ABBREV.items():
        expr = F.regexp_replace(expr, rf"(?i)\b{abbr}\b", full)
    return expr


# ─────────────────────────────────────────────────────────────────────────────
# Name helpers
# ─────────────────────────────────────────────────────────────────────────────
def split_full_name(col):
    """Split a full_name string into (first_name, middle_name, last_name) Columns.

    First token → first_name. Last token → last_name. Tokens in between →
    joined with space into middle_name. Single-token name → first=last=that,
    middle=null. Two-token name → first, last; middle=null.
    """
    tokens = F.split(F.trim(F.regexp_replace(F.col(col), r"\s+", " ")), r" ")
    size = F.size(tokens)
    first = F.element_at(tokens, 1)
    last = F.element_at(tokens, -1)
    middle = F.when(size > 2, F.array_join(F.slice(tokens, 2, size - 2), " "))
    return first, middle, last


# ─────────────────────────────────────────────────────────────────────────────
# Enum canonicalization
# ─────────────────────────────────────────────────────────────────────────────
def canonicalize_asset_class(col):
    """Map asset_class variants to canonical uppercase.

    Returns null for unknown values (so DQ can catch them).
    """
    c = F.upper(F.trim(F.col(col)))
    return (
        F.when(c == "EQUITY", F.lit("EQUITY"))
        .when(c.isin("FIXED_INCOME", "FIXED INCOME"), F.lit("FIXED_INCOME"))
        .when(c == "CASH", F.lit("CASH"))
        .when(c.isin("ALT", "ALTERNATIVES", "ALTERNATIVE"), F.lit("ALT"))
        .otherwise(F.lit(None).cast("string"))
    )