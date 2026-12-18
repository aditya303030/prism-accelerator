
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _valid_key_rows(
    df: DataFrame,
    key_columns: list[str]
) -> DataFrame:
    """Keep records with complete, nonblank matching keys."""

    condition = F.lit(True)

    for column in key_columns:
        condition = condition & F.col(column).isNotNull()

        if column in ("_tax_id_key", "_email_key"):
            condition = condition & (F.trim(F.col(column)) != "")

    return df.filter(condition)


def deterministic_match(
    df: DataFrame,
    key_columns: list[str],
    rule_name: str
) -> tuple[DataFrame, DataFrame]:
    """
    Match CORE_ACCT and CRM records using exact keys.

    Only accepts keys that occur exactly once in each source.
    Ambiguous keys are returned separately for further investigation.
    """

    keyed = _valid_key_rows(df, key_columns)

    crm = keyed.filter(
        F.col("source_system") == "CRM"
    )

    core = keyed.filter(
        F.col("source_system") == "CORE_ACCT"
    )

    # Count occurrences of each key in each source.
    crm_counts = (
        crm.groupBy(*key_columns)
        .agg(F.count("*").alias("crm_count"))
    )

    core_counts = (
        core.groupBy(*key_columns)
        .agg(F.count("*").alias("core_count"))
    )

    key_counts = crm_counts.join(
        core_counts,
        on=key_columns,
        how="inner"
    )

    # Keys that are unique in both sources are safe deterministic matches.
    unique_keys = key_counts.filter(
        (F.col("crm_count") == 1) &
        (F.col("core_count") == 1)
    ).select(*key_columns)

    # Keys occurring more than once in either source are ambiguous.
    ambiguous_keys = key_counts.filter(
        (F.col("crm_count") > 1) |
        (F.col("core_count") > 1)
    )

    crm_unique = crm.join(
        unique_keys,
        on=key_columns,
        how="inner"
    ).alias("crm")

    core_unique = core.join(
        unique_keys,
        on=key_columns,
        how="inner"
    ).alias("core")

    join_condition = [
        F.col(f"crm.{column}") == F.col(f"core.{column}")
        for column in key_columns
    ]

    matches = (
        crm_unique.join(
            core_unique,
            on=join_condition,
            how="inner"
        )
        .select(
            F.col("crm.source_id").alias("crm_source_id"),
            F.col("core.source_id").alias("core_source_id")
        )
        .withColumn("match_rule", F.lit(rule_name))
        .withColumn("match_score", F.lit(1.0).cast("double"))
        .withColumn("matched_at", F.current_timestamp())
    )

    return matches, ambiguous_keys


def prepare_matching_keys(df: DataFrame) -> DataFrame:
    """Create normalized keys used by deterministic matching."""

    return (
        df
        .withColumn(
            "_tax_id_key",
            F.when(
                F.col("tax_id_hash").isNotNull() &
                (F.trim("tax_id_hash") != ""),
                F.trim("tax_id_hash")
            )
        )
        .withColumn(
            "_email_key",
            F.when(
                F.col("email").isNotNull() &
                (F.trim("email") != ""),
                F.lower(F.trim("email"))
            )
        )
    )


def run_deterministic_er(df: DataFrame) -> dict:
    """
    Run deterministic entity resolution rules in priority order.

    Returns accepted matches, ambiguous keys, and unmatched records.
    Fuzzy matching and final golden ID assignment are separate steps.
    """

    matching_df = prepare_matching_keys(df)

    # Rule 1: exact tax ID.
    tax_matches, tax_ambiguous = deterministic_match(
        matching_df,
        ["_tax_id_key"],
        "DETERMINISTIC_TAX_ID"
    )

    # Exclude records already matched by the first rule.
    matched_ids = (
        tax_matches.select(
            F.lit("CRM").alias("source_system"),
            F.col("crm_source_id").alias("source_id")
        )
        .unionByName(
            tax_matches.select(
                F.lit("CORE_ACCT").alias("source_system"),
                F.col("core_source_id").alias("source_id")
            )
        )
    )

    remaining = matching_df.join(
        matched_ids,
        on=["source_system", "source_id"],
        how="left_anti"
    )

    # Rule 2: exact normalized email + DOB.
    email_dob_matches, email_dob_ambiguous = deterministic_match(
        remaining,
        ["_email_key", "dob"],
        "DETERMINISTIC_EMAIL_DOB"
    )

    accepted_matches = tax_matches.unionByName(
        email_dob_matches
    )

    # Remaining source records have not been deterministically matched.
    all_matched_ids = (
        matched_ids
        .unionByName(
            email_dob_matches.select(
                F.lit("CRM").alias("source_system"),
                F.col("crm_source_id").alias("source_id")
            )
        )
        .unionByName(
            email_dob_matches.select(
                F.lit("CORE_ACCT").alias("source_system"),
                F.col("core_source_id").alias("source_id")
            )
        )
        .distinct()
    )

    unmatched = matching_df.join(
        all_matched_ids,
        on=["source_system", "source_id"],
        how="left_anti"
    )

    return {
        "matches": accepted_matches,
        "tax_id_ambiguous": tax_ambiguous,
        "email_dob_ambiguous": email_dob_ambiguous,
        "unmatched": unmatched
    }



def generate_fuzzy_candidates(df: DataFrame) -> DataFrame:
    """
    Generate CRM-to-CORE_ACCT candidate pairs using two blocking keys.
    """

    crm = (
        df.filter(F.col("source_system") == "CRM")
        .alias("crm")
    )

    core = (
        df.filter(F.col("source_system") == "CORE_ACCT")
        .alias("core")
    )

    # Blocking key 1: surname soundex + birth year.
    block_1 = (
        F.soundex(F.col("crm.last_name")) ==
        F.soundex(F.col("core.last_name"))
    ) & (
        F.year(F.col("crm.dob")) ==
        F.year(F.col("core.dob"))
    )

    # Blocking key 2: ZIP code + first-name initial.
    block_2 = (
        F.col("crm.zip5") == F.col("core.zip5")
    ) & (
        F.substring(F.col("crm.first_name"), 1, 1) ==
        F.substring(F.col("core.first_name"), 1, 1)
    )

    candidates = (
        crm.join(core, block_1 | block_2, "inner")
        .select(
            F.col("crm.source_id").alias("crm_source_id"),
            F.col("core.source_id").alias("core_source_id"),
            F.col("crm.full_name").alias("crm_name"),
            F.col("core.full_name").alias("core_name"),
            F.col("crm.dob").alias("crm_dob"),
            F.col("core.dob").alias("core_dob"),
            F.col("crm.address_line1").alias("crm_address"),
            F.col("core.address_line1").alias("core_address"),
            F.col("crm.phone").alias("crm_phone"),
            F.col("core.phone").alias("core_phone"),
            F.col("crm.email").alias("crm_email"),
            F.col("core.email").alias("core_email")
        )
        .dropDuplicates(["crm_source_id", "core_source_id"])
    )

    # Calculate similarity and exact-match features.
    candidates = (
        candidates
        .withColumn(
            "name_similarity",
            F.coalesce(
                F.expr(
                    "jaro_winkler_similarity(crm_name, core_name)"
                ),
                F.lit(0.0)
            )
        )
        .withColumn(
            "address_similarity",
            F.coalesce(
                F.expr(
                    "jaro_winkler_similarity(crm_address, core_address)"
                ),
                F.lit(0.0)
            )
        )
        .withColumn(
            "dob_exact",
            F.when(
                F.col("crm_dob").isNotNull() &
                (F.col("crm_dob") == F.col("core_dob")),
                1.0
            ).otherwise(0.0)
        )
        .withColumn(
            "phone_exact",
            F.when(
                F.col("crm_phone").isNotNull() &
                (F.col("crm_phone") == F.col("core_phone")),
                1.0
            ).otherwise(0.0)
        )
        .withColumn(
            "email_exact",
            F.when(
                F.col("crm_email").isNotNull() &
                (F.col("crm_email") == F.col("core_email")),
                1.0
            ).otherwise(0.0)
        )
    )

    # Weights from configs/client360/er_rules.yml.
    candidates = candidates.withColumn(
        "weighted_score",
        (
            F.col("name_similarity") * 0.35 +
            F.col("dob_exact") * 0.25 +
            F.col("address_similarity") * 0.20 +
            F.col("phone_exact") * 0.10 +
            F.col("email_exact") * 0.10
        )
    )

    return (
        candidates
        .withColumn(
            "match_decision",
            F.when(
                F.col("weighted_score") >= 0.88,
                "AUTO_MATCH"
            )
            .when(
                F.col("weighted_score") >= 0.75,
                "REVIEW"
            )
            .otherwise("NO_MATCH")
        )
    )

