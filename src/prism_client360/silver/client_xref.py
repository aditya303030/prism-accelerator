
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_client_xref(
    er_input: DataFrame,
    resolved_mapping: DataFrame
) -> DataFrame:
    """
    Build client_xref from the unified source records and
    completed entity-resolution mapping.

    resolved_mapping must contain:
        source_system
        source_id
        golden_client_id
        match_rule
        match_score
    """

    required_input = {
        "source_system",
        "source_id"
    }

    required_mapping = {
        "source_system",
        "source_id",
        "golden_client_id",
        "match_rule",
        "match_score"
    }

    if not required_input.issubset(set(er_input.columns)):
        raise ValueError(
            f"ER input must contain: {required_input}"
        )

    if not required_mapping.issubset(set(resolved_mapping.columns)):
        raise ValueError(
            f"Resolved mapping must contain: {required_mapping}"
        )

    # Every source record must have exactly one mapping.
    duplicate_mappings = (
        resolved_mapping
        .groupBy("source_system", "source_id")
        .count()
        .filter(F.col("count") != 1)
    )

    if duplicate_mappings.limit(1).count() > 0:
        raise ValueError(
            "Resolved mapping contains duplicate source identifiers."
        )

    # Check for missing golden IDs and invalid scores.
    invalid_mappings = resolved_mapping.filter(
        F.col("golden_client_id").isNull() |
        F.col("match_rule").isNull() |
        F.col("match_score").isNull() |
        (F.col("match_score") < 0.0) |
        (F.col("match_score") > 1.0)
    )

    if invalid_mappings.limit(1).count() > 0:
        raise ValueError(
            "Resolved mapping contains invalid values."
        )

    # Confirm that no source records are missing from the mapping.
    missing_mappings = (
        er_input.select("source_system", "source_id")
        .distinct()
        .join(
            resolved_mapping.select(
                "source_system", "source_id"
            ).distinct(),
            on=["source_system", "source_id"],
            how="left_anti"
        )
    )

    if missing_mappings.limit(1).count() > 0:
        raise ValueError(
            "Some source records do not have a golden client mapping."
        )

    # Confirm that the mapping contains no unknown source records.
    unexpected_mappings = (
        resolved_mapping.select("source_system", "source_id")
        .distinct()
        .join(
            er_input.select(
                "source_system", "source_id"
            ).distinct(),
            on=["source_system", "source_id"],
            how="left_anti"
        )
    )

    if unexpected_mappings.limit(1).count() > 0:
        raise ValueError(
            "Resolved mapping contains source records not present in ER input."
        )

    client_xref = resolved_mapping.select(
        "source_system",
        "source_id",
        "golden_client_id",
        "match_rule",
        F.col("match_score").cast("double").alias("match_score"),
        F.coalesce(
            F.col("matched_at"),
            F.current_timestamp()
        ).alias("matched_at")
    )

    return client_xref


def write_client_xref(
    df: DataFrame,
    catalog: str = "prism_dev",
    schema: str = "silver",
    mode: str = "overwrite"
) -> None:
    """Write the completed client_xref DataFrame to Delta."""

    table_name = f"{catalog}.{schema}.client_xref"

    (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true" if mode == "overwrite" else "false")
        .saveAsTable(table_name)
    )
