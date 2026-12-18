import re
import pandas as pd


def validate_required_columns(df, required_columns, dataframe_name):
    missing_columns = [
        column for column in required_columns if column not in df.columns
    ]
    if missing_columns:
        raise ValueError(
            f"{dataframe_name} is missing required columns: {missing_columns}"
        )


def validate_not_null(df, columns, dataframe_name):
    for column in columns:
        if df[column].isna().any():
            missing_count = df[column].isna().sum()
            raise ValueError(
                f"{dataframe_name}.{column} contains {missing_count} null values."
            )


def validate_unique(df, column, dataframe_name):
    duplicate_count = df[column].duplicated().sum()
    if duplicate_count > 0:
        raise ValueError(
            f"{dataframe_name}.{column} contains {duplicate_count} duplicate values."
        )


def validate_foreign_key(df, column, reference_df, reference_column, dataframe_name):
    valid_ids = set(reference_df[reference_column].dropna())
    invalid_ids = (
        df.loc[
            df[column].notna() & ~df[column].isin(valid_ids),
            column
        ].unique()
    )
    if len(invalid_ids) > 0:
        raise ValueError(
            f"{dataframe_name}.{column} contains invalid references: "
            f"{list(invalid_ids[:5])}"
        )


def validate_non_negative(df, columns, dataframe_name):
    for column in columns:
        negative_count = (df[column] < 0).sum()
        if negative_count > 0:
            raise ValueError(
                f"{dataframe_name}.{column} contains {negative_count} negative values."
            )


ID_FORMAT_PATTERNS = {
    "branch_id":        re.compile(r"^BR\d{8}$"),
    "advisor_id":       re.compile(r"^ADV\d{8}$"),
    "security_id":      re.compile(r"^SEC\d{8}$"),
    "golden_client_id": re.compile(r"^GC\d{8}$"),
    "household_id":     re.compile(r"^HH\d{8}$"),
    "account_id":       re.compile(r"^ACCT\d{8}$"),
    "txn_id":           re.compile(r"^TXN\d{10}$"),
    "contact_id":       re.compile(r"^(CRM\d{8}|CRM_DUP-\d{8}|CRM_ORPHAN\d{8})$"),
    "interaction_id":   re.compile(r"^INT\d{10}$"),
    "customer_id":      re.compile(r"^CORE\d{8}$"),
}


def validate_id_formats(df, column, dataframe_name):
    """Assert every non-null value in `column` matches the expected ID format."""
    if column not in ID_FORMAT_PATTERNS or column not in df.columns:
        return
    pattern = ID_FORMAT_PATTERNS[column]
    values = df[column].dropna().astype(str)
    if values.empty:
        return
    bad = values[~values.str.match(pattern)]
    if len(bad) > 0:
        raise ValueError(
            f"{dataframe_name}.{column}: {len(bad)} values violate "
            f"format {pattern.pattern}. Samples: {bad.head(5).tolist()}"
        )