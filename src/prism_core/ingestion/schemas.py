from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    DoubleType,
    BooleanType,
    TimestampNTZType,
)


# this maps the source data types to their corresponding Spark types
DATA_TYPES = {
    "string": StringType(),
    "date": DateType(),
    "double": DoubleType(),
    "boolean": BooleanType(),
    "timestamp_ntz": TimestampNTZType(),
}


def build_schema(columns):
    """
    Builds a Spark StructType from a list of (column_name, data_type) pairs.
    Source columns are nullable to preserve the original Parquet schema.
    """

    return StructType([
        StructField(name, DATA_TYPES[data_type], nullable=True)
        for name, data_type in columns
    ])

# Expected schemas based on the actual generated Parquet files
# the schemas were printed in notebooks/bronze_ingestion.ipynb code
BRONZE_SCHEMAS = {
    "crm_contact": build_schema([
        ("contact_id", "string"),
        ("first_name", "string"),
        ("middle_name", "string"),
        ("last_name", "string"),
        ("dob", "string"),
        ("email", "string"),
        ("phone", "string"),
        ("address_line1", "string"),
        ("city", "string"),
        ("state", "string"),
        ("zip", "string"),
        ("segment", "string"),
        ("advisor_id", "string"),
        ("created_at", "timestamp_ntz"),
        ("updated_at", "timestamp_ntz"),
    ]),

    "crm_interaction": build_schema([
        ("interaction_id", "string"),
        ("contact_id", "string"),
        ("interaction_type", "string"),
        ("channel", "string"),
        ("interaction_date", "date"),
        ("sentiment", "string"),
        ("is_complaint", "boolean"),
        ("case_status", "string"),
        ("notes", "string"),
    ]),

    "acct_customer": build_schema([
        ("customer_id", "string"),
        ("full_name", "string"),
        ("dob", "date"),
        ("tax_id_hash", "string"),
        ("email", "string"),
        ("mobile", "string"),
        ("mailing_address", "string"),
        ("city", "string"),
        ("state", "string"),
        ("zip", "string"),
        ("kyc_status", "string"),
        ("risk_profile", "string"),
        ("onboarding_date", "date"),
        ("updated_at", "timestamp_ntz"),
    ]),

    "acct_account": build_schema([
        ("account_id", "string"),
        ("account_type", "string"),
        ("product", "string"),
        ("open_date", "date"),
        ("status", "string"),
        ("currency", "string"),
        ("advisor_id", "string"),
    ]),

    "acct_account_owner": build_schema([
        ("account_id", "string"),
        ("ownership_role", "string"),
        ("customer_id", "string"),
    ]),

    "cust_holding_snapshot": build_schema([
        ("snapshot_date", "date"),
        ("account_id", "string"),
        ("security_id", "string"),
        ("quantity", "double"),
        ("price", "double"),
        ("market_value", "double"),
        ("cost_basis", "double"),
    ]),

    "cust_security_master": build_schema([
        ("security_id", "string"),
        ("ticker", "string"),
        ("cusip", "string"),
        ("security_name", "string"),
        ("asset_class", "string"),
        ("sector", "string"),
        ("currency", "string"),
    ]),

    "txn_ledger": build_schema([
        ("txn_id", "string"),
        ("account_id", "string"),
        ("trade_date", "date"),
        ("settle_date", "date"),
        ("txn_type", "string"),
        ("security_id", "string"),
        ("quantity", "double"),
        ("amount", "double"),
        ("channel", "string"),
    ]),

    "ref_advisor": build_schema([
        ("advisor_id", "string"),
        ("first_name", "string"),
        ("last_name", "string"),
        ("email", "string"),
        ("branch_id", "string"),
        ("hire_date", "date"),
        ("employment_status", "string"),
    ]),

    "ref_branch": build_schema([
        ("branch_id", "string"),
        ("branch_name", "string"),
        ("city", "string"),
        ("state", "string"),
        ("zip_code", "string"),
    ]),
}

def get_bronze_schema(dataset_name):
    """Return the expected Bronze schema for a source dataset"""
    if dataset_name not in BRONZE_SCHEMAS:
        raise ValueError(
            f"No Bronze schema is defined for dataset: {dataset_name}"
        )

    return BRONZE_SCHEMAS[dataset_name]



def validate_source_schema(df, dataset_name):
    """
    Validate incoming source columns and data types against
    the expected Bronze schema.

    Column order and nullability are not enforced.
    
    :param df: the Spark dataFrame containing the Parquet data that Autoloader has read
    :param dataset_name: the name of the dataset currently being processed, such as "crm_contact" or "acct_customer"
    """

    expected_schema = get_bronze_schema(dataset_name)

    expected_fields = {
        field.name: field.dataType
        for field in expected_schema.fields
    }

    # this is the actual parquet file being processed
    actual_fields = {
        field.name: field.dataType
        for field in df.schema.fields
    }

    # Exclude Auto Loader's rescued-data column from source-schema comparison.
    # The column remains in the original DataFrame.
    comparable_fields = {
        name: field
        for name, field in actual_fields.items()
        if name != "_rescued_data"
    }

    missing_columns = set(expected_fields) - set(comparable_fields)
    unexpected_columns = set(comparable_fields) - set(expected_fields)

    # for each 
    type_mismatches = {
        name: {
            "expected": str(expected_fields[name]),
            "actual": str(comparable_fields[name])
        }
        for name in expected_fields.keys() & comparable_fields.keys()
        if expected_fields[name] != comparable_fields[name] # checks if the fields assigned to the col names are different to identify type mismatches
    }

    # missing columns or unexpected columns or type mismatches exist then raise an error.
    if missing_columns or unexpected_columns or type_mismatches:
        raise ValueError(
            f"Schema validation failed for {dataset_name}. "
            f"Missing columns: {sorted(missing_columns)}. "
            f"Unexpected columns: {sorted(unexpected_columns)}. "
            f"Type mismatches: {type_mismatches}"
        )

    return True





