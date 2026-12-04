from prism_core.ingestion.schemas import (
    SUPPORTED_SOURCE_TYPES,
    RESERVED_COLUMNS,
    RESCUED_COLUMN,
)


from prism_core.ingestion.schema_registry import (
    get_registered_schema,
)


def validate_source_schema(df, dataset_name, spark, config):
    """
    Validate an incoming source schema against the schema registry.

    New columns are accepted.
    Missing columns are reported as removals.
    Existing column type changes are rejected.

    This function does not update the registry. 
    Registry updates happen after a successful Bronze write.

    :param df: Incoming Spark DataFrame from Auto Loader.
    :param dataset_name: Dataset currently being processed.
    :param spark: Active Spark session.
    :param config: Project configuration dictionary.

    :return: Dictionary describing detected schema changes.
    """

    # every field besides the _rescued_data column
    fields = [
        field
        for field in df.schema.fields
        if field.name != RESCUED_COLUMN
    ]

    # 1. Ensure the source contains columns and if not, throw an error.
    if not fields:
        raise ValueError(
            f"{dataset_name}: Source DataFrame contains no valid columns."
        )

    # 2. check if reserved audit columns exist and if they do store as reserved_columns
    reserved_columns = {
        field.name
        for field in fields
        if field.name.lower() in RESERVED_COLUMNS
    }

    # throw an error to prevent a source dataset from using 
    # column names that are reservd for ingestion pipeline    
    # don't want to overwrite the previously created audit columns
    if reserved_columns:
        raise ValueError(
            f"{dataset_name}: Source contains reserved audit columns: "
            f"{sorted(reserved_columns)}"
        )

    # 3. Check for duplicate column names and ignoring case
    column_names = [field.name.lower() for field in fields]

    # if there are any duplicate columns, then raise an error
    if len(column_names) != len(set(column_names)):
        raise ValueError(
            f"{dataset_name}: Duplicate column names detected."
        )

    # 4. Validate all incoming data types
    unsupported_types = {
        field.name: field.dataType.simpleString()
        for field in fields
        if not isinstance(field.dataType, SUPPORTED_SOURCE_TYPES)
    }

    # if there are any unsupported data types, throw an error
    if unsupported_types:
        raise TypeError(
            f"{dataset_name}: Unsupported source data types: "
            f"{unsupported_types}"
        )

    # 5. Retrieve the previously registered schema
    registered_schema = get_registered_schema(
        spark=spark,
        config=config,
        dataset_name=dataset_name,
    )

    # gets and stores current incoming column names and types in actual_schema
    # fields is extracted from the df (dataframe)
    actual_schema = {
        field.name: field.dataType.simpleString()
        for field in fields
    }

    # Get the column names from the registered and incoming schemas.
    registered_columns = set(registered_schema)
    actual_columns = set(actual_schema)

    # 6. Identify newly introduced columns and save as added_columns
    added_columns = actual_columns - registered_columns

    # 7. Identify previously registered columns that disappeared
    # check if column is active and isn't in the provided dataframe fields (actual_schema)
    removed_columns = {
        column_name
        for column_name, details in registered_schema.items()
        if details["is_active"] and column_name not in actual_columns
    }

    # 8. Detect changes to existing column types
    # if the data type of registered column_name is not equal to actual_schema column_name,
    # for every column_name in registered_columns and actual_columns
    # then add column_name's previous_type and new_type to type_changes
    type_changes = {
        column_name: {
            "previous_type": registered_schema[column_name]["data_type"],
            "new_type": actual_schema[column_name],
        }
        for column_name in registered_columns & actual_columns
        if (
            registered_schema[column_name]["data_type"]
            != actual_schema[column_name]
        )
    }

    # if there are type changes raise an error
    if type_changes:
        raise TypeError(
            f"{dataset_name}: Existing column type changes detected: "
            f"{type_changes}"
        )

    # Identify columns that exist in both schemas but were previously marked inactive in the registry
    # and have returned in actual_columns

    # save all the re-activated columns here if column_name is in registered_columns and 
    # actual_columns and is not active (is_active = false) in registered_columns 
    
    reactivated_columns = {
        column_name
        for column_name in registered_columns & actual_columns
        if not registered_schema[column_name]["is_active"]
    }

    # 10. Return the schema change report
    return {
        "dataset_name": dataset_name,
        "is_initial_schema": len(registered_schema) == 0,
        "added_columns": sorted(added_columns),
        "removed_columns": sorted(removed_columns),
        "reactivated_columns": sorted(reactivated_columns),
        "type_changes": type_changes,
        "is_valid": True,
    }
