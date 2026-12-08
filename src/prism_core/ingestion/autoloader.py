from pyspark.sql import DataFrame


def create_autoloader_stream(
    spark,
    dataset_name,
    source_path,
    schema_location,
    file_name_pattern
):
    """
    Create an Auto Loader streaming DataFrame for one Parquet dataset.

    Only files matching file_name_pattern are eligible for ingestion.
    This keeps ingestion aligned with the generation run selected
    during pre-ingestion validation.

    :param spark: Spark session
    :param dataset_name: Name of the dataset
    :param source_path: Dataset landing directory
    :param schema_location: Location for inferred schema and schema changes
    :param file_name_pattern: Glob pattern selecting the current generation run
    """

    if not file_name_pattern:
        raise ValueError(
            f"A file-name pattern is required for dataset '{dataset_name}'."
        )

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", file_name_pattern)
        .load(source_path)
    )

