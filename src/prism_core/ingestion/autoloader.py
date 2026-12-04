from pyspark.sql import DataFrame


def create_autoloader_stream(
    spark,
    dataset_name,
    source_path,
    schema_location 
):
    """
    Create an Auto Loader streaming DataFrame for one Parquet dataset.

    Auto Loader discovers existing files on the initial run and
    newly arriving files on subsequent runs.
    
    :param spark: spark session
    :param dataset_name: this is the name of the dataset
    :param source_path: this is the source path to the dataset file
    :param schema_location: stores inferred schema of source data and tracks schema changes over time
    """

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.includeExistingFiles", "true")
        .load(source_path)
    )
