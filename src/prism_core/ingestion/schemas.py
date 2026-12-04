from pyspark.sql.types import (
    StringType,
    DateType,
    DoubleType,
    BooleanType,
    TimestampNTZType,
    IntegerType,
    LongType,
    TimestampType,
    FloatType,
    ShortType,
    DecimalType,
    BinaryType,
)


# Data types allowed in incoming source data.
SUPPORTED_SOURCE_TYPES = (
    StringType,
    DateType,
    DoubleType,
    BooleanType,
    TimestampNTZType,
    TimestampType,
    IntegerType,
    LongType,
    ShortType,
    FloatType,
    DecimalType,
    BinaryType,
)


# Columns reserved for ingestion metadata.
RESERVED_COLUMNS = {
    "_ingested_at",
    "_source_file",
    "_batch_id",
    "_record_hash",
}


# Auto Loader's rescued data column.
RESCUED_COLUMN = "_rescued_data"