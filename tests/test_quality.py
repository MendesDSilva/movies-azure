from datetime import datetime

import pytest
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

from movies_pipeline.quality import DataQualityError, validate_silver


SCHEMA = StructType([
    StructField("movie_key", StringType(), True),
    StructField("title", StringType(), True),
    StructField("release_year", IntegerType(), True),
    StructField("runtime_minutes", IntegerType(), True),
    StructField("rating", DoubleType(), True),
    StructField("number_of_ratings", LongType(), True),
    StructField("budget_usd", LongType(), True),
    StructField("gross_us_canada_usd", LongType(), True),
    StructField("gross_worldwide_usd", LongType(), True),
    StructField("arquivo_origem", StringType(), True),
    StructField("data_hora_ingestao", TimestampType(), True),
])


def test_quality_accepts_valid_data(spark):
    df = spark.createDataFrame(
        [("a", "Film", 2020, 120, 8.0, 1000, 10, 20, 30, "source", datetime.now())],
        SCHEMA,
    )
    assert all(result.passed for result in validate_silver(df))


def test_quality_rejects_duplicate_key(spark):
    row = ("a", "Film", 2020, 120, 8.0, 1000, 10, 20, 30, "source", datetime.now())
    df = spark.createDataFrame([row, row], SCHEMA)
    with pytest.raises(DataQualityError, match="technical_key_unique"):
        validate_silver(df)


def test_quality_rejects_domains(spark):
    df = spark.createDataFrame(
        [("a", "Film", 1800, -1, 11.0, -2, 10, 20, 30, "source", datetime.now())],
        SCHEMA,
    )
    with pytest.raises(DataQualityError, match="rating_domain_0_10"):
        validate_silver(df)

