"""Normalização tipada da Bronze com funções nativas Spark."""

from __future__ import annotations

import re
import unicodedata

from pyspark.sql import Column, DataFrame, functions as F

METADATA_COLUMNS = {"arquivo_origem", "data_hora_ingestao", "pipeline_run_id"}


def snake_case(name: str) -> str:
    normalized = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9]+", "_", normalized)).strip("_").lower()


def _clean_string(column: Column) -> Column:
    trimmed = F.trim(column)
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def parse_runtime_minutes(column: Column) -> Column:
    hours = F.regexp_extract(column, r"(?i)(\d+)\s*h", 1).try_cast("int")
    minutes = F.regexp_extract(column, r"(?i)(\d+)\s*m", 1).try_cast("int")
    plain = F.regexp_extract(column, r"^\s*(\d+)\s*$", 1).try_cast("int")
    return (
        F.when(column.rlike(r"(?i)\d+\s*h"), F.coalesce(hours, F.lit(0)) * 60 + F.coalesce(minutes, F.lit(0)))
        .when(column.rlike(r"(?i)\d+\s*m"), minutes)
        .otherwise(plain)
    )


def parse_rating(column: Column) -> Column:
    return F.regexp_extract(column, r"(\d+(?:\.\d+)?)", 1).try_cast("double")


def parse_compact_count(column: Column) -> Column:
    number = F.regexp_extract(F.upper(column), r"([0-9]+(?:\.[0-9]+)?)", 1).try_cast("double")
    multiplier = (
        F.when(F.upper(column).rlike(r"K\s*$"), F.lit(1_000))
        .when(F.upper(column).rlike(r"M\s*$"), F.lit(1_000_000))
        .when(F.upper(column).rlike(r"B\s*$"), F.lit(1_000_000_000))
        .otherwise(F.lit(1))
    )
    return F.round(number * multiplier).cast("long")


def parse_money(column: Column) -> Column:
    amount = F.regexp_extract(column, r"\$\s*([0-9][0-9,]*)", 1)
    return F.regexp_replace(amount, ",", "").try_cast("long")


def parse_opening_weekend_date(column: Column) -> Column:
    date_text = F.regexp_extract(column, r"([A-Za-z]{3}\s+\d{1,2},\s+\d{4})", 1)
    return F.try_to_timestamp(date_text, F.lit("MMM d, yyyy")).cast("date")


def transform_silver(bronze: DataFrame) -> tuple[DataFrame, int]:
    renamed = bronze.select(*(F.col(c).alias(snake_case(c)) for c in bronze.columns))
    strings_cleaned = renamed.select(
        *(
            F.col(c)
            if c in {snake_case(m) for m in METADATA_COLUMNS}
            else _clean_string(F.col(c)).alias(c)
            for c in renamed.columns
        )
    )

    typed = (
        strings_cleaned.withColumn("runtime_minutes", parse_runtime_minutes(F.col("runtime")))
        .withColumn("release_year", F.col("release_year").try_cast("int"))
        .withColumn("rating", parse_rating(F.col("rating")))
        .withColumn("number_of_ratings", parse_compact_count(F.col("number_of_ratings")))
        .withColumn("budget_usd", parse_money(F.col("budget")))
        .withColumn("gross_us_canada_usd", parse_money(F.col("gross_in_us_canada")))
        .withColumn("gross_worldwide_usd", parse_money(F.col("gross_worldwide")))
        .withColumn(
            "opening_weekend_gross_us_canada_usd",
            parse_money(F.col("opening_weekend_gross_in_us_canada")),
        )
        .withColumn(
            "opening_weekend_date",
            parse_opening_weekend_date(F.col("opening_weekend_gross_in_us_canada")),
        )
        .drop(
            "runtime",
            "budget",
            "gross_in_us_canada",
            "gross_worldwide",
            "opening_weekend_gross_in_us_canada",
        )
    )

    business_columns = sorted(c for c in typed.columns if c not in METADATA_COLUMNS)
    canonical = [F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in business_columns]
    with_key = typed.withColumn("movie_key", F.sha2(F.concat_ws("||", *canonical), 256))
    before = with_key.count()
    deduplicated = with_key.dropDuplicates(["movie_key"])
    removed = before - deduplicated.count()
    return deduplicated, removed


def write_silver(df: DataFrame, path: str) -> None:
    df.write.mode("overwrite").parquet(path)
