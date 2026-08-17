"""Validações reutilizáveis com falha rápida para regras críticas."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType


class DataQualityError(RuntimeError):
    """Falha crítica de qualidade."""


@dataclass(frozen=True)
class QualityResult:
    name: str
    passed: bool
    actual: object
    expected: object


EXPECTED_TYPES = {
    "movie_key": StringType,
    "release_year": IntegerType,
    "runtime_minutes": IntegerType,
    "rating": DoubleType,
    "number_of_ratings": LongType,
    "budget_usd": LongType,
    "gross_us_canada_usd": LongType,
    "gross_worldwide_usd": LongType,
}


def validate_silver(df: DataFrame) -> list[QualityResult]:
    results: list[QualityResult] = []
    count = df.count()
    results.append(QualityResult("dataset_not_empty", count > 0, count, "> 0"))

    required = {"movie_key", "title", "release_year", "arquivo_origem", "data_hora_ingestao"}
    missing = sorted(required - set(df.columns))
    results.append(QualityResult("required_columns", not missing, missing, []))
    if missing:
        _raise_if_failed(results)

    null_keys = df.filter(F.col("movie_key").isNull()).count()
    results.append(QualityResult("technical_key_not_null", null_keys == 0, null_keys, 0))

    distinct_keys = df.select("movie_key").distinct().count()
    duplicate_keys = count - distinct_keys
    results.append(QualityResult("technical_key_unique", duplicate_keys == 0, duplicate_keys, 0))
    results.append(QualityResult("duplicates", duplicate_keys == 0, duplicate_keys, 0))

    fields = {field.name: field.dataType for field in df.schema.fields}
    invalid_types = {
        name: type(fields.get(name)).__name__
        for name, expected in EXPECTED_TYPES.items()
        if name not in fields or not isinstance(fields[name], expected)
    }
    results.append(QualityResult("expected_types", not invalid_types, invalid_types, {}))

    invalid_rating = df.filter(~F.col("rating").between(0.0, 10.0) & F.col("rating").isNotNull()).count()
    results.append(QualityResult("rating_domain_0_10", invalid_rating == 0, invalid_rating, 0))
    invalid_year = df.filter(
        (~F.col("release_year").between(1888, 2100)) & F.col("release_year").isNotNull()
    ).count()
    results.append(QualityResult("release_year_domain", invalid_year == 0, invalid_year, 0))
    invalid_runtime = df.filter((F.col("runtime_minutes") <= 0) & F.col("runtime_minutes").isNotNull()).count()
    results.append(QualityResult("runtime_positive", invalid_runtime == 0, invalid_runtime, 0))
    invalid_counts = df.filter((F.col("number_of_ratings") < 0) & F.col("number_of_ratings").isNotNull()).count()
    results.append(QualityResult("number_of_ratings_non_negative", invalid_counts == 0, invalid_counts, 0))

    _raise_if_failed(results)
    return results


def _raise_if_failed(results: list[QualityResult]) -> None:
    failed = [result for result in results if not result.passed]
    if failed:
        details = "; ".join(f"{r.name}: atual={r.actual}, esperado={r.expected}" for r in failed)
        raise DataQualityError(details)

