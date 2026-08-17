"""Perfil observável da fonte antes de qualquer transformação."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F


@dataclass(frozen=True)
class SourceProfile:
    row_count: int
    columns: list[str]
    null_counts: dict[str, int]
    exact_duplicate_count: int
    multivalue_candidates: dict[str, int]
    sample_values: dict[str, list[str]]


def profile_source(df: DataFrame) -> SourceProfile:
    row_count = df.count()
    null_exprs = [
        F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).cast("long").alias(c)
        for c in df.columns
    ]
    null_counts = df.agg(*null_exprs).first().asDict()
    duplicate_count = row_count - df.dropDuplicates().count()
    candidates = [c for c in ("Director", "Writer", "Main Genres") if c in df.columns]
    multivalue = {
        c: df.filter(F.col(c).contains(",")).count()
        for c in candidates
    }
    samples = {
        c: [row[c] for row in df.select(c).where(F.col(c).isNotNull()).distinct().limit(3).collect()]
        for c in df.columns
    }
    return SourceProfile(row_count, df.columns, null_counts, duplicate_count, multivalue, samples)
