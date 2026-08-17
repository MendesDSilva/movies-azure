"""Ingestão Bronze sem tratamento semântico."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F

from .config import PipelineConfig


def read_source(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    source_options = config.pipeline["source"]
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("delimiter", source_options["delimiter"])
        .option("encoding", source_options["encoding"])
        .option("multiLine", source_options["multiline"])
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(config.paths["source"])
    )


def build_bronze(source: DataFrame, source_path: str, pipeline_run_id: str) -> DataFrame:
    return (
        source.withColumn("arquivo_origem", F.lit(source_path))
        .withColumn("data_hora_ingestao", F.current_timestamp())
        .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    )


def write_bronze(df: DataFrame, path: str) -> None:
    df.write.mode("overwrite").parquet(path)

