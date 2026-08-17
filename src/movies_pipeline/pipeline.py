"""CLI: Source -> Bronze -> Silver -> Quality -> Gold Parquet -> fim."""

from __future__ import annotations

import argparse
import uuid
from pathlib import Path

from .bronze import build_bronze, read_source, write_bronze
from .config import load_config
from .gold import build_gold, write_gold
from .logger import get_logger
from .profile import profile_source
from .quality import validate_silver
from .silver import transform_silver, write_silver
from .spark import create_spark_session


def run(config_path: str | Path) -> None:
    logger = get_logger()
    config = load_config(config_path)
    spark = create_spark_session(config)
    run_id = str(uuid.uuid4())
    try:
        logger.info("Arquivo fonte: %s", config.paths["source"])
        source = read_source(spark, config).cache()
        expected = config.pipeline["expected_columns"]
        if source.columns != expected:
            raise ValueError(f"Schema de entrada divergente. Atual={source.columns}; esperado={expected}")
        profile = profile_source(source)
        logger.info("Perfil: linhas=%d colunas=%s", profile.row_count, profile.columns)
        logger.info("Perfil: nulos=%s", profile.null_counts)
        logger.info("Perfil: duplicados_exatos=%d", profile.exact_duplicate_count)
        logger.info("Perfil: candidatos_multivalorados=%s", profile.multivalue_candidates)
        logger.info("Perfil: exemplos_por_coluna=%s", profile.sample_values)

        bronze = build_bronze(source, config.paths["source"], run_id)
        write_bronze(bronze, config.paths["bronze"])
        bronze_count = bronze.count()
        logger.info("Bronze: linhas=%d caminho=%s", bronze_count, config.paths["bronze"])

        bronze_from_storage = spark.read.parquet(config.paths["bronze"])
        silver, removed = transform_silver(bronze_from_storage)
        write_silver(silver, config.paths["silver"])
        silver_count = silver.count()
        logger.info("Silver: linhas=%d duplicados_removidos=%d caminho=%s", silver_count, removed, config.paths["silver"])

        silver_from_storage = spark.read.parquet(config.paths["silver"])
        for result in validate_silver(silver_from_storage):
            logger.info("Qualidade: regra=%s passou=%s atual=%s", result.name, result.passed, result.actual)

        tables = build_gold(silver_from_storage)
        write_gold(tables, config.paths["gold"])
        for name, dataframe in tables.items():
            logger.info("Gold: tabela=%s linhas=%d caminho=%s%s/", name, dataframe.count(), config.paths["gold"], name)
        logger.info("PIPELINE FINALIZADO")
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/pipeline.yaml")
    args = parser.parse_args()
    run(args.config)


if __name__ == "__main__":
    main()
