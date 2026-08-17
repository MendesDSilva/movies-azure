"""Criação centralizada da SparkSession e configuração OAuth do ABFS."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from .config import PipelineConfig

AZURE_ENV_VARS = ("AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET", "AZURE_TENANT_ID")


def missing_azure_environment() -> list[str]:
    return [name for name in AZURE_ENV_VARS if not os.environ.get(name)]


def create_spark_session(config: PipelineConfig) -> SparkSession:
    missing = missing_azure_environment()
    if missing:
        raise EnvironmentError(
            "Variáveis de autenticação Azure ausentes: " + ", ".join(missing)
        )

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("movies-azure-medallion-pipeline")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.5.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    account_host = f"{config.azure['storage_account']}.dfs.core.windows.net"
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    prefix = f"fs.azure.account"
    hadoop.set(f"{prefix}.auth.type.{account_host}", "OAuth")
    hadoop.set(
        f"{prefix}.oauth.provider.type.{account_host}",
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    )
    hadoop.set(f"{prefix}.oauth2.client.id.{account_host}", os.environ["AZURE_CLIENT_ID"])
    hadoop.set(
        f"{prefix}.oauth2.client.secret.{account_host}",
        os.environ["AZURE_CLIENT_SECRET"],
    )
    hadoop.set(
        f"{prefix}.oauth2.client.endpoint.{account_host}",
        "https://login.microsoftonline.com/"
        f"{os.environ['AZURE_TENANT_ID']}/oauth2/token",
    )
    return spark

