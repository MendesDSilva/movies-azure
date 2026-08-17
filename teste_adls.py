import os

from pyspark.sql import SparkSession


# ============================================================
# CONFIGURAÇÕES
# ============================================================

STORAGE_ACCOUNT = "armengdados"

SOURCE_PATH = (
    "abfss://movies@armengdados.dfs.core.windows.net/"
    "projetomovies/data/IMDbMovies.csv"
)

TEST_WRITE_PATH = (
    "abfss://movies@armengdados.dfs.core.windows.net/"
    "projetomovies/teste_write/"
)


# ============================================================
# CRIAÇÃO DA SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("teste-adls")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-azure:3.5.0",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# CONFIGURAÇÃO OAUTH / SERVICE PRINCIPAL
# ============================================================

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set(
    f"fs.azure.account.auth.type."
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net",
    "OAuth",
)

hadoop_conf.set(
    f"fs.azure.account.oauth.provider.type."
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)

hadoop_conf.set(
    f"fs.azure.account.oauth2.client.id."
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net",
    os.environ["AZURE_CLIENT_ID"],
)

hadoop_conf.set(
    f"fs.azure.account.oauth2.client.secret."
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net",
    os.environ["AZURE_CLIENT_SECRET"],
)

hadoop_conf.set(
    f"fs.azure.account.oauth2.client.endpoint."
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net",
    (
        "https://login.microsoftonline.com/"
        f"{os.environ['AZURE_TENANT_ID']}/oauth2/token"
    ),
)


try:
    # ========================================================
    # TESTE 1 - LEITURA DO CSV NO ADLS
    # ========================================================

    print("\n" + "=" * 60)
    print("TESTE 1 - LEITURA DO CSV NO ADLS")
    print("=" * 60)

    print("\nArquivo:")
    print(SOURCE_PATH)

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(SOURCE_PATH)
    )

    print("\n=== SCHEMA ===")
    df.printSchema()

    print("\n=== AMOSTRA ===")
    df.show(10, truncate=False)

    quantidade_linhas = df.count()

    print("\nQuantidade de linhas:", quantidade_linhas)

    print("\nLEITURA DO CSV: OK")


    # ========================================================
    # TESTE 2 - ESCRITA DE PARQUET NO ADLS
    # ========================================================

    print("\n" + "=" * 60)
    print("TESTE 2 - ESCRITA DE PARQUET NO ADLS")
    print("=" * 60)

    print("\nDestino:")
    print(TEST_WRITE_PATH)

    (
        df.limit(10)
        .write
        .mode("overwrite")
        .parquet(TEST_WRITE_PATH)
    )

    print("\nPARQUET GRAVADO COM SUCESSO")
    print("ESCRITA NO ADLS: OK")


    # ========================================================
    # TESTE 3 - LEITURA DO PARQUET GRAVADO
    # ========================================================

    print("\n" + "=" * 60)
    print("TESTE 3 - LEITURA DO PARQUET GRAVADO")
    print("=" * 60)

    df_teste = spark.read.parquet(TEST_WRITE_PATH)

    print("\n=== SCHEMA DO PARQUET ===")
    df_teste.printSchema()

    print("\n=== DADOS DO PARQUET ===")
    df_teste.show(10, truncate=False)

    quantidade_teste = df_teste.count()

    print("\nRegistros gravados e relidos:", quantidade_teste)

    if quantidade_teste == 10:
        print("\nVALIDAÇÃO DO PARQUET: OK")
    else:
        raise ValueError(
            f"Esperados 10 registros, mas foram encontrados "
            f"{quantidade_teste}."
        )


    # ========================================================
    # RESULTADO FINAL
    # ========================================================

    print("\n" + "=" * 60)
    print("TODOS OS TESTES CONCLUÍDOS COM SUCESSO")
    print("=" * 60)

    print(
        """
ADLS -> PySpark             OK
CSV -> DataFrame Spark      OK
PySpark -> ADLS             OK
DataFrame -> Parquet        OK
Parquet -> DataFrame        OK
OAuth / Service Principal  OK
ABFSS                      OK
"""
    )


except Exception as error:
    print("\n" + "=" * 60)
    print("ERRO DURANTE O TESTE")
    print("=" * 60)

    print(type(error).__name__)
    print(error)

    raise


finally:
    # ========================================================
    # ENCERRAMENTO
    # ========================================================

    spark.stop()
    print("\nSpark encerrado.")