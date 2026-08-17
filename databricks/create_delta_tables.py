"""Referência manual: copia Gold Parquet para Delta sem transformar dados.

Execute somente depois que o pipeline PySpark externo terminar. O catálogo e o
schema ``movies.gold`` devem existir e o cluster deve ter acesso ao ADLS.
"""

GOLD_ROOT = "abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold"

TABLES = {
    "dim_movie": "dim_movie",
    "dim_genre": "dim_genre",
    "bridge_movie_genre": "bridge_movie_genre",
    "mart_movies_by_year": "marts/mart_movies_by_year",
    "mart_rating_by_genre": "marts/mart_rating_by_genre",
}

for table_name, relative_path in TABLES.items():
    gold_df = spark.read.parquet(f"{GOLD_ROOT}/{relative_path}/")  # noqa: F821
    (
        gold_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"movies.gold.{table_name}")
    )

