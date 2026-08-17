"""Modelagem analítica Gold a partir exclusivamente da Silver."""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F


def build_gold(silver: DataFrame) -> dict[str, DataFrame]:
    movie_columns = [
        "movie_key", "title", "summary", "director", "writer", "motion_picture_rating",
        "runtime_minutes", "release_year", "rating", "number_of_ratings", "budget_usd",
        "gross_us_canada_usd", "gross_worldwide_usd",
        "opening_weekend_gross_us_canada_usd", "opening_weekend_date",
    ]
    dim_movie = silver.select(*(c for c in movie_columns if c in silver.columns))

    genre_tokens = (
        silver.select("movie_key", F.explode_outer(F.split(F.col("main_genres"), r"\s*,\s*")).alias("genre_name"))
        .withColumn("genre_name", F.trim("genre_name"))
        .filter(F.col("genre_name").isNotNull() & (F.col("genre_name") != ""))
        .dropDuplicates(["movie_key", "genre_name"])
    )
    dim_genre = (
        genre_tokens.select("genre_name").distinct()
        .withColumn("genre_key", F.sha2(F.lower("genre_name"), 256))
        .select("genre_key", "genre_name")
    )
    bridge_movie_genre = genre_tokens.join(dim_genre, "genre_name", "inner").select(
        "movie_key", "genre_key"
    )

    mart_movies_by_year = (
        dim_movie.filter(F.col("release_year").isNotNull())
        .groupBy("release_year")
        .agg(
            F.count("movie_key").alias("movie_count"),
            F.round(F.avg("rating"), 3).alias("average_rating"),
            F.sum("number_of_ratings").alias("total_number_of_ratings"),
            F.round(F.avg("runtime_minutes"), 2).alias("average_runtime_minutes"),
            F.sum("gross_worldwide_usd").alias("gross_worldwide_usd"),
        )
    )

    genre_facts = bridge_movie_genre.join(dim_movie, "movie_key", "inner")
    mart_rating_by_genre = (
        genre_facts.groupBy("genre_key")
        .agg(
            F.countDistinct("movie_key").alias("movie_count"),
            F.round(F.avg("rating"), 3).alias("average_rating"),
            F.sum("number_of_ratings").alias("total_number_of_ratings"),
            F.round(
                F.sum(F.col("rating") * F.col("number_of_ratings"))
                / F.sum(F.col("number_of_ratings")),
                3,
            ).alias("weighted_average_rating"),
        )
        .join(dim_genre, "genre_key", "inner")
        .select("genre_key", "genre_name", "movie_count", "average_rating", "weighted_average_rating", "total_number_of_ratings")
    )

    return {
        "dim_movie": dim_movie,
        "dim_genre": dim_genre,
        "bridge_movie_genre": bridge_movie_genre,
        "marts/mart_movies_by_year": mart_movies_by_year,
        "marts/mart_rating_by_genre": mart_rating_by_genre,
    }


def write_gold(tables: dict[str, DataFrame], root_path: str) -> None:
    root = root_path.rstrip("/")
    for name, dataframe in tables.items():
        dataframe.write.mode("overwrite").parquet(f"{root}/{name}/")

