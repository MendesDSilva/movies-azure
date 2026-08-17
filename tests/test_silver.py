from datetime import datetime

from pyspark.sql import functions as F

from movies_pipeline.silver import snake_case, transform_silver


def _bronze(spark):
    columns = [
        "Title", "Summary", "Director", "Writer", "Main Genres",
        "Motion Picture Rating", "Runtime", "Release Year", "Rating",
        "Number of Ratings", "Budget", "Gross in US & Canada", "Gross worldwide",
        "Opening Weekend Gross in US & Canada", "arquivo_origem",
        "data_hora_ingestao", "pipeline_run_id",
    ]
    row = (
        "  Movie A ", " ", " Jane Doe ", " John Doe ", "Drama, Action", "R",
        "2h 38m", "2020", "6.7/10", "38K", "$100,000,000 (estimated)",
        "$12,345", "$250,000,000", "$5,000,000 (Jun 13, 2020)",
        "source.csv", datetime(2026, 1, 1), "run-1",
    )
    return spark.createDataFrame([row, row], columns)


def test_snake_case():
    assert snake_case("Gross in US & Canada") == "gross_in_us_canada"
    assert snake_case("Título do Filme") == "titulo_do_filme"


def test_transform_parses_and_deduplicates(spark):
    silver, removed = transform_silver(_bronze(spark))
    row = silver.first()
    assert silver.count() == 1
    assert removed == 1
    assert row.title == "Movie A"
    assert row.summary is None
    assert row.runtime_minutes == 158
    assert row.release_year == 2020
    assert row.rating == 6.7
    assert row.number_of_ratings == 38_000
    assert row.budget_usd == 100_000_000
    assert row.gross_worldwide_usd == 250_000_000
    assert row.opening_weekend_gross_us_canada_usd == 5_000_000
    assert str(row.opening_weekend_date) == "2020-06-13"
    assert len(row.movie_key) == 64


def test_key_is_deterministic_across_ingestion_metadata(spark):
    first = _bronze(spark).limit(1)
    second = first.withColumn("pipeline_run_id", F.lit("run-2"))
    key1 = transform_silver(first)[0].first().movie_key
    key2 = transform_silver(second)[0].first().movie_key
    assert key1 == key2

