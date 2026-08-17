from pyspark.sql.types import *

from movies_pipeline.gold import build_gold


def test_gold_dimensions_bridge_and_marts(spark):
    schema = StructType([
        StructField("movie_key", StringType()), StructField("title", StringType()),
        StructField("summary", StringType()), StructField("director", StringType()),
        StructField("writer", StringType()), StructField("main_genres", StringType()),
        StructField("motion_picture_rating", StringType()), StructField("runtime_minutes", IntegerType()),
        StructField("release_year", IntegerType()), StructField("rating", DoubleType()),
        StructField("number_of_ratings", LongType()), StructField("budget_usd", LongType()),
        StructField("gross_us_canada_usd", LongType()), StructField("gross_worldwide_usd", LongType()),
        StructField("opening_weekend_gross_us_canada_usd", LongType()),
        StructField("opening_weekend_date", DateType()),
    ])
    rows = [
        ("m1", "A", None, "D", "W", "Drama, Action", "R", 100, 2020, 8.0, 100, 1, 2, 3, 1, None),
        ("m2", "B", None, "D", "W", "Drama", "PG", 120, 2020, 6.0, 300, 2, 3, 4, 1, None),
    ]
    tables = build_gold(spark.createDataFrame(rows, schema))
    assert tables["dim_movie"].count() == 2
    assert tables["dim_genre"].count() == 2
    assert tables["bridge_movie_genre"].count() == 3
    year = tables["marts/mart_movies_by_year"].first()
    assert year.movie_count == 2
    drama = tables["marts/mart_rating_by_genre"].filter("genre_name = 'Drama'").first()
    assert drama.movie_count == 2
    assert drama.weighted_average_rating == 6.5

