from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

DATA_DIR = Path("data/ml-20m")

NO_GENRES_LISTED = "(no genres listed)"

RATINGS_SCHEMA = StructType(
    [
        StructField("userId", IntegerType(), nullable=False),
        StructField("movieId", IntegerType(), nullable=False),
        StructField("rating", DoubleType(), nullable=True),
        StructField("timestamp", LongType(), nullable=True),
    ]
)

MOVIES_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType(), nullable=False),
        StructField("title", StringType(), nullable=True),
        StructField("genres", StringType(), nullable=True),
    ]
)

TAGS_SCHEMA = StructType(
    [
        StructField("userId", IntegerType(), nullable=False),
        StructField("movieId", IntegerType(), nullable=False),
        StructField("tag", StringType(), nullable=True),
        StructField("timestamp", LongType(), nullable=True),
    ]
)

def read_movielens_csv(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(str(path))
    )


def load_ratings(spark: SparkSession, data_dir: Path) -> DataFrame:
    return read_movielens_csv(spark, data_dir / "ratings.csv", RATINGS_SCHEMA)


def load_movies(spark: SparkSession, data_dir: Path) -> DataFrame:
    return read_movielens_csv(spark, data_dir / "movies.csv", MOVIES_SCHEMA)


def load_tags(spark: SparkSession, data_dir: Path) -> DataFrame:
    return read_movielens_csv(spark, data_dir / "tags.csv", TAGS_SCHEMA)


def top_per_group(
    counts: DataFrame,
    group_col: str,
    count_col: str,
    tiebreak_col: str,
) -> DataFrame:
    ranked = Window.partitionBy(group_col).orderBy(
        F.col(count_col).desc(), F.col(tiebreak_col).asc()
    )
    return (
        counts.withColumn("_rank", F.row_number().over(ranked))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def most_common_tag_per_title(tags: DataFrame, movies: DataFrame) -> DataFrame:
    normalised = tags.select(
        "movieId", 
        F.lower(F.trim(F.col("tag"))).alias("tag")
    ).filter(F.col("tag").isNotNull() & (F.length("tag") > 0))

    titled = normalised.join(
        F.broadcast(movies.select("movieId", "title")), on="movieId", how="inner"
    )

    counts = titled.groupBy("title", "tag").agg(F.count("*").alias("tag_count"))

    return (
        top_per_group(counts, "title", "tag_count", "tag")
        .select("title", F.col("tag").alias("top_tag"), "tag_count")
        .orderBy(F.col("tag_count").desc(), F.col("title").asc())
    )

def most_common_genre_per_user(ratings: DataFrame, movies: DataFrame) -> DataFrame:
    movie_genres = movies.select(
        "movieId", F.explode(F.split(F.col("genres"), r"\|")).alias("genre")
    ).filter(F.col("genre").isNotNull() & (F.col("genre") != NO_GENRES_LISTED))

    counts = (
        ratings.select("userId", "movieId")
        .join(F.broadcast(movie_genres), on="movieId", how="inner")
        .groupBy("userId", "genre")
        .agg(F.count(F.lit(1)).alias("rating_count"))
    )

    return (
        top_per_group(counts, "userId", "rating_count", "genre")
        .select("userId", F.col("genre").alias("top_genre"), "rating_count")
        .orderBy(F.col("rating_count").desc(), F.col("genre").asc())
    )


def build_session() -> SparkSession:
  
    spark = (
        SparkSession.builder.appName("movielens-20m")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.shuffle.partitions", 32)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )

    # At JVM exit Spark deletes its temp dir
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.spark.util.ShutdownHookManager",
        jvm.org.apache.logging.log4j.Level.OFF,
    )

    return spark


def main() -> int:
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        movies = load_movies(spark, DATA_DIR)
        movies.cache()

        tags = load_tags(spark, DATA_DIR)
        ratings = load_ratings(spark, DATA_DIR)

        most_common_tag_per_title(tags, movies).show(20, truncate=False)
        most_common_genre_per_user(ratings, movies).show(20, truncate=False)

        movies.unpersist()
    finally:
        spark.stop()

    return 0


if __name__ == "__main__":
    sys.exit(main())
