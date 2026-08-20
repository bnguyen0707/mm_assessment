"""Unit tests for the two aggregations, on hand-built frames small enough to
reason about by eye. Run with `pytest -q`."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from movielens_analysis import (
    MOVIES_SCHEMA,
    RATINGS_SCHEMA,
    TAGS_SCHEMA,
    most_common_genre_per_user,
    most_common_tag_per_title,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("movielens-tests")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def movies(spark):
    return spark.createDataFrame(
        [
            (1, "Toy Story (1995)", "Adventure|Animation|Comedy"),
            (2, "Heat (1995)", "Action|Crime|Thriller"),
            (3, "Mystery Film (1999)", "(no genres listed)"),
        ],
        schema=MOVIES_SCHEMA,
    )


def rows_by(df, key):
    return {row[key]: row for row in df.collect()}


class TestMostCommonTagPerTitle:
    def test_counts_are_case_insensitive(self, spark, movies):
        tags = spark.createDataFrame(
            [
                (10, 1, "Pixar", 0),
                (11, 1, "pixar", 0),
                (12, 1, "PIXAR", 0),
                (13, 1, "animation", 0),
                (14, 1, "animation", 0),
            ],
            schema=TAGS_SCHEMA,
        )
        result = rows_by(most_common_tag_per_title(tags, movies), "title")

        # 3 spellings of pixar beat 2 of animation only once they are folded.
        assert result["Toy Story (1995)"]["top_tag"] == "pixar"
        assert result["Toy Story (1995)"]["tag_count"] == 3

    def test_ties_break_alphabetically(self, spark, movies):
        tags = spark.createDataFrame(
            [
                (10, 2, "heist", 0),
                (11, 2, "deniro", 0),
                (12, 2, "pacino", 0),
            ],
            schema=TAGS_SCHEMA,
        )
        result = rows_by(most_common_tag_per_title(tags, movies), "title")

        assert result["Heat (1995)"]["top_tag"] == "deniro"

    def test_surrounding_whitespace_is_stripped(self, spark, movies):
        tags = spark.createDataFrame(
            [
                (10, 1, "  pixar ", 0),
                (11, 1, "pixar", 0),
                (12, 1, "toys", 0),
            ],
            schema=TAGS_SCHEMA,
        )
        result = rows_by(most_common_tag_per_title(tags, movies), "title")

        assert result["Toy Story (1995)"]["top_tag"] == "pixar"
        assert result["Toy Story (1995)"]["tag_count"] == 2

    def test_blank_and_null_tags_are_dropped(self, spark, movies):
        tags = spark.createDataFrame(
            [
                (10, 1, None, 0),
                (11, 1, "   ", 0),
                (12, 1, "toys", 0),
            ],
            schema=TAGS_SCHEMA,
        )
        result = rows_by(most_common_tag_per_title(tags, movies), "title")

        assert result["Toy Story (1995)"]["top_tag"] == "toys"

    def test_untagged_movies_are_absent(self, spark, movies):
        tags = spark.createDataFrame(
            [(10, 1, "toys", 0)],
            schema=TAGS_SCHEMA,
        )
        result = most_common_tag_per_title(tags, movies)

        assert [row["title"] for row in result.collect()] == ["Toy Story (1995)"]

    def test_duplicate_titles_pool_their_tags(self, spark):
        # Same film ingested under two movieIds — grouping is by title, so the
        # tags should be counted together.
        movies = spark.createDataFrame(
            [
                (1, "Twin (2001)", "Drama"),
                (2, "Twin (2001)", "Drama"),
            ],
            schema=MOVIES_SCHEMA,
        )
        tags = spark.createDataFrame(
            [
                (10, 1, "remake", 0),
                (11, 2, "remake", 0),
                (12, 1, "slow", 0),
            ],
            schema=TAGS_SCHEMA,
        )
        result = rows_by(most_common_tag_per_title(tags, movies), "title")

        assert len(result) == 1
        assert result["Twin (2001)"]["top_tag"] == "remake"
        assert result["Twin (2001)"]["tag_count"] == 2


class TestMostCommonGenrePerUser:
    def test_each_rating_counts_once_per_genre(self, spark, movies):
        ratings = spark.createDataFrame(
            [
                # user 100: two Toy Story-ish ratings (Adventure/Animation/
                # Comedy each x2) against one Heat rating.
                (100, 1, 4.0, 0),
                (100, 1, 5.0, 0),
                (100, 2, 3.0, 0),
            ],
            schema=RATINGS_SCHEMA,
        )
        result = rows_by(most_common_genre_per_user(ratings, movies), "userId")

        assert result[100]["top_genre"] == "Adventure"
        assert result[100]["rating_count"] == 2

    def test_ties_break_alphabetically(self, spark, movies):
        ratings = spark.createDataFrame(
            [(200, 2, 4.0, 0)],  # Action|Crime|Thriller, one each
            schema=RATINGS_SCHEMA,
        )
        result = rows_by(most_common_genre_per_user(ratings, movies), "userId")

        assert result[200]["top_genre"] == "Action"

    def test_no_genres_listed_is_not_a_genre(self, spark, movies):
        ratings = spark.createDataFrame(
            [
                (300, 3, 4.0, 0),
                (300, 3, 4.0, 0),
                (300, 3, 4.0, 0),
                (300, 2, 4.0, 0),
            ],
            schema=RATINGS_SCHEMA,
        )
        result = rows_by(most_common_genre_per_user(ratings, movies), "userId")

        # The three placeholder-genre ratings outnumber the Heat rating but
        # must not produce a "(no genres listed)" winner.
        assert result[300]["top_genre"] == "Action"

    def test_user_with_only_ungenred_ratings_drops_out(self, spark, movies):
        ratings = spark.createDataFrame(
            [(400, 3, 4.0, 0)],
            schema=RATINGS_SCHEMA,
        )
        result = most_common_genre_per_user(ratings, movies)

        assert result.count() == 0

    def test_rating_value_is_ignored(self, spark, movies):
        """A single 5-star Action rating must not beat two 0.5-star Comedy ones."""
        ratings = spark.createDataFrame(
            [
                (500, 2, 5.0, 0),
                (500, 1, 0.5, 0),
                (500, 1, 0.5, 0),
            ],
            schema=RATINGS_SCHEMA,
        )
        result = rows_by(most_common_genre_per_user(ratings, movies), "userId")

        assert result[500]["top_genre"] == "Adventure"
        assert result[500]["rating_count"] == 2

    def test_each_user_appears_exactly_once(self, spark, movies):
        ratings = spark.createDataFrame(
            [
                (600, 1, 4.0, 0),
                (600, 2, 4.0, 0),
                (601, 2, 4.0, 0),
            ],
            schema=RATINGS_SCHEMA,
        )
        result = most_common_genre_per_user(ratings, movies)

        user_ids = [row["userId"] for row in result.collect()]
        assert sorted(user_ids) == [600, 601]
