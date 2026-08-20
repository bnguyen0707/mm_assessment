# Walkthrough

How this was built, in the order it was actually built. The [README](README.md) covers what
the job does and how to run it; this file covers *why* each piece looks the way it does.

---

## 1. The problem

The [MovieLens 20M dataset](https://grouplens.org/datasets/movielens/20m/) is 20 million
movie ratings and half a million free-text tags contributed by users of the MovieLens
recommender. Two questions, both to be answered with the PySpark DataFrame API:

1. **The most common tag for a movie title.** For each title, which tag did users apply to
   it more than any other?
2. **The most common genre rated by a user.** For each user, which genre do their ratings
   fall into most often?

Both are the same shape of problem: *join, count, then take the top row within each group*.
The interesting part is not the aggregation — it is the handful of decisions the question
leaves open, and making the whole thing run over 20M rows without doing anything stupid.

### What the question leaves open

Neither question is fully specified, and the gaps are where the real work is:

- Tags are free text typed by humans. Is `Sci-Fi` the same tag as `sci-fi`?
- What happens on a tie — two tags applied equally often to the same movie?
- "For a movie title" — group by the title string, or by `movieId`?
- Movies have *multiple* genres. Does rating one five-genre film count once, or five times?
- `movies.csv` has a `(no genres listed)` placeholder. Is that a genre?

Every one of these changes the output. They are answered explicitly in
[§5](#5-decisions-and-what-forced-them) rather than left to whatever the code happened to do.

---

## 2. Look at the data before writing any Spark

The dataset ships as six CSVs; three matter here.

| file | size | rows | columns |
| --- | --- | --- | --- |
| `ratings.csv` | 533 MB | 20,000,263 | `userId, movieId, rating, timestamp` |
| `tags.csv` | 16.6 MB | 465,564 | `userId, movieId, tag, timestamp` |
| `movies.csv` | 1.4 MB | 27,278 | `movieId, title, genres` |

(`genome-scores.csv`, `genome-tags.csv` and `links.csv` are not needed.)

The first three lines of each:

```
userId,movieId,rating,timestamp
1,2,3.5,1112486027
1,29,3.5,1112484676

movieId,title,genres
1,Toy Story (1995),Adventure|Animation|Children|Comedy|Fantasy
2,Jumanji (1995),Adventure|Children|Fantasy

userId,movieId,tag,timestamp
18,4141,Mark Waters,1240597180
65,208,dark hero,1368150078
```

Four things fall out of this that shape everything downstream:

**Genres are a pipe-delimited string, not a list.** `Adventure|Animation|Children|Comedy|Fantasy`
is one column value. To count per genre it has to be split and exploded into one row per
(movie, genre) pair.

**Titles carry their release year and contain commas.** `Toy Story (1995)` is fine, but
`Usual Suspects, The (1995)` has a comma in it, so those fields are quoted. Any CSV reader
handles that, but it rules out naive splitting.

**Tags are unconstrained free text.** `Mark Waters` and `dark hero` are both tags. Nothing
normalises them.

**Some tags contain literal quote characters.** Grepping for doubled quotes in `tags.csv`:

```
359,6511,"'H Christ!""",1199787732
359,7442,"Just Great. Now Every1 Knows Ewan Is ""Hooded""",1188134551
359,45062,"Obviously Hillary Had A Different Meaning For ""Secret Service""",1148352677
```

This is RFC 4180: a field containing a quote is wrapped in quotes, and the inner quotes are
**doubled**. It matters more than it looks — see [§4](#4-reading-the-files-correctly).

---

## 3. Environment setup

PySpark is a Python wrapper over a JVM engine, so a JDK is required even for local runs.

```bash
# Python 3.11 and a JDK
winget install Python.Python.3.11
winget install EclipseAdoptium.Temurin.17.JDK

python -m venv .venv && . .venv/Scripts/activate   # bin/activate on macOS/Linux
pip install -r requirements.txt

# the dataset (~190 MB zipped, ~900 MB unzipped)
curl -O https://files.grouplens.org/datasets/movielens/ml-20m.zip
unzip ml-20m.zip -d data/raw
```

Set `JAVA_HOME` to the JDK. **On Windows only**, Spark also needs `winutils.exe` and
`hadoop.dll` on `%HADOOP_HOME%\bin` or every write fails; grab them from
[cdarlint/winutils](https://github.com/cdarlint/winutils) for Hadoop 3.3.x.

One more Windows-specific trap, which cost real time: Spark's executors launch their Python
workers from whatever `PYSPARK_PYTHON` points at, defaulting to `python` on `PATH`. On a
stock Windows box that resolves to the Microsoft Store stub, and every task dies with
`Python was not found` even though the driver is running fine inside the virtualenv. The job
pins it itself so this cannot happen:

```python
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
```

---

## 4. Reading the files correctly

Two non-default options, both load-bearing.

```python
def read_movielens_csv(spark, path, schema):
    return (
        spark.read.option("header", True)
        .option("quote", '"')
        .option("escape", '"')      # <- not the default
        .option("mode", "PERMISSIVE")
        .schema(schema)             # <- not inferred
        .csv(str(path))
    )
```

**`escape='"'`.** Spark's default escape character is a backslash, but MovieLens is RFC 4180
and escapes quotes by doubling them. Left at the default, a tag like
`Just Great. Now Every1 Knows Ewan Is ""Hooded""` is mis-parsed and the row shifts. This is
the kind of bug that does not raise an error — it silently produces slightly wrong answers,
which is worse.

**Explicit schemas instead of `inferSchema`.** Inference costs a full extra pass over the
data before any real work begins. On a 533 MB `ratings.csv` that is a scan of every byte just
to conclude what the column names already suggest. Declaring the schema also pins the types,
so `movieId` is an `int` on both sides of every join rather than whatever inference guessed.

```python
RATINGS_SCHEMA = StructType([
    StructField("userId",    IntegerType(), nullable=False),
    StructField("movieId",   IntegerType(), nullable=False),
    StructField("rating",    DoubleType(),  nullable=True),
    StructField("timestamp", LongType(),    nullable=True),
])
```

**Confirming the parse is correct.** Raw newline counts in the files, Spark's parsed row
counts, and GroupLens' published figures all agree:

| file | raw lines | Spark rows | published |
| --- | --- | --- | --- |
| `ratings.csv` | 20,000,263 | 20,000,263 | 20,000,263 |
| `tags.csv` | 465,564 | 465,564 | 465,564 |
| `movies.csv` | 27,278 | 27,278 | 27,278 |

Raw lines matching parsed rows also proves no field contains an embedded newline, so
`multiLine=True` — which would make the files unsplittable and kill parallelism — is not
needed.

---

## 5. Decisions, and what forced them

Each of these is a real fork in the road. The numbers are measured, not assumed.

### Tags are lowercased before counting

`tags.csv` holds **38,644** distinct raw tag strings but only **35,172** once trimmed and
lowercased. About 3,500 tags are pure case variants of another tag — `sci-fi`, `Sci-Fi` and
`SCI-FI` are three separate strings to a naive `groupBy`.

That splits a popular tag's count three ways and can hand the win to a rarer tag that
happens to be spelled consistently. Folding case first is the only defensible reading of
"most common tag". Whitespace is trimmed for the same reason.

### Ties are broken alphabetically

With 465,564 tags spread over 19,536 tagged titles, the average movie has ~24 tags, and the
long tail is full of movies tagged exactly once with each of two or three different tags.
Those are ties.

A naive "take the first row per group" returns whichever row a partition happened to yield
first, so **the same job over the same data can return different answers on different runs**.
That is disqualifying for anything reproducible. Ties are broken on the tag/genre string
ascending — arbitrary, but deterministic and documented.

### Grouping is by title, not movieId

The question says "for a movie title", so the code groups by title. Worth knowing what that
implies: the 27,278 movieIds map to **27,262 distinct titles**, so 16 rows share a title with
another row — the same film ingested twice. Grouping by title pools their tags, which is
almost certainly what someone asking for "the tag for a title" wants. Grouping by `movieId`
instead is a one-word change.

### A rating counts once toward *each* of the movie's genres

Rating *Toy Story* (`Adventure|Animation|Children|Comedy|Fantasy`) adds one to all five
genres. The alternative — weighting each rating by `1/n_genres` so every rating contributes a
total of 1.0 — is defensible, but "most common genre rated" reads as a plain count of ratings
touching a genre, so that is what it does.

### `(no genres listed)` is filtered out

**246** of the 27,278 movies carry this placeholder. It is a marker for missing data, not a
genre. If left in, a user who mostly rated unclassified films gets `(no genres listed)` as
their answer, which is not an answer. Users whose ratings are *entirely* of such films drop
out of the result rather than being assigned something false.

### The rating value is ignored

The question asks which genre a user rated most **often**, not which they rated most
**highly**. A single 5-star Action rating must not beat two 0.5-star Comedy ones. There is a
test for exactly this, because it is an easy thing to get subtly wrong.

---

## 6. Building the two queries

Both reduce to the same four moves: **normalise → join → count → rank**.

### The shared piece: top row per group

Written once and used by both questions.

```python
def top_per_group(counts, group_col, count_col, tiebreak_col):
    ranked = Window.partitionBy(group_col).orderBy(
        F.col(count_col).desc(), F.col(tiebreak_col).asc()
    )
    return (
        counts.withColumn("_rank", F.row_number().over(ranked))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )
```

A window partitioned by the group, ordered by count descending, numbers the rows within each
group; keeping `_rank == 1` keeps the winner. The second ordering key is what makes it
deterministic. `row_number()` is used rather than `rank()` deliberately — `rank()` emits ties
as joint winners and would return more than one row per group.

### Question 1 — most common tag per title

```python
normalised = tags.select(
    "movieId", F.lower(F.trim(F.col("tag"))).alias("tag")
).filter(F.col("tag").isNotNull() & (F.length("tag") > 0))

titled = normalised.join(
    F.broadcast(movies.select("movieId", "title")), on="movieId", how="inner"
)

counts = titled.groupBy("title", "tag").agg(F.count(F.lit(1)).alias("tag_count"))

return top_per_group(counts, "title", "tag_count", "tag") ...
```

1. **Normalise** — lowercase and trim, drop empties. (There are in fact zero null tags in
   this dataset; the guard is there so a dirtier extract does not produce a `null` winner.)
2. **Join** to `movies` to get the title. `movies` is broadcast — see [§7](#7-making-it-scale).
3. **Count** per `(title, tag)`.
4. **Rank** and keep the top one.

### Question 2 — most common genre per user

```python
movie_genres = movies.select(
    "movieId", F.explode(F.split(F.col("genres"), r"\|")).alias("genre")
).filter(F.col("genre").isNotNull() & (F.col("genre") != NO_GENRES_LISTED))

counts = (
    ratings.select("userId", "movieId")          # project before joining
    .join(F.broadcast(movie_genres), on="movieId", how="inner")
    .groupBy("userId", "genre")
    .agg(F.count(F.lit(1)).alias("rating_count"))
)

return top_per_group(counts, "userId", "rating_count", "genre") ...
```

The one extra move is `split` + `explode`, which turns the 27,278-row `movies` into **54,160**
`(movieId, genre)` rows — one per genre per film, across 19 distinct genres. That small
exploded table is what the 20M ratings join against.

Note `ratings.select("userId", "movieId")` **before** the join. `rating` and `timestamp` are
never used; carrying them through a 20M-row join and the shuffle that follows is pure waste.

---

## 7. Making it scale

The second query is the expensive one: 20M ratings joined against the exploded genre table
produces **53,176,698** rows. Four things keep that manageable.

**Broadcast the small side.** `movies` is 27k rows / 1.4 MB — small enough to ship a full
copy to every executor. `F.broadcast(...)` turns the join into a map-side hash lookup, so the
20M-row ratings side is **never shuffled at all**. This is the single biggest win here.
Spark's `autoBroadcastJoinThreshold` would usually pick this up on its own, but stating it
makes the plan immune to a missing or stale size estimate.

**Project early.** Cutting `ratings` to two columns before the join shrinks every row that
crosses the join and the aggregation.

**Aggregate before ranking.** This is the important ordering. Applying the window to the raw
53M joined rows would mean a full sort of the entire dataset. Aggregating first collapses
them to **2,268,314** `(userId, genre)` counts — at most 19 rows per user, one per genre — and
the window then sorts *that*. Same answer, ~23× fewer rows to move.

**Right-size the shuffle.** `spark.sql.shuffle.partitions` defaults to 200, which is tuned
for a cluster; on 4 cores it just makes tiny tasks and scheduler overhead. Set to 64 here.

A note on a road not taken: `groupBy("userId").agg(F.max(F.struct("rating_count", "genre")))`
fuses the aggregation and the ranking into a **single** shuffle and is measurably faster than
the window. It was not used because the tie-breaking rule becomes an implicit consequence of
struct comparison order rather than something you can read off the page. At this data size the
window costs little and says exactly what it means; on a genuinely large job that trade would
flip.

Finally, the *outputs* are small even though the inputs are not — 19,536 and 138,493 rows,
under 3 MB combined — so they are coalesced to one file each instead of being scattered across
64 part files.

---

## 8. Tests

Twelve tests in [tests/test_analysis.py](tests/test_analysis.py), each on a hand-built frame
of three movies and a few ratings, small enough to verify by eye. They run in seconds and
need no dataset.

They exist because every decision in [§5](#5-decisions-and-what-forced-them) is invisible
once the code is written — nothing about `F.lower(F.trim(...))` announces *why* it is there.
Each test pins one decision so a later change that quietly undoes it fails loudly:

- three spellings of `pixar` beat two of `animation` **only** if case-folding works
- a three-way tie resolves to the alphabetically first tag
- `  pixar ` and `pixar` are the same tag
- null and whitespace-only tags never win
- untagged movies are absent rather than present with a null
- two movieIds sharing a title have their tags pooled
- one rating of a 3-genre film counts once toward each genre
- `(no genres listed)` never wins, even when it is numerically the most common
- a user with only unclassified ratings drops out
- one 5-star rating loses to two 0.5-star ratings in another genre
- every user appears exactly once

---

## 9. Running it, and the results

```bash
python movielens_analysis.py --data-dir data/raw/ml-20m --output-dir output
```

Full 20M dataset, `local[*]` on 4 cores / 20 GB RAM:

| output | rows | wall clock |
| --- | --- | --- |
| `top_tag_per_title` | 19,536 | ~29 s |
| `top_genre_per_user` | 138,493 | ~55 s |

```
+--------------------------------------------+-----------------+---------+
|title                                       |top_tag          |tag_count|
+--------------------------------------------+-----------------+---------+
|Pulp Fiction (1994)                         |quentin tarantino|217      |
|Fight Club (1999)                           |twist ending     |150      |
|Memento (2000)                              |nonlinear        |145      |
|Usual Suspects, The (1995)                  |twist ending     |139      |
|Inception (2010)                            |alternate reality|128      |
|Eternal Sunshine of the Spotless Mind (2004)|surreal          |127      |
|Forrest Gump (1994)                         |tom hanks        |125      |
|Matrix, The (1999)                          |sci-fi           |120      |
+--------------------------------------------+-----------------+---------+
```

---

## 10. Checking the answer is actually right

A Spark job that runs to completion has not proved anything. Four checks:

**Row counts mean something.** `top_genre_per_user` returns exactly **138,493** rows, which
is every user in the dataset — so nobody was silently dropped by the join. `top_tag_per_title`
returns 19,536, well under the 27,262 titles, which is expected: most movies were never
tagged. Both numbers are explainable, which is the point.

**The results are independently checkable.** *Pulp Fiction* → `quentin tarantino`,
*Memento* → `nonlinear`, *Fight Club* → `twist ending`, *Forrest Gump* → `tom hanks`. These
are obviously correct to anyone who knows the films. A subtle join or parsing bug would show
up here as plausible-but-wrong pairings.

**Aggregate shape is sane.** Drama is the top genre for 65,765 users (47%), then Comedy
(35,632) and Action (20,247). That tracks with the genre labels themselves: Drama is on
13,344 of the 27,278 movies, the most of any genre. A ranking that disagreed with the base
rates would be worth investigating.

**It reproduces.** The job was run four times end to end; row counts were byte-identical every
time and timings varied by ~2%. Given the tie-breaking discussion in
[§5](#5-decisions-and-what-forced-them), this is the check that matters most — it is the
direct evidence that the determinism fix works.

One incident worth recording: partway through, the output directory came back holding stale
part-files from a previous run interleaved with fresh ones. The cause was OneDrive holding
open handles on files it was still uploading, which made the directory delete behind
`mode("overwrite")` fail *silently*. It was not a bug in the job — a clean re-run with
`--output-partitions 4` produced exactly 4 files and no leftovers — but it is a good reminder
that "the job succeeded" and "the output directory is correct" are two different claims.
Don't write Spark output into a synced folder.

---

## 11. What would change on a real cluster

The logic is unchanged; the surroundings are not.

- **Convert CSV to Parquet once, read it many times.** Columnar and compressed, with the
  schema in the footer, so the `select("userId", "movieId")` projection is pushed into the
  reader and the other columns are never read off disk. This is by far the biggest available
  speedup and the reason nobody keeps a 533 MB CSV as a serving format.
- **Partition the ratings** by a sensible key if this became an incremental job rather than a
  one-shot recompute.
- **Watch for skew.** Broadcasting `movies` sidesteps it here, but if the small side ever
  outgrew the broadcast threshold, the heaviest users and most-tagged films would produce hot
  partitions. Adaptive query execution (already enabled) handles moderate skew; severe skew
  needs salting.
- **Drop `.coalesce(1)`** if a result set ever grows past what one writer should handle —
  hence the `--output-partitions` flag rather than a hard-coded `1`.
- **Revisit the window.** The `max(struct(...))` form in [§7](#7-making-it-scale) saves a
  whole shuffle stage; at cluster scale that is worth the loss in readability.
