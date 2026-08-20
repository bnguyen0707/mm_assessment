# MovieLens 20M — top tag per title, top genre per user

Two aggregations over the [MovieLens 20M dataset](https://grouplens.org/datasets/movielens/20m/),
written against the PySpark DataFrame API:

1. **the most common tag for a movie title** — for each title, the tag users applied to it most often
2. **the most common genre rated by a user** — for each user, the genre they rated most often

Everything lives in [`movielens_analysis.py`](movielens_analysis.py); the tests are in
[`tests/test_analysis.py`](tests/test_analysis.py).

- **[INSTALL.md](INSTALL.md)** — full environment setup from a clean machine, per OS, with
  troubleshooting.
- **[WALKTHROUGH.md](WALKTHROUGH.md)** — the problem explained and how it was built, step by
  step.

## Running it

Assumes the environment is already set up — if not, start with [INSTALL.md](INSTALL.md).

```bash
python -m venv .venv && . .venv/Scripts/activate   # or bin/activate on macOS/Linux
pip install -r requirements.txt

curl -O https://files.grouplens.org/datasets/movielens/ml-20m.zip
unzip ml-20m.zip -d data/raw

python movielens_analysis.py
```

No flags and no config files: input and output paths are constants at the top of
[movielens_analysis.py](movielens_analysis.py), and Spark tuning — heap, parallelism, log
levels — is in its `build_session()`. Results land in `output/top_tag_per_title/` and
`output/top_genre_per_user/`, one CSV part file each.

Needs a JDK (17 works, 8/11 also fine) with `JAVA_HOME` set. On Windows, Spark additionally
wants `winutils.exe` and `hadoop.dll` in `%HADOOP_HOME%\bin`, **and that `bin` on `PATH`** —
`HADOOP_HOME` alone finds `winutils.exe`, but `hadoop.dll` is loaded via `PATH`, and without
it every write dies in `commitJob` with `UnsatisfiedLinkError: NativeIO$Windows.access0`. See
[the Hadoop wiki](https://cwiki.apache.org/confluence/display/HADOOP2/WindowsProblems). The
`ShutdownHookManager` stack trace Spark prints on Windows *after* the results is a known
temp-dir cleanup wart, not a job failure; `build_session()` silences that logger.

One more Windows trap, learned the hard way: don't keep the project inside a OneDrive (or
Dropbox) synced folder. The sync client keeps handles open on files it is still uploading,
which makes the directory delete behind `mode("overwrite")` fail silently, and the next run's
results end up interleaved with stale part files from the previous one.

```bash
pytest -q      # 12 tests, no dataset required
```

## Results

Full 20M dataset, `local[*]` on 4 cores / 20 GB RAM:

| output | rows | wall clock |
| --- | --- | --- |
| `top_tag_per_title` | 19,536 | ~29 s |
| `top_genre_per_user` | 138,493 | ~55 s |

138,493 is every user in the dataset, so no one dropped out of the genre join.
19,536 is the number of *tagged* titles — most of the 27k movies were never tagged.

Most common tag per title, highest-count first:

| title | top_tag | tag_count |
| --- | --- | --- |
| Pulp Fiction (1994) | quentin tarantino | 217 |
| Fight Club (1999) | twist ending | 150 |
| Memento (2000) | nonlinear | 145 |
| Usual Suspects, The (1995) | twist ending | 139 |
| Inception (2010) | alternate reality | 128 |
| Eternal Sunshine of the Spotless Mind (2004) | surreal | 127 |
| Forrest Gump (1994) | tom hanks | 125 |
| Matrix, The (1999) | sci-fi | 120 |
| Silence of the Lambs, The (1991) | serial killer | 113 |
| Twelve Monkeys (a.k.a. 12 Monkeys) (1995) | time travel | 111 |

Most common genre per user, first ten users:

| userId | top_genre | rating_count |
| --- | --- | --- |
| 1 | Adventure | 73 |
| 2 | Sci-Fi | 23 |
| 3 | Sci-Fi | 93 |
| 4 | Action | 13 |
| 5 | Drama | 27 |
| 6 | Comedy | 12 |
| 7 | Drama | 130 |
| 8 | Action | 30 |
| 9 | Horror | 14 |
| 10 | Drama | 25 |

Drama is the top genre for 65,765 users (47%), then Comedy (35,632) and Action (20,247) —
which tracks, since Drama is also the most-applied genre label in `movies.csv`.

## Decisions worth flagging

**Tags are folded to lowercase before counting.** They are user-supplied free text and the
source data is not normalised — `sci-fi`, `Sci-Fi` and `SCI-FI` all appear. Counting the raw
strings splits a popular tag across its spellings and lets a rarer one win. Leading and
trailing whitespace is stripped for the same reason, and empty tags are dropped.

**Ties are broken alphabetically, not left to chance.** Without an explicit tiebreak the
winner depends on partition ordering, so two runs of the same job can disagree. That is not
hypothetical here: the long tail is full of movies tagged once with three different tags and
users with two ratings in each of two genres.

**Grouping is by title, not movieId.** That is what was asked, and it means the handful of
duplicate titles in the dataset — the same film ingested twice under different movieIds —
have their tags pooled. Grouping by movieId would be a one-word change if the intent were
per-record instead.

**A rating of a multi-genre movie counts once toward each of its genres.** `movies.genres` is
pipe-delimited, so one rating of a five-genre film contributes to all five. Weighting each
rating by 1/n_genres would be defensible, but "most common genre rated" reads as a straight
count of ratings touching a genre.

**`(no genres listed)` is filtered out.** It is a placeholder, not a genre, and 246 movies
carry it. Users whose only ratings are of those movies drop out of the second result rather
than being assigned a fake genre.

**The rating value is ignored.** The question is how *often* a user rated within a genre, not
how highly they scored it.

## Notes on scale

The interesting cost here is the second query: 20M ratings joined against a pipe-delimited
genre list exploded to 54,160 rows produces 53.2M join outputs.

- **Schemas are declared, not inferred.** `inferSchema` costs a full extra pass over the
  533 MB `ratings.csv` before any real work starts.
- **`movies.csv` is broadcast.** At 27k rows it fits comfortably in memory, so both joins
  become map-side lookups and the 20M-row side is never shuffled. Left to its own devices
  Spark would usually get this right via `autoBroadcastJoinThreshold`, but stating it makes
  the plan robust to a stale or missing size estimate.
- **Columns are projected before the join.** `ratings` is cut to `userId, movieId` first —
  carrying `rating` and `timestamp` through the join and aggregation is dead weight.
- **The window runs after the aggregation, not before.** Ranking the 53M joined rows would be
  a sort over the whole dataset; ranking the 2.27M `(userId, genre)` counts — at most 19 per
  user — is ~23× less to move.
  `groupBy(...).agg(max(struct(count, genre)))` would fuse the two into a single shuffle and
  is measurably faster, but `row_number()` states the tie-breaking rule in a way that is
  obvious on inspection, which felt like the better trade at this size.
- **`spark.sql.shuffle.partitions` is 64, not the default 200.** 200 is tuned for a cluster;
  on 4 cores it just produces small tasks and scheduler overhead.
- **Outputs are coalesced to one file each.** The inputs are large, but both results are under
  3 MB — no reason to emit 64 part files.

## Layout

```
movielens_analysis.py    the job: schemas, loaders, both aggregations, CLI
tests/test_analysis.py   12 tests on small hand-built frames
requirements.txt
data/                    dataset lands here (gitignored, ~900 MB unzipped)
output/                  results (gitignored)
```
