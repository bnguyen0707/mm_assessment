# Environment setup

Everything needed to run this project from a clean machine. Roughly 15 minutes, most of it
downloads.

PySpark is a Python API over a JVM engine, so **a JDK is required even for local runs**. That
is the one prerequisite people miss.

| you need | version used here | notes |
| --- | --- | --- |
| Python | 3.11.9 | pyspark 3.5.1 advertises 3.8–3.11; 3.12 is not on that list |
| JDK | Temurin 17.0.20 | Spark 3.5 documents 8, 11 and 17 |
| Disk | ~1.5 GB | 190 MB zip → ~900 MB extracted, plus ~400 MB of wheels |
| RAM | 8 GB+ | the full 20M run was done on 4 cores / 20 GB |

---

## Quick start

<details open>
<summary><b>Windows (PowerShell)</b></summary>

```powershell
winget install Python.Python.3.11
winget install EclipseAdoptium.Temurin.17.JDK

# winutils — Windows-only, required for writing output (see step 3)
$hadoop = "$env:LOCALAPPDATA\hadoop\bin"
New-Item -ItemType Directory -Force -Path $hadoop | Out-Null
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin"
foreach ($f in 'winutils.exe','hadoop.dll') {
    Invoke-WebRequest -Uri "$base/$f" -OutFile "$hadoop\$f"
}

$env:JAVA_HOME   = "C:\Program Files\Eclipse Adoptium\jdk-17.0.20.8-hotspot"
$env:HADOOP_HOME = "$env:LOCALAPPDATA\hadoop"
$env:PATH        = "$env:HADOOP_HOME\bin;$env:PATH"   # hadoop.dll is found via PATH

py -3.11 -m venv .venv          # pick 3.11 explicitly, not whatever `python` is
.\.venv\Scripts\Activate.ps1
python --version                # must print 3.11.x
pip install -r requirements.txt

$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"  # see step 4

Invoke-WebRequest -Uri "https://files.grouplens.org/datasets/movielens/ml-20m.zip" `
                  -OutFile "ml-20m.zip"
Expand-Archive ml-20m.zip -DestinationPath data\raw
```
</details>

<details>
<summary><b>macOS</b></summary>

```bash
brew install python@3.11
brew install --cask temurin@17
export JAVA_HOME=$(/usr/libexec/java_home -v 17)

python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

curl -O https://files.grouplens.org/datasets/movielens/ml-20m.zip
unzip ml-20m.zip -d data/raw
```

No winutils needed — that is a Windows-only requirement, and `PYSPARK_PYTHON` needs no
override because an activated venv already provides `python3`.
</details>

<details>
<summary><b>Linux (Debian/Ubuntu)</b></summary>

```bash
sudo apt update
sudo apt install -y python3.11 python3.11-venv openjdk-17-jdk unzip curl
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

curl -O https://files.grouplens.org/datasets/movielens/ml-20m.zip
unzip ml-20m.zip -d data/raw
```
</details>

Then jump to [verifying the install](#7-verify-the-install). No `SPARK_CONF_DIR` — Spark
tuning is in the script, see [step 5](#5-spark-tuning).

---

## 1. Python

Use 3.11 or older. The installed `pyspark==3.5.1` declares `Requires-Python: >=3.8` with
classifiers for 3.8, 3.9, 3.10 and 3.11 — **3.12 is not among them**. Nothing hard-blocks
3.12, but it is outside what the release claims to support, so it is not worth the risk here.
3.11.9 is what this project was built and tested on.

```powershell
winget install Python.Python.3.11        # Windows
brew install python@3.11                 # macOS
sudo apt install python3.11 python3.11-venv   # Linux
```

If you have several Pythons installed, do not fight over which one `python` means — use the
`py` launcher on Windows (`py --list` to see them all, `py -3.11` to pick one) or an explicit
`python3.11` elsewhere. A newer system Python is harmless as long as the venv is built from
3.11.

> **Windows:** a stock Windows box ships a stub at
> `%LOCALAPPDATA%\Microsoft\WindowsApps\python.exe` that only opens the Microsoft Store. If
> `python --version` prints *"Python was not found; run without arguments to install from the
> Microsoft Store"*, that stub is shadowing the real install. Either turn it off under
> **Settings → Apps → Advanced app settings → App execution aliases**, or call the real
> interpreter by full path:
> `%LOCALAPPDATA%\Programs\Python\Python311\python.exe`.

## 2. A JDK

```powershell
winget install EclipseAdoptium.Temurin.17.JDK   # Windows
brew install --cask temurin@17                  # macOS
sudo apt install openjdk-17-jdk                 # Linux
```

Then set `JAVA_HOME`:

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.20.8-hotspot"   # Windows
export JAVA_HOME=$(/usr/libexec/java_home -v 17)                             # macOS
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64                          # Linux
```

Setting `JAVA_HOME` is **sufficient on its own** — `java` does not also need to be on `PATH`.
Verified: a run with `JAVA_HOME` set and `java` absent from `PATH` works end to end.

Spark 3.5 documents support for Java 8, 11 and 17; broader JDK support landed in Spark 4. If
you already have 21 installed, point `JAVA_HOME` at a 17 rather than assuming it will work —
17 is what this was tested against.

To make these permanent on Windows rather than per-shell:

```powershell
[Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Eclipse Adoptium\jdk-17.0.20.8-hotspot", "User")
[Environment]::SetEnvironmentVariable("HADOOP_HOME", "$env:LOCALAPPDATA\hadoop", "User")

# and append %HADOOP_HOME%\bin to the persistent user PATH (see step 3)
$userPath = [Environment]::GetEnvironmentVariable("Path", "User")
if ($userPath -notlike "*hadoop\bin*") {
    [Environment]::SetEnvironmentVariable("Path", "$userPath;$env:LOCALAPPDATA\hadoop\bin", "User")
}
```

Reopen your terminal afterwards — a shell already running keeps the `PATH` it started with.

## 3. winutils — Windows only, and not optional

Hadoop's filesystem layer calls native Windows binaries that are not bundled with PySpark.
Without them Spark starts and computes fine, then **fails the moment it writes anything**.

**Two separate things must be right, and they fail differently.** `HADOOP_HOME` is how Spark
locates `winutils.exe`; `hadoop.dll` is loaded by the JVM through the OS library search path,
which is `PATH`. Setting one without the other is the most common way to get stuck here.

Measured, not assumed — same script, only the environment differing:

| `HADOOP_HOME` | `%HADOOP_HOME%\bin` on `PATH` | read + compute | write |
| --- | --- | --- | --- |
| unset | — | OK | **fails** — `java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset` |
| set | no | OK | **fails** — `java.lang.UnsatisfiedLinkError: NativeIO$Windows.access0` |
| set | yes | OK | OK |

Note that in the middle case every task writes its data successfully and the job only dies at
the very end, during `commitJob`. So both failure modes look like a working setup right up
until the final step.

Both have to be set in your shell. The script deliberately does **not** patch `PATH` at
runtime — an environment problem is fixed in the environment.

Install winutils:

```powershell
$hadoop = "$env:LOCALAPPDATA\hadoop\bin"
New-Item -ItemType Directory -Force -Path $hadoop | Out-Null
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin"
foreach ($f in 'winutils.exe','hadoop.dll') {
    Invoke-WebRequest -Uri "$base/$f" -OutFile "$hadoop\$f"
}
$env:HADOOP_HOME = "$env:LOCALAPPDATA\hadoop"
$env:PATH        = "$env:HADOOP_HOME\bin;$env:PATH"   # <- required, for hadoop.dll
```

Point `HADOOP_HOME` at the folder *containing* `bin`, not at `bin` itself. Spark 3.5.1 bundles
Hadoop 3.3.4, so the 3.3.5 binaries match; see
[cdarlint/winutils](https://github.com/cdarlint/winutils) for other versions.

macOS and Linux need none of this.

## 4. Virtualenv and dependencies

**Create the venv from an explicit 3.11 interpreter.** Do not use a bare `python -m venv` —
whatever `python` happens to resolve to on your machine may be a newer release than PySpark
supports, and you will not find out until it fails.

```powershell
py -3.11 -m venv .venv                    # Windows: the py launcher selects the version
.\.venv\Scripts\Activate.ps1
```

```bash
python3.11 -m venv .venv                  # macOS / Linux
source .venv/bin/activate
```

Confirm you got what you asked for **before** installing anything:

```bash
python --version        # must print 3.11.x
```

Once the venv is active, `python` means *the venv's* interpreter, so the system-wide Python
version stops mattering. That is the whole point of the venv — but only if it was built from
the right interpreter in the first place.

```bash
pip install -r requirements.txt
```

That installs `pyspark==3.5.1` (which vendors its own Spark distribution and `py4j`) and
`pytest`. There is no separate Spark download or `SPARK_HOME` to configure.

> **`PYSPARK_PYTHON` — Windows only, and activating the venv is not enough.** Spark launches
> Python workers from whatever `PYSPARK_PYTHON` points at, and PySpark 3.5.1 defaults it to
> the literal string `python3` ([`pyspark/context.py:320`](.venv/Lib/site-packages/pyspark/context.py)).
> A Windows venv creates `python.exe` and `pythonw.exe` but **no `python3.exe`**, so that
> default falls through to the Microsoft Store stub in `%LOCALAPPDATA%\Microsoft\WindowsApps`
> and every task dies with `Python worker failed to connect back` while the driver looks
> perfectly healthy. On macOS and Linux the venv does provide `python3`, so this does not
> arise.
>
> ```powershell
> $env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
> ```
>
> Worth knowing precisely when it bites: **this job never spawns a Python worker.** Every
> operation is a Catalyst expression evaluated in the JVM — no UDFs — so `python movielens_analysis.py`
> completes fine with `PYSPARK_PYTHON` unset (verified). The unit tests *do* spawn workers,
> because they build DataFrames from Python literals, which is why
> [tests/conftest.py](tests/conftest.py) pins the interpreter itself. Set the variable anyway:
> the first UDF anyone adds turns this from dormant into a hard failure.

## 5. Spark tuning

All of it lives in `build_session()` in [movielens_analysis.py](movielens_analysis.py). There
is no `spark-defaults.conf` and no `SPARK_CONF_DIR` to set — retuning for a different machine
is an edit to that one function.

```python
.config("spark.driver.memory", "8g")
.config("spark.sql.shuffle.partitions", 32)
.config("spark.sql.adaptive.enabled", "true")
.config("spark.sql.adaptive.coalescePartitions.enabled", "true")
```

Sized for a 16-core machine:

| setting | why |
| --- | --- |
| `driver.memory 8g` | In local mode there is no separate executor — all tasks are threads in the *one* driver JVM, sharing one heap. The default is **1 GB**, so 16 concurrent tasks get 64 MB each and spill constantly. Use ~half your RAM; stay under 31 GB or the JVM loses compressed OOPs. |
| `shuffle.partitions 32` | Tasks per aggregation stage; the default of 200 is oversized for one machine, and anything below your core count leaves cores idle. 2× cores gives the scheduler slack for skew — one user has ~9k ratings against a median of ~70. |
| `adaptive.*` | Coalesces the post-shuffle partitions so the 138k-row result does not land as 32 tiny files. |

Two knobs deliberately **not** set: `spark.master` already defaults to `local[*]`, and
`spark.sql.files.maxPartitionBytes` needs no help because the scan splits on
`totalBytes / defaultParallelism` capped at 128 MB — it scales with core count on its own.
(Measured: `ratings.csv` gets 4 scan tasks at `local[4]`, 16 at `local[16]`.)

> **Why `spark.driver.memory` works here at all.** Heap size is fixed when the JVM starts, so
> setting it *after* a session exists would silently do nothing. It works from the builder
> because PySpark launches the JVM lazily — the config is forwarded to `spark-submit` as
> `--conf` at gateway startup. Verified: `build_session()` reports an 8192 MB max heap against
> the 1024 MB default.

`build_session()` also turns off one logger:

```python
jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
    "org.apache.spark.util.ShutdownHookManager", jvm.org.apache.logging.log4j.Level.OFF
)
```

That kills the `Exception while deleting Spark temp dir` stack trace covered in
[§Troubleshooting](#troubleshooting). Suppressing it is the only available fix: the exception
is thrown and caught *inside* Spark's own shutdown hook, after `main()` has returned, and
`setLogLevel("WARN")` does not cover `ERROR`. Measured at 3 runs in 4 before, 0 in 4 after.

## 6. The dataset

~190 MB zipped, ~900 MB extracted. Not committed to the repo — `data/` is gitignored.

```bash
curl -O https://files.grouplens.org/datasets/movielens/ml-20m.zip
unzip ml-20m.zip -d data/raw
```

The job expects exactly `data/raw/ml-20m/{ratings,movies,tags}.csv` — the paths are constants
at the top of [movielens_analysis.py](movielens_analysis.py), so extract to that location
rather than passing a flag.

Sanity-check the extract:

| file | size | data rows |
| --- | --- | --- |
| `ratings.csv` | 533 MB | 20,000,263 |
| `tags.csv` | 16.6 MB | 465,564 |
| `movies.csv` | 1.4 MB | 27,278 |

> Don't put the project in a OneDrive/Dropbox-synced folder if you can avoid it. The sync
> client holds handles on files it is uploading, which makes the directory delete behind
> `mode("overwrite")` fail *silently* and leaves stale part-files mixed in with new results.

## 7. Verify the install

Three checks, cheapest first.

**Spark starts and can write** (~15 s):

```bash
python -c "from pyspark.sql import SparkSession; s=SparkSession.builder.master('local[*]').getOrCreate(); print('Spark', s.version); print(s.range(5).selectExpr('sum(id) as t').collect()); s.stop()"
```

Expect `Spark 3.5.1` and `[Row(t=10)]`.

**Unit tests** (~2 min, no dataset needed):

```bash
pytest -q
```

Expect `12 passed`. If these pass, Python/JDK/PySpark are all wired up correctly.

**The full job** (~90 s on 4 cores):

```bash
python movielens_analysis.py
```

Expect exactly:

```
top_tag_per_title: 19,536 rows
top_genre_per_user: 138,493 rows
```

and two result directories, each holding a single `part-*.csv` plus a `_SUCCESS` marker:

```
output/top_tag_per_title/    19,537 lines (header + 19,536)
output/top_genre_per_user/  138,494 lines (header + 138,493)
```

138,493 is every user in the dataset. If you get a different number, something is wrong with
the parse — check [§Troubleshooting](#troubleshooting).

---

## Troubleshooting

### Actually hit while building this

**`Python was not found; run without arguments to install from the Microsoft Store`**
The Windows Store stub is shadowing your real Python. Disable the app execution alias, or use
the full path to `Python311\python.exe`. If it appears in *executor* logs rather than at
startup, it is `PYSPARK_PYTHON` — see step 4.

**`JAVA_HOME is not set` / `java: command not found`**
No JDK, or `JAVA_HOME` not exported into the shell you are running from. Note that setting it
via the Windows GUI does not affect already-open terminals.

**`java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset`**
Windows, missing winutils — step 3. As a `WARN` at startup it is harmless; when it surfaces as
a `Py4JJavaError` during `.csv(...)` it is fatal and no output is written.

**`java.lang.UnsatisfiedLinkError: 'boolean org.apache.hadoop.io.nativeio.NativeIO$Windows.access0(...)'`**
Different from the one above, and the diagnosis is precise: `HADOOP_HOME` **is** set (so
`winutils.exe` was found) but `%HADOOP_HOME%\bin` is **not on `PATH`**, so the JVM never loaded
`hadoop.dll`. Every task writes fine and the job then aborts in `commitJob`. Fix:

```powershell
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
```

Confirm `hadoop.dll` is actually present in that folder — `HADOOP_HOME` must point at the
parent of `bin`, not at `bin` itself. Make it permanent with the snippet in step 2, and reopen
the terminal.

**`ERROR ShutdownHookManager: Exception while deleting Spark temp dir` + a long stack trace**
Harmless, and `build_session()` already silences it ([step 5](#5-spark-tuning)) — if you still
see it, you are running some other script. Spark registers its temp dir and the `pyspark-*`
dir nested inside it as two separate deletes; whichever runs second finds the tree already
gone. It prints *after* your results are written, so check for `_SUCCESS` in the output
directory and ignore it. It is intermittent — measured at 3 runs in 4 before the fix, 0 in 4
after — so a clean run is not proof the fix is in place.

**Results directory contains part-files from two different runs**
OneDrive/Dropbox lock — step 5. Delete the output directory manually, wait for sync to settle,
re-run.

### Other likely ones

Not encountered here, but the usual suspects for this stack.

**`python --version` prints a version you did not expect**
Find out which binary you are actually running rather than guessing:
```powershell
where.exe python                                  # Windows: every match, in PATH order
python -c "import sys; print(sys.executable)"     # the definitive answer
py --list                                         # every registered install
```
On Windows the first hit is often the 0-byte Store alias in
`%LOCALAPPDATA%\Microsoft\WindowsApps`, which is not a Python at all. Note also that a shell
opened *before* you installed something still carries the old `PATH` — reopen it.
None of this matters once the venv is active, provided the venv was created with `py -3.11`.

**`Py4JJavaError` mentioning `UnsupportedClassVersionError` or reflective-access failures**
Wrong JDK — point `JAVA_HOME` at a Java 17 install.

**`AnalysisException: Path does not exist`**
The CSVs are not where the script expects. `DATA_DIR` is relative, so this also happens when
you run from somewhere other than the repo root — the message quotes the resolved absolute
path, which tells you which of the two it is. It must land on the folder *holding* the CSVs
(`data/raw/ml-20m`), not on `data/raw` or the zip.

**Tests pass but the full run is very slow**
Expected on a small machine — it is 20M rows. In `build_session()`, set
`spark.sql.shuffle.partitions` to about 2× your core count and give `spark.driver.memory` more
headroom, then confirm you are not running on a spinning disk.

---

## Appendix A — Google Colab

The assignment allows Colab, and it sidesteps the JDK and winutils setup entirely. Paste into
a cell:

```python
!pip install -q pyspark==3.5.1
!wget -q https://files.grouplens.org/datasets/movielens/ml-20m.zip
!mkdir -p data/raw && unzip -q ml-20m.zip -d data/raw

# upload movielens_analysis.py alongside, then:
!python movielens_analysis.py
```

The paths are constants in the script, so the extract has to land at `data/raw/ml-20m`. The
free tier gives ~2 cores, so drop `spark.sql.shuffle.partitions` to 4 and `spark.driver.memory`
to whatever the instance can spare before running.

Colab already has a JDK, so `pip install pyspark` is genuinely all that is required. Note the
free tier gives ~2 cores and ~12 GB RAM, so expect the full run to take several minutes rather
than ~90 seconds. *(Provided for convenience — this route was not executed while building the
project; the timings quoted elsewhere are all from the local run.)*

## Appendix B — exact versions verified

The numbers reported in [README.md](README.md) and [WALKTHROUGH.md](WALKTHROUGH.md) were
produced on:

```
Windows 11 Pro (26200), 4 cores / 19.8 GB RAM
Python      3.11.9
OpenJDK     17.0.20 (Eclipse Temurin)
pyspark     3.5.1
py4j        0.10.9.7
pytest      9.1.1
winutils    hadoop-3.3.5
dataset     ml-20m (20,000,263 ratings)
```
