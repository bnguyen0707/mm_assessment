import os
import sys
from pathlib import Path

# The tests import movielens_analysis.py from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# The tests build DataFrames from Python literals, which does spawn Python
# workers — unlike the job itself, which is pure Catalyst. Pin them to this
# interpreter so `pytest` needs no environment beyond an activated venv.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
