"""Cross-check both Spark outputs using independent sample oracles (Python 3.9+)."""
import csv
import json
import math
from collections import Counter
from pathlib import Path

HOME = Path(__file__).resolve().parents[1]
RESULTS = HOME / "output" / "results"

def load(mode, key):
    return json.loads((RESULTS / mode / (key + ".json")).read_text(encoding="utf-8"))

def check(ok, message):
    if not ok:
        raise ValueError(message)

with (HOME / "data" / "sample.csv").open(encoding="utf-8", newline="") as src:
    movies = list(csv.reader(src))
check(len(movies) == 112 and all(len(m) == 20 for m in movies), "sample schema")
with (RESULTS / "validation" / "comparison_summary.csv").open(encoding="utf-8") as src:
    summary = list(csv.DictReader(src))
check([r["analysis"] for r in summary] == [f"A{i:02}" for i in range(1, 20)], "coverage")
check(all(r["status"] == "PASS" and r["difference_count"] == "0" for r in summary), "different results")
genres = Counter()
for m in movies:
    genres.update({g["name"] for g in json.loads(m[1])})
positive = [(int(m[3]), int(m[0]), int(m[12])) for m in movies if int(m[0]) > 0 and int(m[12]) > 0]
check(len(genres) == 12 and genres["Drama"] == 38 and len(positive) == 100, "sample changed")
for mode in ("rdd", "dataframe"):
    counts = [(r["name"], r["count"]) for r in load(mode, "A01")]
    check(counts == sorted(genres.items(), key=lambda pair: (-pair[1], pair[0])), f"{mode} A01")
    check(load(mode, "A04") == [{"name": 95, "count": 103}], f"{mode} A04")
    actual = [(r["id"], r["x"], r["y"]) for r in load(mode, "A11")]
    check(actual == positive, f"{mode} A11")
    check(math.isclose(sum(r["share"] for r in load(mode, "A16")), 1.0), f"{mode} A16")
    check(len(load(mode, "A19")) == 56, f"{mode} A19")
print("PASS: 19 comparisons, both pipelines checked against A01/A04/A11/A16/A19 sample invariants")
