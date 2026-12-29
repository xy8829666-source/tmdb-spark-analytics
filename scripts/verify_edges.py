"""Exercise the compiled Spark application on tiny, disposable synthetic fixtures."""
import csv
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE_RESULTS = ROOT / "output/results"
JAVA = ["java", "-Dfile.encoding=UTF-8", "-Xmx2g", "-cp",
        os.pathsep.join(("target/classes", "target/dependency/*"))]
BOTH = ("rdd", "dataframe")


def check(ok, message):
    if not ok:
        raise AssertionError(message)


def invoke(app, *args, failure=False):
    result = subprocess.run(JAVA + ["tmdb.app." + app, *map(str, args)], cwd=ROOT,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            encoding="utf-8", errors="replace", timeout=300)
    if (result.returncode != 0) != failure:
        raise RuntimeError(result.stdout[-2000:])
    return result.stdout


def fixture(path, records):
    # Six numeric IDs, a gap in calendar years, blank dates and missing amounts.
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output, lineterminator="\n")
        for key, date, budget, revenue in records:
            genre = "Comedy" if key == 2 else "Drama"
            title = "Sample " + str(key)
            writer.writerow([budget, json.dumps([{"name": genre}]), "", key, "[]",
                             "en", title, "", 7, "[]", "[]", date, revenue, 95,
                             "[]", "Released", "", title, 6, 120])


def summary(out):
    with (out / "validation/comparison_summary.csv").open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    check([r["analysis"] for r in rows] == [f"A{i:02}" for i in range(1, 20)],
          "expected exactly 19 comparisons")
    return rows


def differences(tmp):
    # Only mutate disposable JSON copies. Never write to the reference outputs.
    out = tmp / "negative"
    for mode in BOTH:
        (out / mode).mkdir(parents=True)
        for i in range(1, 20):
            source = BASE_RESULTS / mode / f"A{i:02}.json"
            shutil.copyfile(source, out / mode / source.name)
    target = out / "dataframe/A01.json"
    rows = json.loads(target.read_text(encoding="utf-8"))
    rows[0]["count"] += 1
    target.write_text(json.dumps(rows), encoding="utf-8")
    invoke("CompareResults", out, failure=True)
    rows = summary(out)
    check([(r["analysis"], r["difference_count"]) for r in rows if r["status"] == "FAIL"]
          == [("A01", "1")], "expected exactly the injected A01 difference")
    check(sum(r["status"] == "PASS" for r in rows) == 18, "unexpected comparison status")
    print("PASS A01 injected mismatch only", flush=True)


def run_edges(tmp):
    records = [(1, "2005-01-01", 100, 500), (2, "2007-01-01", 100, 200),
               (3, "", 100, 700), (4, "2005-01-02", "", 300),
               (5, "2007-01-02", 100, ""), (6, "", "", "")]
    path = tmp / "synthetic.csv"
    fixture(path, records[:1] + [("01", "2006-01-01", 20, 300)])
    log = invoke("DataAudit", path, tmp / "duplicate", failure=True)
    check("Expected unique positive IDs" in log, "input failed for the wrong reason")
    print("PASS duplicate ID rejected after numerical conversion", flush=True)

    fixture(path, records)
    out = tmp / "sparse" / "results"
    invoke("RunAllAnalyses", path, out)
    check(all(r["status"] == "PASS" and r["difference_count"] == "0"
              for r in summary(out)), "sparse comparison failed")
    for mode in BOTH:
        def read(key):
            return json.loads((out / mode / (key + ".json")).read_text(encoding="utf-8"))

        check({r["id"] for r in read("A08")} == {1, 2, 4, 5}, "blank dates")
        for key in ("A12", "A13", "A14", "A15", "A19"):
            check({r["year"] for r in read(key)} == {2005, 2007}, "missing year " + key)
        check(any(r["year"] == 2005 and r["name"] == "Comedy" and r["count"] == 0
                  for r in read("A12")), "unobserved genre in a populated year")
        check([(r["year"], r["count"], r["average"]) for r in read("A19")]
              == [(2005, 2, 400), (2007, 1, 200)], "revenue by year")
        check({r["id"] for r in read("A07")} == {1, 2, 3, 5}, "missing budget")
        check({r["id"] for r in read("A11")} == {1, 2, 3}, "missing amount")
        pairs = read("A17")
        check(len(pairs) == 11 and {p["metric"] for p in pairs}
              == {"budget", "vote_count", "popularity"}, "pairwise eligibility")
        check(all(p.get("pearson", "missing") is None for p in pairs), "constant vector")
        check(all(p["n"] == (3 if p["metric"] == "budget" else 4) for p in pairs),
              "pairwise count")
    print("PASS sparse years, blank dates, missing amounts, constant vectors, 19 pairs", flush=True)

    # Only one observed year. A fitted slope cannot be inferred.
    fixture(path, [records[0], records[3]])
    out = tmp / "one-year" / "results"
    invoke("RunAllAnalyses", path, out)
    check(all(r["status"] == "PASS" for r in summary(out)), "single-year comparison")
    for mode in BOTH:
        for key in ("A13", "A14", "A15"):
            rows = json.loads((out / mode / (key + ".json")).read_text(encoding="utf-8"))
            check(rows and all(r.get("slope", "missing") is None for r in rows), key)
    print("PASS singleton year slopes undefined, 19 pairs", flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=ROOT / "output") as work:
        differences(Path(work))
        run_edges(Path(work))
