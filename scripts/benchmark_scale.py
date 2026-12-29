"""Run the full Spark comparison on deterministic synthetic inputs. Python 3.9+."""
import argparse
import csv
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from generate_sample import movies

ROOT = Path(__file__).resolve().parents[1]
# Keep the input layout fixed and rotate each size through all run positions.
CASES = [1, 10, 100]
MIB = 1024 ** 2


def generate(path, copies):
    """Repeat the sample distribution with a fresh numeric ID for every movie."""
    base = list(movies())
    if len(base) != 112:
        raise ValueError("Expected a 112-row sample")
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        for i in range(copies * len(base)):
            row = base[i % len(base)].copy()
            row[3] = i + 1
            writer.writerow(row)


def check_results(folder, copies):
    def read(name):
        return json.loads((folder / name).read_text(encoding="utf-8"))

    audit = read("validation/data_quality.json")
    if any(audit[key] != 112 * copies for key in ("rdd_records", "dataframe_records")):
        raise ValueError("Unexpected input coverage")
    with (folder / "validation/comparison_summary.csv").open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    if [row["analysis"] for row in rows] != [f"A{i:02}" for i in range(1, 20)]:
        raise ValueError("Incomplete comparison")
    if any(r["status"] != "PASS" or r["difference_count"] != "0" for r in rows):
        raise ValueError("RDD and DataFrame disagree")
    # Guard against both paths dropping the same records in the expanded sample.
    for mode in ("rdd", "dataframe"):
        if len(read(f"{mode}/A11.json")) != 100 * copies:
            raise ValueError(f"Unexpected A11 coverage for {mode}")


def shuffle_bytes(path):
    tasks, incomplete, read, written = map(int, path.read_text(encoding="utf-8").strip().split(","))
    if incomplete or min(tasks, read, written) <= 0:
        raise ValueError("Unsuccessful tasks or incomplete shuffle metrics")
    return tasks, read, written


def run(folder, copies):
    import psutil

    inputs, results, metrics = (folder / name for name in ("input.csv", "results", "metrics.csv"))
    generate(inputs, copies)
    command = [
        "java", "-Xmx2g", "-Dfile.encoding=UTF-8", "-Dtmdb.master=local[2]",
        "-Dspark.extraListeners=tmdb.ScaleMetrics", f"-Dtmdb.metrics={metrics}",
        "-cp", os.pathsep.join(("target/classes", "target/test-classes", "target/dependency/*")),
        "tmdb.app.RunAllAnalyses", str(inputs.relative_to(ROOT)), str(results),
    ]
    peak = 0
    start = time.perf_counter()
    with subprocess.Popen(command, cwd=ROOT, stdout=subprocess.DEVNULL,
                          env={**os.environ, "SPARK_LOCAL_IP": "127.0.0.1"}) as proc:
        jvm = psutil.Process(proc.pid)
        while proc.poll() is None:
            try:
                peak = max(peak, jvm.memory_info().rss)
            except psutil.NoSuchProcess:
                break
            time.sleep(0.05)
        code = proc.wait()
    elapsed = time.perf_counter() - start
    if code or not peak:
        raise RuntimeError(f"JVM exit code {code}, sampled RSS {peak}")
    check_results(results, copies)
    tasks, read, written = shuffle_bytes(metrics)
    return (112 * copies, f"{elapsed:.2f}", f"{peak / MIB:.1f}",
            tasks, read, written, 19, 100 * copies)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=3, choices=range(1, 11))
    args = parser.parse_args()
    if not (ROOT / "target/test-classes/tmdb/ScaleMetrics.class").is_file():
        parser.error("Run Maven test-compile dependency:copy-dependencies first (see README)")
    output = ROOT / "output"
    output.mkdir(exist_ok=True)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["round", "rows", "wall_s", "peak_rss_mib", "tasks",
                     "shuffle_read_bytes", "shuffle_write_bytes", "pairs_passed", "a11_rows"])
    for i in range(args.rounds):
        first = i % len(CASES)
        for copies in CASES[first:] + CASES[:first]:
            with tempfile.TemporaryDirectory(prefix="scale-", dir=output) as tmp:
                writer.writerow([i + 1, *run(Path(tmp), copies)])
                sys.stdout.flush()


if __name__ == "__main__":
    main()
