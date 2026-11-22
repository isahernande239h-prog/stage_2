"""Runs the JMH microbenchmarks and puts the results together in benchmarks/results/jmh_results.csv.

The benchmarks are in src/test/java/.../benchmark of indexing-service and search-service (they don't go
into the service jars). Each one runs with 1 thread and, the ones that run concurrently inside the
services, also with 2, 4 and 8. The heap is fixed in the @Fork annotations (-Xms2g -Xmx2g).

    mvn install                                  # also compiles the test classes
    python benchmarks/jmh/run_jmh.py --data ~/bd_work/s2_bench/datamart400

--data is a folder with datamarts/datamart.db (the 400-book datamart left behind by the integration
benchmark). With --quick it does fewer iterations, just to check that everything works.
"""
import argparse
import csv
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "benchmarks" / "results"
BOOK = ROOT / "sample_data" / "raw" / "pg64344.txt"

# (module, benchmark, threads)
PLAN = [
    ("indexing-service", "TextProcessingBenchmark.splitHeaderBody", [1]),
    ("indexing-service", "TextProcessingBenchmark.extractMetadata", [1]),
    ("indexing-service", "TextProcessingBenchmark.tokenize", [1, 2, 4, 8]),
    ("indexing-service", "TextProcessingBenchmark.termFrequencies", [1, 2, 4, 8]),
    ("indexing-service", "IndexUpdateBenchmark.prepareDocument", [1, 2, 4, 8]),
    ("indexing-service", "IndexUpdateBenchmark.publishPreparedBook", [1, 2, 4]),
    ("search-service", "QueryBenchmark.search", [1, 2, 4, 8]),
    ("search-service", "QueryBenchmark.rankOnly", [1]),
]


def classpath(module):
    cp_file = ROOT / module / "target" / "jmh-classpath.txt"
    subprocess.run(["mvn", "-q", "-f", str(ROOT / module / "pom.xml"), "dependency:build-classpath",
                    f"-Dmdep.outputFile={cp_file}", "-Dmdep.includeScope=test"], check=True)
    deps = cp_file.read_text().strip()
    return ":".join([str(ROOT / module / "target" / "test-classes"), str(ROOT / module / "target" / "classes"), deps])


def params(benchmark, data):
    if benchmark.startswith("TextProcessing"):
        return ["-p", f"book={BOOK}"]
    if benchmark.startswith("IndexUpdate"):
        return ["-p", f"book={BOOK}", "-p", f"dataDir={data}"]
    return ["-p", f"dataDir={data}"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, type=Path)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    data = args.data.expanduser().resolve()
    if not (data / "datamarts" / "datamart.db").exists():
        sys.exit(f"can't find {data}/datamarts/datamart.db")

    raw = OUT / "jmh_raw"
    raw.mkdir(parents=True, exist_ok=True)
    cps = {m: classpath(m) for m in {p[0] for p in PLAN}}
    quick = ["-wi", "1", "-i", "2", "-w", "1", "-r", "1"] if args.quick else []

    rows = []
    for module, bench, threads in PLAN:
        for t in threads:
            out = raw / f"{bench}_t{t}.csv"
            print(f"== {bench} with {t} thread(s)", flush=True)
            # English locale so the CSV uses a dot as the decimal separator
            subprocess.run(["java", "-Duser.language=en", "-Duser.country=US", "-cp", cps[module],
                            "org.openjdk.jmh.Main", f"{bench}$", "-t", str(t), "-rf", "csv", "-rff", str(out),
                            *params(bench, data), *quick], check=True, cwd=ROOT / module)
            with open(out, newline="") as f:
                for row in csv.DictReader(f):
                    rows.append({"benchmark": row["Benchmark"].split(".")[-2] + "." + row["Benchmark"].split(".")[-1],
                                 "threads": row["Threads"], "mode": row["Mode"], "samples": row["Samples"],
                                 "score": row["Score"], "error_999": row["Score Error (99.9%)"], "unit": row["Unit"]})

    with open(OUT / "jmh_results.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} rows -> {OUT / 'jmh_results.csv'}")


if __name__ == "__main__":
    main()
