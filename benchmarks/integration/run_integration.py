"""Benchmarks de integracion: el sistema completo en esta maquina.

    python benchmarks/integration/run_integration.py env
    python benchmarks/integration/run_integration.py pipeline --reps 3
    python benchmarks/integration/run_integration.py search --reps 3

pipeline: ingesta + indexacion + verificacion de los 400 libros de corpus_ids.txt, servidos por un
espejo HTTP local (sin pausa entre descargas), cambiando un factor cada vez: hilos worker del
orquestador, replicas de Ingestion y replicas de Indexing. Mide libros/s, el desglose de tiempos por
libro (sale de control.db) y la CPU y memoria de cada proceso.

search: carga de GET /search sobre el datamart de 400 libros que deja la campana pipeline, variando
los clientes concurrentes, las replicas de Search y el tamano del pool de Jetty.

Resultados en benchmarks/results/*.csv. Al relanzar se saltan las ejecuciones que ya estan hechas.
"""
import argparse
import csv
import hashlib
import json
import platform
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from deploy import Deployment  # noqa: E402
from mirror_server import serve  # noqa: E402

RESULTS = ROOT / "benchmarks" / "results"
IDS = [int(x) for x in (ROOT / "benchmarks" / "integration" / "corpus_ids.txt").read_text().split()]
LOAD_TESTER = ROOT / "load-tester" / "target" / "load-tester.jar"
MIRROR_PORT = 8770
BASE_PORT = 7200

# (factor que se cambia, workers, replicas de ingestion, replicas de indexing)
PIPELINE = [("workers", 1, 1, 1), ("workers", 2, 1, 1), ("workers", 4, 1, 1), ("workers", 8, 1, 1),
            ("workers", 16, 1, 1), ("ingestion_replicas", 8, 2, 1), ("ingestion_replicas", 8, 4, 1),
            ("indexing_replicas", 8, 1, 2), ("indexing_replicas", 8, 1, 4)]
# (factor, replicas de search, hilos de jetty; 0 = por defecto de Javalin, 8..250)
SEARCH = [("concurrency", 1, 0), ("replicas", 2, 0), ("replicas", 4, 0), ("jetty_threads", 1, 8)]
CONCURRENCY = [1, 2, 4, 8, 16, 32, 64]


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def http(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


class Sampler(threading.Thread):
    """Cada 0,5 s: % de CPU (100 = un nucleo) y memoria residente de cada proceso, y CPU del host."""

    def __init__(self, groups):
        super().__init__(daemon=True)
        self.groups = {g: [psutil.Process(pid) for pid in pids] for g, pids in groups.items()}
        self.samples = {g: [] for g in self.groups}
        self.host = []
        self.done = threading.Event()
        for procs in self.groups.values():
            for p in procs:
                p.cpu_percent(None)
        psutil.cpu_percent(None)

    def run(self):
        while not self.done.wait(0.5):
            self.host.append(psutil.cpu_percent(None))
            for g, procs in self.groups.items():
                cpu = rss = 0.0
                for p in procs:
                    try:
                        cpu += p.cpu_percent(None)
                        rss += p.memory_info().rss
                    except psutil.Error:
                        pass
                self.samples[g].append((cpu, rss))

    def summary(self):
        self.done.set()
        self.join()
        out = {"cpu_host_pct": round(sum(self.host) / max(1, len(self.host)), 1)}
        for g, rows in self.samples.items():
            if rows:
                out[f"cpu_{g}_pct"] = round(sum(r[0] for r in rows) / len(rows), 1)
                out[f"rss_{g}_mb"] = round(max(r[1] for r in rows) / 1e6, 1)
        return out


class Csv:
    def __init__(self, name):
        self.path = RESULTS / f"{name}.csv"
        self.rows = []
        if self.path.exists():
            with open(self.path, newline="") as f:
                self.rows = list(csv.DictReader(f))
        self.done = {r["run_id"] for r in self.rows}

    def add(self, row):
        self.rows.append(row)
        self.done.add(row["run_id"])
        fields = []
        for r in self.rows:
            fields.extend(k for k in r if k not in fields)
        RESULTS.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows(self.rows)


def processes_by_service(dep):
    groups = {}
    for service, _, _, proc in dep.processes:
        groups.setdefault(service, []).append(proc.pid)
    return groups


# ------------------------------------------------------------------ pipeline

def task_times(data):
    con = sqlite3.connect(str(data / "control" / "control.db"))
    cols = ["ingest_ms", "queue_wait_ms", "index_ms", "prepare_ms", "lock_wait_ms", "write_ms", "verify_ms",
            "orchestrator_ms"]
    row = con.execute("SELECT " + ", ".join(f"AVG({c})" for c in cols) + " FROM tasks WHERE state = 'INDEXED'").fetchone()
    p95 = con.execute("SELECT index_ms FROM tasks WHERE state = 'INDEXED' ORDER BY index_ms").fetchall()
    con.close()
    out = {c: round(v, 2) for c, v in zip(cols, row)}
    out["index_ms_p95"] = round(p95[int(0.95 * (len(p95) - 1))][0], 2) if p95 else None
    return out


def save_datamart(data, dest):
    """Copia el datamart final (con el WAL ya volcado) para el benchmark de busqueda y JMH."""
    con = sqlite3.connect(str(data / "datamarts" / "datamart.db"))
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.close()
    (dest / "datamarts").mkdir(parents=True, exist_ok=True)
    shutil.copy(data / "datamarts" / "datamart.db", dest / "datamarts" / "datamart.db")


def datamart_digest(data):
    """Resumen del contenido final del datamart: tiene que salir igual en todas las configuraciones."""
    con = sqlite3.connect(str(data / "datamarts" / "datamart.db"))
    h = hashlib.sha256()
    postings = 0
    for term, book_id, tf in con.execute("SELECT term, book_id, tf FROM postings ORDER BY term, book_id"):
        h.update(f"{term}\t{book_id}\t{tf}\n".encode())
        postings += 1
    for row in con.execute("SELECT book_id, title, author, language, year, release_year FROM books ORDER BY book_id"):
        h.update(("\t".join("" if v is None else str(v) for v in row) + "\n").encode())
    con.close()
    return {"postings": postings, "datamart_digest": h.hexdigest()[:16]}


def campaign_pipeline(opts):
    results = Csv("pipeline")
    server = serve(opts.cache, MIRROR_PORT)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    data = opts.work / "pipeline"
    try:
        for rep in range(opts.reps):
            for factor, workers, ing, idx in PIPELINE:
                run_id = f"{factor}|{workers}|{ing}|{idx}|{rep}"
                if run_id in results.done:
                    continue
                shutil.rmtree(data, ignore_errors=True)
                dep = Deployment(data, ingestion=ing, indexing=idx, search=1, workers=workers,
                                 gutenberg=f"http://127.0.0.1:{MIRROR_PORT}", min_interval_ms=0,
                                 base_port=BASE_PORT)
                dep.start()
                control = dep.urls("control")[0]
                sampler = Sampler(processes_by_service(dep))
                sampler.start()
                t0 = time.perf_counter()
                http("POST", f"{control}/control/books", {"book_ids": IDS})
                while True:
                    tasks = http("GET", f"{control}/control/status")["tasks"]
                    finished = tasks["INDEXED"] + tasks["SKIPPED"] + tasks["FAILED"]
                    if finished == len(IDS) or time.perf_counter() - t0 > 1800:
                        break
                    time.sleep(0.2)
                elapsed = time.perf_counter() - t0
                resources = sampler.summary()
                dep.stop()
                row = {"run_id": run_id, "factor": factor, "workers": workers, "ingestion_replicas": ing,
                       "indexing_replicas": idx, "rep": rep, "books": len(IDS), "indexed": tasks["INDEXED"],
                       "skipped": tasks["SKIPPED"], "failed": tasks["FAILED"], "elapsed_s": round(elapsed, 2),
                       "books_per_s": round(tasks["INDEXED"] / elapsed, 3), **task_times(data), **resources,
                       **datamart_digest(data)}
                results.add(row)
                log(f"pipeline {run_id}: {row['books_per_s']} libros/s, lock_wait {row['lock_wait_ms']} ms")
                if not (opts.work / "datamart400" / "datamarts" / "datamart.db").exists() and tasks["INDEXED"] == len(IDS):
                    save_datamart(data, opts.work / "datamart400")
    finally:
        server.shutdown()


# ------------------------------------------------------------------ busqueda

def load(urls, concurrency, duration, warmup):
    proc = subprocess.Popen(["java", "-Xms256m", "-Xmx1g", "-jar", str(LOAD_TESTER), "--urls", ",".join(urls),
                             "--concurrency", str(concurrency), "--duration", str(duration), "--warmup", str(warmup)],
                            stdout=subprocess.PIPE, text=True)
    return proc


def campaign_search(opts):
    source = opts.work / "datamart400"
    if not (source / "datamarts" / "datamart.db").exists():
        sys.exit("falta el datamart de 400 libros: lanza antes la campana pipeline")
    results = Csv("search_load")
    for factor, replicas, threads in SEARCH:
        pending = [(rep, c) for rep in range(opts.reps) for c in CONCURRENCY
                   if f"{factor}|{replicas}|{threads}|{c}|{rep}" not in results.done]
        if not pending:
            continue
        data = opts.work / "search"
        shutil.rmtree(data, ignore_errors=True)
        shutil.copytree(source, data)
        dep = Deployment(data, search=replicas, http_threads=threads, only_search=True, base_port=BASE_PORT)
        dep.start()
        urls = dep.urls("search")
        try:
            load(urls, 8, 5, 0).communicate()   # calentar la JVM de las replicas
            for rep, c in pending:
                proc = load(urls, c, opts.duration, opts.warmup)
                sampler = Sampler({"search": [p.pid for s, _, _, p in dep.processes], "client": [proc.pid]})
                sampler.start()
                out, _ = proc.communicate()
                resources = sampler.summary()
                r = json.loads(out.strip().splitlines()[-1])
                row = {"run_id": f"{factor}|{replicas}|{threads}|{c}|{rep}", "factor": factor, "replicas": replicas,
                       "http_threads": threads or "8-250", "concurrency": c, "rep": rep,
                       **{k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()
                          if k not in ("concurrency", "replicas")}, **resources}
                results.add(row)
                log(f"search {row['run_id']}: {r['throughput_rps']:.0f} req/s, p95 {r['p95_ms']:.2f} ms")
        finally:
            dep.stop()


def campaign_env(opts):
    def first_line(cmd):
        p = subprocess.run(cmd, capture_output=True, text=True)
        return (p.stdout + p.stderr).strip().splitlines()[0]

    env = {
        "cpu": first_line(["sysctl", "-n", "machdep.cpu.brand_string"]),
        "cores_physical": psutil.cpu_count(logical=False),
        "cores_logical": psutil.cpu_count(),
        "ram_gb": round(psutil.virtual_memory().total / 2 ** 30, 1),
        "os": platform.platform(),
        "disk": "SSD interno (APFS)",
        "java": first_line(["java", "-version"]),
        "service_jvm": "-Xms256m -Xmx1g",
        "jmh_jvm": "-Xms2g -Xmx2g",
        "jetty_default_pool": "Javalin 6.1.3: QueuedThreadPool min 8, max 250",
        "corpus_books": len(IDS),
    }
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / "env.json").write_text(json.dumps(env, indent=2))
    print(json.dumps(env, indent=2))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("campaign", choices=("env", "pipeline", "search"))
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--duration", type=float, default=10, help="segundos de medida por punto (search)")
    ap.add_argument("--warmup", type=float, default=3, help="segundos de calentamiento por punto (search)")
    ap.add_argument("--cache", type=Path, default=Path.home() / "bd_work" / "raw_cache")
    ap.add_argument("--work", type=Path, default=Path.home() / "bd_work" / "s2_bench")
    opts = ap.parse_args()
    {"env": campaign_env, "pipeline": campaign_pipeline, "search": campaign_search}[opts.campaign](opts)


if __name__ == "__main__":
    main()
