"""Starts and stops the whole system on this machine: Ingestion, Indexing and Search (with N replicas each)
and the Control Module. All the processes share the same data folder.

    python scripts/deploy.py start --data data --ingestion 2 --indexing 1 --search 2 --workers 4
    python scripts/deploy.py status --data data
    python scripts/deploy.py stop --data data

Ports: control 7005 (macOS uses 7000); ingestion replicas 7001, 7011, 7021...; indexing 7002, 7012...;
search 7003, 7013... (they can be moved with --base-port).
It is also used as a module by api-checks and the integration benchmarks.
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
JARS = {
    "ingestion": ROOT / "ingestion-service" / "target" / "ingestion-service.jar",
    "indexing": ROOT / "indexing-service" / "target" / "indexing-service.jar",
    "search": ROOT / "search-service" / "target" / "search-service.jar",
    "control": ROOT / "control-module" / "target" / "control-module.jar",
}
OFFSET = {"control": 5, "ingestion": 1, "indexing": 2, "search": 3}


def port_for(service, replica, base_port=7000):
    return base_port + OFFSET[service] + 10 * replica


def wait_health(url, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url + "/health", timeout=1) as r:
                if r.status == 200:
                    return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"{url} is not answering /health")


class Deployment:
    def __init__(self, data, ingestion=1, indexing=1, search=1, workers=4, gutenberg="https://www.gutenberg.org",
                 min_interval_ms=1000, http_threads=0, heap="1g", base_port=7000, autostart=True,
                 extra_env=None, only_search=False):
        self.data = Path(data).resolve()
        self.replicas = {"ingestion": ingestion, "indexing": indexing, "search": search}
        self.workers = workers
        self.gutenberg = gutenberg
        self.min_interval_ms = min_interval_ms
        self.http_threads = http_threads
        self.heap = heap
        self.base_port = base_port
        self.autostart = autostart
        self.extra_env = extra_env or {}
        self.only_search = only_search   # to measure search on a datamart that is already built
        self.processes = []   # (service, replica, url, Popen)

    def urls(self, service):
        if service == "control":
            return [f"http://127.0.0.1:{port_for('control', 0, self.base_port)}"]
        return [f"http://127.0.0.1:{port_for(service, i, self.base_port)}" for i in range(self.replicas[service])]

    def _spawn(self, service, replica, env):
        port = port_for(service, replica, self.base_port)
        logs = self.data / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        full_env = dict(os.environ, PORT=str(port), DATA_DIR=str(self.data),
                        HTTP_MAX_THREADS=str(self.http_threads), **env, **self.extra_env)
        log = open(logs / f"{service}-{replica}.log", "w")
        proc = subprocess.Popen(["java", f"-Xms256m", f"-Xmx{self.heap}", "-jar", str(JARS[service])],
                                env=full_env, stdout=log, stderr=subprocess.STDOUT)
        url = f"http://127.0.0.1:{port}"
        self.processes.append((service, replica, url, proc))
        return url

    def start(self):
        for jar in JARS.values():
            if not jar.exists():
                raise SystemExit(f"missing {jar}: build it first with 'mvn install'")
        try:
            self._start_all()
        except Exception:
            self.stop()   # don't leave stray processes behind if something fails to start
            raise
        self._save()
        return self

    def _start_all(self):
        started = []
        if self.only_search:
            for i in range(self.replicas["search"]):
                started.append(self._spawn("search", i, {}))
            for url in started:
                wait_health(url)
            return
        for i in range(self.replicas["ingestion"]):
            started.append(self._spawn("ingestion", i, {"GUTENBERG_BASE_URL": self.gutenberg,
                                                         "INGEST_MIN_INTERVAL_MS": str(self.min_interval_ms)}))
        for i in range(self.replicas["indexing"]):
            started.append(self._spawn("indexing", i, {}))
        for i in range(self.replicas["search"]):
            started.append(self._spawn("search", i, {}))
        for url in started:
            wait_health(url)
        control = self._spawn("control", 0, {
            "INGESTION_URLS": ",".join(self.urls("ingestion")),
            "INDEXING_URLS": ",".join(self.urls("indexing")),
            "SEARCH_URLS": ",".join(self.urls("search")),
            "WORKERS": str(self.workers),
            "AUTOSTART": str(self.autostart).lower(),
        })
        wait_health(control)

    def _save(self):
        run = self.data / "run"
        run.mkdir(parents=True, exist_ok=True)
        info = [{"service": s, "replica": r, "url": u, "pid": p.pid} for s, r, u, p in self.processes]
        (run / "processes.json").write_text(json.dumps(info, indent=2))

    def stop(self):
        for _, _, _, proc in reversed(self.processes):
            proc.terminate()
        for _, _, _, proc in self.processes:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        self.processes.clear()
        (self.data / "run" / "processes.json").unlink(missing_ok=True)


def stop_from_file(data):
    info_file = Path(data).resolve() / "run" / "processes.json"
    if not info_file.exists():
        print("nothing is running in", data)
        return
    for p in json.loads(info_file.read_text()):
        try:
            os.kill(p["pid"], signal.SIGTERM)
            print(f"stopped {p['service']} #{p['replica']} (pid {p['pid']})")
        except ProcessLookupError:
            pass
    info_file.unlink()


def status_from_file(data):
    info_file = Path(data).resolve() / "run" / "processes.json"
    if not info_file.exists():
        print("nothing is running in", data)
        return
    for p in json.loads(info_file.read_text()):
        try:
            with urllib.request.urlopen(p["url"] + "/health", timeout=1) as r:
                state = "up" if r.status == 200 else f"HTTP {r.status}"
        except OSError:
            state = "down"
        print(f"{p['service']:<10} #{p['replica']}  {p['url']:<24} pid {p['pid']:<7} {state}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=("start", "stop", "status"))
    ap.add_argument("--data", default="data")
    ap.add_argument("--ingestion", type=int, default=1, help="Ingestion replicas")
    ap.add_argument("--indexing", type=int, default=1, help="Indexing replicas")
    ap.add_argument("--search", type=int, default=1, help="Search replicas")
    ap.add_argument("--workers", type=int, default=4, help="worker threads of the Control Module")
    ap.add_argument("--gutenberg", default="https://www.gutenberg.org", help="base URL (or a local mirror)")
    ap.add_argument("--min-interval-ms", type=int, default=1000, help="pause between downloads, per replica")
    ap.add_argument("--http-threads", type=int, default=0, help="Jetty threads per process (0 = default)")
    ap.add_argument("--heap", default="1g")
    ap.add_argument("--base-port", type=int, default=7000)
    args = ap.parse_args()

    if args.command == "stop":
        stop_from_file(args.data)
    elif args.command == "status":
        status_from_file(args.data)
    else:
        dep = Deployment(args.data, args.ingestion, args.indexing, args.search, args.workers, args.gutenberg,
                         args.min_interval_ms, args.http_threads, args.heap, args.base_port)
        dep.start()
        for service, replica, url, proc in dep.processes:
            print(f"{service:<10} #{replica}  {url}  pid {proc.pid}")
        print("logs in", dep.data / "logs")
        sys.exit(0)  # the processes keep running; stop them with 'stop'


if __name__ == "__main__":
    main()
