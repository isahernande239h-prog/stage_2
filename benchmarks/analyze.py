"""Tablas y graficas de los benchmarks de la fase 2.

    python benchmarks/analyze.py

Lee benchmarks/results/{jmh_results,pipeline,search_load}.csv y escribe benchmarks/results/tables.md
y las figuras en benchmarks/results/figures/.
"""
import csv
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parent
RES = ROOT / "results"
FIG = RES / "figures"
COLORS = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]
MARKERS = ["o", "s", "^", "D", "v"]
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e4e3df"

plt.rcParams.update({
    "font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False, "figure.dpi": 150,
    "lines.linewidth": 2, "lines.markersize": 5,
})


def load(name):
    path = RES / f"{name}.csv"
    if not path.exists():
        return []
    rows = []
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            for k, v in row.items():
                try:
                    row[k] = int(v)
                except (TypeError, ValueError):
                    try:
                        row[k] = float(v)
                    except (TypeError, ValueError):
                        pass
            rows.append(row)
    return rows


def mean(rows, key):
    v = [r[key] for r in rows if isinstance(r.get(key), (int, float))]
    return statistics.mean(v) if v else float("nan")


def ms(rows, key, digits=1):
    v = [r[key] for r in rows if isinstance(r.get(key), (int, float))]
    if not v:
        return "-"
    sd = statistics.stdev(v) if len(v) > 1 else 0.0
    return f"{statistics.mean(v):.{digits}f} ± {sd:.{digits}f}"


def table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def save(fig, name):
    FIG.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(FIG / f"{name}.png", bbox_inches="tight")
    plt.close(fig)


def jmh_section(out):
    rows = load("jmh_results")
    if not rows:
        return
    out.append("### Microbenchmarks JMH (tiempo medio por operacion)\n")
    out.append(table(["benchmark", "hilos", "ms/op", "error IC 99,9 %", "throughput relativo a 1 hilo"],
                     [[r["benchmark"], r["threads"], f"{r['score']:.4f}", f"{r['error_999']:.4f}"
                       if isinstance(r["error_999"], float) else "-", relative(rows, r)] for r in rows]))

    concurrent = ["TextProcessingBenchmark.tokenize", "TextProcessingBenchmark.termFrequencies",
                  "IndexUpdateBenchmark.prepareDocument", "IndexUpdateBenchmark.publishPreparedBook",
                  "QueryBenchmark.search"]
    fig, ax = plt.subplots(figsize=(5.6, 3.0))
    threads = sorted({r["threads"] for r in rows})
    ax.plot(threads, threads, color=INK2, linewidth=1, linestyle="--", label="ideal")
    for i, b in enumerate(concurrent):
        pts = sorted((r["threads"], float(relative(rows, r))) for r in rows if r["benchmark"] == b)
        if pts:
            ax.plot([p[0] for p in pts], [p[1] for p in pts], marker=MARKERS[i], color=COLORS[i], label=b.split(".")[1])
    ax.set_xlabel("hilos")
    ax.set_ylabel("throughput / throughput con 1 hilo")
    ax.set_xticks(threads)
    ax.legend(fontsize=8, loc="upper left")
    save(fig, "jmh_scaling")


def relative(rows, r):
    base = [x for x in rows if x["benchmark"] == r["benchmark"] and x["threads"] == 1]
    if not base:
        return "-"
    # avgt: cada hilo tarda score ms por operacion -> throughput = hilos / score
    return f"{(r['threads'] / r['score']) / (1 / base[0]['score']):.2f}"


def pipeline_section(out):
    rows = load("pipeline")
    if not rows:
        return
    configs = []
    for r in rows:
        key = (r["factor"], r["workers"], r["ingestion_replicas"], r["indexing_replicas"])
        if key not in configs:
            configs.append(key)
    groups = defaultdict(list)
    for r in rows:
        groups[(r["factor"], r["workers"], r["ingestion_replicas"], r["indexing_replicas"])].append(r)

    digests = {r.get("datamart_digest") for r in rows}
    out.append("\n### Pipeline completo (400 libros, tiempos medios por libro)\n")
    out.append(f"Contenido final del datamart en las {len(rows)} ejecuciones: "
               + ("identico" if len(digests) == 1 and None not in digests else f"{len(digests)} resumenes distintos")
               + f" ({', '.join(sorted(str(d) for d in digests))}).\n")
    out.append(table(["factor", "W", "rep. ingesta", "rep. indexacion", "libros/s", "ingesta (ms)", "espera cola (ms)",
                      "indexacion (ms)", "· preparar", "· espera lock", "· escribir", "verificar (ms)",
                      "orquestador (ms)"],
                     [[*k, ms(g, "books_per_s", 2), ms(g, "ingest_ms"), ms(g, "queue_wait_ms"), ms(g, "index_ms"),
                       ms(g, "prepare_ms"), ms(g, "lock_wait_ms"), ms(g, "write_ms"), ms(g, "verify_ms", 2),
                       ms(g, "orchestrator_ms", 2)] for k in configs for g in [groups[k]]]))
    out.append("\n### Recursos durante el pipeline (CPU media, 100 % = un nucleo; memoria residente maxima)\n")
    out.append(table(["factor", "W", "ing", "idx", "CPU host (%)", "CPU ingestion", "CPU indexing", "CPU search",
                      "CPU control", "RSS ingestion (MB)", "RSS indexing (MB)", "RSS search (MB)", "RSS control (MB)"],
                     [[*k, ms(g, "cpu_host_pct"), ms(g, "cpu_ingestion_pct", 0), ms(g, "cpu_indexing_pct", 0),
                       ms(g, "cpu_search_pct", 0), ms(g, "cpu_control_pct", 0), ms(g, "rss_ingestion_mb", 0),
                       ms(g, "rss_indexing_mb", 0), ms(g, "rss_search_mb", 0), ms(g, "rss_control_mb", 0)]
                      for k in configs for g in [groups[k]]]))

    workers = [k for k in configs if k[0] == "workers"]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(8.0, 2.9))
    xs = [k[1] for k in workers]
    a1.errorbar(xs, [mean(groups[k], "books_per_s") for k in workers],
                yerr=[statistics.stdev([r["books_per_s"] for r in groups[k]]) if len(groups[k]) > 1 else 0 for k in workers],
                marker="o", color=COLORS[0], capsize=2)
    a1.set_xscale("log", base=2)
    a1.set_xticks(xs)
    a1.set_xticklabels(xs)
    a1.set_xlabel("workers del orquestador (W)")
    a1.set_ylabel("libros indexados por segundo")
    a1.set_ylim(bottom=0)
    bottom = [0.0] * len(workers)
    for i, (key, label) in enumerate([("prepare_ms", "preparar"), ("lock_wait_ms", "esperar el lock"),
                                      ("write_ms", "escribir")]):
        ys = [mean(groups[k], key) for k in workers]
        a2.bar([str(x) for x in xs], ys, bottom=bottom, color=COLORS[i], label=label, edgecolor="white", linewidth=1)
        bottom = [b + y for b, y in zip(bottom, ys)]
    a2.set_xlabel("workers del orquestador (W)")
    a2.set_ylabel("ms por libro en POST /index/update")
    a2.legend(loc="upper left")
    save(fig, "pipeline_workers")

    reps = [k for k in configs if k[1] == 8]
    fig, ax = plt.subplots(figsize=(5.4, 2.7))
    labels = [f"ing {k[2]} / idx {k[3]}" for k in reps]
    ax.bar(labels, [mean(groups[k], "books_per_s") for k in reps], color=COLORS[0], width=0.6,
           yerr=[statistics.stdev([r["books_per_s"] for r in groups[k]]) if len(groups[k]) > 1 else 0 for k in reps],
           error_kw={"elinewidth": 0.8, "capsize": 2, "ecolor": INK2})
    ax.set_ylabel("libros/s (W = 8)")
    ax.tick_params(axis="x", labelsize=8)
    save(fig, "pipeline_replicas")


def search_section(out):
    rows = load("search_load")
    if not rows:
        return
    configs = []
    for r in rows:
        key = (r["factor"], r["replicas"], str(r["http_threads"]))
        if key not in configs:
            configs.append(key)
    groups = defaultdict(list)
    for r in rows:
        groups[(r["factor"], r["replicas"], str(r["http_threads"]), r["concurrency"])].append(r)
    conc = sorted({r["concurrency"] for r in rows})

    out.append("\n### Busqueda bajo carga (GET /search, datamart de 400 libros)\n")
    trows = []
    for k in configs:
        for c in conc:
            g = groups[(*k, c)]
            if g:
                trows.append([k[1], k[2], c, ms(g, "throughput_rps", 0), ms(g, "p50_ms", 2), ms(g, "p95_ms", 2),
                              ms(g, "p99_ms", 2), ms(g, "cpu_search_pct", 0), ms(g, "cpu_client_pct", 0),
                              ms(g, "cpu_host_pct", 0), ms(g, "rss_search_mb", 0), int(sum(r["errors"] for r in g))])
    out.append(table(["replicas", "hilos Jetty", "clientes", "peticiones/s", "p50 (ms)", "p95 (ms)", "p99 (ms)",
                      "CPU search (% nucleo)", "CPU cliente (% nucleo)", "CPU host (%)", "RSS search (MB)", "errores"],
                     trows))

    names = {k: (f"{k[1]} replica" + ("s" if k[1] > 1 else "") + (f", Jetty {k[2]} hilos" if k[2] != "8-250" else ""))
             for k in configs}
    fig, axes = plt.subplots(1, 3, figsize=(9.0, 2.8))
    for i, k in enumerate(configs):
        for ax, key in zip(axes, ["throughput_rps", "p95_ms", "cpu_search_pct"]):
            ax.plot(conc, [mean(groups[(*k, c)], key) for c in conc], marker=MARKERS[i], color=COLORS[i],
                    label=names[k])
    for ax, label in zip(axes, ["peticiones/s", "latencia p95 (ms)", "CPU de Search (% de un nucleo)"]):
        ax.set_xscale("log", base=2)
        ax.set_xticks(conc)
        ax.set_xticklabels(conc)
        ax.set_xlabel("clientes concurrentes")
        ax.set_ylabel(label)
    # leyenda encima de la figura: dentro de un eje, tight_layout descoloca los paneles
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, ncol=4, loc="lower center", bbox_to_anchor=(0.5, 1.0), fontsize=8)
    save(fig, "search_load")


def main():
    out = ["# Resultados de los benchmarks de la fase 2 (generado por benchmarks/analyze.py)\n"]
    jmh_section(out)
    pipeline_section(out)
    search_section(out)
    (RES / "tables.md").write_text("\n".join(out) + "\n")
    print("tablas ->", RES / "tables.md")


if __name__ == "__main__":
    main()
