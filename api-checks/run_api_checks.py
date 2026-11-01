"""Comprobaciones automaticas de las APIs contra los servicios en marcha.

Arranca un espejo de Gutenberg con los libros de sample_data/, despliega el sistema (2 replicas de
ingesta y 1 de los demas servicios), encola 10 libros y espera a que esten indexados. Despues prueba
la API publica, las internas y las de administracion, y valida cada respuesta con su esquema de
api/openapi.yaml. Deja el resultado en api-checks/results/.

    python api-checks/run_api_checks.py

Necesita los jars compilados (mvn install) y los paquetes de requirements.txt.
"""
import json
import shutil
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import yaml
from openapi_schema_validator import OAS30Validator

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from deploy import Deployment  # noqa: E402
from mirror_server import serve  # noqa: E402

SPEC = yaml.safe_load((ROOT / "api" / "openapi.yaml").read_text())
SAMPLE_IDS = [int(x) for x in (ROOT / "sample_data" / "ids.txt").read_text().split()]
INITIAL, SPARE = SAMPLE_IDS[:10], SAMPLE_IDS[10:]
NO_MARKERS_ID = 9999998
MIRROR_PORT = 8766
BASE_PORT = 7100

SEARCH = f"http://127.0.0.1:{BASE_PORT + 3}"
INGEST = f"http://127.0.0.1:{BASE_PORT + 1}"
INGEST_2 = f"http://127.0.0.1:{BASE_PORT + 11}"
INDEX = f"http://127.0.0.1:{BASE_PORT + 2}"
CONTROL = f"http://127.0.0.1:{BASE_PORT + 5}"

results = []


def request(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read().decode()
            return r.status, (json.loads(raw) if raw else None), dict(r.headers)
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        return e.code, (json.loads(raw) if raw else None), dict(e.headers)


def schema_errors(body, schema_name):
    schema = {"$ref": f"#/components/schemas/{schema_name}", "components": SPEC["components"]}
    errors = sorted(OAS30Validator(schema).iter_errors(body), key=str)
    return "; ".join(e.message for e in errors[:3])


def check(group, name, call, expected, ok, detail=""):
    results.append({"group": group, "name": name, "call": call, "expected": expected,
                    "ok": bool(ok), "detail": detail})
    print(("OK  " if ok else "FAIL"), f"[{group}] {name}", f"- {detail}" if detail and not ok else "")


def expect(group, name, method, url, status, schema=None, body=None, extra=None, headers=None):
    """Llama, comprueba el codigo y el esquema, y una condicion extra opcional sobre el cuerpo."""
    code, resp, hdrs = request(method, url, body, headers)
    problems = []
    if code != status:
        problems.append(f"HTTP {code}: {json.dumps(resp)[:200]}")
    if schema and code == status:
        err = schema_errors(resp, schema)
        if err:
            problems.append(f"esquema {schema}: {err}")
    if extra and code == status and not problems:
        msg = extra(resp, hdrs)
        if msg:
            problems.append(msg)
    short = url.replace("http://127.0.0.1:", ":")
    check(group, name, f"{method} {short}", f"{status}" + (f" + {schema}" if schema else ""), not problems,
          "; ".join(problems))
    return resp


def invalid(param):
    def f(resp, _):
        e = (resp or {}).get("error", {})
        if e.get("code") != "invalid_parameter" or e.get("parameter") != param:
            return f"se esperaba invalid_parameter en {param}, llega {e}"
    return f


def wait_tasks(done_ids, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        states = [request("GET", f"{CONTROL}/control/tasks/{i}")[1].get("state") for i in done_ids]
        if all(s in ("INDEXED", "SKIPPED", "FAILED") for s in states):
            return states
        time.sleep(0.3)
    return states


def main():
    work = Path(tempfile.mkdtemp(prefix="api_checks_"))
    mirror_dir = work / "mirror"
    shutil.copytree(ROOT / "sample_data" / "raw", mirror_dir)
    (mirror_dir / f"pg{NO_MARKERS_ID}.txt").write_text("Title: no markers\n\njust some text\n")
    server = serve(mirror_dir, MIRROR_PORT)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    dep = Deployment(work / "data", ingestion=2, indexing=1, search=1, workers=4,
                     gutenberg=f"http://127.0.0.1:{MIRROR_PORT}", min_interval_ms=0, base_port=BASE_PORT)
    try:
        dep.start()
        run_checks(dep)
    finally:
        dep.stop()
        server.shutdown()
        shutil.rmtree(work, ignore_errors=True)
    write_report()
    sys.exit(0 if all(r["ok"] for r in results) else 1)


def run_checks(dep):
    # ---------------------------------------------------------------- preparar datos
    expect("admin", "encolar 10 libros", "POST", f"{CONTROL}/control/books", 202, "EnqueueResult",
           body={"book_ids": INITIAL}, extra=lambda r, _: None if r["queued"] == 10 else f"queued={r['queued']}")
    states = wait_tasks(INITIAL)
    check("workflow", "los 10 libros llegan a INDEXED", "GET /control/tasks/{id}", "INDEXED x10",
          states.count("INDEXED") == 10, str(states))

    # ---------------------------------------------------------------- API publica
    g = "frontend"
    full = expect(g, "busqueda por palabra", "GET", f"{SEARCH}/search?q=king&limit=100", 200, "SearchResponse",
                  extra=lambda r, _: None if r["total"] > 0 and r["count"] == len(r["results"]) else "sin resultados")
    hits = full["results"]

    def sorted_ok(r, _):
        pairs = [(-x["score"], x["book_id"]) for x in r["results"]]
        return None if pairs == sorted(pairs) else "no esta ordenado por score desc, book_id asc"
    expect(g, "orden por score y book_id", "GET", f"{SEARCH}/search?q=king&limit=100", 200, extra=sorted_ok)

    def and_ok(r, _):
        single = request("GET", f"{SEARCH}/search?q=king&limit=100")[1]["total"]
        return None if r["total"] <= single else "AND devuelve mas que un solo termino"
    expect(g, "varias palabras = AND", "GET", f"{SEARCH}/search?q=king%20england&limit=100", 200, "SearchResponse",
           extra=and_ok)
    expect(g, "limit por defecto = 20", "GET", f"{SEARCH}/search?q=time", 200, "SearchResponse",
           extra=lambda r, _: None if r["limit"] == 20 and r["count"] <= 20 else f"limit={r['limit']}")

    filters = expect(g, "valores de los filtros", "GET", f"{SEARCH}/search/filters", 200, "FiltersResponse",
                     extra=lambda r, _: None if r["books"] == 10 else f"books={r['books']}")
    expect(g, "filtro language", "GET", f"{SEARCH}/search?q=the%20time&language=en&limit=100", 200, "SearchResponse",
           extra=lambda r, _: None if r["total"] > 0 and all(x["language"] == "en" for x in r["results"]) else "idioma")
    expect(g, "language en mayusculas se normaliza", "GET", f"{SEARCH}/search?q=time&language=EN", 200,
           extra=lambda r, _: None if r["filters"].get("language") == "en" else str(r["filters"]))
    other = next((l["code"] for l in filters["languages"] if l["code"] != "en"), "fr")
    expect(g, f"filtro language={other}", "GET", f"{SEARCH}/search?q=de&language={other}", 200, "SearchResponse",
           extra=lambda r, _: None if all(x["language"] == other for x in r["results"]) else "idioma")
    author = next(x["author"] for x in hits if x["author"])
    part = author.split()[-1].lower()
    expect(g, "filtro author (subcadena)", "GET", f"{SEARCH}/search?q=king&author={part}", 200, "SearchResponse",
           extra=lambda r, _: None if r["total"] > 0 and all(part in x["author"].lower() for x in r["results"]) else "autor")
    # pocos libros traen el ano original: se busca uno que lo tenga y una palabra de su titulo
    dated = next(b for b in (request("GET", f"{SEARCH}/books/{i}")[1] for i in INITIAL) if b["year"])
    year = dated["year"]
    word = max(dated["title"].lower().split(), key=len).strip(".,;:")
    expect(g, "filtro year", "GET", f"{SEARCH}/search?q={urllib.request.quote(word)}&year={year}&limit=100", 200,
           "SearchResponse",
           extra=lambda r, _: None if r["total"] > 0 and all(x["year"] == year for x in r["results"]) else "ano")
    expect(g, "author + language", "GET", f"{SEARCH}/search?q=king&author={part}&language=en", 200, "SearchResponse",
           extra=lambda r, _: None if all(part in x["author"].lower() and x["language"] == "en" for x in r["results"])
           and set(r["filters"]) == {"author", "language"} else "combinacion")
    expect(g, "language + year sin coincidencias", "GET", f"{SEARCH}/search?q=one&language=fi&year={year}", 200,
           "SearchResponse", extra=lambda r, _: None if r["total"] == 0 else "deberia estar vacio")
    expect(g, "sin resultados = 200 y lista vacia", "GET", f"{SEARCH}/search?q=dinosaurxyz", 200, "SearchResponse",
           extra=lambda r, _: None if r["total"] == 0 and r["results"] == [] else "no vacio")
    expect(g, "solo stop words = 200 vacio", "GET", f"{SEARCH}/search?q=the%20of%20and", 200, "SearchResponse",
           extra=lambda r, _: None if r["terms"] == [] and r["total"] == 0 else str(r["terms"]))

    def pages_ok(r, _):
        p1 = request("GET", f"{SEARCH}/search?q=one&limit=4&offset=0")[1]
        p2 = request("GET", f"{SEARCH}/search?q=one&limit=4&offset=4")[1]
        joined = [x["book_id"] for x in p1["results"] + p2["results"]]
        if r["total"] < 8 or len(joined) != 8:
            return f"hacen falta al menos 8 resultados (total={r['total']})"
        if joined != [x["book_id"] for x in r["results"]][:8]:
            return "las dos paginas no coinciden con la lista completa"
        if p1["total"] != r["total"]:
            return "total cambia entre paginas"
    expect(g, "paginacion: pagina 1 + 2 = lista completa", "GET", f"{SEARCH}/search?q=one&limit=100", 200,
           "SearchResponse", extra=pages_ok)
    expect(g, "offset mayor que total = pagina vacia", "GET", f"{SEARCH}/search?q=king&offset=5000", 200,
           "SearchResponse", extra=lambda r, _: None if r["count"] == 0 and r["total"] > 0 else "no vacia")

    for name, query, param in [("falta q", "", "q"), ("q vacio", "q=", "q"), ("q demasiado largo", "q=" + "a" * 501, "q"),
                               ("limit=0", "q=king&limit=0", "limit"), ("limit=101", "q=king&limit=101", "limit"),
                               ("limit no numerico", "q=king&limit=abc", "limit"), ("offset negativo", "q=king&offset=-1", "offset"),
                               ("offset > 10000", "q=king&offset=10001", "offset"), ("year de 2 cifras", "q=king&year=19", "year"),
                               ("year no numerico", "q=king&year=abcd", "year"), ("language largo", "q=king&language=english", "language"),
                               ("language con cifras", "q=king&language=e1", "language"), ("author vacio", "q=king&author=", "author")]:
        expect(g, f"invalido: {name}", "GET", f"{SEARCH}/search?{query}", 400, "Error", extra=invalid(param))

    book_id = hits[0]["book_id"]
    expect(g, "ficha de un libro", "GET", f"{SEARCH}/books/{book_id}", 200, "BookDetails",
           extra=lambda r, _: None if r["book_id"] == book_id else "id")
    expect(g, "libro no indexado = 404", "GET", f"{SEARCH}/books/999999", 404, "Error",
           extra=lambda r, _: None if r["error"]["code"] == "book_not_found" else str(r))
    expect(g, "id no valido = 400", "GET", f"{SEARCH}/books/abc", 400, "Error", extra=invalid("book_id"))
    expect(g, "CORS en GET", "GET", f"{SEARCH}/search?q=king", 200, headers={"Origin": "http://localhost:3000"},
           extra=lambda r, h: None if "Access-Control-Allow-Origin" in h else "falta Access-Control-Allow-Origin")

    def preflight_ok(r, h):
        return None if "Access-Control-Allow-Origin" in h else "preflight sin cabecera CORS"
    code, _, h = request("OPTIONS", f"{SEARCH}/search?q=king", headers={
        "Origin": "http://localhost:3000", "Access-Control-Request-Method": "GET"})
    check(g, "CORS preflight (OPTIONS)", "OPTIONS :/search", "2xx + ACAO",
          200 <= code < 300 and "Access-Control-Allow-Origin" in h, f"HTTP {code}")
    expect("operational", "estado de Search", "GET", f"{SEARCH}/status", 200, "SearchStatus",
           extra=lambda r, _: None if r["books_indexed"] == 10 else str(r))
    expect("operational", "ruta inexistente = 404 con sobre de error", "GET", f"{SEARCH}/nada", 404, "Error")

    # ---------------------------------------------------------------- Ingestion (interna)
    g = "internal"
    expect(g, "lista de ingeridos", "GET", f"{INGEST}/ingest/list", 200, "IngestList",
           extra=lambda r, _: None if set(INITIAL) <= set(r["books"]) else "faltan libros")
    expect(g, "estado available", "GET", f"{INGEST_2}/ingest/status/{INITIAL[0]}", 200, "IngestStatus",
           extra=lambda r, _: None if r["status"] == "available" else r["status"])
    expect(g, "estado not_available", "GET", f"{INGEST}/ingest/status/999999", 200, "IngestStatus",
           extra=lambda r, _: None if r["status"] == "not_available" else r["status"])
    expect(g, "ingesta repetida = already_available", "POST", f"{INGEST}/ingest/{INITIAL[0]}", 200, "IngestResult",
           extra=lambda r, _: None if r["status"] == "already_available" else r["status"])
    expect(g, "libro inexistente = 404", "POST", f"{INGEST}/ingest/999999", 404, "Error",
           extra=lambda r, _: None if r["error"]["code"] == "book_not_found" else str(r))
    expect(g, "sin marcadores = 422", "POST", f"{INGEST}/ingest/{NO_MARKERS_ID}", 422, "Error",
           extra=lambda r, _: None if r["error"]["code"] == "unsupported_format" else str(r))
    expect(g, "id no valido = 400", "POST", f"{INGEST}/ingest/-5", 400, "Error", extra=invalid("book_id"))

    target = SPARE[0]
    with ThreadPoolExecutor(8) as pool:
        urls = [f"{INGEST if i % 2 == 0 else INGEST_2}/ingest/{target}" for i in range(8)]
        responses = list(pool.map(lambda u: request("POST", u), urls))
    downloaded = sum(1 for code, body, _ in responses if code == 200 and body["status"] == "downloaded")
    allowed = all(code == 200 or (code == 409 and body["error"]["code"] == "in_progress") for code, body, _ in responses)
    listed = request("GET", f"{INGEST}/ingest/list")[1]["books"].count(target)
    check(g, "8 ingestas simultaneas del mismo libro en 2 replicas", "POST x8 :/ingest/{id}",
          "1 downloaded, resto already_available/409, 1 vez en el registro",
          downloaded == 1 and allowed and listed == 1, f"downloaded={downloaded} listed={listed}")

    # ---------------------------------------------------------------- Indexing (interna)
    before = request("GET", f"{INDEX}/index/status")[1]
    first = expect(g, "indexar un libro ingerido", "POST", f"{INDEX}/index/update/{target}", 200, "IndexUpdateResult",
                   extra=lambda r, _: None if r["version"] > before["version"] else "no sube la version")
    expect(g, "reindexar es idempotente", "POST", f"{INDEX}/index/update/{target}", 200, "IndexUpdateResult",
           extra=lambda r, _: None if r["terms"] == first["terms"] and r["version"] == first["version"] + 1 else str(r))
    expect(g, "estado del indice", "GET", f"{INDEX}/index/status", 200, "IndexStatus",
           extra=lambda r, _: None if r["books_indexed"] == 11 else f"books_indexed={r['books_indexed']}")
    expect(g, "visible en la busqueda tras el 200", "GET", f"{SEARCH}/books/{target}", 200, "BookDetails")
    expect(g, "indexar sin ingerir = 409", "POST", f"{INDEX}/index/update/999999", 409, "Error",
           extra=lambda r, _: None if r["error"]["code"] == "not_ingested" else str(r))
    expect(g, "id no valido = 400", "POST", f"{INDEX}/index/update/0", 400, "Error", extra=invalid("book_id"))

    # ---------------------------------------------------------------- administracion
    g = "admin"
    total_before = request("GET", f"{SEARCH}/search?q=one&limit=1")[1]["total"]
    expect(g, "rebuild aceptado (202)", "POST", f"{INDEX}/index/rebuild", 202, "RebuildAccepted")
    deadline = time.time() + 60
    status = {}
    while time.time() < deadline:
        status = request("GET", f"{INDEX}/index/rebuild/status")[1]
        if status["state"] in ("completed", "failed"):
            break
        time.sleep(0.2)
    err = schema_errors(status, "RebuildStatus")
    check(g, "rebuild termina y procesa los 11 libros", "GET :/index/rebuild/status", "completed, 11",
          status.get("state") == "completed" and status.get("books_processed") == 11 and not err, f"{status} {err}")
    total_after = request("GET", f"{SEARCH}/search?q=one&limit=1")[1]["total"]
    check(g, "la busqueda da lo mismo tras el rebuild", "GET :/search?q=one", f"total={total_before}",
          total_after == total_before > 0, f"antes {total_before}, despues {total_after}")

    expect(g, "estado del orquestador", "GET", f"{CONTROL}/control/status", 200, "ControlStatus",
           extra=lambda r, _: None if r["tasks"]["INDEXED"] == 10 else str(r["tasks"]))
    expect(g, "tarea de un libro", "GET", f"{CONTROL}/control/tasks/{INITIAL[0]}", 200, "Task",
           extra=lambda r, _: None if r["state"] == "INDEXED" and r["index_ms"] else str(r))
    expect(g, "tarea inexistente = 404", "GET", f"{CONTROL}/control/tasks/424242", 404, "Error")
    expect(g, "encolar de nuevo = already_known", "POST", f"{CONTROL}/control/books", 202, "EnqueueResult",
           body={"book_ids": INITIAL[:3]}, extra=lambda r, _: None if r == {"queued": 0, "already_known": 3} else str(r))
    expect(g, "cuerpo no valido = 400", "POST", f"{CONTROL}/control/books", 400, "Error",
           body={"book_ids": []}, extra=invalid("book_ids"))
    expect(g, "parar workers", "POST", f"{CONTROL}/control/stop", 200, "Running",
           extra=lambda r, _: None if r["running"] is False else str(r))
    expect(g, "arrancar workers", "POST", f"{CONTROL}/control/start", 200, "Running",
           extra=lambda r, _: None if r["running"] is True else str(r))

    # ---------------------------------------------------------------- fallo de una replica
    for service, replica, url, proc in dep.processes:
        if service == "ingestion" and replica == 0:
            proc.terminate()
            proc.wait(10)
    new_book = SPARE[1]
    request("POST", f"{CONTROL}/control/books", {"book_ids": [new_book, 999999]})
    states = wait_tasks([new_book, 999999])
    check("workflow", "con una replica de ingesta caida el libro se indexa igual (fail-over)",
          "POST :/control/books", "INDEXED + SKIPPED", states == ["INDEXED", "SKIPPED"], str(states))
    expect("workflow", "y la busqueda lo encuentra", "GET", f"{SEARCH}/books/{new_book}", 200, "BookDetails")

    # ---------------------------------------------------------------- salud
    for service, replica, url, proc in dep.processes:
        if proc.poll() is None:
            expect("operational", f"/health de {service} #{replica}", "GET", f"{url}/health", 200, "Health",
                   extra=lambda r, _, s=service: None if r["service"].startswith(s.split("-")[0]) else r["service"])


def write_report():
    out = ROOT / "api-checks" / "results"
    out.mkdir(parents=True, exist_ok=True)
    (out / "api_checks.json").write_text(json.dumps(results, indent=2, ensure_ascii=False))
    ok = sum(r["ok"] for r in results)
    lines = ["# Resultado de las comprobaciones de la API", "",
             f"Fecha: {time.strftime('%Y-%m-%d %H:%M')}. Resultado: **{ok}/{len(results)} correctas**.", "",
             "Cada respuesta se valida tambien con su esquema de `api/openapi.yaml`.", "",
             "| # | grupo | comprobacion | llamada | se espera | resultado |", "|---|---|---|---|---|---|"]
    for i, r in enumerate(results, 1):
        res = "OK" if r["ok"] else f"FALLA: {r['detail']}"
        lines.append(f"| {i} | {r['group']} | {r['name']} | `{r['call']}` | {r['expected']} | {res} |")
    (out / "api_checks.md").write_text("\n".join(lines) + "\n")
    print(f"\n{ok}/{len(results)} comprobaciones correctas -> {out / 'api_checks.md'}")


if __name__ == "__main__":
    main()
