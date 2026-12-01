# Stage 2 - Service-oriented architecture

[![tests](https://github.com/isahernande239h-prog/stage_2/actions/workflows/tests.yml/badge.svg)](https://github.com/isahernande239h-prog/stage_2/actions/workflows/tests.yml)

Second stage of the Big Data project (Degree in Data Science and Engineering, ULPGC). The data layer
from [stage 1](https://github.com/isahernande239h-prog/stage_1) is split into independent services that
talk to each other over REST:

- **Ingestion Service**: downloads books from Project Gutenberg and stores them in the datalake (the
  range layout from stage 1).
- **Indexing Service**: extracts metadata, updates the inverted index and publishes each update.
- **Search Service**: public search API with filters and pagination.
- **Control Module**: orchestrator that decides which book gets processed, calls the services, keeps the
  state of each book and retries whatever fails.

Everything is written in Java 17 with Javalin 6.1.3 and Gson, and it runs on **a single machine** (each
service can have several replicas, which are processes on the same computer).

API documentation:

- [api/openapi.yaml](api/openapi.yaml): OpenAPI 3.0.3 spec of all the routes.
- [api/endpoint_inventory.md](api/endpoint_inventory.md): list of endpoints, split into front-end,
  internal and admin ones.
- [api/coordination_contracts.md](api/coordination_contracts.md): contracts for everything that isn't
  HTTP (shared files and databases, locks, publishing, recovery).

## Structure

```
pom.xml                 groups the modules (each service is a Maven project with its own pom)
commons/                shared library: text (tokenizer, metadata, header/body), datalake, datamart, server
ingestion-service/      Ingestion Service       -> target/ingestion-service.jar
indexing-service/       Indexing Service        -> target/indexing-service.jar
search-service/         Search Service          -> target/search-service.jar
control-module/         Control Module          -> target/control-module.jar
load-tester/            load generator for the search benchmarks
api/                    OpenAPI spec, endpoint list and contracts
api-checks/             automatic API checks and HTTP examples
scripts/                deployment on one machine (deploy.py) and local Gutenberg mirror
benchmarks/             JMH, integration benchmarks, analysis and results
sample_data/            12 sample books
report/                 the report (PDF and Word document)
```

## Building

Requirements: Java 17, Maven 3.9 and Python 3.10+ for the scripts.

```bash
mvn install                         # builds everything, runs the tests and creates the jars
pip install -r requirements.txt     # for the python scripts
```

Each service can also be built on its own (`mvn -f search-service/pom.xml package`) once `commons` is
installed in the local Maven repository (`mvn -f commons/pom.xml install`).

## Running everything on one machine

```bash
python scripts/deploy.py start --data data
python scripts/deploy.py status --data data
python scripts/deploy.py stop --data data
```

By default it starts one replica of each service and the Control Module with 4 workers:

| process | port | extra replicas |
|---|---|---|
| Control Module | 7005 | - |
| Ingestion | 7001 | 7011, 7021, ... |
| Indexing | 7002 | 7012, 7022, ... |
| Search | 7003 | 7013, 7023, ... |

(The Control Module doesn't use 7000 because on macOS that port is taken by the AirPlay receiver.)

`deploy.py` options: `--ingestion N`, `--indexing N`, `--search N` (replicas), `--workers N` (orchestrator
threads), `--http-threads N` (Jetty pool of each process; 0 = Javalin's default one),
`--gutenberg URL` (or a mirror), `--min-interval-ms` (pause between downloads for each ingestion
replica), `--heap`, `--base-port`. The logs end up in `data/logs/`.

Example with 2 ingestion replicas and 2 search replicas:

```bash
python scripts/deploy.py start --data data --ingestion 2 --search 2 --workers 8
```

### Starting a single service by hand

Each jar reads its configuration from environment variables (or `-Dkey=value`, or its
`application.properties`):

```bash
PORT=7003 DATA_DIR=data java -jar search-service/target/search-service.jar
```

| variable | services | default |
|---|---|---|
| `PORT` | all | 7001 / 7002 / 7003 / 7005 |
| `DATA_DIR` | all | `data` |
| `HTTP_MAX_THREADS` | all | 0 (Javalin's pool: 8 to 250 threads) |
| `GUTENBERG_BASE_URL` | ingestion | `https://www.gutenberg.org` |
| `INGEST_MIN_INTERVAL_MS` | ingestion | 1000 |
| `CORS_ORIGINS` | search | `*` |
| `INGESTION_URLS`, `INDEXING_URLS`, `SEARCH_URLS` | control | one URL per replica, comma-separated |
| `WORKERS` | control | 4 |
| `MAX_ATTEMPTS`, `LEASE_SECONDS`, `CALL_TIMEOUT_SECONDS` | control | 5, 300, 120 |
| `AUTOSTART` | control | `true` |

All the replicas of all the services have to use the same `DATA_DIR`.

## Trying it out

Queue some books in the orchestrator and search:

```bash
curl -X POST localhost:7005/control/books -H 'Content-Type: application/json' -d '{"book_ids": [1342, 11, 84, 2701, 1661]}'
curl localhost:7005/control/status
curl "localhost:7003/search?q=whale"
curl "localhost:7003/search?q=love&author=austen&language=en&limit=5"
curl "localhost:7003/search/filters"
curl "localhost:7003/books/1342"
```

Without internet you can use the local mirror with the books in `sample_data/`:

```bash
python scripts/mirror_server.py --cache sample_data/raw --port 8765 &
python scripts/deploy.py start --data data --gutenberg http://127.0.0.1:8765 --min-interval-ms 0
curl -X POST localhost:7005/control/books -d "{\"book_ids\": [$(paste -sd, sample_data/ids.txt)]}"
```

More examples in [api-checks/requests.http](api-checks/requests.http).

## Tests and API checks

- `mvn install` runs the JUnit tests of all the modules (datalake, ingestion registry with concurrent
  writes, datamart, HTTP contract of each service, concurrent updates, rebuild, task queue and the
  orchestrator with simulated failures).
- `python api-checks/run_api_checks.py` starts the real deployment on the sample data (with 2
  ingestion replicas) and checks the public, internal and admin APIs, validating each response
  against its schema in `openapi.yaml`. It covers single and combined filters, empty results,
  invalid parameters, pagination, CORS, idempotency, 8 simultaneous ingestions of the same book,
  rebuild and a replica going down. The results are saved in
  [api-checks/results/api_checks.md](api-checks/results/api_checks.md).
- On GitHub, every push runs `mvn install` (the JUnit tests) and validates `api/openapi.yaml` with
  `openapi-spec-validator` (`.github/workflows/tests.yml`). A third job deploys the services on the sample data and runs
  `run_api_checks.py` against them, so the API checks are repeated on every push too.

## Benchmarks

Microbenchmarks with JMH (in `src/test/java/.../benchmark` of indexing-service and search-service, they
don't go into the jars):

```bash
python benchmarks/jmh/run_jmh.py --data ~/bd_work/s2_bench/datamart400
```

`--data` is the folder with the 400-book datamart that the `pipeline` campaign below leaves behind, so
that campaign has to run first. With `--quick` it does fewer iterations, just for testing.

Integration benchmarks (the whole system on the machine, with a local mirror of the 400-book corpus
from stage 1):

```bash
python benchmarks/integration/run_integration.py env
python benchmarks/integration/run_integration.py pipeline --reps 3 --cache ~/bd_work/raw_cache
python benchmarks/integration/run_integration.py search --reps 3
python benchmarks/analyze.py
```

`pipeline` changes the orchestrator threads and the ingestion and indexing replicas; `search` changes
the concurrent clients, the Search replicas and the Jetty pool. The results are in `benchmarks/results/`
(CSVs, `tables.md`, `figures/` and `env.json` with the machine details). `benchmarks/results/old/` has
the first batch of pipeline runs, from before I fixed how the datamart's write transaction was opened;
the report compares it with the current one.

## Report

The report is `report/report.pdf`. I wrote it in Microsoft Word and exported it to PDF, and the
editable Word version is in `report/report.docx`.
