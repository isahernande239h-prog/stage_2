# Endpoint inventory

Full specification: [openapi.yaml](openapi.yaml) (OpenAPI 3.0.3, version 1.0.0).
Default ports (one replica of each): Ingestion 7001, Indexing 7002, Search 7003, Control 7005.
Extra replicas use +10 (7011, 7021...).

## 1. API for the front-end

Provider: **Search Service**. Consumer: the front-end (browser) or any HTTP client.
CORS is enabled for the origins in `CORS_ORIGINS` (by default `*`), because a front-end in the
browser would be served from another origin.

| Method | Path | What for | Responses |
|---|---|---|---|
| GET | `/search?q&author&language&year&offset&limit` | search by words with filters that can be combined, and pagination | 200, 400 |
| GET | `/search/filters` | available languages (with number of books) and year range, for the dropdowns | 200 |
| GET | `/books/{book_id}` | details of a book | 200, 400, 404 |

Front-end use cases: search, refine with filters, change page, fill the filter dropdowns and open
the details of a book. The front-end doesn't need to know anything about the datalake, the files
or the coordination.

Rules for `/search` (details in the specification):

| Parameter | Required | Default | Validation | Meaning |
|---|---|---|---|---|
| `q` | yes | | 1 to 500 characters | all the words must appear (AND) |
| `author` | no | | 1 to 200 characters | substring, case-insensitive |
| `language` | no | | 2 or 3 letters | exact ISO 639 code |
| `year` | no | | 4 digits | exact original publication year |
| `offset` | no | 0 | 0 to 10000 | |
| `limit` | no | 20 | 1 to 100 | |

## 2. Internal APIs

Consumer: **Control Module** (the orchestrator). The services don't call each other.

| Provider | Method and path | Workflow step | Completed or accepted? | Repeats / concurrency |
|---|---|---|---|---|
| Ingestion | `POST /ingest/{book_id}` | 2. download and save | completed (200 = files and registry written) | repeat -> `already_available`; if someone else is downloading it -> 409 `in_progress` |
| Ingestion | `GET /ingest/status/{book_id}` | 3. confirm that it is available | read | |
| Indexing | `POST /index/update/{book_id}` | 4. index and publish | completed (200 = transaction committed and visible) | repeating rewrites the same rows; if not ingested -> 409 |
| Search | `GET /books/{book_id}` | 5. check that search already sees it | read | |

Timeouts and failures (applied by the Control Module):

- 120 s for ingestion and indexing, 10 s for the check in Search, 2 s to connect.
- Temporary error (timeout, 5xx, 503 `datamart_busy`, connection refused on all replicas): it is
  retried with exponential backoff (1, 2, 4... s, max 30 s) up to 5 attempts; after that the task
  ends up in `FAILED`.
- Permanent error (404 `book_not_found`, 422 `unsupported_format`): the task ends up in `SKIPPED`.
- Connection refused on one replica: the next one is tried (round-robin with fail-over).
- A timeout doesn't tell whether the operation finished on the server. That's why all the operations
  that change state are idempotent and repeating them is safe.

## 3. Administration and operation

| Provider | Method and path | Consumer | What for |
|---|---|---|---|
| Control | `POST /control/books` | operator / scripts | queue books (202, idempotent) |
| Control | `GET /control/status` | operator / benchmarks | tasks per state, configured replicas |
| Control | `GET /control/tasks/{book_id}` | operator | state, attempts, last error and timings of a book |
| Control | `POST /control/start`, `POST /control/stop` | operator | start / stop the workers |
| Indexing | `POST /index/rebuild` | operator | rebuild everything (202, asynchronous) |
| Indexing | `GET /index/rebuild/status` | operator | progress of the rebuild |
| Indexing | `GET /index/status` | operator / benchmarks | indexed books, version, size |
| Ingestion | `GET /ingest/list` | operator / api-checks | ingested books |
| Search | `GET /status` | operator / benchmarks | index version it is reading |
| all | `GET /health` | `scripts/deploy.py`, api-checks | the process is alive |

## 4. Interactions that are not HTTP

Part of the coordination goes through shared files and databases in the data folder.
They are described in [coordination_contracts.md](coordination_contracts.md): ingestion registry,
per-book lock, SQLite datamart (publication by transaction), rebuild lock and the orchestrator's
task queue.
