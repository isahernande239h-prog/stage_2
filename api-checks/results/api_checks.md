# API check results

Date: 2026-11-22 18:48. Result: **68/68 passed**.

Each response is also validated against its schema in `api/openapi.yaml`.

| # | group | check | call | expected | result |
|---|---|---|---|---|---|
| 1 | admin | queue 10 books | `POST :7105/control/books` | 202 + EnqueueResult | OK |
| 2 | workflow | the 10 books reach INDEXED | `GET /control/tasks/{id}` | INDEXED x10 | OK |
| 3 | frontend | search by word | `GET :7103/search?q=king&limit=100` | 200 + SearchResponse | OK |
| 4 | frontend | sorted by score and book_id | `GET :7103/search?q=king&limit=100` | 200 | OK |
| 5 | frontend | several words = AND | `GET :7103/search?q=king%20england&limit=100` | 200 + SearchResponse | OK |
| 6 | frontend | default limit = 20 | `GET :7103/search?q=time` | 200 + SearchResponse | OK |
| 7 | frontend | filter values | `GET :7103/search/filters` | 200 + FiltersResponse | OK |
| 8 | frontend | language filter | `GET :7103/search?q=the%20time&language=en&limit=100` | 200 + SearchResponse | OK |
| 9 | frontend | uppercase language is normalized | `GET :7103/search?q=time&language=EN` | 200 | OK |
| 10 | frontend | language=de filter | `GET :7103/search?q=de&language=de` | 200 + SearchResponse | OK |
| 11 | frontend | author filter (substring) | `GET :7103/search?q=king&author=abbott` | 200 + SearchResponse | OK |
| 12 | frontend | year filter | `GET :7103/search?q=r%C3%A9flexions&year=1813&limit=100` | 200 + SearchResponse | OK |
| 13 | frontend | author + language | `GET :7103/search?q=king&author=abbott&language=en` | 200 + SearchResponse | OK |
| 14 | frontend | language + year with no matches | `GET :7103/search?q=one&language=fi&year=1813` | 200 + SearchResponse | OK |
| 15 | frontend | no results = 200 and empty list | `GET :7103/search?q=dinosaurxyz` | 200 + SearchResponse | OK |
| 16 | frontend | only stop words = 200 and empty | `GET :7103/search?q=the%20of%20and` | 200 + SearchResponse | OK |
| 17 | frontend | pagination: page 1 + page 2 = full list | `GET :7103/search?q=one&limit=100` | 200 + SearchResponse | OK |
| 18 | frontend | offset greater than total = empty page | `GET :7103/search?q=king&offset=5000` | 200 + SearchResponse | OK |
| 19 | frontend | invalid: missing q | `GET :7103/search?` | 400 + Error | OK |
| 20 | frontend | invalid: empty q | `GET :7103/search?q=` | 400 + Error | OK |
| 21 | frontend | invalid: q too long | `GET :7103/search?q=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` | 400 + Error | OK |
| 22 | frontend | invalid: limit=0 | `GET :7103/search?q=king&limit=0` | 400 + Error | OK |
| 23 | frontend | invalid: limit=101 | `GET :7103/search?q=king&limit=101` | 400 + Error | OK |
| 24 | frontend | invalid: non-numeric limit | `GET :7103/search?q=king&limit=abc` | 400 + Error | OK |
| 25 | frontend | invalid: negative offset | `GET :7103/search?q=king&offset=-1` | 400 + Error | OK |
| 26 | frontend | invalid: offset > 10000 | `GET :7103/search?q=king&offset=10001` | 400 + Error | OK |
| 27 | frontend | invalid: 2-digit year | `GET :7103/search?q=king&year=19` | 400 + Error | OK |
| 28 | frontend | invalid: non-numeric year | `GET :7103/search?q=king&year=abcd` | 400 + Error | OK |
| 29 | frontend | invalid: language too long | `GET :7103/search?q=king&language=english` | 400 + Error | OK |
| 30 | frontend | invalid: language with digits | `GET :7103/search?q=king&language=e1` | 400 + Error | OK |
| 31 | frontend | invalid: empty author | `GET :7103/search?q=king&author=` | 400 + Error | OK |
| 32 | frontend | book details | `GET :7103/books/64344` | 200 + BookDetails | OK |
| 33 | frontend | book not indexed = 404 | `GET :7103/books/999999` | 404 + Error | OK |
| 34 | frontend | invalid id = 400 | `GET :7103/books/abc` | 400 + Error | OK |
| 35 | frontend | CORS on GET | `GET :7103/search?q=king` | 200 | OK |
| 36 | frontend | CORS preflight (OPTIONS) | `OPTIONS :/search` | 2xx + ACAO | OK |
| 37 | operational | Search status | `GET :7103/status` | 200 + SearchStatus | OK |
| 38 | operational | unknown path = 404 with error envelope | `GET :7103/nothing` | 404 + Error | OK |
| 39 | internal | list of ingested books | `GET :7101/ingest/list` | 200 + IngestList | OK |
| 40 | internal | status available | `GET :7111/ingest/status/64344` | 200 + IngestStatus | OK |
| 41 | internal | status not_available | `GET :7101/ingest/status/999999` | 200 + IngestStatus | OK |
| 42 | internal | repeated ingestion = already_available | `POST :7101/ingest/64344` | 200 + IngestResult | OK |
| 43 | internal | book that does not exist = 404 | `POST :7101/ingest/999999` | 404 + Error | OK |
| 44 | internal | no markers = 422 | `POST :7101/ingest/9999998` | 422 + Error | OK |
| 45 | internal | invalid id = 400 | `POST :7101/ingest/-5` | 400 + Error | OK |
| 46 | internal | 8 simultaneous ingestions of the same book on 2 replicas | `POST x8 :/ingest/{id}` | 1 downloaded, the rest already_available/409, once in the registry | OK |
| 47 | internal | index an ingested book | `POST :7102/index/update/73067` | 200 + IndexUpdateResult | OK |
| 48 | internal | reindexing is idempotent | `POST :7102/index/update/73067` | 200 + IndexUpdateResult | OK |
| 49 | internal | index status | `GET :7102/index/status` | 200 + IndexStatus | OK |
| 50 | internal | visible in search after the 200 | `GET :7103/books/73067` | 200 + BookDetails | OK |
| 51 | internal | index without ingesting = 409 | `POST :7102/index/update/999999` | 409 + Error | OK |
| 52 | internal | invalid id = 400 | `POST :7102/index/update/0` | 400 + Error | OK |
| 53 | admin | rebuild accepted (202) | `POST :7102/index/rebuild` | 202 + RebuildAccepted | OK |
| 54 | admin | rebuild finishes and processes the 11 books | `GET :/index/rebuild/status` | completed, 11 | OK |
| 55 | admin | search gives the same result after the rebuild | `GET :/search?q=one` | total=8 | OK |
| 56 | admin | orchestrator status | `GET :7105/control/status` | 200 + ControlStatus | OK |
| 57 | admin | task of a book | `GET :7105/control/tasks/64344` | 200 + Task | OK |
| 58 | admin | task that does not exist = 404 | `GET :7105/control/tasks/424242` | 404 + Error | OK |
| 59 | admin | queue again = already_known | `POST :7105/control/books` | 202 + EnqueueResult | OK |
| 60 | admin | invalid body = 400 | `POST :7105/control/books` | 400 + Error | OK |
| 61 | admin | stop workers | `POST :7105/control/stop` | 200 + Running | OK |
| 62 | admin | start workers | `POST :7105/control/start` | 200 + Running | OK |
| 63 | workflow | with one ingestion replica down the book still gets indexed (fail-over) | `POST :/control/books` | INDEXED + SKIPPED | OK |
| 64 | workflow | and search finds it | `GET :7103/books/60198` | 200 + BookDetails | OK |
| 65 | operational | /health of ingestion #1 | `GET :7111/health` | 200 + Health | OK |
| 66 | operational | /health of indexing #0 | `GET :7102/health` | 200 + Health | OK |
| 67 | operational | /health of search #0 | `GET :7103/health` | 200 + Health | OK |
| 68 | operational | /health of control #0 | `GET :7105/health` | 200 + Health | OK |
