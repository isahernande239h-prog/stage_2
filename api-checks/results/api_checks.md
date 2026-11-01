# Resultado de las comprobaciones de la API

Fecha: 2026-11-01 12:57. Resultado: **68/68 correctas**.

Cada respuesta se valida tambien con su esquema de `api/openapi.yaml`.

| # | grupo | comprobacion | llamada | se espera | resultado |
|---|---|---|---|---|---|
| 1 | admin | encolar 10 libros | `POST :7105/control/books` | 202 + EnqueueResult | OK |
| 2 | workflow | los 10 libros llegan a INDEXED | `GET /control/tasks/{id}` | INDEXED x10 | OK |
| 3 | frontend | busqueda por palabra | `GET :7103/search?q=king&limit=100` | 200 + SearchResponse | OK |
| 4 | frontend | orden por score y book_id | `GET :7103/search?q=king&limit=100` | 200 | OK |
| 5 | frontend | varias palabras = AND | `GET :7103/search?q=king%20england&limit=100` | 200 + SearchResponse | OK |
| 6 | frontend | limit por defecto = 20 | `GET :7103/search?q=time` | 200 + SearchResponse | OK |
| 7 | frontend | valores de los filtros | `GET :7103/search/filters` | 200 + FiltersResponse | OK |
| 8 | frontend | filtro language | `GET :7103/search?q=the%20time&language=en&limit=100` | 200 + SearchResponse | OK |
| 9 | frontend | language en mayusculas se normaliza | `GET :7103/search?q=time&language=EN` | 200 | OK |
| 10 | frontend | filtro language=de | `GET :7103/search?q=de&language=de` | 200 + SearchResponse | OK |
| 11 | frontend | filtro author (subcadena) | `GET :7103/search?q=king&author=abbott` | 200 + SearchResponse | OK |
| 12 | frontend | filtro year | `GET :7103/search?q=r%C3%A9flexions&year=1813&limit=100` | 200 + SearchResponse | OK |
| 13 | frontend | author + language | `GET :7103/search?q=king&author=abbott&language=en` | 200 + SearchResponse | OK |
| 14 | frontend | language + year sin coincidencias | `GET :7103/search?q=one&language=fi&year=1813` | 200 + SearchResponse | OK |
| 15 | frontend | sin resultados = 200 y lista vacia | `GET :7103/search?q=dinosaurxyz` | 200 + SearchResponse | OK |
| 16 | frontend | solo stop words = 200 vacio | `GET :7103/search?q=the%20of%20and` | 200 + SearchResponse | OK |
| 17 | frontend | paginacion: pagina 1 + 2 = lista completa | `GET :7103/search?q=one&limit=100` | 200 + SearchResponse | OK |
| 18 | frontend | offset mayor que total = pagina vacia | `GET :7103/search?q=king&offset=5000` | 200 + SearchResponse | OK |
| 19 | frontend | invalido: falta q | `GET :7103/search?` | 400 + Error | OK |
| 20 | frontend | invalido: q vacio | `GET :7103/search?q=` | 400 + Error | OK |
| 21 | frontend | invalido: q demasiado largo | `GET :7103/search?q=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` | 400 + Error | OK |
| 22 | frontend | invalido: limit=0 | `GET :7103/search?q=king&limit=0` | 400 + Error | OK |
| 23 | frontend | invalido: limit=101 | `GET :7103/search?q=king&limit=101` | 400 + Error | OK |
| 24 | frontend | invalido: limit no numerico | `GET :7103/search?q=king&limit=abc` | 400 + Error | OK |
| 25 | frontend | invalido: offset negativo | `GET :7103/search?q=king&offset=-1` | 400 + Error | OK |
| 26 | frontend | invalido: offset > 10000 | `GET :7103/search?q=king&offset=10001` | 400 + Error | OK |
| 27 | frontend | invalido: year de 2 cifras | `GET :7103/search?q=king&year=19` | 400 + Error | OK |
| 28 | frontend | invalido: year no numerico | `GET :7103/search?q=king&year=abcd` | 400 + Error | OK |
| 29 | frontend | invalido: language largo | `GET :7103/search?q=king&language=english` | 400 + Error | OK |
| 30 | frontend | invalido: language con cifras | `GET :7103/search?q=king&language=e1` | 400 + Error | OK |
| 31 | frontend | invalido: author vacio | `GET :7103/search?q=king&author=` | 400 + Error | OK |
| 32 | frontend | ficha de un libro | `GET :7103/books/64344` | 200 + BookDetails | OK |
| 33 | frontend | libro no indexado = 404 | `GET :7103/books/999999` | 404 + Error | OK |
| 34 | frontend | id no valido = 400 | `GET :7103/books/abc` | 400 + Error | OK |
| 35 | frontend | CORS en GET | `GET :7103/search?q=king` | 200 | OK |
| 36 | frontend | CORS preflight (OPTIONS) | `OPTIONS :/search` | 2xx + ACAO | OK |
| 37 | operational | estado de Search | `GET :7103/status` | 200 + SearchStatus | OK |
| 38 | operational | ruta inexistente = 404 con sobre de error | `GET :7103/nada` | 404 + Error | OK |
| 39 | internal | lista de ingeridos | `GET :7101/ingest/list` | 200 + IngestList | OK |
| 40 | internal | estado available | `GET :7111/ingest/status/64344` | 200 + IngestStatus | OK |
| 41 | internal | estado not_available | `GET :7101/ingest/status/999999` | 200 + IngestStatus | OK |
| 42 | internal | ingesta repetida = already_available | `POST :7101/ingest/64344` | 200 + IngestResult | OK |
| 43 | internal | libro inexistente = 404 | `POST :7101/ingest/999999` | 404 + Error | OK |
| 44 | internal | sin marcadores = 422 | `POST :7101/ingest/9999998` | 422 + Error | OK |
| 45 | internal | id no valido = 400 | `POST :7101/ingest/-5` | 400 + Error | OK |
| 46 | internal | 8 ingestas simultaneas del mismo libro en 2 replicas | `POST x8 :/ingest/{id}` | 1 downloaded, resto already_available/409, 1 vez en el registro | OK |
| 47 | internal | indexar un libro ingerido | `POST :7102/index/update/73067` | 200 + IndexUpdateResult | OK |
| 48 | internal | reindexar es idempotente | `POST :7102/index/update/73067` | 200 + IndexUpdateResult | OK |
| 49 | internal | estado del indice | `GET :7102/index/status` | 200 + IndexStatus | OK |
| 50 | internal | visible en la busqueda tras el 200 | `GET :7103/books/73067` | 200 + BookDetails | OK |
| 51 | internal | indexar sin ingerir = 409 | `POST :7102/index/update/999999` | 409 + Error | OK |
| 52 | internal | id no valido = 400 | `POST :7102/index/update/0` | 400 + Error | OK |
| 53 | admin | rebuild aceptado (202) | `POST :7102/index/rebuild` | 202 + RebuildAccepted | OK |
| 54 | admin | rebuild termina y procesa los 11 libros | `GET :/index/rebuild/status` | completed, 11 | OK |
| 55 | admin | la busqueda da lo mismo tras el rebuild | `GET :/search?q=one` | total=8 | OK |
| 56 | admin | estado del orquestador | `GET :7105/control/status` | 200 + ControlStatus | OK |
| 57 | admin | tarea de un libro | `GET :7105/control/tasks/64344` | 200 + Task | OK |
| 58 | admin | tarea inexistente = 404 | `GET :7105/control/tasks/424242` | 404 + Error | OK |
| 59 | admin | encolar de nuevo = already_known | `POST :7105/control/books` | 202 + EnqueueResult | OK |
| 60 | admin | cuerpo no valido = 400 | `POST :7105/control/books` | 400 + Error | OK |
| 61 | admin | parar workers | `POST :7105/control/stop` | 200 + Running | OK |
| 62 | admin | arrancar workers | `POST :7105/control/start` | 200 + Running | OK |
| 63 | workflow | con una replica de ingesta caida el libro se indexa igual (fail-over) | `POST :/control/books` | INDEXED + SKIPPED | OK |
| 64 | workflow | y la busqueda lo encuentra | `GET :7103/books/60198` | 200 + BookDetails | OK |
| 65 | operational | /health de ingestion #1 | `GET :7111/health` | 200 + Health | OK |
| 66 | operational | /health de indexing #0 | `GET :7102/health` | 200 + Health | OK |
| 67 | operational | /health de search #0 | `GET :7103/health` | 200 + Health | OK |
| 68 | operational | /health de control #0 | `GET :7105/health` | 200 + Health | OK |
