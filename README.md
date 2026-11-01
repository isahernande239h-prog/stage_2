# Stage 2 - Arquitectura orientada a servicios

Segunda fase del proyecto de Big Data (Grado en Ciencia e Ingeniería de Datos, ULPGC). La capa de
datos de la [fase 1](https://github.com/isahernande239h-prog/stage_1) se convierte en servicios
independientes que se comunican por REST:

- **Ingestion Service**: descarga libros de Project Gutenberg y los guarda en el datalake (layout por
  rangos de la fase 1).
- **Indexing Service**: extrae metadatos, actualiza el índice invertido y publica cada actualización.
- **Search Service**: API pública de búsqueda con filtros y paginación.
- **Control Module**: orquestador que decide qué libro se procesa, llama a los servicios, guarda el
  estado de cada libro y reintenta lo que falla.

Todo está en Java 17 con Javalin 6.1.3 y Gson, y se ejecuta en **una sola máquina** (cada servicio puede
tener varias réplicas, que son procesos en el mismo equipo).

Documentación de la API:

- [api/openapi.yaml](api/openapi.yaml): especificación OpenAPI 3.0.3 de todas las rutas.
- [api/endpoint_inventory.md](api/endpoint_inventory.md): inventario separado de endpoints para el
  front-end, internos y de administración.
- [api/coordination_contracts.md](api/coordination_contracts.md): contratos de lo que no es HTTP
  (ficheros y bases de datos compartidos, locks, publicación, recuperación).

## Estructura

```
pom.xml                 agrupa los modulos (cada servicio es un proyecto Maven con su propio pom)
commons/                libreria comun: texto (tokenizador, metadatos, cabecera/cuerpo), datalake, datamart, servidor
ingestion-service/      Ingestion Service       -> target/ingestion-service.jar
indexing-service/       Indexing Service        -> target/indexing-service.jar
search-service/         Search Service          -> target/search-service.jar
control-module/         Control Module          -> target/control-module.jar
load-tester/            generador de carga para los benchmarks de busqueda
api/                    especificacion OpenAPI, inventario y contratos
api-checks/             comprobaciones automaticas de la API y ejemplos HTTP
scripts/                despliegue en una maquina (deploy.py) y espejo local de Gutenberg
benchmarks/             JMH, benchmarks de integracion, analisis y resultados
sample_data/            12 libros de ejemplo
report/                 informe
```

## Compilar

Requisitos: Java 17, Maven 3.9 y Python 3.10+ para los scripts.

```bash
mvn install                         # compila todo, pasa los tests y genera los jar
pip install -r requirements.txt     # para los scripts de python
```

Cada servicio también se puede compilar por separado (`mvn -f search-service/pom.xml package`) una vez
instalado `commons` en el repositorio local de Maven (`mvn -f commons/pom.xml install`).

## Arrancar todo en una máquina

```bash
python scripts/deploy.py start --data data
python scripts/deploy.py status --data data
python scripts/deploy.py stop --data data
```

Por defecto arranca una réplica de cada servicio y el Control Module con 4 workers:

| proceso | puerto | réplicas extra |
|---|---|---|
| Control Module | 7005 | - |
| Ingestion | 7001 | 7011, 7021, ... |
| Indexing | 7002 | 7012, 7022, ... |
| Search | 7003 | 7013, 7023, ... |

(El Control Module no usa el 7000 porque en macOS lo ocupa el receptor AirPlay.)

Opciones de `deploy.py`: `--ingestion N`, `--indexing N`, `--search N` (réplicas), `--workers N` (hilos
del orquestador), `--http-threads N` (pool de Jetty de cada proceso; 0 = el de Javalin por defecto),
`--gutenberg URL` (o un espejo), `--min-interval-ms` (pausa entre descargas de cada réplica de
ingesta), `--heap`, `--base-port`. Los logs quedan en `data/logs/`.

Ejemplo con 2 réplicas de ingesta y 2 de búsqueda:

```bash
python scripts/deploy.py start --data data --ingestion 2 --search 2 --workers 8
```

### Arrancar un servicio a mano

Cada jar lee su configuración de variables de entorno (o `-Dclave=valor`, o su
`application.properties`):

```bash
PORT=7003 DATA_DIR=data java -jar search-service/target/search-service.jar
```

| variable | servicios | por defecto |
|---|---|---|
| `PORT` | todos | 7001 / 7002 / 7003 / 7005 |
| `DATA_DIR` | todos | `data` |
| `HTTP_MAX_THREADS` | todos | 0 (pool de Javalin: 8 a 250 hilos) |
| `GUTENBERG_BASE_URL` | ingestion | `https://www.gutenberg.org` |
| `INGEST_MIN_INTERVAL_MS` | ingestion | 1000 |
| `CORS_ORIGINS` | search | `*` |
| `INGESTION_URLS`, `INDEXING_URLS`, `SEARCH_URLS` | control | una URL por réplica, separadas por comas |
| `WORKERS` | control | 4 |
| `MAX_ATTEMPTS`, `LEASE_SECONDS`, `CALL_TIMEOUT_SECONDS` | control | 5, 300, 120 |
| `AUTOSTART` | control | `true` |

Todas las réplicas de todos los servicios tienen que usar la misma `DATA_DIR`.

## Probar

Encolar libros en el orquestador y buscar:

```bash
curl -X POST localhost:7005/control/books -H 'Content-Type: application/json' -d '{"book_ids": [1342, 11, 84, 2701, 1661]}'
curl localhost:7005/control/status
curl "localhost:7003/search?q=whale"
curl "localhost:7003/search?q=love&author=austen&language=en&limit=5"
curl "localhost:7003/search/filters"
curl "localhost:7003/books/1342"
```

Sin internet se puede usar el espejo local con los libros de `sample_data/`:

```bash
python scripts/mirror_server.py --cache sample_data/raw --port 8765 &
python scripts/deploy.py start --data data --gutenberg http://127.0.0.1:8765 --min-interval-ms 0
curl -X POST localhost:7005/control/books -d "{\"book_ids\": [$(paste -sd, sample_data/ids.txt)]}"
```

Más ejemplos en [api-checks/requests.http](api-checks/requests.http).

## Tests y comprobaciones de la API

- `mvn install` pasa los tests JUnit de todos los módulos (datalake, registro de ingestas con escrituras
  concurrentes, datamart, contrato HTTP de cada servicio, actualizaciones concurrentes, rebuild, cola
  de tareas y orquestador con fallos simulados).
- `python api-checks/run_api_checks.py` arranca el despliegue real sobre los datos de ejemplo (con 2
  réplicas de ingesta) y comprueba la API pública, las internas y las de administración, validando
  cada respuesta con el esquema de `openapi.yaml`. Incluye filtros sueltos y combinados, resultados
  vacíos, parámetros inválidos, paginación, CORS, idempotencia, 8 ingestas simultáneas del mismo libro,
  rebuild y el fallo de una réplica. El resultado queda en
  [api-checks/results/api_checks.md](api-checks/results/api_checks.md).

## Benchmarks

Microbenchmarks con JMH (en `src/test/java/.../benchmark` de indexing-service y search-service, no van
en los jar):

```bash
python benchmarks/jmh/run_jmh.py --data ~/bd_work/s2_bench/datamart400
```

`--data` es la carpeta con el datamart de 400 libros que deja la campaña `pipeline` de abajo, así que
hay que lanzar antes esa campaña. Con `--quick` hace menos iteraciones, solo para probar.

Benchmarks de integración (el sistema completo en la máquina, con un espejo local del corpus de 400
libros de la fase 1):

```bash
python benchmarks/integration/run_integration.py env
python benchmarks/integration/run_integration.py pipeline --reps 3 --cache ~/bd_work/raw_cache
python benchmarks/integration/run_integration.py search --reps 3
python benchmarks/analyze.py
```

`pipeline` cambia los hilos del orquestador y las réplicas de ingesta e indexación; `search` cambia los
clientes concurrentes, las réplicas de Search y el pool de Jetty. Resultados en `benchmarks/results/`
(CSV, `tables.md`, `figures/` y `env.json` con los datos del equipo). En `benchmarks/results/old/`
está la primera tanda del pipeline, de antes de corregir cómo se abría la transacción de escritura del
datamart; el informe la compara con la actual.

## Informe

`report/informe.md`; el PDF se genera con `python report/build_report.py` (necesita Chrome o Chromium).
La portada sale de `report/cover.json` y el PDF entregado es `report/informe.pdf`.
