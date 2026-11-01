# Inventario de endpoints

Especificación completa: [openapi.yaml](openapi.yaml) (OpenAPI 3.0.3, versión 1.0.0).
Puertos por defecto (una réplica de cada): Ingestion 7001, Indexing 7002, Search 7003, Control 7005.
Las réplicas extra usan +10 (7011, 7021...).

## 1. API para el front-end

Proveedor: **Search Service**. Consumidor: el front-end (navegador) o cualquier cliente HTTP.
Tiene CORS activado para los orígenes de `CORS_ORIGINS` (por defecto `*`), porque un front-end en el
navegador se serviría desde otro origen.

| Método | Ruta | Para qué | Respuestas |
|---|---|---|---|
| GET | `/search?q&author&language&year&offset&limit` | buscar por palabras con filtros combinables y paginación | 200, 400 |
| GET | `/search/filters` | idiomas disponibles (con nº de libros) y rango de años, para los desplegables | 200 |
| GET | `/books/{book_id}` | ficha de un libro | 200, 400, 404 |

Casos de uso del front-end: buscar, refinar con filtros, pasar de página, rellenar los desplegables
de filtros y abrir la ficha de un libro. El front-end no necesita saber nada del datalake, de los
ficheros ni de la coordinación.

Reglas de `/search` (detalle en la especificación):

| Parámetro | Obligatorio | Por defecto | Validación | Significado |
|---|---|---|---|---|
| `q` | sí | | 1 a 500 caracteres | todas las palabras deben aparecer (AND) |
| `author` | no | | 1 a 200 caracteres | subcadena, sin distinguir mayúsculas |
| `language` | no | | 2 o 3 letras | código ISO 639 exacto |
| `year` | no | | 4 cifras | año de publicación original exacto |
| `offset` | no | 0 | 0 a 10000 | |
| `limit` | no | 20 | 1 a 100 | |

## 2. APIs internas

Consumidor: **Control Module** (el orquestador). Los servicios no se llaman entre sí.

| Proveedor | Método y ruta | Paso del workflow | ¿Completa o aceptada? | Repetir / concurrencia |
|---|---|---|---|---|
| Ingestion | `POST /ingest/{book_id}` | 2. descargar y guardar | completa (200 = ficheros y registro escritos) | repetir -> `already_available`; si otro lo está descargando -> 409 `in_progress` |
| Ingestion | `GET /ingest/status/{book_id}` | 3. confirmar que está disponible | lectura | |
| Indexing | `POST /index/update/{book_id}` | 4. indexar y publicar | completa (200 = transacción confirmada y visible) | repetir reescribe las mismas filas; si no está ingerido -> 409 |
| Search | `GET /books/{book_id}` | 5. comprobar que la búsqueda ya lo ve | lectura | |

Timeouts y fallos (los aplica el Control Module):

- 120 s para ingesta e indexación, 10 s para la comprobación en Search, 2 s para conectar.
- Error temporal (timeout, 5xx, 503 `datamart_busy`, conexión rechazada en todas las réplicas): se
  reintenta con espera exponencial (1, 2, 4... s, máximo 30 s) hasta 5 intentos; después la tarea
  queda en `FAILED`.
- Error permanente (404 `book_not_found`, 422 `unsupported_format`): la tarea queda en `SKIPPED`.
- Conexión rechazada en una réplica: se prueba la siguiente (round-robin con fail-over).
- Un timeout no dice si la operación terminó en el servidor. Por eso todas las operaciones que
  cambian estado son idempotentes y repetirlas es seguro.

## 3. Administración y operación

| Proveedor | Método y ruta | Consumidor | Para qué |
|---|---|---|---|
| Control | `POST /control/books` | operador / scripts | encolar libros (202, idempotente) |
| Control | `GET /control/status` | operador / benchmarks | tareas por estado, réplicas configuradas |
| Control | `GET /control/tasks/{book_id}` | operador | estado, intentos, último error y tiempos de un libro |
| Control | `POST /control/start`, `POST /control/stop` | operador | arrancar / parar los workers |
| Indexing | `POST /index/rebuild` | operador | reconstruir todo (202, asíncrona) |
| Indexing | `GET /index/rebuild/status` | operador | progreso de la reconstrucción |
| Indexing | `GET /index/status` | operador / benchmarks | libros indexados, versión, tamaño |
| Ingestion | `GET /ingest/list` | operador / api-checks | libros ingeridos |
| Search | `GET /status` | operador / benchmarks | versión del índice que está leyendo |
| todos | `GET /health` | `scripts/deploy.py`, api-checks | el proceso está vivo |

## 4. Interacciones que no son HTTP

Parte de la coordinación pasa por ficheros y bases de datos compartidos en la carpeta de datos.
Están descritas en [coordination_contracts.md](coordination_contracts.md): registro de ingestas,
lock por libro, datamart SQLite (publicación por transacción), lock de reconstrucción y cola de
tareas del orquestador.
