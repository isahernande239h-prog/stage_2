# 1. Introducción y objetivos

En la primera fase se construyó y se evaluó la capa de datos del buscador: un datalake con los libros
de Project Gutenberg divididos en cabecera y cuerpo, y unos datamarts con los metadatos y el índice
invertido, implementados en tres lenguajes. El objetivo de esta segunda fase es convertir esa capa en
una arquitectura orientada a servicios: procesos independientes que cooperan a través de APIs REST y
de un mecanismo de coordinación explícito, y que pueden atender a varios usuarios a la vez.

Lo que se ha conseguido:

1. Tres microservicios en Java 17 con Javalin 6.1.3 y Gson, cada uno como proyecto Maven independiente
   que genera su `.jar` ejecutable: Ingestion, Indexing y Search.
2. Un mecanismo de coordinación elegido y justificado: orquestación clásica, con un Control Module que
   guarda el estado del flujo de forma persistente, junto con reglas explícitas para el estado que los
   procesos comparten en disco.
3. Una API pública de búsqueda con filtros combinables y paginación, APIs internas documentadas, una
   especificación OpenAPI versionada y comprobaciones automáticas que la validan contra los servicios
   en marcha.
4. Soporte de réplicas (procesos) y de hilos (dentro de cada proceso), con reglas que evitan el trabajo
   duplicado, las escrituras incompatibles y que una búsqueda lea una actualización a medias.
5. Microbenchmarks con JMH y benchmarks de integración del sistema completo con carga concurrente, para
   encontrar los cuellos de botella de la arquitectura.

Toda la fase se ejecuta en un único ordenador. Las réplicas son procesos distintos en la misma máquina
y comparten su CPU, su memoria y su disco, así que ningún resultado de este informe se presenta como
prueba de escalabilidad en un clúster, que es el objetivo de la fase 3.

# 2. Arquitectura del sistema

## 2.1. Servicios y mecanismo de coordinación

<figure>
<svg viewBox="0 0 760 470" xmlns="http://www.w3.org/2000/svg" font-family="Helvetica, Arial, sans-serif" font-size="10.5">
  <defs>
    <marker id="b" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#2a78d6"/></marker>
    <marker id="o" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#c4521f"/></marker>
    <marker id="g" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#666"/></marker>
  </defs>
  <!-- fuera de la maquina -->
  <rect x="10" y="10" width="170" height="44" rx="6" fill="#e8f0fb" stroke="#2a78d6"/>
  <text x="95" y="28" text-anchor="middle" font-weight="600">Front-end</text>
  <text x="95" y="44" text-anchor="middle" fill="#333">navegador / cliente HTTP</text>
  <rect x="295" y="10" width="170" height="44" rx="6" fill="#f3f4f6" stroke="#888"/>
  <text x="380" y="28" text-anchor="middle" font-weight="600">Operador</text>
  <text x="380" y="44" text-anchor="middle" fill="#333">API de administración</text>
  <rect x="580" y="10" width="170" height="44" rx="6" fill="#f3f4f6" stroke="#888"/>
  <text x="665" y="28" text-anchor="middle" font-weight="600">Project Gutenberg</text>
  <text x="665" y="44" text-anchor="middle" fill="#333">(o espejo local)</text>

  <!-- maquina -->
  <rect x="5" y="72" width="750" height="392" rx="8" fill="none" stroke="#10243f" stroke-dasharray="6 4"/>
  <text x="15" y="88" fill="#10243f" font-weight="600">Una única máquina (Stage 2): todos los procesos, réplicas y ficheros compartidos</text>

  <rect x="15" y="100" width="210" height="104" rx="6" fill="#e8f0fb" stroke="#2a78d6"/>
  <text x="120" y="118" text-anchor="middle" font-weight="600">Search Service</text>
  <text x="120" y="134" text-anchor="middle" fill="#333">R réplicas · 7003, 7013, …</text>
  <text x="120" y="149" text-anchor="middle" fill="#333">cada JVM: pool Jetty 8..250 hilos</text>
  <text x="120" y="164" text-anchor="middle" fill="#333">1 conexión SQLite por hilo</text>
  <text x="120" y="179" text-anchor="middle" fill="#333">GET /search · /search/filters</text>
  <text x="120" y="194" text-anchor="middle" fill="#333">GET /books/{id} · CORS</text>

  <rect x="275" y="100" width="210" height="104" rx="6" fill="#fff8e6" stroke="#eda100"/>
  <text x="380" y="118" text-anchor="middle" font-weight="600">Control Module</text>
  <text x="380" y="134" text-anchor="middle" fill="#333">1 proceso · puerto 7005</text>
  <text x="380" y="149" text-anchor="middle" fill="#333">W hilos worker (reclamar tarea)</text>
  <text x="380" y="164" text-anchor="middle" fill="#333">reintentos, backoff y lease</text>
  <text x="380" y="179" text-anchor="middle" fill="#333">round-robin + fail-over</text>
  <text x="380" y="194" text-anchor="middle" fill="#333">POST /control/books …</text>

  <rect x="535" y="100" width="210" height="80" rx="6" fill="#fdf0e9" stroke="#eb6834"/>
  <text x="640" y="118" text-anchor="middle" font-weight="600">Ingestion Service</text>
  <text x="640" y="134" text-anchor="middle" fill="#333">N réplicas · 7001, 7011, …</text>
  <text x="640" y="149" text-anchor="middle" fill="#333">descarga + separar + tmp/rename</text>
  <text x="640" y="164" text-anchor="middle" fill="#333">lock por libro (CREATE_NEW)</text>

  <rect x="535" y="222" width="210" height="80" rx="6" fill="#e9f7f1" stroke="#1baf7a"/>
  <text x="640" y="240" text-anchor="middle" font-weight="600">Indexing Service</text>
  <text x="640" y="256" text-anchor="middle" fill="#333">M réplicas · 7002, 7012, …</text>
  <text x="640" y="271" text-anchor="middle" fill="#333">preparar fuera del bloqueo</text>
  <text x="640" y="286" text-anchor="middle" fill="#333">BEGIN IMMEDIATE … COMMIT</text>

  <!-- almacenamiento -->
  <rect x="15" y="330" width="230" height="122" rx="6" fill="#f6f6f3" stroke="#999"/>
  <text x="130" y="348" text-anchor="middle" font-weight="600">datamarts/datamart.db</text>
  <text x="130" y="364" text-anchor="middle" fill="#333">SQLite en modo WAL</text>
  <text x="130" y="379" text-anchor="middle" fill="#333">books + postings + versión</text>
  <text x="130" y="394" text-anchor="middle" fill="#333">un escritor a la vez</text>
  <text x="130" y="409" text-anchor="middle" fill="#333">lectores sin bloqueo (snapshot)</text>
  <text x="130" y="424" text-anchor="middle" fill="#333">rebuild.lock, rebuild_status.json</text>

  <rect x="265" y="330" width="230" height="122" rx="6" fill="#f6f6f3" stroke="#999"/>
  <text x="380" y="348" text-anchor="middle" font-weight="600">control/</text>
  <text x="380" y="364" text-anchor="middle" fill="#333">control.db: cola de tareas</text>
  <text x="380" y="379" text-anchor="middle" fill="#333">downloaded_books.txt:</text>
  <text x="380" y="394" text-anchor="middle" fill="#333">registro de ingestas (listo)</text>
  <text x="380" y="409" text-anchor="middle" fill="#333">FileLock + ReentrantLock</text>

  <rect x="515" y="330" width="230" height="122" rx="6" fill="#f6f6f3" stroke="#999"/>
  <text x="630" y="348" text-anchor="middle" font-weight="600">datalake/ (layout range)</text>
  <text x="630" y="364" text-anchor="middle" fill="#333">001000/1342.header.txt, body.txt</text>
  <text x="630" y="379" text-anchor="middle" fill="#333">.locks/&lt;id&gt;.lock</text>
  <text x="630" y="394" text-anchor="middle" fill="#333">ruta = f(id): reintentos</text>
  <text x="630" y="409" text-anchor="middle" fill="#333">idempotentes</text>

  <!-- front-end y operador -->
  <line x1="95" y1="54" x2="95" y2="98" stroke="#2a78d6" stroke-width="2" marker-end="url(#b)"/>
  <line x1="380" y1="54" x2="380" y2="98" stroke="#888" stroke-width="1.5" marker-end="url(#g)"/>
  <line x1="665" y1="98" x2="665" y2="56" stroke="#888" stroke-width="1.5" marker-end="url(#g)"/>
  <text x="672" y="80" fill="#555" font-size="9.5">GET pg&lt;id&gt;.txt</text>
  <!-- internas -->
  <line x1="485" y1="130" x2="533" y2="130" stroke="#c4521f" stroke-width="1.8" marker-end="url(#o)"/>
  <text x="488" y="124" fill="#c4521f" font-size="9">/ingest</text>
  <path d="M470,204 L470,262 L533,262" fill="none" stroke="#c4521f" stroke-width="1.8" marker-end="url(#o)"/>
  <text x="474" y="256" fill="#c4521f" font-size="9">/index/update</text>
  <line x1="275" y1="160" x2="227" y2="160" stroke="#c4521f" stroke-width="1.8" marker-end="url(#o)"/>
  <text x="229" y="154" fill="#c4521f" font-size="9">/books</text>
  <!-- ficheros -->
  <line x1="120" y1="204" x2="120" y2="328" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3" marker-end="url(#g)"/>
  <text x="126" y="270" fill="#555" font-size="9">lee</text>
  <line x1="380" y1="204" x2="380" y2="328" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3" marker-end="url(#g)"/>
  <text x="386" y="270" fill="#555" font-size="9">tareas</text>
  <line x1="640" y1="180" x2="640" y2="220" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3"/>
  <path d="M745,140 L752,140 L752,390 L747,390" fill="none" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3" marker-end="url(#g)"/>
  <path d="M600,302 L600,328" fill="none" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3" marker-end="url(#g)"/>
  <text x="560" y="318" fill="#555" font-size="9">lee</text>
  <path d="M535,290 L247,355" fill="none" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3" marker-end="url(#g)"/>
  <text x="300" y="318" fill="#555" font-size="9">escribe y publica</text>
  <path d="M560,180 L497,360" fill="none" stroke="#666" stroke-width="1.3" stroke-dasharray="4 3" marker-end="url(#g)"/>
  <text x="508" y="214" fill="#555" font-size="9">registro</text>
</svg>
</figure>
<p class="caption">Figura 1. Despliegue en una sola máquina. Azul: API pública (front-end). Naranja: llamadas HTTP internas del orquestador. Gris discontinuo: acceso a ficheros y a SQLite compartidos.</p>

| Componente | Responsabilidad | Estado del que es dueño |
|---|---|---|
| Ingestion Service | descargar de Gutenberg (o de un espejo), separar cabecera y cuerpo, escribir en el datalake y registrar la ingesta | `datalake/`, `control/downloaded_books.txt` |
| Indexing Service | leer los libros ingeridos, extraer metadatos, actualizar el índice y publicar la nueva versión; reconstrucción completa | `datamarts/` (escritura) |
| Search Service | atender `GET /search`, `/search/filters` y `/books/{id}` sobre la versión publicada | `datamarts/` (lectura) |
| Control Module | decidir qué trabajo está listo, asignarlo, reintentar fallos y comprobar que cada paso ha terminado | `control/control.db` |

El datalake mantiene la organización por rangos de identificadores que se eligió en la fase 1
(`datalake/001000/1342.header.txt`), y el datamart pasa a ser una sola base de datos SQLite con los
metadatos, el índice invertido y el número de versión publicado. Esta elección, que se justifica en la
sección 5 con las medidas de la fase 1, es la que permite publicar cada actualización de una vez.

El Control Module es un proceso Java independiente que coordina a los tres servicios llamando a sus
APIs internas; los servicios no se llaman entre sí. La coordinación tiene dos partes: la orquestación
(qué libro se procesa, en qué orden y qué pasa si algo falla) y las reglas de acceso al estado
compartido, que garantizan que dos procesos no escriban a la vez el mismo libro, que un libro solo se
pueda indexar cuando su ingesta ha terminado y que las búsquedas lean siempre un estado confirmado.

## 2.2. Recorrido de un libro

<figure>
<svg viewBox="0 0 760 330" xmlns="http://www.w3.org/2000/svg" font-family="Helvetica, Arial, sans-serif" font-size="10">
  <defs>
    <marker id="s" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#333"/></marker>
  </defs>
  <g font-weight="600" text-anchor="middle">
    <text x="70" y="16">Control (worker)</text><text x="230" y="16">Ingestion</text>
    <text x="390" y="16">datalake + registro</text><text x="540" y="16">Indexing</text><text x="690" y="16">datamart / Search</text>
  </g>
  <g stroke="#bbb" stroke-dasharray="3 3">
    <line x1="70" y1="22" x2="70" y2="320"/><line x1="230" y1="22" x2="230" y2="320"/>
    <line x1="390" y1="22" x2="390" y2="320"/><line x1="540" y1="22" x2="540" y2="320"/><line x1="690" y1="22" x2="690" y2="320"/>
  </g>
  <rect x="8" y="30" width="124" height="30" rx="4" fill="#fff8e6" stroke="#eda100"/>
  <text x="70" y="43" text-anchor="middle">1. reclamar tarea</text><text x="70" y="55" text-anchor="middle">QUEUED→INGESTING</text>
  <line x1="70" y1="72" x2="228" y2="72" stroke="#333" marker-end="url(#s)"/><text x="150" y="68" text-anchor="middle">2. POST /ingest/{id}</text>
  <line x1="230" y1="90" x2="388" y2="90" stroke="#333" marker-end="url(#s)"/><text x="310" y="86" text-anchor="middle">lock + descarga + tmp/rename</text>
  <line x1="230" y1="106" x2="388" y2="106" stroke="#333" marker-end="url(#s)"/><text x="310" y="102" text-anchor="middle">añadir id al registro</text>
  <line x1="228" y1="122" x2="72" y2="122" stroke="#333" marker-end="url(#s)"/><text x="150" y="118" text-anchor="middle">200 downloaded</text>
  <line x1="70" y1="140" x2="228" y2="140" stroke="#333" marker-end="url(#s)"/><text x="150" y="136" text-anchor="middle">3. GET /ingest/status/{id}</text>
  <line x1="228" y1="156" x2="72" y2="156" stroke="#333" marker-end="url(#s)"/><text x="150" y="152" text-anchor="middle">available → INGESTED</text>
  <line x1="70" y1="178" x2="538" y2="178" stroke="#333" marker-end="url(#s)"/><text x="300" y="174" text-anchor="middle">4. POST /index/update/{id} (reclamada como INDEXING)</text>
  <line x1="540" y1="194" x2="392" y2="194" stroke="#333" marker-end="url(#s)"/><text x="466" y="190" text-anchor="middle">¿registrado y completo? leer</text>
  <line x1="540" y1="214" x2="688" y2="214" stroke="#333" marker-end="url(#s)"/><text x="614" y="210" text-anchor="middle">BEGIN IMMEDIATE … COMMIT</text>
  <line x1="538" y1="232" x2="72" y2="232" stroke="#333" marker-end="url(#s)"/><text x="300" y="228" text-anchor="middle">200 updated, versión v</text>
  <line x1="70" y1="254" x2="688" y2="254" stroke="#333" marker-end="url(#s)"/><text x="380" y="250" text-anchor="middle">5. GET /books/{id} en Search (¿ya se ve?)</text>
  <line x1="688" y1="270" x2="72" y2="270" stroke="#333" marker-end="url(#s)"/><text x="380" y="266" text-anchor="middle">200 → INDEXED + tiempos de cada paso</text>
  <text x="10" y="298" fill="#444">Error temporal o timeout en 2-5 → reintento con espera exponencial (máx. 5); 404 / 422 → SKIPPED;</text>
  <text x="10" y="312" fill="#444">si el worker muere, el lease caduca y otro repite el paso (todos los pasos son idempotentes).</text>
</svg>
</figure>
<p class="caption">Figura 2. Secuencia del flujo de un libro y puntos de recuperación.</p>

1. Un worker del orquestador reclama una tarea de forma atómica (`QUEUED → INGESTING`) con un lease.
2. Llama a `POST /ingest/{id}`. Ingestion toma el lock del libro, descarga, escribe los dos ficheros con
   renombrado atómico y solo entonces añade el id al registro de ingestas.
3. Comprueba la disponibilidad con `GET /ingest/status/{id}` (`available`) y guarda `INGESTED`.
4. Reclama de nuevo la tarea (`INGESTED → INDEXING`) y llama a `POST /index/update/{id}`. Indexing
   prepara el documento fuera de cualquier bloqueo y lo escribe en una transacción
   `BEGIN IMMEDIATE … COMMIT`: el commit es el momento de la publicación.
5. Comprueba con `GET /books/{id}` en Search que el libro ya es visible y marca `INDEXED`.

## 2.3. Servicios, procesos, réplicas e hilos

El enunciado pide distinguir varios niveles de concurrencia. En este sistema son:

| Nivel | En este sistema | Configuración |
|---|---|---|
| Servicio lógico | Ingestion, Indexing, Search, Control | - |
| Proceso | una JVM por réplica, con su puerto | `PORT`; el lanzador usa 7001/7011/…, 7002/7012/…, 7003/7013/… |
| Réplica | N procesos del mismo servicio con la misma `DATA_DIR` | `deploy.py --ingestion N --indexing M --search R` |
| Hilos de un proceso | pool de Jetty para las peticiones; workers del orquestador; hilo del rebuild | `HTTP_MAX_THREADS` (Javalin 6.1.3: de 8 a 250 por defecto), `WORKERS` (4) |
| Concurrencia de clientes | usuarios o el generador de carga | `--concurrency` del load-tester |

Un `ReentrantLock` o un `synchronized` solo protegen a los hilos de un proceso; no coordinan réplicas.
Por eso cada recurso compartido tiene un mecanismo entre procesos: un fichero de lock creado con
`CREATE_NEW` (atómico en el sistema operativo) para la propiedad de un libro; un `FileLock` exclusivo
para el registro de ingestas; el bloqueo de escritura de SQLite para el datamart y para la cola de
tareas; y un lock de fichero con el pid para que solo haya una reconstrucción a la vez. En el registro
de ingestas hacen falta los dos niveles a la vez, porque Java no deja que dos hilos de la misma JVM
tengan un `FileLock` solapado sobre el mismo fichero.

# 3. Diseño de la API y contratos

La especificación completa está en `api/openapi.yaml` (OpenAPI 3.0.3, versión 1.0.0, 17 rutas,
validada con `openapi-spec-validator`). Cada operación indica su proveedor (`x-provider`) y sus
consumidores (`x-consumers`), y las que cambian estado indican si responden cuando el trabajo ha
terminado o cuando solo se ha aceptado. Los inventarios separados están en
`api/endpoint_inventory.md` y los contratos que no son HTTP en `api/coordination_contracts.md`.

## 3.1. API pública (front-end)

Proveedor: Search Service. Consumidor: un front-end en el navegador o cualquier cliente HTTP. Los casos
de uso son buscar por palabras, afinar con filtros, pasar de página, rellenar los desplegables de los
filtros y ver la ficha de un libro.

| Método y ruta | Para qué | Respuestas |
|---|---|---|
| `GET /search?q&author&language&year&offset&limit` | búsqueda con filtros combinables y paginación | 200 (también con 0 resultados), 400 |
| `GET /search/filters` | idiomas disponibles con su número de libros y rango de años | 200 |
| `GET /books/{book_id}` | metadatos de un libro indexado | 200, 400, 404 |

| Parámetro | Obligatorio | Por defecto | Validación | Significado |
|---|---|---|---|---|
| `q` | sí | - | 1 a 500 caracteres, no vacío | se tokeniza como en la fase 1; tienen que aparecer todos los términos |
| `author` | no | - | 1 a 200 caracteres | subcadena, sin distinguir mayúsculas |
| `language` | no | - | 2 o 3 letras | código ISO 639 exacto (se pasa a minúsculas) |
| `year` | no | - | 4 cifras | año de publicación original exacto |
| `offset` | no | 0 | 0 a 10 000 | posición inicial dentro de la lista ordenada |
| `limit` | no | 20 | 1 a 100 | tamaño máximo de la página |

Los filtros se combinan con AND. Un libro al que le falta el dato filtrado (por ejemplo, sin año de
publicación conocido) no cumple ese filtro. El orden es la puntuación TF-IDF descendente,
Σ tf(t,b)·ln(1+N/df(t)), y en caso de empate el `book_id` ascendente; como es un orden total, las
páginas son estables para una misma versión del índice. La respuesta distingue `total` (coincidencias
después de filtrar, en todas las páginas) de `count` (registros de esta página), y devuelve los
términos que realmente se han buscado (`terms`) y la versión del índice que se ha leído
(`index_version`). Una consulta válida sin coincidencias, o que solo tiene stop words, devuelve 200 con
la lista vacía. Un parámetro mal formado devuelve 400 con un formato de error común que dice cuál es:

```
{"error": {"code": "invalid_parameter", "message": "limit must be an integer between 1 and 100", "parameter": "limit"}}
```

Como un front-end en el navegador estaría en otro origen, Search activa CORS para los orígenes de
`CORS_ORIGINS` (por defecto `*`).

## 3.2. Interfaces internas y de administración

El consumidor de las internas es el Control Module. Se implementan las rutas de ejemplo del enunciado
porque la orquestación elegida se basa en HTTP:

| Proveedor | Operación | ¿Completa o aceptada? | Repetición y concurrencia |
|---|---|---|---|
| Ingestion | `POST /ingest/{id}` | completa: 200 = ficheros escritos y registro actualizado | repetida → `already_available` sin volver a descargar; otra en curso → 409 `in_progress` |
| Ingestion | `GET /ingest/status/{id}` | lectura: `available` / `in_progress` / `not_available` | - |
| Ingestion | `GET /ingest/list` | lectura | - |
| Indexing | `POST /index/update/{id}` | completa: 200 = transacción confirmada y visible | repetida → reescribe las mismas filas (solo sube la versión); no ingerido → 409 |
| Indexing | `POST /index/rebuild` | aceptada: 202; el final se ve en `GET /index/rebuild/status` | una sola a la vez entre réplicas (409) |
| Indexing | `GET /index/status` | lectura: libros, versión, tamaño, estado del rebuild | - |
| Control | `POST /control/books`, `GET /control/status`, `GET /control/tasks/{id}`, `POST /control/start` y `/stop` | administración (202 = tareas guardadas) | encolar es idempotente |
| todos | `GET /health`; Search también `GET /status` | operación | - |

Para cada llamada interna, el llamador sabe qué timeout usar y qué hacer si falla. Son 120 s para
ingesta e indexación (Ingestion ya reintenta tres veces contra Gutenberg). Ante un error temporal hay
espera exponencial desde 1 s, con un máximo de 5 intentos. Los errores 404 `book_not_found` y 422
`unsupported_format` son permanentes y dejan la tarea en `SKIPPED`. Si una réplica rechaza la conexión,
el cliente prueba con la siguiente. Un timeout no permite saber si la operación terminó en el servidor,
y por eso todas las operaciones que cambian estado son idempotentes: repetirlas siempre es seguro.

## 3.3. Contratos que no son HTTP

La coordinación también depende de ficheros y bases de datos compartidos, y su contrato está escrito
en `api/coordination_contracts.md`. Ese documento dice:

- quién escribe y quién lee cada recurso, y con qué sincronización entre hilos y entre procesos;
- qué marca que un libro está disponible: estar en el registro y tener los dos ficheros;
- cómo se publica una actualización y una reconstrucción completa;
- qué pasa si un proceso se para entre terminar una operación y registrarla.

## 3.4. Evidencia de validación

- **Pruebas JUnit** (`mvn install`), 38 en total. Cubren:
  - las reglas heredadas de la fase 1;
  - el layout por rangos y la limpieza tras una caída;
  - los locks por libro;
  - el registro con 400 escrituras concurrentes;
  - el contrato HTTP de cada servicio;
  - 40 actualizaciones concurrentes desde 8 hilos sin perder ninguna;
  - que una publicación que falla a mitad se deshace entera y libera el bloqueo;
  - el rebuild;
  - la cola de tareas con reclamaciones concurrentes y lease caducado;
  - el orquestador contra servicios simulados, con una réplica caída, errores 503 y un libro inexistente.
- **Comprobaciones HTTP** (`python api-checks/run_api_checks.py`). Arrancan el despliegue real sobre los
  datos de ejemplo, con dos réplicas de ingesta, y validan cada respuesta contra el esquema de
  `openapi.yaml`. Cubren:
  - búsqueda, orden y AND;
  - filtros sueltos y combinados;
  - resultados vacíos;
  - trece parámetros inválidos;
  - paginación (dos páginas seguidas son igual que la lista completa);
  - CORS;
  - idempotencia de ingesta, indexación y encolado;
  - ocho ingestas simultáneas del mismo libro repartidas entre las dos réplicas (una sola descarga);
  - rebuild sin cambiar los resultados;
  - fail-over con una réplica de ingesta parada;
  - salud de todos los procesos.

  Resultado: 68/68 (`api-checks/results/api_checks.md`). También hay ejemplos para lanzar a mano en
  `api-checks/requests.http`.

# 4. Implementación de los microservicios

Todos los servicios usan una pequeña librería común (`commons`). Contiene:

- el tokenizador, el parser de metadatos y la separación de cabecera y cuerpo, con las mismas reglas
  que la implementación Java de la fase 1 y sus recursos (lista de stop words y códigos de idioma), de
  modo que la búsqueda tokeniza la consulta igual que el indexador tokenizó los libros;
- el datalake por rangos y el datamart;
- la configuración (variable de entorno, luego propiedad de la JVM, luego `application.properties`,
  luego el valor por defecto);
- la creación del servidor Javalin con Gson, su pool de hilos, el formato de error y `GET /health`.

**Ingestion Service.** Antes de descargar mira si el libro ya está completo y registrado (respuesta
`already_available`). Si no, intenta crear `datalake/.locks/<id>.lock` con `CREATE_NEW`: el sistema
operativo garantiza que solo un proceso lo consigue, así que dos réplicas nunca descargan el mismo
libro a la vez. Un lock de más de 10 minutos se da por abandonado. Escribe cuerpo y cabecera como
temporales, los renombra y solo entonces añade el id a `downloaded_books.txt` (con `ReentrantLock` y
`FileLock`, sin duplicados). Al arrancar reconcilia: borra temporales y mitades sueltas que no sean de
un libro con lock vivo, y deja el registro igual que los libros completos, dentro del mismo lock para
no perder ids que otra réplica esté anotando en ese momento. Un limitador por proceso espera 1 s entre
descargas a gutenberg.org (0 con el espejo local).

**Indexing Service.** `POST /index/update/{id}` rechaza con 409 los libros que no cumplen el contrato
de disponibilidad. Lee y tokeniza el libro fuera del bloqueo de escritura y después abre una
transacción `BEGIN IMMEDIATE`, que espera el bloqueo hasta 60 s. Dentro borra las postings anteriores
del libro, inserta las nuevas, actualiza sus metadatos, incrementa `state.version` y hace commit. La
respuesta devuelve la versión publicada y separa el tiempo de preparar, el de esperar el bloqueo y el
de escribir. Cada hilo de Jetty tiene su propia conexión. El rebuild prepara todos los libros fuera
del bloqueo y los escribe en una única transacción que borra y rellena las tablas. La lista de libros
registrados se vuelve a leer ya dentro de la transacción, de modo que un libro indexado mientras se
preparaba el rebuild no se pierde. Hasta el commit, las búsquedas siguen viendo el índice anterior.

**Search Service.** Cada hilo de Jetty tiene su propia conexión SQLite de solo lectura y cada petición
se hace dentro de una transacción de lectura: postings, metadatos y versión salen del mismo estado
confirmado aunque Indexing esté escribiendo a la vez. Con WAL, los lectores no bloquean al escritor ni
el escritor a ellos. Los metadatos de todos los libros se guardan en memoria junto con la versión a la
que corresponden y se vuelven a cargar cuando la versión cambia. La clasificación (intersección AND
empezando por el término más raro y puntuación TF-IDF) está en una clase sin dependencias del
almacenamiento, lo que permite probarla y medirla con JMH por separado.

**Control Module.** La cola de tareas es una tabla de SQLite. Reclamar una tarea es una única sentencia
`UPDATE … WHERE book_id = (SELECT … LIMIT 1) RETURNING`, que SQLite ejecuta con su bloqueo de
escritura, así que dos workers nunca se llevan la misma tarea aunque estén en procesos distintos.
Primero se reclama lo que falta por indexar y después las descargas nuevas, igual que en la capa de
control de la fase 1. Cada reclamación tiene un lease de 5 minutos: si un worker muere, otro puede
repetir el paso cuando caduca. Los clientes HTTP reparten las peticiones en round-robin entre las
réplicas y prueban la siguiente si una rechaza la conexión. Para cada libro se guardan los tiempos de
ingesta, de espera entre ingesta e indexación, de indexación (desglosada) y de verificación, que son
los que se usan para medir el coste de la coordinación.

# 5. Decisiones de diseño

## 5.1. Mecanismo de coordinación

El enunciado propone cuatro mecanismos. Así se valoraron:

| Mecanismo | A favor | En contra en este proyecto | Decisión |
|---|---|---|---|
| Orquestación clásica | el flujo está en un solo sitio; el estado de cada libro se puede consultar; reintentos y verificación centralizados; fácil de depurar | el orquestador es un componente más y un punto único de coordinación | elegido |
| Coreografía con broker | desacoplamiento; escala bien con muchos consumidores | hay que instalar y operar un broker; los acuses, duplicados y orden hay que diseñarlos igual; el estado del flujo queda repartido | descartado ahora; candidato para la fase 3 |
| Coordinación temporal | muy sencilla | una espera fija no demuestra que algo haya terminado; obliga a marcas de finalización y a gestionar ejecuciones solapadas; añade latencia | descartado |
| Memoria compartida | latencia mínima | solo sirve en una máquina; difícil de depurar en Java; habría que rehacerla para el clúster | descartado |

La orquestación encaja con el problema: el flujo de cada libro es una secuencia corta de pasos con
dependencias estrictas (no se indexa lo que no se ha descargado entero) y el orquestador es el sitio
natural para comprobarlas. Además, su estado persistente da trazabilidad: para cualquier libro se sabe
en qué paso está, cuántos intentos lleva, por qué falló y cuánto tardó cada paso, que es justo la
información que necesitan las medidas de la sección 6. Las reglas sobre el estado compartido en disco
no son una segunda coordinación, sino la forma de proteger los datos que los servicios comparten.

## 5.2. Almacenamiento: decisiones a partir de la fase 1

**Datalake.** Se usa el layout por rangos de la fase 1 (`datalake/<bucket>/<id>.header.txt`, con bucket
= ⌊id/1000⌋·1000). Allí fue el que mejor se comportó: la ruta se calcula a partir del id, así que no hace
falta un registro para encontrar un libro; después de una caída se arregla solo al volver a escribir el
libro en el mismo sitio; y tiene muchas menos carpetas que el layout por libro. En esta fase eso importa
todavía más, porque varias réplicas de Ingestion escriben a la vez y cualquiera de ellas tiene que
encontrar cualquier libro sin compartir nada más que la carpeta. El fichero `downloaded_books.txt` sigue
siendo la marca de que un libro está completo.

**Datamart.** Metadatos, postings y versión publicada están en un solo fichero SQLite
(`datamarts/datamart.db`), con las tablas `books`, `postings(term, book_id, tf)` (clave
`(term, book_id)`, `WITHOUT ROWID`) y `state`. La decisión sale de las medidas de la fase 1 con 400
libros:

| | JSON | carpetas | MongoDB | SQLite |
|---|---|---|---|---|
| añadir libros (ms por 1000 términos, índice de 200 libros, Java) | 24,7 y creciendo | 163 | 19,2 | 9,0 |
| consulta p50 (ms, Java) | 0,054 | 0,150 | 0,535 | 0,157 |
| abrir el índice (ms) | 348 | 2,6 | – | 1,0 |
| disco (MB) | 32 | 2163 | 32 | 50 |
| transacciones con los metadatos | no | no | no (otra base) | sí |
| proceso aparte | no | no | sí | no |

<p class="caption">Tabla 1. Resumen de la comparación de estructuras de la fase 1 (implementación Java).</p>

En esta fase los libros llegan de uno en uno y la búsqueda tiene que leer mientras se indexa. SQLite es
la estructura que mejor añade libros sueltos y responde en una décima de milisegundo. Sobre todo, deja
publicar un libro con una sola transacción que borra sus postings anteriores, inserta las nuevas,
actualiza los metadatos y sube la versión: la búsqueda ve el libro entero o no lo ve. En modo WAL los
lectores no esperan al escritor, y cada búsqueda lee dentro de una transacción para no mezclar dos
versiones. Con JSON cada libro supondría reescribir el fichero entero y recargarlo en cada réplica de
Search; con carpetas, miles de ficheros por libro sin forma de publicarlos a la vez; MongoDB necesitaría
un servidor aparte y las consultas serían más lentas, aunque sería la opción natural para repartir el
índice en la fase 3.

El precio es que SQLite solo admite un escritor a la vez. Las réplicas de Indexing pueden preparar
libros en paralelo, pero la publicación es secuencial. Se aceptó sabiendo que iba a ser el cuello de
botella de la ingesta, y la sección 6 mide cuánto. Para separarlo, la cola de tareas del Control Module
está en otro fichero (`control/control.db`), de forma que coger una tarea nunca espera a una escritura
del índice. Las puntuaciones TF-IDF se calculan en el momento: `df` es el número de filas del término
(una búsqueda en la clave primaria) y `N` el número de libros de `books`.

## 5.3. Despliegue en una máquina, puertos y réplicas

Cada proceso recibe su puerto, su carpeta de datos y sus hilos por configuración, así que el despliegue
se reproduce con un comando (`scripts/deploy.py`) o a mano. Por defecto hay una réplica de cada
servicio y el número de réplicas de cada uno es un parámetro. Todas las réplicas comparten la misma
`DATA_DIR`, y las reglas de la sección 2.3 están pensadas para que eso sea seguro. El Control Module
usa el puerto 7005 porque en macOS el 7000 lo ocupa el receptor AirPlay.

¿Qué se puede replicar y qué aporta en una máquina?

- **Ingestion**: se puede replicar sin restricciones (cada libro tiene su lock). En una máquina, más
  réplicas solo ayudan si el límite es la espera de red o la pausa de cortesía por proceso hacia
  Gutenberg; si el límite es la CPU o el disco, compiten entre sí.
- **Search**: se puede replicar sin restricciones (solo lee). Las réplicas comparten CPU, así que en una
  máquina no deberían superar a un solo proceso con hilos suficientes; su valor real es tolerar fallos
  y preparar el clúster.
- **Indexing**: se puede replicar de forma segura, pero sus escrituras pasan por el único escritor de
  SQLite. Más réplicas solo reparten la preparación (leer y tokenizar), no la publicación.
- **Control Module**: una instancia. La cola permitiría varias (reclamar es atómico entre procesos),
  pero no hace falta: el trabajo por paso es mínimo y el paralelismo se consigue con hilos (`WORKERS`).

## 5.4. Modelo de concurrencia y protección del estado compartido

- **Hilos de petición**: el pool de Jetty que crea Javalin (de 8 a 250 hilos por defecto,
  configurable). Si se agota, las peticiones esperan en la cola de Jetty: el sistema empeora en
  latencia, no en errores. Ningún handler se queda bloqueado para siempre: la espera del bloqueo de
  SQLite está limitada a 60 s y el lock de un libro ocupado se rechaza al momento con 409.
- **Estado en memoria**: los servicios casi no comparten estado entre hilos. Las excepciones son el
  limitador de descargas (`synchronized`), la caché de metadatos de Search (una referencia `volatile` a
  un objeto inmutable) y las conexiones JDBC, que son una por hilo porque una conexión no se debe usar
  desde dos hilos a la vez.
- **Estado entre procesos**: los mecanismos de la sección 2.3, con una regla: todo cambio de estado que
  otro proceso pueda ver se hace con una operación atómica del sistema operativo o de SQLite.
- **Duplicados**: la tarea se reclama una vez (cola), el libro se descarga una vez (lock por libro), se
  registra una vez (registro con lock y comprobación previa) y se indexa de forma idempotente (borrar
  e insertar en la misma transacción).
- **Dónde los hilos y las réplicas pueden empeorar el rendimiento**: en el escritor único de SQLite
  (más escritores solo añaden espera), en el disco compartido y en la CPU que comparten todas las
  réplicas. La sección 6 lo cuantifica.

# 6. Benchmarks y resultados

## 6.1. Entorno y método

| Elemento | Valor |
|---|---|
| Equipo | Apple M3 con 8 núcleos (4 de rendimiento y 4 de eficiencia), 8 GB de RAM, SSD interno con APFS |
| Sistema y Java | macOS 26.3.1 (arm64); OpenJDK 17.0.21 (Temurin) |
| JVM de los servicios | `-Xms256m -Xmx1g`, una JVM por réplica |
| Hilos | pool de Jetty por defecto de Javalin 6.1.3 (mínimo 8, máximo 250) salvo donde se indica; `WORKERS` del orquestador según el experimento |
| JMH 1.37 | 1 fork con `-Xms2g -Xmx2g`, 5 iteraciones de calentamiento y 10 de medida de 1 s, modo tiempo medio, resultados en CSV |
| Datos | los 400 libros de la fase 1 (139 MB), servidos por un espejo HTTP local sin pausa entre descargas |
| Repeticiones | 3 por configuración en los benchmarks de integración; media ± desviación típica |
| Recursos | CPU y memoria residente de cada proceso y CPU del equipo, muestreadas con psutil cada 0,5 s (100 % = un núcleo) |

Hay dos niveles de medida. Los **microbenchmarks** de JMH miden funciones sueltas en un proceso (las
clases están en `src/test/java/.../benchmark` de indexing-service y search-service). Los **benchmarks de
integración** (`benchmarks/integration/run_integration.py`) levantan el sistema completo con
`scripts/deploy.py` y miden el pipeline de principio a fin o la búsqueda bajo carga. En cada ejecución
se arranca todo desde cero, con la carpeta de datos vacía, y se cambia un solo factor respecto a la
configuración base (una réplica de cada servicio). El espejo local se usa para que la red no tape el
coste de los servicios; con gutenberg.org la pausa de cortesía de 1 s por proceso marcaría el ritmo.

## 6.2. Microbenchmarks (JMH)

<div class="small" markdown="1">

| benchmark | qué mide | 1 hilo (ms/op) | 2 hilos | 4 hilos | 8 hilos |
|---|---|---|---|---|---|
| `splitHeaderBody` | separar cabecera y cuerpo | 0,565 ± 0,004 | – | – | – |
| `extractMetadata` | metadatos de la cabecera | 0,009 | – | – | – |
| `tokenize` | tokenizar el cuerpo | 2,99 ± 0,52 | 2,01× | 3,68× | 5,21× |
| `termFrequencies` | tokenizar y contar | 3,31 ± 0,42 | 1,95× | 3,45× | 5,11× |
| `prepareDocument` | todo lo que Indexing hace fuera del bloqueo | 3,26 ± 0,07 | 1,91× | 3,34× | 5,06× |
| `publishPreparedBook` | transacción que publica el libro en el datamart de 400 libros | 89,9 ± 0,7 | 1,50× | 0,70× | – |
| `search` | consulta completa (AND, filtros, TF-IDF) sobre el datamart de 400 libros | 0,062 ± 0,001 | 1,98× | 3,51× | 4,32× |
| `rankOnly` | solo intersección y puntuación, con las postings en memoria | 0,019 ± 0,002 | – | – | – |

</div>
<p class="caption">Tabla 2. Tiempo medio por operación con 1 hilo (± error al 99,9 % que da JMH) y throughput con N hilos relativo a 1 hilo. El libro de prueba es pg64344 (340 KB, 24 709 tokens y 5105 términos distintos). Solo se varían los hilos en las operaciones que pueden ejecutarse en paralelo.</p>

<figure><img src="../benchmarks/results/figures/jmh_scaling.png" style="width:72%"></figure>
<p class="caption">Figura 3. Throughput relativo a 1 hilo según el número de hilos (la línea discontinua es el escalado ideal).</p>

Preparar un libro (separar, sacar metadatos, tokenizar y contar) cuesta unos 3,3 ms y casi todo es
tokenizar. Escala bien hasta 4 hilos y llega a unas 5 veces con 8, que es lo esperable en un M3: los 4
núcleos de eficiencia rinden bastante menos que los de rendimiento. La búsqueda dentro del proceso
cuesta 0,06 ms (solo 0,02 ms si se quita el acceso a SQLite) y también escala con los hilos, porque
cada uno tiene su conexión de lectura y WAL no bloquea a los lectores.

Publicar es otra cosa: 90 ms por libro con un hilo, casi 30 veces lo que cuesta prepararlo, porque hay
que borrar e insertar unas 5000 filas en un B-tree de 2,5 millones. Con 2 hilos el throughput sube un
50 %, seguramente porque una parte del trabajo queda fuera del bloqueo: sobre todo el checkpoint del
WAL, que SQLite hace después de soltar el bloqueo de escritura. Con 4 hilos baja al 70 % del de un hilo y el error se dispara (512 ± 384 ms).
SQLite no avisa al que espera cuando el bloqueo se libera: el que espera duerme y vuelve a intentarlo
cada cierto tiempo, así que con varios esperando el bloqueo pasa ratos libre. Esta medida ya adelanta
el cuello de botella del sistema completo.

## 6.3. Pipeline completo: ingesta e indexación

En cada ejecución se encolan los 400 libros en el Control Module y se mide hasta que todos están en
`INDEXED`, es decir, descargados del espejo, escritos en el datalake, indexados y visibles en Search.
Las 27 ejecuciones (9 configuraciones × 3 repeticiones) indexaron los 400 libros sin ningún fallo. Para
comprobar que todas las configuraciones dan el mismo resultado, al final de cada una se calcula un
resumen SHA-256 de todas las postings y metadatos del datamart: sale el mismo en las 27
(`8e7c94edc782e320`, con 2 460 831 postings, las mismas que el índice de la fase 1 con estos libros).

<div class="small" markdown="1">

| W | réplicas ingesta | réplicas indexación | libros/s | ingesta (ms) | indexación (ms) | · preparar | · esperar bloqueo | · escribir | p95 indexación (ms) | coordinación (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 1 | 12,35 ± 1,39 | 17,7 | 61,6 | 4,2 | 0,1 | 56,4 | 133 | 1,8 |
| 2 | 1 | 1 | 13,44 ± 2,00 | 24,0 | 123,8 | 4,5 | 27,5 | 90,7 | 332 | 2,0 |
| 4 | 1 | 1 | 18,01 ± 3,73 | 17,6 | 206,1 | 4,8 | 125,1 | 75,0 | 774 | 2,0 |
| 8 | 1 | 1 | 14,32 ± 0,93 | 28,0 | 516,7 | 4,9 | 415,9 | 94,5 | 2344 | 2,8 |
| 16 | 1 | 1 | 16,87 ± 3,21 | 28,1 | 895,6 | 6,4 | 804,9 | 82,9 | 4053 | 2,7 |
| 8 | 2 | 1 | 13,00 ± 2,14 | 31,9 | 577,0 | 6,6 | 466,1 | 102,9 | 2540 | 2,6 |
| 8 | 4 | 1 | 12,65 ± 2,80 | 34,3 | 604,4 | 6,6 | 484,2 | 112,2 | 2685 | 3,1 |
| 8 | 1 | 2 | 13,80 ± 1,50 | 31,5 | 535,9 | 5,9 | 431,1 | 97,4 | 2437 | 3,1 |
| 8 | 1 | 4 | 15,00 ± 1,89 | 24,2 | 496,4 | 6,3 | 397,4 | 90,9 | 2121 | 2,7 |

</div>
<p class="caption">Tabla 3. Pipeline de 400 libros. W son los hilos worker del orquestador. Los tiempos son medias por libro (de las 3 repeticiones); la indexación es lo que tarda <code>POST /index/update</code> y se desglosa en preparar, esperar el bloqueo de escritura y escribir. Coordinación = espera en la cola + trabajo del orquestador + verificación en Search.</p>

<div class="small" markdown="1">

| W | ing. | idx. | CPU equipo (%) | CPU Ingestion | CPU Indexing | CPU Search | CPU Control | RSS Ingestion (MB) | RSS Indexing (MB) | RSS Search (MB) | RSS Control (MB) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 1 | 34 | 10 | 59 | 3 | 6 | 364 | 350 | 152 | 161 |
| 2 | 1 | 1 | 35 | 12 | 75 | 3 | 8 | 354 | 319 | 107 | 148 |
| 4 | 1 | 1 | 44 | 17 | 101 | 4 | 10 | 353 | 344 | 110 | 156 |
| 8 | 1 | 1 | 41 | 14 | 82 | 3 | 9 | 365 | 333 | 105 | 158 |
| 16 | 1 | 1 | 40 | 20 | 98 | 4 | 11 | 356 | 355 | 103 | 162 |
| 8 | 2 | 1 | 37 | 16 | 77 | 3 | 8 | 579 | 326 | 102 | 146 |
| 8 | 4 | 1 | 36 | 20 | 75 | 3 | 8 | 963 | 328 | 100 | 145 |
| 8 | 1 | 2 | 39 | 14 | 82 | 3 | 9 | 348 | 617 | 105 | 154 |
| 8 | 1 | 4 | 42 | 16 | 96 | 4 | 10 | 332 | 814 | 100 | 155 |

</div>
<p class="caption">Tabla 4. Recursos durante el pipeline: CPU media (100 % = un núcleo; la del equipo, sobre los 8 núcleos) y memoria residente máxima, sumando las réplicas de cada servicio.</p>

<figure><img src="../benchmarks/results/figures/pipeline_workers.png" style="width:90%"></figure>
<p class="caption">Figura 4. Libros indexados por segundo y desglose del tiempo de <code>POST /index/update</code> según los workers del orquestador (una réplica de cada servicio).</p>

Con un solo worker los libros pasan de uno en uno: unos 81 ms por libro (18 de ingesta, 62 de indexación
y 2 de coordinación), es decir, 12,3 libros/s. De la indexación, solo 4 ms son preparar el libro; el
resto es escribirlo en SQLite. Con más workers el throughput sube algo, a 13–18 libros/s, y ahí se
queda. W = 4 tiene la mejor media, pero su desviación (±3,7) se solapa con la de todas las demás. El
límite es el escritor único de SQLite: cada libro tiene el bloqueo de escritura unos 55–60 ms, así que
por mucho que se paralelice no caben más de unos 17 libros por segundo. Los workers que sobran solo
hacen cola: la espera del bloqueo pasa de 0,1 ms con W = 1 a 125 ms con W = 4, 416 ms con W = 8 y 805 ms
con W = 16, y el p95 de la indexación de 0,13 s a 4 s. El throughput se queda igual mientras la latencia
crece, que es lo que pasa cuando un recurso está saturado.

No es un problema de CPU ni de memoria. El equipo está entre el 34 y el 44 % de CPU, con una réplica de cada
servicio todos los procesos juntos usan algo más de 1 GB, e Indexing usa como mucho un núcleo, que es el hilo que tiene el bloqueo
insertando filas. Ingestion (10–20 % de un núcleo) y Control (6–11 %) van sobrados y Search solo atiende
las verificaciones.

<figure><img src="../benchmarks/results/figures/pipeline_replicas.png" style="width:60%"></figure>
<p class="caption">Figura 5. Libros por segundo con W = 8 cambiando las réplicas de Ingestion o de Indexing.</p>

Las réplicas tampoco ayudan aquí. Con 2 o 4 réplicas de Ingestion el resultado es igual o peor (13,0 y
12,7 libros/s frente a 14,3), porque la ingesta no es el cuello de botella: con el espejo local un libro
tarda 18–34 ms en descargarse y escribirse. Cada réplica cuesta unos 300 MB más de memoria. Con 2 o 4
réplicas de Indexing pasa lo mismo (13,8 y 15,0 libros/s): reparten la preparación, que son 5–6 ms, pero
todas publican a través del mismo bloqueo. Hay un caso que no se ha medido y donde las réplicas de
Ingestion sí deberían notarse: descargando de gutenberg.org, la pausa de cortesía de 1 s por proceso
limita cada réplica a un libro por segundo. No se ha probado para no cargar el servidor de Gutenberg con
miles de descargas.

**Un error encontrado al medir.** La primera tanda del pipeline (guardada en `benchmarks/results/old/`)
daba un resultado imposible: con W = 8, la suma de los tiempos de escritura de todos los libros era 3,7
veces la duración de la ejecución, cuando solo se puede escribir un libro a la vez. Mirando el
bytecode de sqlite-jdbc se vio la causa: con `TransactionMode.IMMEDIATE`, `commit()` hace `commit;` y a
continuación otra vez `begin immediate;` para dejar la conexión dentro de una transacción. Cada libro
cogía el bloqueo dos veces, y la segunda espera se contaba como escritura. Ahora la transacción se abre
y se cierra a mano (`BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`), con un test que comprueba que una
publicación que falla se deshace entera y suelta el bloqueo.

| W = 8, una réplica de cada servicio | antes del arreglo | después |
|---|---|---|
| libros/s | 17,1 ± 0,9 | 14,3 ± 0,9 |
| esperar el bloqueo (ms por libro) | 217 | 416 |
| escribir (ms por libro) | 214 | 95 |
| suma de las escrituras / duración de la ejecución | 3,7 | 1,35 |

<p class="caption">Tabla 5. Efecto del arreglo de la transacción de escritura en el desglose de la indexación.</p>

El throughput no mejora con el arreglo; la diferencia entre las dos tandas es del mismo orden que la
variación entre repeticiones (con W = 4 y W = 16 la tanda nueva sale mejor). La segunda transacción
estaba vacía y costaba poco; lo que estaba mal era el desglose, que atribuía a la escritura una espera.
La suma de escrituras sigue siendo algo mayor que la duración (1,35), y la explicación más probable es
que «escribir» incluye el checkpoint del WAL, que SQLite hace después de soltar el bloqueo.

**Coste de la coordinación.** Lo que añade el orquestador (esperar en la cola, decidir el siguiente
paso y verificar en Search que el libro se ve) son 1,8–3,1 ms por libro: un 2,2 % del tiempo de cada
libro con W = 1 y un 1 % o menos de la latencia de indexación a partir de W = 4. La verificación
es lo más caro (1,3–1,8 ms) y es la que garantiza que un libro solo se da por terminado cuando la
búsqueda lo ve. El coste real de coordinar está en la sincronización sobre el estado compartido: con
W ≥ 4, esperar el bloqueo del datamart es más del 60 % del tiempo de indexación.

## 6.4. Búsqueda bajo carga

El generador de carga (`load-tester`) es un bucle cerrado: cada cliente manda un `GET /search` con una
de 24 consultas (de una a tres palabras, `limit=20`), espera la respuesta y manda la siguiente. Se
reparten en round-robin entre las réplicas. Cada punto son 3 s de calentamiento y 10 s de medida sobre
el datamart de 400 libros, repetidos 3 veces. Ninguna de las 84 ejecuciones tuvo errores.

<div class="small" markdown="1">

| réplicas | Jetty | clientes | peticiones/s | p50 (ms) | p95 (ms) | p99 (ms) | CPU Search (% núcleo) | CPU cliente | CPU equipo (%) | RSS Search (MB) |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 8–250 | 1 | 7339 ± 53 | 0,13 | 0,16 | 0,18 | 72 | 78 | 40 | 314 |
| 1 | 8–250 | 2 | 13 866 ± 8 | 0,14 | 0,17 | 0,20 | 136 | 109 | 53 | 294 |
| 1 | 8–250 | 4 | 20 238 ± 470 | 0,19 | 0,26 | 0,34 | 229 | 192 | 76 | 294 |
| 1 | 8–250 | 8 | 23 475 ± 2059 | 0,31 | 0,60 | 0,82 | 322 | 277 | 93 | 301 |
| 1 | 8–250 | 16 | 23 096 ± 3326 | 0,66 | 1,16 | 1,49 | 328 | 301 | 96 | 307 |
| 1 | 8–250 | 32 | 21 293 ± 5634 | 1,45 | 2,70 | 3,32 | 304 | 334 | 96 | 312 |
| 1 | 8–250 | 64 | 18 281 ± 4695 | 3,38 | 6,30 | 7,76 | 261 | 382 | 97 | 323 |
| 1 | 8 fijos | 8 | 23 351 ± 1871 | 0,31 | 0,62 | 0,91 | 326 | 306 | 93 | 278 |
| 1 | 8 fijos | 64 | 19 865 ± 5694 | 3,42 | 5,86 | 7,53 | 283 | 404 | 97 | 292 |
| 2 | 8–250 | 8 | 22 977 ± 42 | 0,33 | 0,53 | 0,69 | 356 | 242 | 93 | 536 |
| 2 | 8–250 | 64 | 15 614 ± 4274 | 4,07 | 7,10 | 8,71 | 247 | 403 | 97 | 554 |
| 4 | 8–250 | 8 | 21 714 ± 307 | 0,34 | 0,55 | 0,70 | 360 | 240 | 94 | 946 |
| 4 | 8–250 | 64 | 17 207 ± 3101 | 3,58 | 6,20 | 7,55 | 308 | 329 | 96 | 1014 |

</div>
<p class="caption">Tabla 6. Búsqueda bajo carga (selección; la tabla completa con todos los puntos está en benchmarks/results/tables.md). Las latencias son la media de los percentiles de las 3 repeticiones; la CPU es la media durante la medida; en RSS se suman todas las réplicas.</p>

<figure><img src="../benchmarks/results/figures/search_load.png" style="width:100%"></figure>
<p class="caption">Figura 6. Peticiones por segundo, latencia p95 y CPU de Search según los clientes concurrentes, para cada configuración de réplicas e hilos.</p>

Con un solo cliente, Search responde unas 7300 peticiones/s con una mediana de 0,13 ms. De ese tiempo,
unos 0,06 ms son la búsqueda en sí (tabla 2) y el resto es HTTP, JSON y el propio cliente. El
throughput crece casi en proporción hasta 4 clientes y se para en unas 23 000 peticiones/s con 8. A
partir de ahí, más clientes solo hacen esperar más: con 64 la mediana sube a 3,4 ms y el p95 a 6,3 ms,
que es lo que predice la ley de Little (64 clientes / 18 000 peticiones/s ≈ 3,5 ms). La causa es la CPU
del equipo, que está al 93–97 %: Search usa unos 3,3 núcleos y el generador de carga, que corre en la
misma máquina, otros 3 o 4. Con más de 16 clientes el throughput incluso baja un poco y varía mucho entre
repeticiones, porque hay muchos más hilos que núcleos y el sistema los va moviendo entre núcleos de
rendimiento y de eficiencia.

Las réplicas no mejoran nada en una sola máquina: con 2 réplicas se llega a las mismas 23 000
peticiones/s y con 4 a unas 21 700, porque todas comparten los mismos núcleos y cada JVM añade sus hilos
y su recolector de basura. Lo único que suman es memoria (unos 250 MB por réplica). Tampoco cambia nada
fijar el pool de Jetty en 8 hilos: como cada petición dura una fracción de milisegundo, con 64 clientes
las peticiones esperan un momento en la cola de Jetty en vez de en un hilo, y el resultado es el mismo
dentro de la variación. Con el pool por defecto, Search nunca se acerca a los 250 hilos.

## 6.5. Cuellos de botella y límites de esta máquina

| Recurso | Límite medido en esta máquina | Por qué |
|---|---|---|
| Indexación | 13–18 libros/s, sin mejora con más workers ni réplicas | un solo escritor en SQLite; unos 55–60 ms con el bloqueo por libro |
| Búsqueda | unas 23 000 peticiones/s con 8 clientes; después solo sube la latencia | CPU del equipo al 93–97 %, repartida entre Search y el generador de carga |
| Ingestión | no se ha alcanzado (18–34 ms por libro con el espejo) | con gutenberg.org mandaría la pausa de 1 s por proceso |
| Memoria | todo el sistema usa algo más de 1 GB de 8 GB | cada réplica añade 250–300 MB sin mejorar el throughput |
| Coordinación | 1,8–3,1 ms por libro | el orquestador no es un cuello de botella |

<p class="caption">Tabla 7. Resumen de los límites encontrados.</p>

En resumen, en una sola máquina la arquitectura está limitada por dos cosas distintas según la carga. La
ingesta e indexación las limita el diseño: el escritor único del datamart, que se eligió a propósito
para publicar cada libro de forma atómica. La búsqueda la limita el hardware: la CPU que comparten
Search y los clientes. En ninguno de los dos casos sirven para algo más hilos o más réplicas en el mismo
equipo; solo añaden espera o memoria. La medida de la búsqueda, además, se queda corta, porque el
generador de carga usa casi la mitad de la CPU; para conocer el límite real de Search habría que
lanzar la carga desde otro equipo.

Hay cambios que deberían mejorar la indexación sin salir de una máquina y que no se han medido:
publicar varios libros en una misma transacción (se reparte el coste del commit y del checkpoint, a
cambio de que cada libro tarde algo más en verse); que un solo hilo de Indexing haga todas las
escrituras desde una cola, en lugar de tener varios hilos esperando el bloqueo con reintentos (la caída
con 4 hilos en JMH viene de ahí); y repartir el índice en varios ficheros SQLite por término, para tener
varios escritores. Tampoco se han probado combinaciones de factores (siempre se ha cambiado uno), réplicas
del Control Module, ejecuciones largas ni la ingesta contra gutenberg.org con varias réplicas.

# 7. Conclusiones y mejoras futuras

Esta fase ha convertido la capa de datos de la fase 1 en tres servicios independientes coordinados por
un orquestador, con una API pública documentada y validada contra los servicios en marcha. Lo más
importante que han mostrado las medidas es:

- El sistema da siempre el mismo resultado. Las 27 ejecuciones del pipeline, con distintos hilos y
  réplicas, terminan con exactamente el mismo índice; no hay libros duplicados, perdidos ni a medias, y
  las 84 ejecuciones de búsqueda bajo carga no tuvieron ni un error. Las comprobaciones de la API pasan
  68 de 68.
- La búsqueda es rápida: por debajo de 1 ms hasta 8 clientes y unas 23 000 peticiones/s, y el límite es
  la CPU del equipo, no el diseño.
- La orquestación cuesta poco (2–3 ms por libro) y a cambio da trazabilidad completa: para cada libro se
  sabe en qué paso está, cuántos intentos lleva y cuánto ha tardado cada paso. Gracias a eso se pudo ver
  el problema de la transacción doble.
- El punto débil es la indexación, limitada a unos 15–18 libros/s por el escritor único de SQLite. Es el
  precio de publicar cada libro en una sola transacción, y en una sola máquina ni más hilos ni más
  réplicas lo cambian.
- Las réplicas en un solo equipo no aumentan el rendimiento en ningún caso medido; solo consumen
  memoria. Su valor es tolerar la caída de un proceso y preparar el despliegue en varias máquinas.

Como mejoras inmediatas quedan las de la sección 6.5 para la indexación (publicar por lotes, un solo hilo
escritor, índice repartido), medir la búsqueda con la carga generada desde otro equipo y hacer pruebas
largas para ver cómo evolucionan la memoria y el tamaño del WAL con el tiempo.

## 7.1. Evolución hacia el clúster (fase 3)

Las medidas de este informe describen cómo usa la arquitectura una máquina; no demuestran cómo escalará
en varias. Para la fase 3 hay que sustituir los supuestos que solo valen en un único equipo:

| Supuesto de la fase 2 | Problema en un clúster | Cambio propuesto |
|---|---|---|
| Datalake en disco local y lock por libro con `CREATE_NEW` | las otras máquinas no ven los ficheros y la atomicidad de los locks no está garantizada en NFS | almacenamiento compartido por clave (HDFS o un almacén tipo S3 como MinIO) con escritura idempotente por id; la propiedad del libro, con un lease distribuido (Hazelcast, ZooKeeper o etcd) o reclamando la tarea en una base de datos compartida |
| Registro de ingestas con `FileLock` | `FileLock` solo vale en un sistema de ficheros local | el estado del libro pasa a la cola de tareas compartida, o se publica un evento `BookDownloaded` |
| Datamart SQLite con un único escritor | un fichero SQLite no se comparte por red, y el escritor único ya es el cuello de botella medido | índice particionado por término (o por libro) en varios nodos con réplicas de lectura, o una base de datos distribuida (MongoDB con replica set, Elasticsearch/OpenSearch) |
| Publicación con la transacción de SQLite | depende de que todos lean el mismo fichero | versión publicada en un registro compartido o un evento `IndexPublished`; los nodos de búsqueda cambian de versión al recibirlo |
| Cola de tareas en SQLite local | no se puede usar desde otras máquinas | cola compartida: tabla en PostgreSQL con `SELECT … FOR UPDATE SKIP LOCKED`, o un broker (RabbitMQ/Kafka) con acuses de recibo y reintentos |
| URLs `127.0.0.1:<puerto>` y round-robin en el cliente | no se llega desde otros nodos y la lista es fija | nombres de servicio (DNS o descubrimiento) y un balanceador con comprobaciones de salud (por ejemplo nginx) delante de cada servicio |
| Un solo orquestador | si cae, el flujo se para (aunque su estado se conserva) | varios orquestadores sobre la cola compartida (la reclamación atómica ya lo permite) o coreografía por eventos |

Las propiedades que hacen correcto el sistema actual no dependen de la máquina y se mantienen en ese
diseño: operaciones idempotentes por id de libro, reclamación atómica de tareas con lease, publicación
atómica de cada actualización y contratos explícitos entre servicios. Lo que cambia es el mecanismo
físico que las garantiza. Además, en un clúster aparecen problemas que en una máquina no existen:
latencia y particiones de red (hay que distinguir un servicio lento de uno caído, con timeouts y
reintentos limitados, que el orquestador ya aplica), caídas de nodos completos (réplicas de los datos y
no solo de los procesos) y consistencia entre réplicas del índice (durante un tiempo las búsquedas
podrían leer versiones distintas; `index_version` en cada respuesta permite detectarlo).
