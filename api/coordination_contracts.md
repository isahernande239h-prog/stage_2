# Contratos de coordinación (lo que no es HTTP)

El mecanismo de coordinación elegido es la **orquestación clásica**: el Control Module decide qué
libro se procesa, llama a las APIs internas, guarda el estado de cada libro y reintenta lo que falla.
Además, los servicios comparten ficheros en una carpeta de datos común (`DATA_DIR`) y cada recurso
compartido tiene su regla de acceso. Todo lo de este documento depende de que los procesos estén en
la **misma máquina** (ver la última sección).

```
DATA_DIR/
  datalake/<bucket>/<id>.header.txt, <id>.body.txt   ficheros del libro (layout por rangos de la fase 1)
  datalake/.locks/<id>.lock                          dueño de la ingesta de un libro
  control/downloaded_books.txt                       registro de ingestas (= listo para indexar)
  control/control.db                                 cola de tareas del orquestador (SQLite)
  datamarts/datamart.db                              metadatos + postings + versión (SQLite, WAL)
  datamarts/rebuild.lock, rebuild_status.json        reconstrucción en curso y su estado
```

## 1. Propiedad de un libro durante la ingesta

- **Fichero**: `datalake/.locks/<id>.lock`, con el pid y la hora.
- **Quién escribe**: cualquier réplica de Ingestion antes de descargar un libro.
- **Regla**: se crea con `CREATE_NEW`, que el sistema operativo hace de forma atómica. Si ya existe,
  otra petición (de esta u otra réplica) tiene el libro y se responde 409 `in_progress`. Se borra al
  terminar, haya ido bien o mal.
- **Caídas**: un lock de más de 10 minutos se considera abandonado y se puede romper.

## 2. Escritura en el datalake

- Orden: cuerpo a `.tmp`, cabecera a `.tmp`, renombrar el cuerpo, renombrar la cabecera.
- La ruta solo depende del id (`001000/1342.*`): repetir una ingesta sobrescribe los mismos ficheros,
  así que reintentar nunca duplica.
- Al arrancar, Ingestion borra los `.tmp` y las mitades sueltas, salvo las de libros con un lock vivo
  (pueden ser de otra réplica que está escribiendo en ese momento).

## 3. Registro de ingestas (marca de "listo para indexar")

- **Fichero**: `control/downloaded_books.txt`, un id por línea.
- **Quién escribe**: Ingestion, **solo después** de renombrar los dos ficheros. **Quién lee**: Indexing
  (para aceptar un libro) y el operador.
- **Sincronización**: `FileLock` exclusivo (entre procesos) + `ReentrantLock` (entre hilos de la misma
  JVM, porque Java no permite dos `FileLock` solapados en el mismo proceso). Dentro del lock se lee el
  fichero y solo se añade el id si no estaba: no hay duplicados.
- **Lectura**: sin lock; una última línea sin `\n` se ignora (sería una escritura a medias).
- **Contrato de disponibilidad**: un libro está disponible si está en el registro **y** sus dos ficheros
  existen. `GET /ingest/status` y `POST /index/update` comprueban exactamente esto.

## 4. Datamart y publicación

- **Fichero**: `datamarts/datamart.db` (SQLite en modo WAL). Tablas `books`, `postings(term, book_id, tf)`
  y `state` (`version`, `last_update`).
- **Quién escribe**: Indexing (cualquier réplica). **Quién lee**: Search (cualquier réplica) e Indexing.
- **Escritura**: `BEGIN IMMEDIATE` (espera el bloqueo de escritura hasta 60 s) → borrar las postings
  del libro → insertar las nuevas → actualizar `books` → `version = version + 1` → `COMMIT`.
  El **commit es la publicación**: antes no se ve nada del libro y después se ve entero.
  SQLite solo deja escribir a uno a la vez, así que las actualizaciones concurrentes se serializan.
- **Lectura**: cada petición de Search es una transacción de lectura. Con WAL, el lector ve una foto
  fija de la última versión confirmada aunque haya un escritor a la vez, y no lo bloquea.
- **Reconstrucción**: un único `rebuild` a la vez entre réplicas (`rebuild.lock` creado con
  `CREATE_NEW`, con el pid; si ese proceso ya no existe, el lock se libera). Se preparan todos los libros
  fuera del bloqueo y se escriben en una sola transacción. La lista de libros registrados se vuelve a
  leer dentro de la transacción, así que un libro indexado mientras tanto no se pierde. Las búsquedas
  ven el índice anterior hasta el commit.

## 5. Cola de tareas del orquestador

- **Fichero**: `control/control.db` (SQLite). Una fila por libro con su estado, intentos, último error,
  `lease_until`, `not_before` y los tiempos de cada paso.
- **Estados**: `QUEUED → INGESTING → INGESTED → INDEXING → INDEXED`, o `SKIPPED` (error permanente) y
  `FAILED` (sin intentos).
- **Reclamar trabajo**: un único `UPDATE ... WHERE book_id = (SELECT ... LIMIT 1) RETURNING`, que SQLite
  ejecuta con su bloqueo de escritura. Dos workers nunca se llevan la misma tarea, aunque estén en
  procesos distintos. Primero se reclaman libros `INGESTED` (indexar lo pendiente, como en la fase 1) y
  si no hay, libros `QUEUED`.
- **Lease**: al reclamar se pone `lease_until = ahora + 300 s`. Si el worker muere, cuando caduca otro
  worker puede volver a reclamar la tarea y repetir el paso.

## 6. Qué pasa si un proceso se para a mitad

| Momento de la caída | Qué queda | Cómo se recupera |
|---|---|---|
| Ingestion, antes de renombrar | `.tmp` y quizá una mitad | se borran al arrancar; el orquestador reintenta y la descarga se repite |
| Ingestion, tras renombrar y antes del registro | libro completo sin registrar | la reconciliación al arrancar lo registra; o el reintento responde `already_available` |
| Ingestion, tras el registro y antes de responder | todo hecho, el llamador no lo sabe | el reintento responde `already_available` |
| Indexing, antes del commit | nada (SQLite deshace la transacción) | el orquestador reintenta |
| Indexing, tras el commit y antes de responder | libro publicado | el reintento reescribe las mismas filas |
| Control Module, con una tarea reclamada | tarea en `INGESTING`/`INDEXING` | al caducar el lease se vuelve a reclamar y se repite el paso (es idempotente) |
| Control Module, entre llamar y guardar el estado | el paso se hizo pero no se anotó | igual que el anterior: repetir es seguro |

## 7. Supuestos que solo valen en una máquina (fase 3)

- Los locks con `CREATE_NEW` y `FileLock` solo funcionan en un sistema de ficheros local.
- `datamart.db` y `control.db` son ficheros SQLite locales: no se pueden compartir por red.
- Las URLs son `127.0.0.1:<puerto>` y el reparto entre réplicas es una lista fija en el cliente.

En el informe (sección 7) se explica por qué hay que cambiar cada uno al pasar al clúster.
