# Coordination contracts (the parts that are not HTTP)

The chosen coordination mechanism is **classic orchestration**: the Control Module decides which
book gets processed, calls the internal APIs, saves the state of each book and retries what fails.
Besides that, the services share files in a common data folder (`DATA_DIR`) and each shared
resource has its own access rule. Everything in this document depends on the processes being on
the **same machine** (see the last section).

```
DATA_DIR/
  datalake/<bucket>/<id>.header.txt, <id>.body.txt   files of the book (range layout from stage 1)
  datalake/.locks/<id>.lock                          owner of the ingestion of a book
  control/downloaded_books.txt                       ingestion registry (= ready to be indexed)
  control/control.db                                 task queue of the orchestrator (SQLite)
  datamarts/datamart.db                              metadata + postings + version (SQLite, WAL)
  datamarts/rebuild.lock, rebuild_status.json        rebuild in progress and its status
```

## 1. Ownership of a book during ingestion

- **File**: `datalake/.locks/<id>.lock`, with the pid and the time.
- **Who writes it**: any Ingestion replica before downloading a book.
- **Rule**: it is created with `CREATE_NEW`, which the operating system does atomically. If it already
  exists, another request (from this or another replica) has the book and the answer is 409 `in_progress`.
  It is deleted at the end, whether it went well or not.
- **Crashes**: a lock older than 10 minutes is considered abandoned and can be broken.

## 2. Writing to the datalake

- Order: body to `.tmp`, header to `.tmp`, rename the body, rename the header.
- The path only depends on the id (`001000/1342.*`): repeating an ingestion overwrites the same files,
  so retrying never creates duplicates.
- On startup, Ingestion deletes the `.tmp` files and the loose halves, except the ones of books with a
  live lock (they may belong to another replica that is writing at that moment).

## 3. Ingestion registry ("ready to be indexed" mark)

- **File**: `control/downloaded_books.txt`, one id per line.
- **Who writes it**: Ingestion, **only after** renaming both files. **Who reads it**: Indexing
  (to accept a book) and the operator.
- **Synchronization**: exclusive `FileLock` (between processes) + `ReentrantLock` (between threads of the
  same JVM, because Java doesn't allow two overlapping `FileLock`s in the same process). Inside the lock
  the file is read and the id is only appended if it wasn't there yet: no duplicates.
- **Reading**: without a lock; a last line without `\n` is ignored (it would be a half-done write).
- **Availability contract**: a book is available if it is in the registry **and** both of its files
  exist. `GET /ingest/status` and `POST /index/update` check exactly this.

## 4. Datamart and publication

- **File**: `datamarts/datamart.db` (SQLite in WAL mode). Tables `books`, `postings(term, book_id, tf)`
  and `state` (`version`, `last_update`).
- **Who writes it**: Indexing (any replica). **Who reads it**: Search (any replica) and Indexing.
- **Writing**: `BEGIN IMMEDIATE` (waits for the write lock up to 60 s) → delete the postings
  of the book → insert the new ones → update `books` → `version = version + 1` → `COMMIT`.
  The **commit is the publication**: before it nothing of the book is visible, and after it the whole book is.
  SQLite only lets one writer in at a time, so concurrent updates are serialized.
- **Reading**: each Search request is a read transaction. With WAL, the reader sees a fixed snapshot
  of the last committed version even if there is a writer at the same time, and doesn't block it.
- **Rebuild**: a single `rebuild` at a time across replicas (`rebuild.lock` created with
  `CREATE_NEW`, with the pid; if that process doesn't exist anymore, the lock is released). All the books
  are prepared outside the lock and written in a single transaction. The list of registered books is read
  again inside the transaction, so a book indexed in the meantime is not lost. Searches
  see the previous index until the commit.

## 5. Task queue of the orchestrator

- **File**: `control/control.db` (SQLite). One row per book with its state, attempts, last error,
  `lease_until`, `not_before` and the timings of each step.
- **States**: `QUEUED → INGESTING → INGESTED → INDEXING → INDEXED`, or `SKIPPED` (permanent error) and
  `FAILED` (out of attempts).
- **Claiming work**: a single `UPDATE ... WHERE book_id = (SELECT ... LIMIT 1) RETURNING`, which SQLite
  runs with its write lock. Two workers never take the same task, even if they are in
  different processes. `INGESTED` books are claimed first (index what is pending, like in stage 1) and
  if there are none, `QUEUED` books.
- **Lease**: when a task is claimed, `lease_until = now + 300 s` is set. If the worker dies, once it expires
  another worker can claim the task again and repeat the step.

## 6. What happens if a process stops halfway

| When it crashes | What is left | How it recovers |
|---|---|---|
| Ingestion, before renaming | `.tmp` files and maybe one half | they are deleted on startup; the orchestrator retries and the download is repeated |
| Ingestion, after renaming and before the registry | complete book, not registered | the reconciliation on startup registers it; or the retry answers `already_available` |
| Ingestion, after the registry and before answering | everything done, the caller doesn't know | the retry answers `already_available` |
| Indexing, before the commit | nothing (SQLite rolls back the transaction) | the orchestrator retries |
| Indexing, after the commit and before answering | book published | the retry rewrites the same rows |
| Control Module, with a claimed task | task in `INGESTING`/`INDEXING` | when the lease expires it is claimed again and the step is repeated (it is idempotent) |
| Control Module, between the call and saving the state | the step was done but not recorded | same as the previous one: repeating is safe |

## 7. Assumptions that only hold on one machine (stage 3)

- The locks with `CREATE_NEW` and `FileLock` only work on a local file system.
- `datamart.db` and `control.db` are local SQLite files: they can't be shared over the network.
- The URLs are `127.0.0.1:<port>` and the split between replicas is a fixed list in the client.

The report (section 7) explains why each of them has to change when moving to the cluster.
