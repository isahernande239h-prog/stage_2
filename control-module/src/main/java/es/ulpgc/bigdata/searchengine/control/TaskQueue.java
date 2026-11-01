package es.ulpgc.bigdata.searchengine.control;

import org.sqlite.SQLiteConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Cola de tareas del orquestador en SQLite (control/control.db). Una tarea por libro.
 *
 * Estados: QUEUED -> INGESTING -> INGESTED -> INDEXING -> INDEXED, o SKIPPED / FAILED.
 * Reclamar una tarea es un solo UPDATE ... RETURNING, que SQLite ejecuta con su bloqueo de escritura:
 * dos workers (aunque esten en procesos distintos) nunca se llevan la misma tarea.
 */
public class TaskQueue {
    public record Task(int bookId, String step, int attempts, Long ingestedAt) {}

    private final String url;
    private final long leaseMs;
    private final ThreadLocal<Connection> connections = new ThreadLocal<>();

    public TaskQueue(Path dataDir, long leaseMs) throws Exception {
        Path file = dataDir.resolve("control").resolve("control.db");
        Files.createDirectories(file.getParent());
        this.url = "jdbc:sqlite:" + file;
        this.leaseMs = leaseMs;
        try (Statement st = conn().createStatement()) {
            st.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS tasks (
                        book_id INTEGER PRIMARY KEY,
                        state TEXT NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        last_error TEXT,
                        lease_until INTEGER,
                        not_before INTEGER NOT NULL DEFAULT 0,
                        created_at INTEGER NOT NULL,
                        updated_at INTEGER NOT NULL,
                        ingested_at INTEGER,
                        indexed_at INTEGER,
                        ingest_ms REAL, queue_wait_ms REAL, index_ms REAL, verify_ms REAL,
                        prepare_ms REAL, lock_wait_ms REAL, write_ms REAL, orchestrator_ms REAL)""");
            st.executeUpdate("CREATE INDEX IF NOT EXISTS tasks_by_state ON tasks(state, not_before)");
        }
    }

    Connection conn() throws SQLException {
        Connection c = connections.get();
        if (c == null || c.isClosed()) {
            SQLiteConfig cfg = new SQLiteConfig();
            cfg.setJournalMode(SQLiteConfig.JournalMode.WAL);
            cfg.setSynchronous(SQLiteConfig.SynchronousMode.NORMAL);
            cfg.setBusyTimeout(30_000);
            c = cfg.createConnection(url);
            connections.set(c);
        }
        return c;
    }

    /** Anade libros a la cola. Los que ya estaban no se tocan (encolar es idempotente). */
    public int enqueue(List<Integer> bookIds) throws SQLException {
        long now = System.currentTimeMillis();
        Connection c = conn();
        int added = 0;
        c.setAutoCommit(false);
        try (PreparedStatement st = c.prepareStatement(
                "INSERT OR IGNORE INTO tasks (book_id, state, created_at, updated_at) VALUES (?, 'QUEUED', ?, ?)")) {
            for (int id : bookIds) {
                st.setInt(1, id);
                st.setLong(2, now);
                st.setLong(3, now);
                added += st.executeUpdate();
            }
            c.commit();
        } catch (SQLException e) {
            c.rollback();
            throw e;
        } finally {
            c.setAutoCommit(true);
        }
        return added;
    }

    /**
     * Reclama la siguiente tarea. Primero lo que ya se ha descargado y falta indexar (igual que la capa
     * de control de la fase 1); si no hay, una descarga nueva. Tambien recupera tareas cuyo lease ha
     * caducado (el worker que las tenia se murio).
     */
    public Optional<Task> claim() throws SQLException {
        Optional<Task> t = claim("INDEXING", "INGESTED", "index", "ingested_at, book_id");
        return t.isPresent() ? t : claim("INGESTING", "QUEUED", "ingest", "created_at, book_id");
    }

    private Optional<Task> claim(String running, String ready, String step, String order) throws SQLException {
        long now = System.currentTimeMillis();
        String sql = "UPDATE tasks SET state = ?, lease_until = ?, updated_at = ? WHERE book_id = ("
                + " SELECT book_id FROM tasks WHERE (state = ? OR (state = ? AND lease_until < ?)) AND not_before <= ?"
                + " ORDER BY " + order + " LIMIT 1) RETURNING book_id, attempts, ingested_at";
        try (PreparedStatement st = conn().prepareStatement(sql)) {
            st.setString(1, running);
            st.setLong(2, now + leaseMs);
            st.setLong(3, now);
            st.setString(4, ready);
            st.setString(5, running);
            st.setLong(6, now);
            st.setLong(7, now);
            try (ResultSet rs = st.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                long ingestedAt = rs.getLong(3);
                return Optional.of(new Task(rs.getInt(1), step, rs.getInt(2), rs.wasNull() ? null : ingestedAt));
            }
        }
    }

    public void ingested(int bookId, double ingestMs, double orchestratorMs) throws SQLException {
        update("UPDATE tasks SET state = 'INGESTED', attempts = 0, last_error = NULL, lease_until = NULL,"
                + " ingested_at = ?, updated_at = ?, ingest_ms = ?, orchestrator_ms = COALESCE(orchestrator_ms, 0) + ?"
                + " WHERE book_id = ?", System.currentTimeMillis(), System.currentTimeMillis(), ingestMs, orchestratorMs, bookId);
    }

    public void indexed(int bookId, Map<String, Double> times) throws SQLException {
        update("UPDATE tasks SET state = 'INDEXED', attempts = 0, last_error = NULL, lease_until = NULL,"
                + " indexed_at = ?, updated_at = ?, queue_wait_ms = ?, index_ms = ?, verify_ms = ?,"
                + " prepare_ms = ?, lock_wait_ms = ?, write_ms = ?, orchestrator_ms = COALESCE(orchestrator_ms, 0) + ?"
                + " WHERE book_id = ?", System.currentTimeMillis(), System.currentTimeMillis(),
                times.get("queue_wait"), times.get("index"), times.get("verify"), times.get("prepare"),
                times.get("lock_wait"), times.get("write"), times.get("orchestrator"), bookId);
    }

    /** Error temporal: vuelve al estado anterior y se reintenta mas tarde, o FAILED si ya no quedan intentos. */
    public void retry(Task task, String backTo, String error, int maxAttempts, boolean countAttempt) throws SQLException {
        int attempts = task.attempts() + (countAttempt ? 1 : 0);
        long now = System.currentTimeMillis();
        if (attempts >= maxAttempts) {
            update("UPDATE tasks SET state = 'FAILED', attempts = ?, last_error = ?, lease_until = NULL, updated_at = ?"
                    + " WHERE book_id = ?", attempts, error, now, task.bookId());
            return;
        }
        long backoff = countAttempt ? Math.min(30_000, 1000L << Math.max(0, attempts - 1)) : 1000;
        update("UPDATE tasks SET state = ?, attempts = ?, last_error = ?, lease_until = NULL, not_before = ?,"
                + " updated_at = ? WHERE book_id = ?", backTo, attempts, error, now + backoff, now, task.bookId());
    }

    /** Error permanente (el libro no existe o no tiene marcadores): no se reintenta. */
    public void skip(int bookId, String error) throws SQLException {
        update("UPDATE tasks SET state = 'SKIPPED', last_error = ?, lease_until = NULL, updated_at = ? WHERE book_id = ?",
                error, System.currentTimeMillis(), bookId);
    }

    private void update(String sql, Object... args) throws SQLException {
        try (PreparedStatement st = conn().prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) st.setObject(i + 1, args[i]);
            st.executeUpdate();
        }
    }

    public Map<String, Integer> countsByState() throws SQLException {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (String s : new String[]{"QUEUED", "INGESTING", "INGESTED", "INDEXING", "INDEXED", "SKIPPED", "FAILED"}) {
            counts.put(s, 0);
        }
        try (Statement st = conn().createStatement();
             ResultSet rs = st.executeQuery("SELECT state, COUNT(*) FROM tasks GROUP BY state")) {
            while (rs.next()) counts.put(rs.getString(1), rs.getInt(2));
        }
        return counts;
    }

    public Optional<Map<String, Object>> task(int bookId) throws SQLException {
        try (PreparedStatement st = conn().prepareStatement("SELECT * FROM tasks WHERE book_id = ?")) {
            st.setInt(1, bookId);
            try (ResultSet rs = st.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                    row.put(rs.getMetaData().getColumnName(i), rs.getObject(i));
                }
                return Optional.of(row);
            }
        }
    }
}
