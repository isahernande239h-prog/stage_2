package es.ulpgc.bigdata.searchengine.commons.datamart;

import es.ulpgc.bigdata.searchengine.commons.text.BookMetadata;
import org.sqlite.SQLiteConfig;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Datamart en un solo fichero SQLite (modo WAL): metadatos, postings y la version publicada.
 * Al estar todo en la misma base, un libro se publica con una sola transaccion: o se ve entero o no
 * se ve. WAL permite que la busqueda lea mientras la indexacion escribe; SQLite solo admite un
 * escritor a la vez y los demas esperan el bloqueo (busy_timeout).
 */
public class Datamart {
    public static final int BUSY_TIMEOUT_MS = 60_000;
    private final Path file;

    public record PreparedBook(int bookId, BookMetadata meta, Map<String, Integer> tf, int tokens,
                               String headerPath, String bodyPath) {}

    public record PublishResult(long version, double lockWaitMs, double writeMs) {}

    public Datamart(Path dataDir) {
        this.file = dataDir.resolve("datamarts").resolve("datamart.db");
        try {
            Files.createDirectories(file.getParent());
            try (Connection c = openWriter(); Statement st = c.createStatement()) {
                st.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS books (
                            book_id INTEGER PRIMARY KEY, title TEXT, author TEXT, language TEXT,
                            year INTEGER, release_year INTEGER, header_path TEXT, body_path TEXT,
                            tokens INTEGER, terms INTEGER, indexed_at TEXT)""");
                st.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS postings (
                            term TEXT NOT NULL, book_id INTEGER NOT NULL, tf INTEGER NOT NULL,
                            PRIMARY KEY (term, book_id)) WITHOUT ROWID""");
                // para borrar las postings de un libro al reindexarlo
                st.executeUpdate("CREATE INDEX IF NOT EXISTS postings_by_book ON postings(book_id)");
                st.executeUpdate("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT)");
                st.executeUpdate("INSERT OR IGNORE INTO state VALUES ('version', '0'), ('last_update', NULL)");
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("no se puede abrir el datamart " + file, e);
        }
    }

    public Path file() {
        return file;
    }

    public Connection openWriter() throws SQLException {
        SQLiteConfig cfg = new SQLiteConfig();
        cfg.setJournalMode(SQLiteConfig.JournalMode.WAL);
        cfg.setSynchronous(SQLiteConfig.SynchronousMode.NORMAL);
        cfg.setBusyTimeout(BUSY_TIMEOUT_MS);
        // Las transacciones de escritura se abren y cierran a mano (begin/commit de abajo). Con
        // TransactionMode.IMMEDIATE, el commit() de sqlite-jdbc hace "commit;" y a continuacion otra vez
        // "begin immediate;", asi que cada libro cogia el bloqueo de escritura dos veces.
        return cfg.createConnection("jdbc:sqlite:" + file);
    }

    public Connection openReader() throws SQLException {
        SQLiteConfig cfg = new SQLiteConfig();
        cfg.setReadOnly(true);
        cfg.setBusyTimeout(5_000);
        return cfg.createConnection("jdbc:sqlite:" + file);
    }

    /** Publica (o republica) un libro. Repetirlo deja las mismas filas: solo sube la version. */
    public PublishResult publish(Connection writer, PreparedBook book) throws SQLException {
        long t0 = System.nanoTime();
        begin(writer);   // aqui se espera el bloqueo de escritura (hasta BUSY_TIMEOUT_MS)
        long t1 = System.nanoTime();
        try {
            try (PreparedStatement del = writer.prepareStatement("DELETE FROM postings WHERE book_id = ?")) {
                del.setInt(1, book.bookId());
                del.executeUpdate();
            }
            insertBook(writer, book);
            long version = bumpVersion(writer);
            exec(writer, "COMMIT");
            return new PublishResult(version, (t1 - t0) / 1e6, (System.nanoTime() - t1) / 1e6);
        } catch (SQLException | RuntimeException e) {
            rollback(writer, e);
            throw e;
        }
    }

    public interface Preparer {
        PreparedBook prepare(int bookId) throws IOException;
    }

    /**
     * Reconstruye todo en una transaccion. Los libros ya preparados se escriben tal cual. La lista de
     * libros registrados se lee despues de tener el bloqueo: si mientras se preparaba se ha ingerido
     * (e indexado) alguno mas, se prepara aqui dentro para no perderlo al borrar las tablas.
     */
    public long rebuild(Connection writer, List<PreparedBook> prepared,
                        java.util.concurrent.Callable<java.util.Set<Integer>> registered,
                        Preparer preparer) throws Exception {
        begin(writer);
        try (Statement st = writer.createStatement()) {
            java.util.Set<Integer> registeredNow = registered.call();
            st.executeUpdate("DELETE FROM postings");
            st.executeUpdate("DELETE FROM books");
            java.util.Set<Integer> done = new java.util.HashSet<>();
            for (PreparedBook book : prepared) {
                insertBook(writer, book);
                done.add(book.bookId());
            }
            for (int id : registeredNow) {
                if (!done.contains(id)) insertBook(writer, preparer.prepare(id));
            }
            long version = bumpVersion(writer);
            exec(writer, "COMMIT");
            return version;
        } catch (Exception e) {
            rollback(writer, e);
            throw e;
        }
    }

    private static void begin(Connection c) throws SQLException {
        exec(c, "BEGIN IMMEDIATE");
    }

    private static void exec(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    /** Deshace la transaccion sin tapar el error original (SQLite a veces ya la ha deshecho solo). */
    private static void rollback(Connection c, Exception cause) {
        try {
            if (!c.isClosed()) exec(c, "ROLLBACK");
        } catch (SQLException e) {
            cause.addSuppressed(e);
        }
    }

    private static void insertBook(Connection c, PreparedBook book) throws SQLException {
        try (PreparedStatement ins = c.prepareStatement("INSERT OR REPLACE INTO postings VALUES (?, ?, ?)")) {
            for (Map.Entry<String, Integer> e : book.tf().entrySet()) {
                ins.setString(1, e.getKey());
                ins.setInt(2, book.bookId());
                ins.setInt(3, e.getValue());
                ins.addBatch();
            }
            ins.executeBatch();
        }
        try (PreparedStatement up = c.prepareStatement(
                "INSERT OR REPLACE INTO books VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            BookMetadata m = book.meta();
            up.setInt(1, book.bookId());
            up.setString(2, m.title());
            up.setString(3, m.author());
            up.setString(4, m.language());
            setInt(up, 5, m.year());
            setInt(up, 6, m.releaseYear());
            up.setString(7, book.headerPath());
            up.setString(8, book.bodyPath());
            up.setInt(9, book.tokens());
            up.setInt(10, book.tf().size());
            up.setString(11, Instant.now().toString());
            up.executeUpdate();
        }
    }

    private static void setInt(PreparedStatement st, int i, Integer value) throws SQLException {
        if (value == null) st.setNull(i, Types.INTEGER);
        else st.setInt(i, value);
    }

    private static long bumpVersion(Connection c) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.executeUpdate("UPDATE state SET value = CAST(value AS INTEGER) + 1 WHERE key = 'version'");
            st.executeUpdate("UPDATE state SET value = '" + Instant.now() + "' WHERE key = 'last_update'");
        }
        return version(c);
    }

    public static long version(Connection c) throws SQLException {
        return Long.parseLong(stateValue(c, "version"));
    }

    public static String stateValue(Connection c, String key) throws SQLException {
        try (PreparedStatement st = c.prepareStatement("SELECT value FROM state WHERE key = ?")) {
            st.setString(1, key);
            try (ResultSet rs = st.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    public static int countBooks(Connection c) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM books")) {
            return rs.getInt(1);
        }
    }

    /** Tamano del fichero mas el WAL que aun no se ha volcado. */
    public long sizeBytes() {
        long size = 0;
        for (String suffix : new String[]{"", "-wal"}) {
            Path p = file.resolveSibling(file.getFileName() + suffix);
            try {
                if (Files.exists(p)) size += Files.size(p);
            } catch (IOException ignored) {
                // puede desaparecer en un checkpoint
            }
        }
        return size;
    }
}
