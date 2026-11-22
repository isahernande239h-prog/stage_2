package es.ulpgc.bigdata.searchengine.indexing;

import es.ulpgc.bigdata.searchengine.commons.datalake.Datalake;
import es.ulpgc.bigdata.searchengine.commons.datalake.IngestionRegistry;
import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.commons.text.MetadataParser;
import es.ulpgc.bigdata.searchengine.commons.text.Tokenizer;
import es.ulpgc.bigdata.searchengine.commons.web.ApiError;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Book indexing. The expensive part (reading and tokenizing) is done outside the write lock;
 * inside the transaction we only write. The commit is the moment the book gets published.
 */
public class IndexingService {
    private static final Logger log = LoggerFactory.getLogger(IndexingService.class);

    private final Datalake lake;
    private final IngestionRegistry registry;
    private final Datamart datamart;
    private final RebuildTracker rebuilds;
    // one connection per thread: a JDBC connection shouldn't be used from two threads at once
    private final ThreadLocal<Connection> writers = new ThreadLocal<>();

    public IndexingService(Datalake lake, IngestionRegistry registry, Datamart datamart, RebuildTracker rebuilds) {
        this.lake = lake;
        this.registry = registry;
        this.datamart = datamart;
        this.rebuilds = rebuilds;
    }

    public Datamart.PreparedBook prepare(int bookId) throws IOException {
        String header = lake.readHeader(bookId);
        String body = lake.readBody(bookId);
        Map<String, Integer> tf = Tokenizer.termFrequencies(body);
        int tokens = tf.values().stream().mapToInt(Integer::intValue).sum();
        String base = Datalake.publicPath(bookId);
        return new Datamart.PreparedBook(bookId, MetadataParser.parse(header), tf, tokens,
                base + ".header.txt", base + ".body.txt");
    }

    /** Availability contract: the book is in the registry and both of its files exist. */
    private void checkIngested(int bookId) throws IOException {
        if (!registry.contains(bookId) || !lake.isComplete(bookId)) {
            throw new ApiError(409, "not_ingested", "book " + bookId + " has not been ingested yet");
        }
    }

    public Map<String, Object> update(int bookId) throws IOException, SQLException {
        checkIngested(bookId);
        long t0 = System.nanoTime();
        Datamart.PreparedBook book = prepare(bookId);
        double prepareMs = (System.nanoTime() - t0) / 1e6;

        Datamart.PublishResult published;
        try {
            published = datamart.publish(writer(), book);
        } catch (SQLException e) {
            if (e.getMessage() != null && e.getMessage().contains("SQLITE_BUSY")) {
                throw new ApiError(503, "datamart_busy", "the datamart is locked by another writer, retry later");
            }
            throw e;
        }

        Map<String, Object> timings = new LinkedHashMap<>();
        timings.put("prepare", round(prepareMs));
        timings.put("lock_wait", round(published.lockWaitMs()));
        timings.put("write", round(published.writeMs()));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("index", "updated");
        body.put("version", published.version());
        body.put("terms", book.tf().size());
        body.put("tokens", book.tokens());
        body.put("timings_ms", timings);
        return body;
    }

    /** Starts the rebuild in the background. Only one can run at a time (across replicas). */
    public Map<String, Object> startRebuild() throws IOException {
        if (!rebuilds.tryStart()) {
            throw new ApiError(409, "rebuild_in_progress", "a rebuild is already running");
        }
        Thread worker = new Thread(this::runRebuild, "rebuild");
        worker.setDaemon(true);
        worker.start();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "accepted");
        body.put("status_url", "/index/rebuild/status");
        return body;
    }

    private void runRebuild() {
        long start = System.nanoTime();
        try {
            List<Datamart.PreparedBook> prepared = new ArrayList<>();
            for (int id : registry.read()) {
                if (lake.isComplete(id)) prepared.add(prepare(id));
            }
            long version;
            try (Connection c = datamart.openWriter()) {
                version = datamart.rebuild(c, prepared, this::ingestedBooks, this::prepare);
            }
            int books;
            try (Connection c = datamart.openReader()) {
                books = Datamart.countBooks(c);
            }
            rebuilds.finish(books, (System.nanoTime() - start) / 1e9, version);
            log.info("rebuild finished: {} books, version {}", books, version);
        } catch (Exception e) {
            log.error("rebuild failed", e);
            rebuilds.fail(e.toString());
        }
    }

    private Set<Integer> ingestedBooks() throws IOException {
        Set<Integer> ids = registry.read();
        ids.removeIf(id -> !lake.isComplete(id));
        return ids;
    }

    public Map<String, Object> status() throws SQLException, IOException {
        Map<String, Object> body = new LinkedHashMap<>();
        try (Connection c = datamart.openReader()) {
            body.put("books_indexed", Datamart.countBooks(c));
            body.put("version", Datamart.version(c));
            body.put("last_update", Datamart.stateValue(c, "last_update"));
        }
        body.put("index_size_MB", round(datamart.sizeBytes() / 1e6));
        body.put("rebuild", rebuilds.read().get("state"));
        return body;
    }

    private Connection writer() throws SQLException {
        Connection c = writers.get();
        if (c == null || c.isClosed()) {
            c = datamart.openWriter();
            writers.set(c);
        }
        return c;
    }

    private static double round(double v) {
        return Math.round(v * 100) / 100.0;
    }
}
