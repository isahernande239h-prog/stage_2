package es.ulpgc.bigdata.searchengine.ingestion;

import es.ulpgc.bigdata.searchengine.commons.datalake.Datalake;
import es.ulpgc.bigdata.searchengine.commons.datalake.IngestionRegistry;
import es.ulpgc.bigdata.searchengine.commons.text.BookSplitter;
import es.ulpgc.bigdata.searchengine.commons.web.ApiError;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Ingestion logic. A book only goes into the registry (and so can be indexed) once its
 * two files are written and renamed.
 */
public class IngestionService {
    private final Datalake lake;
    private final IngestionRegistry registry;
    private final GutenbergClient client;

    public IngestionService(Datalake lake, IngestionRegistry registry, GutenbergClient client) {
        this.lake = lake;
        this.registry = registry;
        this.client = client;
    }

    public Map<String, Object> ingest(int bookId) throws IOException, InterruptedException {
        if (isAvailable(bookId)) return result(bookId, "already_available", null);

        Optional<Datalake.BookLock> lock = lake.tryLock(bookId);
        if (lock.isEmpty()) {
            throw new ApiError(409, "in_progress", "book " + bookId + " is being ingested by another request");
        }
        try (Datalake.BookLock ignored = lock.get()) {
            // another request may have finished it right before we got the lock
            if (isAvailable(bookId)) return result(bookId, "already_available", null);

            byte[] raw;
            try {
                raw = client.fetch(bookId);
            } catch (GutenbergClient.NotFoundException e) {
                throw new ApiError(404, "book_not_found", "book " + bookId + " does not exist in Project Gutenberg");
            } catch (IOException e) {
                throw new ApiError(502, "upstream_error", "download failed: " + e.getMessage());
            }
            BookSplitter.Parts parts;
            try {
                parts = BookSplitter.split(BookSplitter.decode(raw));
            } catch (BookSplitter.NoMarkersException e) {
                throw new ApiError(422, "unsupported_format", "book " + bookId + " has no START/END markers");
            }
            lake.write(bookId, parts.header(), parts.body());
            registry.add(bookId); // from here on the book is ready to be indexed
            int bytes = parts.header().getBytes(StandardCharsets.UTF_8).length
                    + parts.body().getBytes(StandardCharsets.UTF_8).length;
            return result(bookId, "downloaded", bytes);
        }
    }

    public boolean isAvailable(int bookId) throws IOException {
        return lake.isComplete(bookId) && registry.contains(bookId);
    }

    public Map<String, Object> status(int bookId) throws IOException {
        String status;
        if (isAvailable(bookId)) status = "available";
        else if (lake.isLocked(bookId)) status = "in_progress";
        else status = "not_available";
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("status", status);
        if (status.equals("available")) body.put("path", Datalake.publicPath(bookId));
        return body;
    }

    public Map<String, Object> list() throws IOException {
        Set<Integer> ids = registry.read();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("count", ids.size());
        body.put("books", ids);
        return body;
    }

    /**
     * At startup: deletes leftovers from interrupted writes and makes the registry match the
     * complete books (in case the process died between renaming and registering, or the other way round).
     */
    public Map<String, Integer> reconcile() throws IOException {
        int removed = lake.removeLeftovers();
        Set<Integer> before = registry.read();
        Set<Integer> complete = lake.completeBooks();
        Set<Integer> missing = new java.util.TreeSet<>(complete);
        missing.removeAll(before);
        // checked inside the registry lock so we don't drop ids that another replica has just added
        registry.retainAndAdd(lake::isComplete, missing);
        Set<Integer> after = registry.read();
        return Map.of("files_removed", removed, "registered", missing.size(),
                "unregistered", before.size() + missing.size() - after.size());
    }

    private static Map<String, Object> result(int bookId, String status, Integer bytes) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("status", status);
        body.put("path", Datalake.publicPath(bookId));
        if (bytes != null) body.put("bytes", bytes);
        return body;
    }
}
