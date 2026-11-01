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
 * Logica de la ingesta. Un libro solo se anota en el registro (y por tanto se puede indexar)
 * cuando sus dos ficheros ya estan escritos y renombrados.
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
            // puede que otra peticion lo haya terminado justo antes de coger el lock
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
            registry.add(bookId); // a partir de aqui el libro esta listo para indexar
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
     * Al arrancar: borra restos de escrituras cortadas y deja el registro igual que los libros
     * completos (por si el proceso murio entre renombrar y anotar, o al reves).
     */
    public Map<String, Integer> reconcile() throws IOException {
        int removed = lake.removeLeftovers();
        Set<Integer> before = registry.read();
        Set<Integer> complete = lake.completeBooks();
        Set<Integer> missing = new java.util.TreeSet<>(complete);
        missing.removeAll(before);
        // se comprueba dentro del lock del registro para no borrar ids que otra replica acaba de anotar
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
