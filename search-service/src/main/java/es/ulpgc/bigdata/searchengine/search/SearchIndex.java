package es.ulpgc.bigdata.searchengine.search;

import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.commons.text.Tokenizer;
import es.ulpgc.bigdata.searchengine.commons.web.ApiError;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.IntPredicate;

/**
 * Lectura del datamart para la busqueda. Cada peticion se hace dentro de una transaccion de lectura:
 * postings, metadatos y version salen del mismo estado publicado aunque Indexing este escribiendo.
 */
public class SearchIndex {
    record Book(int bookId, String title, String author, String language, Integer year, Integer releaseYear,
                int terms, int tokens, String indexedAt) {}

    /** Metadatos de todos los libros para una version concreta del indice (son pocos y caben en memoria). */
    record Snapshot(long version, Map<Integer, Book> books) {}

    interface ReadTx<T> {
        T run(Connection c) throws SQLException;
    }

    private final Datamart datamart;
    private final ThreadLocal<Connection> readers = new ThreadLocal<>();
    private volatile Snapshot cache = new Snapshot(-1, Map.of());

    public SearchIndex(Datamart datamart) {
        this.datamart = datamart;
    }

    private <T> T read(ReadTx<T> tx) throws SQLException {
        Connection c = readers.get();
        if (c == null || c.isClosed()) {
            c = datamart.openReader();
            readers.set(c);
        }
        c.setAutoCommit(false);
        try {
            return tx.run(c);
        } finally {
            c.commit();
            c.setAutoCommit(true);
        }
    }

    private Snapshot snapshot(Connection c) throws SQLException {
        long version = Datamart.version(c);
        Snapshot current = cache;
        if (current.version() == version) return current;
        Map<Integer, Book> books = new HashMap<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                "SELECT book_id, title, author, language, year, release_year, terms, tokens, indexed_at FROM books")) {
            while (rs.next()) {
                books.put(rs.getInt(1), new Book(rs.getInt(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        (Integer) rs.getObject(5), (Integer) rs.getObject(6), rs.getInt(7), rs.getInt(8), rs.getString(9)));
            }
        }
        Snapshot fresh = new Snapshot(version, Map.copyOf(books));
        if (fresh.version() > cache.version()) cache = fresh;
        return fresh;
    }

    private static Ranker.TermPostings postings(Connection c, String term) throws SQLException {
        int[] ids = new int[16], tfs = new int[16];
        int n = 0;
        try (PreparedStatement st = c.prepareStatement(
                "SELECT book_id, tf FROM postings WHERE term = ? ORDER BY book_id")) {
            st.setString(1, term);
            try (ResultSet rs = st.executeQuery()) {
                while (rs.next()) {
                    if (n == ids.length) {
                        ids = Arrays.copyOf(ids, n * 2);
                        tfs = Arrays.copyOf(tfs, n * 2);
                    }
                    ids[n] = rs.getInt(1);
                    tfs[n++] = rs.getInt(2);
                }
            }
        }
        return new Ranker.TermPostings(term, Arrays.copyOf(ids, n), Arrays.copyOf(tfs, n));
    }

    public Map<String, Object> search(SearchParams p) throws SQLException {
        List<String> terms = new ArrayList<>(new LinkedHashSet<>(Tokenizer.tokenize(p.q())));
        return read(c -> {
            Snapshot snap = snapshot(c);
            List<Ranker.TermPostings> postings = new ArrayList<>();
            for (String term : terms) postings.add(postings(c, term));
            List<Ranker.Hit> hits = Ranker.rank(postings, snap.books().size(), filter(p, snap));

            List<Map<String, Object>> page = new ArrayList<>();
            for (int i = p.offset(); i < Math.min(hits.size(), p.offset() + p.limit()); i++) {
                Ranker.Hit hit = hits.get(i);
                Book b = snap.books().get(hit.bookId());
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("book_id", b.bookId());
                row.put("title", b.title());
                row.put("author", b.author());
                row.put("language", b.language());
                row.put("year", b.year());
                row.put("score", Math.round(hit.score() * 10_000) / 10_000.0);
                page.add(row);
            }

            Map<String, Object> filters = new LinkedHashMap<>();
            if (p.author() != null) filters.put("author", p.author());
            if (p.language() != null) filters.put("language", p.language());
            if (p.year() != null) filters.put("year", p.year());

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("query", p.q());
            body.put("terms", terms);
            body.put("filters", filters);
            body.put("total", hits.size());
            body.put("offset", p.offset());
            body.put("limit", p.limit());
            body.put("count", page.size());
            body.put("index_version", snap.version());
            body.put("results", page);
            return body;
        });
    }

    /** Filtros combinados con AND. Un libro sin el dato (p. ej. sin ano) no cumple ese filtro. */
    private static IntPredicate filter(SearchParams p, Snapshot snap) {
        String author = p.author() == null ? null : p.author().toLowerCase(Locale.ROOT);
        return id -> {
            Book b = snap.books().get(id);
            if (b == null) return false;
            if (author != null && (b.author() == null || !b.author().toLowerCase(Locale.ROOT).contains(author))) {
                return false;
            }
            if (p.language() != null && !p.language().equals(b.language())) return false;
            return p.year() == null || p.year().equals(b.year());
        };
    }

    public Map<String, Object> filters() throws SQLException {
        return read(c -> {
            Snapshot snap = snapshot(c);
            Map<String, Integer> languages = new TreeMap<>();
            Integer minYear = null, maxYear = null;
            for (Book b : snap.books().values()) {
                if (b.language() != null) languages.merge(b.language(), 1, Integer::sum);
                if (b.year() != null) {
                    minYear = minYear == null ? b.year() : Math.min(minYear, b.year());
                    maxYear = maxYear == null ? b.year() : Math.max(maxYear, b.year());
                }
            }
            List<Map<String, Object>> langs = new ArrayList<>();
            languages.entrySet().stream()
                    .sorted(Map.Entry.<String, Integer>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()))
                    .forEach(e -> {
                        Map<String, Object> lang = new LinkedHashMap<>();
                        lang.put("code", e.getKey());
                        lang.put("books", e.getValue());
                        langs.add(lang);
                    });
            Map<String, Object> years = new LinkedHashMap<>();
            years.put("min", minYear);
            years.put("max", maxYear);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("books", snap.books().size());
            body.put("languages", langs);
            body.put("years", years);
            body.put("index_version", snap.version());
            return body;
        });
    }

    public Map<String, Object> book(int bookId) throws SQLException {
        return read(c -> {
            Snapshot snap = snapshot(c);
            Book b = snap.books().get(bookId);
            if (b == null) throw new ApiError(404, "book_not_found", "book " + bookId + " is not indexed");
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("book_id", b.bookId());
            body.put("title", b.title());
            body.put("author", b.author());
            body.put("language", b.language());
            body.put("year", b.year());
            body.put("release_year", b.releaseYear());
            body.put("terms", b.terms());
            body.put("tokens", b.tokens());
            body.put("indexed_at", b.indexedAt());
            body.put("index_version", snap.version());
            return body;
        });
    }

    public Map<String, Object> status() throws SQLException {
        return read(c -> {
            Snapshot snap = snapshot(c);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("service", "search-service");
            body.put("index_version", snap.version());
            body.put("books_indexed", snap.books().size());
            return body;
        });
    }
}
