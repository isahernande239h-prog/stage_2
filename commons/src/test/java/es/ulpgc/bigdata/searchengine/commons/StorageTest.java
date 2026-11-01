package es.ulpgc.bigdata.searchengine.commons;

import es.ulpgc.bigdata.searchengine.commons.datalake.Datalake;
import es.ulpgc.bigdata.searchengine.commons.datalake.IngestionRegistry;
import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.commons.text.BookMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class StorageTest {
    @TempDir
    Path data;

    @Test
    void datalakeUsesRangeLayout() throws Exception {
        Datalake lake = new Datalake(data);
        lake.write(1342, "h", "b");
        assertTrue(Files.exists(data.resolve("datalake/001000/1342.header.txt")));
        assertTrue(lake.isComplete(1342));
        assertEquals("b", lake.readBody(1342));
        assertEquals("datalake/001000/1342", Datalake.publicPath(1342));
        assertEquals(Set.of(1342), lake.completeBooks());
    }

    @Test
    void onlyOneOwnerPerBook() throws Exception {
        Datalake lake = new Datalake(data);
        Optional<Datalake.BookLock> first = lake.tryLock(7);
        assertTrue(first.isPresent());
        assertTrue(lake.tryLock(7).isEmpty());
        assertTrue(lake.isLocked(7));
        first.get().close();
        assertFalse(lake.isLocked(7));
        assertTrue(lake.tryLock(7).isPresent());
    }

    @Test
    void leftoversAreRemovedUnlessLocked() throws Exception {
        Datalake lake = new Datalake(data);
        Path bucket = data.resolve("datalake/000000");
        Files.createDirectories(bucket);
        Files.writeString(bucket.resolve("5.body.txt"), "orphan");
        Files.writeString(bucket.resolve("5.header.txt.tmp"), "tmp");
        Files.writeString(bucket.resolve("6.body.txt.tmp"), "tmp of a book being written");
        try (Datalake.BookLock ignored = lake.tryLock(6).orElseThrow()) {
            assertEquals(2, lake.removeLeftovers());
        }
        assertTrue(Files.exists(bucket.resolve("6.body.txt.tmp")));
        assertFalse(Files.exists(bucket.resolve("5.body.txt")));
    }

    @Test
    void registryHasNoDuplicatesUnderConcurrency() throws Exception {
        IngestionRegistry registry = new IngestionRegistry(data);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<Boolean>> results = new ArrayList<>();
        for (int i = 0; i < 400; i++) {
            int id = i % 100;  // cada id se intenta 4 veces
            results.add(pool.submit(() -> registry.add(id)));
        }
        int added = 0;
        for (Future<Boolean> f : results) added += f.get() ? 1 : 0;
        pool.shutdown();
        assertEquals(100, added);
        assertEquals(100, registry.read().size());
        String text = Files.readString(data.resolve("control/downloaded_books.txt"));
        assertEquals(100, text.split("\n").length);
    }

    @Test
    void registryIgnoresCutLastLine() throws Exception {
        IngestionRegistry registry = new IngestionRegistry(data);
        registry.add(1);
        Files.writeString(data.resolve("control/downloaded_books.txt"), "1\n2", java.nio.file.StandardOpenOption.TRUNCATE_EXISTING);
        assertEquals(Set.of(1), registry.read());
    }

    @Test
    void publishIsIdempotentAndBumpsVersion() throws Exception {
        Datamart dm = new Datamart(data);
        BookMetadata meta = new BookMetadata("T", "A", "en", null, 2000);
        Datamart.PreparedBook book = new Datamart.PreparedBook(1, meta, Map.of("sea", 2, "ship", 1), 3, "h", "b");
        try (Connection w = dm.openWriter()) {
            assertEquals(1, dm.publish(w, book).version());
            assertEquals(2, dm.publish(w, book).version());
            // nueva version del libro con otros terminos: las postings viejas desaparecen
            dm.publish(w, new Datamart.PreparedBook(1, meta, Map.of("whale", 1), 1, "h", "b"));
        }
        try (Connection r = dm.openReader(); Statement st = r.createStatement();
             ResultSet rs = st.executeQuery("SELECT group_concat(term) FROM postings")) {
            assertEquals("whale", rs.getString(1));
            assertEquals(1, Datamart.countBooks(r));
            assertEquals(3, Datamart.version(r));
        }
    }

    @Test
    void failedPublishIsRolledBackAndReleasesTheLock() throws Exception {
        Datamart dm = new Datamart(data);
        BookMetadata meta = new BookMetadata("T", "A", "en", null, 2000);
        Map<String, Integer> bad = new HashMap<>();
        bad.put("sea", 1);
        bad.put(null, 1);   // term es NOT NULL: falla a mitad de la transaccion
        try (Connection w = dm.openWriter()) {
            dm.publish(w, new Datamart.PreparedBook(1, meta, Map.of("sea", 1), 1, "h", "b"));
            assertThrows(SQLException.class, () -> dm.publish(w, new Datamart.PreparedBook(2, meta, bad, 2, "h", "b")));
            // otro escritor coge el bloqueo sin esperar y el libro 2 no ha quedado a medias
            try (Connection other = dm.openWriter(); Statement st = other.createStatement()) {
                st.execute("PRAGMA busy_timeout = 0");
                st.execute("BEGIN IMMEDIATE");
                st.execute("ROLLBACK");
            }
            assertEquals(1, Datamart.countBooks(w));
            assertEquals(1, Datamart.version(w));
            // y la conexion sigue sirviendo
            assertEquals(2, dm.publish(w, new Datamart.PreparedBook(2, meta, Map.of("ship", 1), 1, "h", "b")).version());
        }
    }

    @Test
    void rebuildIncludesBooksRegisteredMeanwhile() throws Exception {
        Datamart dm = new Datamart(data);
        BookMetadata meta = new BookMetadata("T", null, null, null, null);
        List<Datamart.PreparedBook> prepared = List.of(new Datamart.PreparedBook(1, meta, Map.of("a", 1), 1, "h", "b"));
        try (Connection w = dm.openWriter()) {
            dm.rebuild(w, prepared, () -> Set.of(1, 2), id -> new Datamart.PreparedBook(id, meta, Map.of("b", 1), 1, "h", "b"));
            assertEquals(2, Datamart.countBooks(w));
        }
    }
}
