package es.ulpgc.bigdata.searchengine.control;

import io.javalin.Javalin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ControlModuleTest {
    @TempDir
    Path data;

    @Test
    void enqueueIsIdempotent() throws Exception {
        TaskQueue q = new TaskQueue(data, 60_000);
        assertEquals(3, q.enqueue(List.of(1, 2, 3)));
        assertEquals(1, q.enqueue(List.of(3, 4)));
        assertEquals(4, q.countsByState().get("QUEUED"));
    }

    @Test
    void indexingIsClaimedBeforeNewDownloads() throws Exception {
        TaskQueue q = new TaskQueue(data, 60_000);
        q.enqueue(List.of(1, 2));
        TaskQueue.Task first = q.claim().orElseThrow();
        assertEquals("ingest", first.step());
        q.ingested(first.bookId(), 1.0, 0.1);
        TaskQueue.Task second = q.claim().orElseThrow();
        assertEquals("index", second.step());
        assertEquals(first.bookId(), second.bookId());
    }

    @Test
    void concurrentClaimsNeverReturnTheSameTask() throws Exception {
        TaskQueue q = new TaskQueue(data, 60_000);
        List<Integer> ids = new ArrayList<>();
        for (int i = 1; i <= 200; i++) ids.add(i);
        q.enqueue(ids);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        Set<Integer> claimed = ConcurrentHashMap.newKeySet();
        AtomicInteger duplicates = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();
        for (int w = 0; w < 8; w++) {
            futures.add(pool.submit(() -> {
                Optional<TaskQueue.Task> t;
                while ((t = q.claim()).isPresent()) {
                    if (!claimed.add(t.get().bookId())) duplicates.incrementAndGet();
                }
                return null;
            }));
        }
        for (Future<?> f : futures) f.get();
        pool.shutdown();
        assertEquals(200, claimed.size());
        assertEquals(0, duplicates.get());
    }

    @Test
    void expiredLeaseCanBeClaimedAgain() throws Exception {
        TaskQueue q = new TaskQueue(data, 50);   // lease de 50 ms
        q.enqueue(List.of(7));
        assertTrue(q.claim().isPresent());       // el worker "muere" con la tarea
        assertTrue(q.claim().isEmpty());
        Thread.sleep(80);
        assertEquals(7, q.claim().orElseThrow().bookId());
    }

    @Test
    void retriesAndGivesUp() throws Exception {
        TaskQueue q = new TaskQueue(data, 60_000);
        q.enqueue(List.of(9));
        TaskQueue.Task t = q.claim().orElseThrow();
        q.retry(new TaskQueue.Task(9, "ingest", 1, null), "QUEUED", "boom", 2, true);
        assertEquals("FAILED", q.task(9).orElseThrow().get("state"));
        assertEquals(9, t.bookId());
    }

    /**
     * Flujo completo contra servicios falsos: la primera replica de ingesta esta caida, la indexacion
     * falla una vez con 503 en algunos libros y el libro 13 no existe.
     */
    @Test
    void pipelineWithFailures() throws Exception {
        Set<Integer> ingested = ConcurrentHashMap.newKeySet();
        Set<Integer> indexed = ConcurrentHashMap.newKeySet();
        Map<Integer, AtomicInteger> indexCalls = new ConcurrentHashMap<>();

        Javalin ing = Javalin.create().start(0);
        ing.post("/ingest/{id}", ctx -> {
            int id = Integer.parseInt(ctx.pathParam("id"));
            if (id == 13) {
                ctx.status(404).result("{\"error\":{\"code\":\"book_not_found\",\"message\":\"x\"}}");
                return;
            }
            ingested.add(id);
            ctx.result("{\"book_id\":" + id + ",\"status\":\"downloaded\"}");
        });
        ing.get("/ingest/status/{id}", ctx -> ctx.result("{\"status\":\""
                + (ingested.contains(Integer.parseInt(ctx.pathParam("id"))) ? "available" : "not_available") + "\"}"));

        Javalin idx = Javalin.create().start(0);
        idx.post("/index/update/{id}", ctx -> {
            int id = Integer.parseInt(ctx.pathParam("id"));
            int calls = indexCalls.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
            if (id % 3 == 0 && calls == 1) {
                ctx.status(503).result("{\"error\":{\"code\":\"datamart_busy\",\"message\":\"x\"}}");
                return;
            }
            indexed.add(id);
            ctx.result("{\"index\":\"updated\",\"timings_ms\":{\"prepare\":1,\"lock_wait\":0,\"write\":2}}");
        });
        Javalin search = Javalin.create().start(0);
        search.get("/books/{id}", ctx -> {
            boolean ok = indexed.contains(Integer.parseInt(ctx.pathParam("id")));
            ctx.status(ok ? 200 : 404).result(ok ? "{}" : "{\"error\":{\"code\":\"book_not_found\",\"message\":\"x\"}}");
        });

        try {
            TaskQueue q = new TaskQueue(data, 60_000);
            List<Integer> ids = new ArrayList<>();
            for (int i = 1; i <= 20; i++) ids.add(i);
            q.enqueue(ids);
            Duration timeout = Duration.ofSeconds(5);
            Orchestrator o = new Orchestrator(q,
                    new ServiceClient(List.of("http://127.0.0.1:1", "http://127.0.0.1:" + ing.port()), timeout),
                    new ServiceClient(List.of("http://127.0.0.1:" + idx.port()), timeout),
                    new ServiceClient(List.of("http://127.0.0.1:" + search.port()), timeout), 4, 5);
            o.start();
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline) {
                Map<String, Integer> c = q.countsByState();
                if (c.get("INDEXED") + c.get("SKIPPED") + c.get("FAILED") == 20) break;
                Thread.sleep(50);
            }
            o.stop();
            Map<String, Integer> counts = q.countsByState();
            assertEquals(19, counts.get("INDEXED"));
            assertEquals(1, counts.get("SKIPPED"));
            assertEquals("book_not_found", q.task(13).orElseThrow().get("last_error"));
            assertNotNull(q.task(6).orElseThrow().get("index_ms"));
        } finally {
            ing.stop();
            idx.stop();
            search.stop();
        }
    }

    @Test
    void bodyValidation() {
        assertEquals(List.of(1, 2), App.parseIds("{\"book_ids\": [1, 2]}"));
        for (String bad : new String[]{"", "{}", "{\"book_ids\": []}", "{\"book_ids\": [0]}", "{\"book_ids\": [\"a\"]}", "[1]"}) {
            assertThrows(RuntimeException.class, () -> App.parseIds(bad), bad);
        }
    }
}
