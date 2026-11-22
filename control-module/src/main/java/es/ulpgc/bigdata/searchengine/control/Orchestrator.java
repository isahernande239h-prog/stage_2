package es.ulpgc.bigdata.searchengine.control;

import com.google.gson.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Orchestrator workers. For each book: ingest -> check that it is available -> index
 * -> check that search can already see it. The state of each step is kept in the queue (TaskQueue), so
 * if the process stops, it carries on where it left off when it starts again.
 */
public class Orchestrator {
    private static final Logger log = LoggerFactory.getLogger(Orchestrator.class);

    private final TaskQueue queue;
    private final ServiceClient ingestion, indexing, search;
    private final int workers;
    private final int maxAttempts;
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean running = false;

    public Orchestrator(TaskQueue queue, ServiceClient ingestion, ServiceClient indexing, ServiceClient search,
                        int workers, int maxAttempts) {
        this.queue = queue;
        this.ingestion = ingestion;
        this.indexing = indexing;
        this.search = search;
        this.workers = workers;
        this.maxAttempts = maxAttempts;
    }

    public synchronized void start() {
        if (running) return;
        running = true;
        threads.clear();
        for (int i = 0; i < workers; i++) {
            Thread t = new Thread(this::loop, "worker-" + i);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        log.info("orchestrator started with {} workers", workers);
    }

    /** The workers finish the step they are on and then stop. */
    public synchronized void stop() throws InterruptedException {
        running = false;
        for (Thread t : threads) t.join();
        threads.clear();
    }

    public boolean isRunning() {
        return running;
    }

    public int workers() {
        return workers;
    }

    private void loop() {
        while (running) {
            try {
                long t0 = System.nanoTime();
                Optional<TaskQueue.Task> task = queue.claim();
                double claimMs = (System.nanoTime() - t0) / 1e6;
                if (task.isEmpty()) {
                    Thread.sleep(100);
                    continue;
                }
                if (task.get().step().equals("ingest")) ingest(task.get(), claimMs);
                else index(task.get(), claimMs);
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                log.error("error in worker", e);
            }
        }
    }

    void ingest(TaskQueue.Task task, double claimMs) throws Exception {
        int id = task.bookId();
        long start = System.nanoTime();
        try {
            ServiceClient.Response r = ingestion.post("/ingest/" + id);
            if (r.status() == 200) {
                // wait for the service to confirm that the book is complete and registered
                ServiceClient.Response st = ingestion.get("/ingest/status/" + id);
                if (st.status() == 200 && "available".equals(st.body().get("status").getAsString())) {
                    queue.ingested(id, (System.nanoTime() - start) / 1e6, claimMs);
                    return;
                }
                queue.retry(task, "QUEUED", "ingested but not available", maxAttempts, true);
            } else if (r.status() == 404 || r.status() == 422 || r.status() == 400) {
                queue.skip(id, ServiceClient.errorCode(r));
            } else if (r.status() == 409) {
                // another request is downloading it: check again in a moment, without using up an attempt
                queue.retry(task, "QUEUED", "in_progress", maxAttempts, false);
            } else {
                queue.retry(task, "QUEUED", "HTTP " + r.status() + " " + ServiceClient.errorCode(r), maxAttempts, true);
            }
        } catch (IOException e) {
            queue.retry(task, "QUEUED", e.toString(), maxAttempts, true);
        }
    }

    void index(TaskQueue.Task task, double claimMs) throws Exception {
        int id = task.bookId();
        long startMs = System.currentTimeMillis();
        long start = System.nanoTime();
        try {
            ServiceClient.Response r = indexing.post("/index/update/" + id);
            double indexMs = (System.nanoTime() - start) / 1e6;
            if (r.status() == 200) {
                long v0 = System.nanoTime();
                ServiceClient.Response check = search.get("/books/" + id);
                double verifyMs = (System.nanoTime() - v0) / 1e6;
                if (check.status() != 200) {
                    queue.retry(task, "INGESTED", "indexed but not visible in search", maxAttempts, true);
                    return;
                }
                JsonObject timings = r.body().getAsJsonObject("timings_ms");
                Map<String, Double> times = new HashMap<>();
                times.put("queue_wait", task.ingestedAt() == null ? null : (double) (startMs - task.ingestedAt()));
                times.put("index", indexMs);
                times.put("verify", verifyMs);
                times.put("prepare", timings.get("prepare").getAsDouble());
                times.put("lock_wait", timings.get("lock_wait").getAsDouble());
                times.put("write", timings.get("write").getAsDouble());
                times.put("orchestrator", claimMs);
                queue.indexed(id, times);
            } else if (r.status() == 409) {
                // the book doesn't meet the availability contract: it has to be ingested again
                queue.retry(task, "QUEUED", "not_ingested", maxAttempts, true);
            } else if (r.status() == 400 || r.status() == 404) {
                queue.skip(id, ServiceClient.errorCode(r));
            } else {
                queue.retry(task, "INGESTED", "HTTP " + r.status() + " " + ServiceClient.errorCode(r), maxAttempts, true);
            }
        } catch (IOException e) {
            queue.retry(task, "INGESTED", e.toString(), maxAttempts, true);
        }
    }
}
