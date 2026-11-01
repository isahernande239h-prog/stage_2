package es.ulpgc.bigdata.searchengine.control;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import es.ulpgc.bigdata.searchengine.commons.Config;
import es.ulpgc.bigdata.searchengine.commons.web.ApiError;
import es.ulpgc.bigdata.searchengine.commons.web.Server;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Control Module: orquestador con una pequena API de administracion. */
public class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Config config = new Config();
        start(config, config.getInt("port", 7000));
    }

    public static Javalin start(Config config, int port) throws Exception {
        Path dataDir = Path.of(config.get("data.dir", "data"));
        TaskQueue queue = new TaskQueue(dataDir, config.getLong("lease.seconds", 300) * 1000);
        Duration timeout = Duration.ofSeconds(config.getLong("call.timeout.seconds", 120));
        ServiceClient ingestion = new ServiceClient(config.getList("ingestion.urls", "http://127.0.0.1:7001"), timeout);
        ServiceClient indexing = new ServiceClient(config.getList("indexing.urls", "http://127.0.0.1:7002"), timeout);
        ServiceClient search = new ServiceClient(config.getList("search.urls", "http://127.0.0.1:7003"), Duration.ofSeconds(10));
        Orchestrator orchestrator = new Orchestrator(queue, ingestion, indexing, search,
                config.getInt("workers", 4), config.getInt("max.attempts", 5));

        Javalin app = Server.create("control-module", config, List.of());

        app.post("/control/books", ctx -> {
            List<Integer> ids = parseIds(ctx.body());
            int added = queue.enqueue(ids);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("queued", added);
            body.put("already_known", ids.size() - added);
            ctx.status(202).json(body);
        });
        app.get("/control/status", ctx -> {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("running", orchestrator.isRunning());
            body.put("workers", orchestrator.workers());
            body.put("tasks", queue.countsByState());
            body.put("replicas", Map.of("ingestion", ingestion.urls(), "indexing", indexing.urls(), "search", search.urls()));
            ctx.json(body);
        });
        app.get("/control/tasks/{book_id}", ctx -> {
            int id = Server.bookId(ctx.pathParam("book_id"));
            ctx.json(queue.task(id).orElseThrow(() -> new ApiError(404, "task_not_found", "book " + id + " is not in the queue")));
        });
        app.post("/control/start", ctx -> {
            orchestrator.start();
            ctx.json(Map.of("running", true));
        });
        app.post("/control/stop", ctx -> {
            orchestrator.stop();
            ctx.json(Map.of("running", false));
        });

        app.start(port);
        if (Boolean.parseBoolean(config.get("autostart", "true"))) orchestrator.start();
        log.info("control-module en el puerto {} con {} workers", app.port(), orchestrator.workers());
        return app;
    }

    /** Cuerpo esperado: {"book_ids": [1342, 11, ...]} con entre 1 y 10000 ids positivos. */
    static List<Integer> parseIds(String raw) {
        try {
            JsonElement root = JsonParser.parseString(raw);
            JsonArray array = root.getAsJsonObject().getAsJsonArray("book_ids");
            if (array == null || array.isEmpty() || array.size() > 10_000) throw new IllegalArgumentException();
            List<Integer> ids = new ArrayList<>();
            for (JsonElement e : array) {
                int id = e.getAsInt();
                if (id <= 0 || e.getAsDouble() != id) throw new IllegalArgumentException();
                ids.add(id);
            }
            return ids;
        } catch (RuntimeException e) {
            throw ApiError.invalidParameter("book_ids", "body must be {\"book_ids\": [...]} with 1 to 10000 positive integers");
        }
    }
}
