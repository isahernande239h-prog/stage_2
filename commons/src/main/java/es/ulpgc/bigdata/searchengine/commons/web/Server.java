package es.ulpgc.bigdata.searchengine.commons.web;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import es.ulpgc.bigdata.searchengine.commons.Config;
import io.javalin.Javalin;
import io.javalin.http.HttpResponseException;
import io.javalin.json.JavalinGson;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** What the three services share: JSON with Gson, error format, /health and the thread pool. */
public final class Server {
    public static final Gson GSON = new GsonBuilder().serializeNulls().disableHtmlEscaping()
            .setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
    private static final Logger log = LoggerFactory.getLogger(Server.class);

    private Server() {}

    /**
     * If http.max.threads is 0, Javalin 6.1.3's default pool is kept (QueuedThreadPool with
     * 8 to 250 threads). Otherwise a fixed pool of that size is used.
     */
    public static Javalin create(String service, Config config, List<String> corsOrigins) {
        int maxThreads = config.getInt("http.max.threads", 0);
        Instant started = Instant.now();

        Javalin app = Javalin.create(c -> {
            c.showJavalinBanner = false;
            c.http.defaultContentType = "application/json";
            c.jsonMapper(new JavalinGson(GSON, false));
            if (maxThreads > 0) {
                QueuedThreadPool pool = new QueuedThreadPool(maxThreads, maxThreads, 60_000);
                pool.setName(service + "-http");
                c.jetty.threadPool = pool;
            }
            if (corsOrigins != null && !corsOrigins.isEmpty()) {
                c.bundledPlugins.enableCors(cors -> cors.addRule(rule -> {
                    if (corsOrigins.contains("*")) rule.anyHost();
                    else corsOrigins.forEach(o -> rule.allowHost(o));
                }));
            }
        });

        app.exception(ApiError.class, (e, ctx) -> ctx.status(e.status()).json(e.body()));
        app.exception(Exception.class, (e, ctx) -> {
            log.error("error in {} {}", ctx.method(), ctx.path(), e);
            ctx.status(500).json(new ApiError(500, "internal_error", e.getMessage()).body());
        });
        // routes that don't exist (404) or wrong method (405): same error format as the rest
        app.exception(HttpResponseException.class, (e, ctx) -> {
            String code = e.getStatus() == 404 ? "not_found" : "http_" + e.getStatus();
            ctx.status(e.getStatus()).json(new ApiError(e.getStatus(), code, e.getMessage()).body());
        });

        app.get("/health", ctx -> {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("service", service);
            body.put("status", "up");
            body.put("pid", ProcessHandle.current().pid());
            body.put("started_at", started.toString());
            ctx.json(body);
        });
        return app;
    }

    /** Reads a book id from the path; 400 if it isn't a positive integer. */
    public static int bookId(String raw) {
        try {
            int id = Integer.parseInt(raw);
            if (id > 0 && id <= 9_999_999) return id;
        } catch (NumberFormatException ignored) {
            // handled below
        }
        throw ApiError.invalidParameter("book_id", "book_id must be a positive integer");
    }
}
