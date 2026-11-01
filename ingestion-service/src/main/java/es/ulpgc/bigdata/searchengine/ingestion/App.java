package es.ulpgc.bigdata.searchengine.ingestion;

import es.ulpgc.bigdata.searchengine.commons.Config;
import es.ulpgc.bigdata.searchengine.commons.datalake.Datalake;
import es.ulpgc.bigdata.searchengine.commons.datalake.IngestionRegistry;
import es.ulpgc.bigdata.searchengine.commons.web.Server;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.List;

public class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Config config = new Config();
        start(config, config.getInt("port", 7001));
    }

    public static Javalin start(Config config, int port) throws Exception {
        Path dataDir = Path.of(config.get("data.dir", "data"));
        Datalake lake = new Datalake(dataDir);
        IngestionService service = new IngestionService(lake, new IngestionRegistry(dataDir),
                new GutenbergClient(config.get("gutenberg.base.url", "https://www.gutenberg.org"),
                        config.getLong("ingest.min.interval.ms", 1000)));

        log.info("reconciliacion al arrancar: {}", service.reconcile());

        Javalin app = Server.create("ingestion-service", config, List.of());
        app.post("/ingest/{book_id}", ctx -> ctx.json(service.ingest(Server.bookId(ctx.pathParam("book_id")))));
        app.get("/ingest/status/{book_id}", ctx -> ctx.json(service.status(Server.bookId(ctx.pathParam("book_id")))));
        app.get("/ingest/list", ctx -> ctx.json(service.list()));
        app.start(port);
        log.info("ingestion-service en el puerto {} (datos en {})", app.port(), dataDir.toAbsolutePath());
        return app;
    }
}
