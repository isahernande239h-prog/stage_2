package es.ulpgc.bigdata.searchengine.indexing;

import es.ulpgc.bigdata.searchengine.commons.Config;
import es.ulpgc.bigdata.searchengine.commons.datalake.Datalake;
import es.ulpgc.bigdata.searchengine.commons.datalake.IngestionRegistry;
import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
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
        start(config, config.getInt("port", 7002));
    }

    public static Javalin start(Config config, int port) throws Exception {
        Path dataDir = Path.of(config.get("data.dir", "data"));
        RebuildTracker rebuilds = new RebuildTracker(dataDir);
        IndexingService service = new IndexingService(new Datalake(dataDir), new IngestionRegistry(dataDir),
                new Datamart(dataDir), rebuilds);

        Javalin app = Server.create("indexing-service", config, List.of());
        app.post("/index/update/{book_id}", ctx -> ctx.json(service.update(Server.bookId(ctx.pathParam("book_id")))));
        app.post("/index/rebuild", ctx -> ctx.status(202).json(service.startRebuild()));
        app.get("/index/rebuild/status", ctx -> ctx.json(rebuilds.read()));
        app.get("/index/status", ctx -> ctx.json(service.status()));
        app.start(port);
        log.info("indexing-service en el puerto {} (datos en {})", app.port(), dataDir.toAbsolutePath());
        return app;
    }
}
