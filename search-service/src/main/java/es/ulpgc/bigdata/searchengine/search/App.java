package es.ulpgc.bigdata.searchengine.search;

import es.ulpgc.bigdata.searchengine.commons.Config;
import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.commons.web.Server;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

public class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Config config = new Config();
        start(config, config.getInt("port", 7003));
    }

    public static Javalin start(Config config, int port) {
        Path dataDir = Path.of(config.get("data.dir", "data"));
        SearchIndex index = new SearchIndex(new Datamart(dataDir));

        Javalin app = Server.create("search-service", config, config.getList("cors.origins", "*"));
        // API para el front-end
        app.get("/search", ctx -> ctx.json(index.search(SearchParams.from(ctx))));
        app.get("/search/filters", ctx -> ctx.json(index.filters()));
        app.get("/books/{book_id}", ctx -> ctx.json(index.book(Server.bookId(ctx.pathParam("book_id")))));
        // operacional
        app.get("/status", ctx -> ctx.json(index.status()));
        app.start(port);
        log.info("search-service en el puerto {} (datos en {})", app.port(), dataDir.toAbsolutePath());
        return app;
    }
}
