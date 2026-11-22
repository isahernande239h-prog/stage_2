package es.ulpgc.bigdata.searchengine.indexing;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import es.ulpgc.bigdata.searchengine.commons.Config;
import es.ulpgc.bigdata.searchengine.commons.datalake.Datalake;
import es.ulpgc.bigdata.searchengine.commons.datalake.IngestionRegistry;
import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import io.javalin.Javalin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class IndexingServiceTest {
    @TempDir
    Path data;
    Javalin app;
    HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void start() throws Exception {
        System.setProperty("data.dir", data.toString());
        app = App.start(new Config(), 0);
    }

    @AfterEach
    void stop() {
        app.stop();
    }

    /** Fakes what Ingestion leaves behind: the two files and the id in the registry. */
    void ingest(int id, String body) throws Exception {
        new Datalake(data).write(id, "Title: Book " + id + "\n\nAuthor: Someone\n\nLanguage: English", body);
        new IngestionRegistry(data).add(id);
    }

    HttpResponse<String> post(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.port() + path))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    JsonObject get(String path) throws Exception {
        return JsonParser.parseString(http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.port() + path))
                .build(), HttpResponse.BodyHandlers.ofString()).body()).getAsJsonObject();
    }

    long postings() throws Exception {
        try (Connection c = new Datamart(data).openReader(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM postings")) {
            return rs.getLong(1);
        }
    }

    @Test
    void bookMustBeIngestedFirst() throws Exception {
        HttpResponse<String> resp = post("/index/update/5");
        assertEquals(409, resp.statusCode());
        assertTrue(resp.body().contains("not_ingested"));
    }

    @Test
    void updateIsIdempotent() throws Exception {
        ingest(5, "the whale and the sea, the sea");
        HttpResponse<String> first = post("/index/update/5");
        assertEquals(200, first.statusCode(), first.body());
        JsonObject body = JsonParser.parseString(first.body()).getAsJsonObject();
        assertEquals("updated", body.get("index").getAsString());
        assertEquals(1, body.get("version").getAsLong());
        assertEquals(2, body.get("terms").getAsInt());
        long before = postings();

        assertEquals(200, post("/index/update/5").statusCode());
        assertEquals(before, postings());
        JsonObject status = get("/index/status");
        assertEquals(1, status.get("books_indexed").getAsInt());
        assertEquals(2, status.get("version").getAsLong());
    }

    @Test
    void concurrentUpdatesAreAllPublished() throws Exception {
        for (int id = 1; id <= 40; id++) ingest(id, "word" + (char) ('a' + id % 26) + " common text number " + id);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<HttpResponse<String>>> results = new ArrayList<>();
        for (int id = 1; id <= 40; id++) {
            int bookId = id;
            results.add(pool.submit(() -> post("/index/update/" + bookId)));
        }
        for (Future<HttpResponse<String>> f : results) assertEquals(200, f.get().statusCode(), f.get().body());
        pool.shutdown();
        JsonObject status = get("/index/status");
        assertEquals(40, status.get("books_indexed").getAsInt());
        assertEquals(40, status.get("version").getAsLong());
    }

    @Test
    void rebuildReindexesEverything() throws Exception {
        for (int id = 1; id <= 5; id++) ingest(id, "some text for book " + id);
        assertEquals(200, post("/index/update/1").statusCode());

        HttpResponse<String> resp = post("/index/rebuild");
        assertEquals(202, resp.statusCode());
        JsonObject status = get("/index/rebuild/status");
        for (int i = 0; i < 100 && !status.get("state").getAsString().equals("completed"); i++) {
            Thread.sleep(50);
            status = get("/index/rebuild/status");
        }
        assertEquals("completed", status.get("state").getAsString());
        assertEquals(5, status.get("books_processed").getAsInt());
        assertEquals(5, get("/index/status").get("books_indexed").getAsInt());
    }
}
