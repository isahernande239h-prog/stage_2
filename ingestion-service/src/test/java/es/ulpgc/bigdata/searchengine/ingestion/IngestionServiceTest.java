package es.ulpgc.bigdata.searchengine.ingestion;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import es.ulpgc.bigdata.searchengine.commons.Config;
import io.javalin.Javalin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class IngestionServiceTest {
    @TempDir
    Path data;
    HttpServer mirror;
    AtomicInteger downloads = new AtomicInteger();
    Javalin app;
    HttpClient http = HttpClient.newHttpClient();

    static final String BOOK = "Title: Test\n*** START OF THE PROJECT GUTENBERG EBOOK T ***\nsome body text\n"
            + "*** END OF THE PROJECT GUTENBERG EBOOK T ***\n";

    @BeforeEach
    void start() throws Exception {
        mirror = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mirror.createContext("/cache/epub/", ex -> {
            String path = ex.getRequestURI().getPath();
            byte[] body = path.endsWith("/pg1.txt") ? BOOK.getBytes(StandardCharsets.UTF_8)
                    : path.endsWith("/pg2.txt") ? "no markers".getBytes(StandardCharsets.UTF_8) : null;
            if (body == null) {
                ex.sendResponseHeaders(404, -1);
            } else {
                downloads.incrementAndGet();
                try {
                    Thread.sleep(200); // para que las peticiones concurrentes se solapen
                } catch (InterruptedException ignored) {
                }
                ex.sendResponseHeaders(200, body.length);
                ex.getResponseBody().write(body);
            }
            ex.close();
        });
        mirror.setExecutor(Executors.newFixedThreadPool(4));
        mirror.start();
        System.setProperty("data.dir", data.toString());
        System.setProperty("gutenberg.base.url", "http://127.0.0.1:" + mirror.getAddress().getPort());
        System.setProperty("ingest.min.interval.ms", "0");
        app = App.start(new Config(), 0);
    }

    @AfterEach
    void stop() {
        app.stop();
        mirror.stop(0);
    }

    HttpResponse<String> call(String method, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.port() + path))
                .method(method, HttpRequest.BodyPublishers.noBody()).build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    static JsonObject json(HttpResponse<String> resp) {
        return JsonParser.parseString(resp.body()).getAsJsonObject();
    }

    @Test
    void ingestWritesFilesAndRegistersTheBook() throws Exception {
        HttpResponse<String> resp = call("POST", "/ingest/1");
        assertEquals(200, resp.statusCode());
        assertEquals("downloaded", json(resp).get("status").getAsString());
        assertEquals("datalake/000000/1", json(resp).get("path").getAsString());
        assertEquals("some body text", Files.readString(data.resolve("datalake/000000/1.body.txt")));
        assertEquals("1\n", Files.readString(data.resolve("control/downloaded_books.txt")));

        assertEquals("available", json(call("GET", "/ingest/status/1")).get("status").getAsString());
        assertEquals(1, json(call("GET", "/ingest/list")).get("count").getAsInt());

        // repetir no vuelve a descargar
        assertEquals("already_available", json(call("POST", "/ingest/1")).get("status").getAsString());
        assertEquals(1, downloads.get());
    }

    @Test
    void errorsAreReported() throws Exception {
        assertEquals(404, call("POST", "/ingest/3").statusCode());
        HttpResponse<String> noMarkers = call("POST", "/ingest/2");
        assertEquals(422, noMarkers.statusCode());
        assertEquals("unsupported_format", json(noMarkers).getAsJsonObject("error").get("code").getAsString());
        assertEquals(400, call("POST", "/ingest/abc").statusCode());
        assertEquals("not_available", json(call("GET", "/ingest/status/3")).get("status").getAsString());
        assertFalse(Files.exists(data.resolve("datalake/000000/2.body.txt")));
    }

    @Test
    void concurrentRequestsDownloadOnce() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<HttpResponse<String>>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) futures.add(pool.submit(() -> call("POST", "/ingest/1")));
        int downloaded = 0;
        for (Future<HttpResponse<String>> f : futures) {
            HttpResponse<String> r = f.get();
            assertTrue(r.statusCode() == 200 || r.statusCode() == 409, r.body());
            if (r.statusCode() == 200 && json(r).get("status").getAsString().equals("downloaded")) downloaded++;
        }
        pool.shutdown();
        assertEquals(1, downloaded);
        assertEquals(1, downloads.get());
        assertEquals("1\n", Files.readString(data.resolve("control/downloaded_books.txt")));
    }

    @Test
    void reconcileCleansAfterACrash() throws Exception {
        app.stop();
        Path bucket = data.resolve("datalake/000000");
        Files.createDirectories(bucket);
        Files.writeString(bucket.resolve("5.header.txt"), "h");     // completo pero sin registrar
        Files.writeString(bucket.resolve("5.body.txt"), "b");
        Files.writeString(bucket.resolve("6.body.txt"), "b");       // mitad suelta
        Files.writeString(bucket.resolve("6.header.txt.tmp"), "h");
        app = App.start(new Config(), 0);
        assertEquals("5\n", Files.readString(data.resolve("control/downloaded_books.txt")));
        assertFalse(Files.exists(bucket.resolve("6.body.txt")));
        assertFalse(Files.exists(bucket.resolve("6.header.txt.tmp")));
    }
}
