package es.ulpgc.bigdata.searchengine.search;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import es.ulpgc.bigdata.searchengine.commons.Config;
import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.commons.text.BookMetadata;
import es.ulpgc.bigdata.searchengine.commons.text.Tokenizer;
import io.javalin.Javalin;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SearchServiceTest {
    @TempDir
    static Path data;
    static Javalin app;
    static final HttpClient http = HttpClient.newHttpClient();

    static void add(Connection w, Datamart dm, int id, String title, String author, String lang, Integer year,
                    String text) throws Exception {
        Map<String, Integer> tf = Tokenizer.termFrequencies(text);
        dm.publish(w, new Datamart.PreparedBook(id, new BookMetadata(title, author, lang, year, 2000), tf, 1, "h", "b"));
    }

    @BeforeAll
    static void start() throws Exception {
        Datamart dm = new Datamart(data);
        try (Connection w = dm.openWriter()) {
            add(w, dm, 5, "Robinson Crusoe", "Daniel Defoe", "en", 1719, "island island island sea ship adventure");
            add(w, dm, 12, "Treasure Island", "Robert Louis Stevenson", "en", 1883, "island treasure sea pirate");
            add(w, dm, 30, "L'ile mysterieuse", "Jules Verne", "fr", 1875, "island balloon sea");
            add(w, dm, 41, "Moby Dick", "Herman Melville", "en", null, "whale sea ship");
            for (int id = 100; id < 125; id++) add(w, dm, id, "Book " + id, "Anon", "en", null, "common word sea");
        }
        System.setProperty("data.dir", data.toString());
        app = App.start(new Config(), 0);
    }

    @AfterAll
    static void stop() {
        app.stop();
    }

    static HttpResponse<String> get(String path, String... headers) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.port() + path));
        if (headers.length > 0) b.headers(headers);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    static JsonObject json(String path) throws Exception {
        HttpResponse<String> resp = get(path);
        assertEquals(200, resp.statusCode(), resp.body());
        return JsonParser.parseString(resp.body()).getAsJsonObject();
    }

    static List<Integer> ids(JsonObject body) {
        return body.getAsJsonArray("results").asList().stream()
                .map(e -> e.getAsJsonObject().get("book_id").getAsInt()).toList();
    }

    @Test
    void keywordSearchIsRankedByTfIdf() throws Exception {
        JsonObject body = json("/search?q=island");
        assertEquals(3, body.get("total").getAsInt());
        assertEquals(List.of(5, 12, 30), ids(body));  // Robinson tiene tf=3
        assertEquals("Robinson Crusoe", body.getAsJsonArray("results").get(0).getAsJsonObject().get("title").getAsString());
    }

    @Test
    void allTermsMustAppear() throws Exception {
        assertEquals(List.of(5), ids(json("/search?q=island%20ship")));
        assertEquals(List.of(), ids(json("/search?q=island%20whale")));
    }

    @Test
    void filtersCanBeCombined() throws Exception {
        assertEquals(List.of(30), ids(json("/search?q=island&language=fr")));
        assertEquals(List.of(12), ids(json("/search?q=island&author=stevenson")));
        assertEquals(List.of(5), ids(json("/search?q=island&year=1719&language=EN")));
        assertEquals(List.of(), ids(json("/search?q=island&author=verne&language=en")));
        JsonObject filters = json("/search?q=island&language=fr").getAsJsonObject("filters");
        assertEquals("fr", filters.get("language").getAsString());
    }

    @Test
    void emptyResultsAreNotAnError() throws Exception {
        JsonObject body = json("/search?q=dinosaur");
        assertEquals(0, body.get("total").getAsInt());
        assertEquals(0, body.getAsJsonArray("results").size());
        JsonObject stop = json("/search?q=the%20of");
        assertEquals(0, stop.getAsJsonArray("terms").size());
    }

    @Test
    void invalidParametersReturn400() throws Exception {
        for (String q : new String[]{"", "?q=", "?q=sea&limit=0", "?q=sea&limit=101", "?q=sea&limit=abc",
                "?q=sea&offset=-1", "?q=sea&year=19", "?q=sea&language=english", "?q=sea&author="}) {
            HttpResponse<String> resp = get("/search" + q);
            assertEquals(400, resp.statusCode(), q);
            assertTrue(resp.body().contains("invalid_parameter"), q);
        }
    }

    @Test
    void pagesAreConsistent() throws Exception {
        JsonObject all = json("/search?q=sea&limit=100");
        assertEquals(29, all.get("total").getAsInt());
        JsonObject first = json("/search?q=sea&limit=10");
        JsonObject second = json("/search?q=sea&offset=10&limit=10");
        JsonObject last = json("/search?q=sea&offset=20&limit=10");
        assertEquals(10, first.get("count").getAsInt());
        assertEquals(9, last.get("count").getAsInt());
        assertEquals(29, first.get("total").getAsInt());
        List<Integer> joined = new java.util.ArrayList<>(ids(first));
        joined.addAll(ids(second));
        joined.addAll(ids(last));
        assertEquals(ids(all), joined);
        assertEquals(0, json("/search?q=sea&offset=500").get("count").getAsInt());
    }

    @Test
    void bookDetailsAndFilters() throws Exception {
        JsonObject book = json("/books/12");
        assertEquals("Robert Louis Stevenson", book.get("author").getAsString());
        assertEquals(404, get("/books/999").statusCode());
        assertEquals(400, get("/books/abc").statusCode());

        JsonObject filters = json("/search/filters");
        JsonArray langs = filters.getAsJsonArray("languages");
        assertEquals("en", langs.get(0).getAsJsonObject().get("code").getAsString());
        assertEquals(1719, filters.getAsJsonObject("years").get("min").getAsInt());
    }

    @Test
    void corsHeaderForBrowsers() throws Exception {
        HttpResponse<String> resp = get("/search?q=sea", "Origin", "http://localhost:3000");
        assertTrue(resp.headers().firstValue("Access-Control-Allow-Origin").isPresent());
    }

    @Test
    void rankerOrdersTiesById() {
        Ranker.TermPostings a = new Ranker.TermPostings("a", new int[]{1, 2, 3, 4}, new int[]{1, 1, 1, 2});
        List<Ranker.Hit> hits = Ranker.rank(List.of(a), 10, id -> id != 2);
        assertEquals(List.of(4, 1, 3), hits.stream().map(Ranker.Hit::bookId).toList());
    }
}
