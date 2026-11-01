package es.ulpgc.bigdata.searchengine.control;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Cliente HTTP de un servicio con una o varias replicas. Reparte las llamadas en round-robin y, si una
 * replica no acepta la conexion, prueba la siguiente.
 */
public class ServiceClient {
    public record Response(int status, JsonObject body) {}

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final List<String> urls;
    private final Duration timeout;
    private final AtomicInteger next = new AtomicInteger();

    public ServiceClient(List<String> urls, Duration timeout) {
        if (urls.isEmpty()) throw new IllegalArgumentException("hace falta al menos una URL");
        this.urls = urls;
        this.timeout = timeout;
    }

    public List<String> urls() {
        return urls;
    }

    public Response post(String path) throws IOException, InterruptedException {
        return call("POST", path);
    }

    public Response get(String path) throws IOException, InterruptedException {
        return call("GET", path);
    }

    private Response call(String method, String path) throws IOException, InterruptedException {
        int start = Math.floorMod(next.getAndIncrement(), urls.size());
        IOException last = null;
        for (int i = 0; i < urls.size(); i++) {
            String base = urls.get((start + i) % urls.size());
            HttpRequest req = HttpRequest.newBuilder(URI.create(base + path)).timeout(timeout)
                    .method(method, HttpRequest.BodyPublishers.noBody()).build();
            try {
                HttpResponse<String> resp = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
                JsonObject body = resp.body().isBlank() ? new JsonObject()
                        : JsonParser.parseString(resp.body()).getAsJsonObject();
                return new Response(resp.statusCode(), body);
            } catch (ConnectException | HttpConnectTimeoutException e) {
                last = e; // replica caida: se prueba la siguiente
            }
        }
        throw last;
    }

    /** Codigo de error del sobre {"error": {"code": ...}}, o null. */
    public static String errorCode(Response r) {
        return r.body().has("error") ? r.body().getAsJsonObject("error").get("code").getAsString() : null;
    }
}
