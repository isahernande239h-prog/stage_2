package es.ulpgc.bigdata.searchengine.ingestion;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Descarga pg<id>.txt de gutenberg.org (o de un espejo con las mismas rutas). */
public class GutenbergClient {
    static final int ATTEMPTS = 3;

    public static class NotFoundException extends Exception {}

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NORMAL)
            .build();
    private final String baseUrl;
    private final long minIntervalMs;
    private long lastRequest = 0;

    public GutenbergClient(String baseUrl, long minIntervalMs) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.minIntervalMs = minIntervalMs;
    }

    public byte[] fetch(int bookId) throws IOException, NotFoundException, InterruptedException {
        URI uri = URI.create(baseUrl + "/cache/epub/" + bookId + "/pg" + bookId + ".txt");
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(30))
                .header("User-Agent", "ulpgc-bigdata-stage2/1.0 (proyecto de clase)")
                .header("Accept-Encoding", "identity")
                .GET().build();
        String lastError = null;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            if (attempt > 0) Thread.sleep(1000L << (attempt - 1)); // 1 s y 2 s
            waitTurn();
            HttpResponse<byte[]> resp;
            try {
                resp = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
            } catch (IOException e) {
                lastError = e.toString();
                continue;
            }
            int status = resp.statusCode();
            if (status == 404) throw new NotFoundException();
            if (status == 429 || status >= 500) {
                lastError = "HTTP " + status;
                continue;
            }
            if (status != 200) throw new IOException("HTTP " + status);
            long expected = resp.headers().firstValueAsLong("Content-Length").orElse(-1);
            if (expected >= 0 && expected != resp.body().length) {
                lastError = "incomplete download";
                continue;
            }
            return resp.body();
        }
        throw new IOException(lastError);
    }

    /** Limita el ritmo de este proceso. Con varias replicas, cada una tiene su propio limite. */
    private synchronized void waitTurn() throws InterruptedException {
        long wait = lastRequest + minIntervalMs - System.currentTimeMillis();
        if (wait > 0) Thread.sleep(wait);
        lastRequest = System.currentTimeMillis();
    }
}
