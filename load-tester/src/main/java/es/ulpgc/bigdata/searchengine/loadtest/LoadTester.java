package es.ulpgc.bigdata.searchengine.loadtest;

import es.ulpgc.bigdata.searchengine.commons.web.Server;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Generador de carga para GET /search. Bucle cerrado: C clientes, cada uno manda una peticion y
 * espera la respuesta antes de mandar la siguiente. Reparte entre replicas en round-robin.
 *
 *   java -jar load-tester.jar --urls http://127.0.0.1:7003 --concurrency 8 --duration 10 --warmup 3
 *
 * Escribe una linea JSON con peticiones/s, percentiles de latencia y errores.
 */
public class LoadTester {
    static final String[] QUERIES = {"adventure", "island", "whale", "love letter", "sea ship", "war peace",
            "king queen", "murder detective", "ancient rome", "river boat", "mountain snow", "gold treasure",
            "garden flower", "church god", "dark night", "mother child", "science experiment", "liberty freedom",
            "captain storm sea", "time", "house", "letter", "children", "night"};

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parse(args);
        List<String> urls = Arrays.asList(opts.getOrDefault("urls", "http://127.0.0.1:7003").split(","));
        int concurrency = Integer.parseInt(opts.getOrDefault("concurrency", "1"));
        long warmupNs = (long) (Double.parseDouble(opts.getOrDefault("warmup", "3")) * 1e9);
        long durationNs = (long) (Double.parseDouble(opts.getOrDefault("duration", "10")) * 1e9);

        HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5)).build();
        AtomicInteger nextUrl = new AtomicInteger();
        long[][] latencies = new long[concurrency][];
        int[] counts = new int[concurrency];
        int[] errors = new int[concurrency];

        long start = System.nanoTime();
        long measureFrom = start + warmupNs;
        long end = measureFrom + durationNs;
        CountDownLatch done = new CountDownLatch(concurrency);
        for (int c = 0; c < concurrency; c++) {
            int client = c;
            Thread t = new Thread(() -> {
                long[] lat = new long[1 << 16];
                int n = 0, err = 0, q = client;
                try {
                    while (true) {
                        long now = System.nanoTime();
                        if (now >= end) break;
                        String base = urls.get(Math.floorMod(nextUrl.getAndIncrement(), urls.size()));
                        String query = QUERIES[q++ % QUERIES.length];
                        HttpRequest req = HttpRequest.newBuilder(URI.create(base + "/search?limit=20&q="
                                + URLEncoder.encode(query, StandardCharsets.UTF_8))).timeout(Duration.ofSeconds(10)).build();
                        long t0 = System.nanoTime();
                        boolean ok;
                        try {
                            ok = http.send(req, HttpResponse.BodyHandlers.ofString()).statusCode() == 200;
                        } catch (Exception e) {
                            ok = false;
                        }
                        long t1 = System.nanoTime();
                        if (t0 < measureFrom) continue;   // calentamiento
                        if (!ok) err++;
                        if (n == lat.length) lat = Arrays.copyOf(lat, n * 2);
                        lat[n++] = t1 - t0;
                    }
                } finally {
                    latencies[client] = Arrays.copyOf(lat, n);
                    counts[client] = n;
                    errors[client] = err;
                    done.countDown();
                }
            });
            t.start();
        }
        done.await();

        int total = Arrays.stream(counts).sum();
        long[] all = new long[total];
        int pos = 0;
        for (long[] l : latencies) {
            System.arraycopy(l, 0, all, pos, l.length);
            pos += l.length;
        }
        Arrays.sort(all);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("concurrency", concurrency);
        result.put("replicas", urls.size());
        result.put("requests", total);
        result.put("errors", Arrays.stream(errors).sum());
        result.put("duration_s", durationNs / 1e9);
        result.put("throughput_rps", total / (durationNs / 1e9));
        result.put("mean_ms", total == 0 ? 0 : Arrays.stream(all).average().orElse(0) / 1e6);
        result.put("p50_ms", percentile(all, 0.50));
        result.put("p95_ms", percentile(all, 0.95));
        result.put("p99_ms", percentile(all, 0.99));
        result.put("max_ms", total == 0 ? 0 : all[total - 1] / 1e6);
        System.out.println(Server.GSON.toJson(result));
    }

    static double percentile(long[] sorted, double p) {
        if (sorted.length == 0) return 0;
        int idx = (int) Math.ceil(p * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(idx, sorted.length - 1))] / 1e6;
    }

    static Map<String, String> parse(String[] args) {
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) opts.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        return opts;
    }
}
