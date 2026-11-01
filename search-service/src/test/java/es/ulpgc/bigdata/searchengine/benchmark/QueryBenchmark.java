package es.ulpgc.bigdata.searchengine.benchmark;

import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.search.Ranker;
import es.ulpgc.bigdata.searchengine.search.SearchIndex;
import es.ulpgc.bigdata.searchengine.search.SearchParams;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Coste de una busqueda: search = transaccion de lectura en SQLite + clasificacion (lo que hace
 * GET /search sin la parte HTTP); rankOnly = solo la interseccion y el TF-IDF en memoria.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms2g", "-Xmx2g"})
public class QueryBenchmark {
    // mismas consultas que en los benchmarks de la fase 1 (sin la de solo stop words)
    static final String[] QUERIES = {"adventure", "island", "whale", "love letter", "sea ship", "war peace",
            "king queen", "murder detective", "ancient rome", "river boat", "mountain snow", "gold treasure",
            "garden flower", "church god", "dark night", "mother child", "science experiment", "liberty freedom",
            "captain storm sea"};

    /** Carpeta de datos con datamarts/datamart.db (el de 400 libros del benchmark de integracion). */
    @Param({"data"})
    public String dataDir;

    private SearchIndex index;
    private final AtomicInteger next = new AtomicInteger();
    private List<Ranker.TermPostings> synthetic;

    @Setup
    public void setup() {
        index = new SearchIndex(new Datamart(Path.of(dataDir)));
        // dos terminos sobre 10 000 libros: uno en el 30 % y otro en el 10 %
        Random rnd = new Random(42);
        synthetic = List.of(postings("a", 10_000, 0.3, rnd), postings("b", 10_000, 0.1, rnd));
    }

    private static Ranker.TermPostings postings(String term, int books, double share, Random rnd) {
        int[] ids = new int[books];
        int[] tfs = new int[books];
        int n = 0;
        for (int id = 1; id <= books; id++) {
            if (rnd.nextDouble() < share) {
                ids[n] = id;
                tfs[n++] = 1 + rnd.nextInt(50);
            }
        }
        return new Ranker.TermPostings(term, java.util.Arrays.copyOf(ids, n), java.util.Arrays.copyOf(tfs, n));
    }

    @Benchmark
    public Map<String, Object> search() throws Exception {
        String q = QUERIES[Math.floorMod(next.getAndIncrement(), QUERIES.length)];
        return index.search(new SearchParams(q, null, null, null, 0, 20));
    }

    @Benchmark
    public List<Ranker.Hit> rankOnly() {
        return Ranker.rank(synthetic, 10_000, id -> true);
    }
}
