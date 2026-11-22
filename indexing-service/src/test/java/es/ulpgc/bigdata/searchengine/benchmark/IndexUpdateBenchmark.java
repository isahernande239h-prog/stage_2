package es.ulpgc.bigdata.searchengine.benchmark;

import es.ulpgc.bigdata.searchengine.commons.datamart.Datamart;
import es.ulpgc.bigdata.searchengine.commons.text.BookSplitter;
import es.ulpgc.bigdata.searchengine.commons.text.MetadataParser;
import es.ulpgc.bigdata.searchengine.commons.text.Tokenizer;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The two halves of POST /index/update: preparing the document (outside the lock) and publishing it to
 * the datamart (inside the transaction). With several threads you can see the difference: the first one
 * scales and the second one gets serialized on SQLite's single writer.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms2g", "-Xmx2g"})
public class IndexUpdateBenchmark {

    @State(Scope.Benchmark)
    public static class Shared {
        @Param({"../sample_data/raw/pg64344.txt"})
        public String book;

        /** Data folder with an already filled datamart (empty = start from scratch). We work on a copy. */
        @Param({""})
        public String dataDir;

        String header;
        String body;
        Datamart datamart;
        Path work;
        final AtomicInteger nextId = new AtomicInteger(9_000_000);

        @Setup(Level.Trial)
        public void setup() throws Exception {
            BookSplitter.Parts parts = BookSplitter.split(BookSplitter.decode(Files.readAllBytes(Path.of(book))));
            header = parts.header();
            body = parts.body();
            work = Files.createTempDirectory("jmh-datamart");
            if (!dataDir.isEmpty()) {
                Files.createDirectories(work.resolve("datamarts"));
                // the WAL too, it can have transactions that aren't in the main file yet
                for (String name : new String[]{"datamart.db", "datamart.db-wal"}) {
                    Path src = Path.of(dataDir, "datamarts", name);
                    if (Files.exists(src)) {
                        Files.copy(src, work.resolve("datamarts").resolve(name), StandardCopyOption.REPLACE_EXISTING);
                    }
                }
            }
            datamart = new Datamart(work);
        }

        @TearDown(Level.Trial)
        public void cleanup() throws Exception {
            try (var files = Files.walk(work)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    /** Each thread publishes its own book (different id) with its own connection. */
    @State(Scope.Thread)
    public static class Writer {
        Connection connection;
        Datamart.PreparedBook prepared;

        @Setup(Level.Trial)
        public void open(Shared shared) throws Exception {
            connection = shared.datamart.openWriter();
            prepared = prepare(shared, shared.nextId.getAndIncrement());
        }

        @TearDown(Level.Trial)
        public void close() throws Exception {
            connection.close();
        }
    }

    static Datamart.PreparedBook prepare(Shared s, int bookId) {
        Map<String, Integer> tf = Tokenizer.termFrequencies(s.body);
        int tokens = tf.values().stream().mapToInt(Integer::intValue).sum();
        return new Datamart.PreparedBook(bookId, MetadataParser.parse(s.header), tf, tokens, "h", "b");
    }

    @Benchmark
    public Datamart.PreparedBook prepareDocument(Shared shared) {
        return prepare(shared, 1);
    }

    @Benchmark
    public Datamart.PublishResult publishPreparedBook(Shared shared, Writer writer) throws Exception {
        return shared.datamart.publish(writer.connection, writer.prepared);
    }
}
