package es.ulpgc.bigdata.searchengine.benchmark;

import es.ulpgc.bigdata.searchengine.commons.text.BookMetadata;
import es.ulpgc.bigdata.searchengine.commons.text.BookSplitter;
import es.ulpgc.bigdata.searchengine.commons.text.MetadataParser;
import es.ulpgc.bigdata.searchengine.commons.text.Tokenizer;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Trabajo de CPU de la indexacion de un libro: separar cabecera y cuerpo, sacar metadatos y tokenizar.
 * No comparten estado mutable, asi que se pueden lanzar con varios hilos (-t) para ver como escalan.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms2g", "-Xmx2g"})
public class TextProcessingBenchmark {

    /** Libro en texto plano tal como llega de Gutenberg. */
    @Param({"../sample_data/raw/pg64344.txt"})
    public String book;

    private String raw;
    private String header;
    private String body;

    @Setup
    public void load() throws Exception {
        raw = BookSplitter.decode(Files.readAllBytes(Path.of(book)));
        BookSplitter.Parts parts = BookSplitter.split(raw);
        header = parts.header();
        body = parts.body();
    }

    @Benchmark
    public BookSplitter.Parts splitHeaderBody() throws Exception {
        return BookSplitter.split(raw);
    }

    @Benchmark
    public BookMetadata extractMetadata() {
        return MetadataParser.parse(header);
    }

    @Benchmark
    public List<String> tokenize() {
        return Tokenizer.tokenize(body);
    }

    @Benchmark
    public Map<String, Integer> termFrequencies() {
        return Tokenizer.termFrequencies(body);
    }
}
