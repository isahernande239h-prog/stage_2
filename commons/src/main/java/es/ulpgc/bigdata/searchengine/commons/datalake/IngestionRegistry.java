package es.ulpgc.bigdata.searchengine.commons.datalake;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.ReentrantLock;

/**
 * control/downloaded_books.txt: the books whose ingestion has finished. It is the "ready to index"
 * mark. Ingestion writes it (one or more replicas) and Indexing and Control read it.
 *
 * Writing needs two locks: the FileLock coordinates different processes, but Java doesn't let
 * two threads of the same JVM hold a FileLock on the same file, so the threads of one process
 * are lined up first with a ReentrantLock.
 */
public class IngestionRegistry {
    private static final ReentrantLock LOCAL = new ReentrantLock();
    private final Path file;

    public IngestionRegistry(Path dataDir) {
        this.file = dataDir.resolve("control").resolve("downloaded_books.txt");
        try {
            Files.createDirectories(file.getParent());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    public Set<Integer> read() throws IOException {
        if (!Files.exists(file)) return new TreeSet<>();
        return parse(Files.readString(file, StandardCharsets.UTF_8));
    }

    public boolean contains(int bookId) throws IOException {
        return read().contains(bookId);
    }

    /** Adds the id if it wasn't there. Returns false if it already was. */
    public boolean add(int bookId) throws IOException {
        LOCAL.lock();
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
             FileLock ignored = ch.lock()) {
            // read with the same channel: closing another channel on the same file would release the FileLock
            if (parse(readAll(ch)).contains(bookId)) return false;
            ch.position(ch.size());
            ch.write(ByteBuffer.wrap((bookId + "\n").getBytes(StandardCharsets.UTF_8)));
            ch.force(false);
            return true;
        } finally {
            LOCAL.unlock();
        }
    }

    /** Rewrites the registry keeping only the ids that pass the check (reconciliation). */
    public void retainAndAdd(java.util.function.Predicate<Integer> keep, Set<Integer> extra) throws IOException {
        LOCAL.lock();
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
             FileLock ignored = ch.lock()) {
            Set<Integer> ids = parse(readAll(ch));
            ids.removeIf(id -> !keep.test(id));
            ids.addAll(extra);
            StringBuilder sb = new StringBuilder();
            for (int id : ids) sb.append(id).append('\n');
            ch.truncate(0);
            ch.position(0);
            ch.write(ByteBuffer.wrap(sb.toString().getBytes(StandardCharsets.UTF_8)));
            ch.force(false);
        } finally {
            LOCAL.unlock();
        }
    }

    private static String readAll(FileChannel ch) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate((int) ch.size());
        ch.position(0);
        while (buf.hasRemaining() && ch.read(buf) > 0) { }
        return new String(buf.array(), 0, buf.position(), StandardCharsets.UTF_8);
    }

    /** A last line without a newline is ignored: it would be an interrupted write. */
    static Set<Integer> parse(String text) {
        Set<Integer> ids = new TreeSet<>();
        int lastNl = text.lastIndexOf('\n');
        if (lastNl < 0) return ids;
        for (String line : text.substring(0, lastNl).split("\n")) {
            if (!line.isBlank()) ids.add(Integer.parseInt(line.trim()));
        }
        return ids;
    }
}
