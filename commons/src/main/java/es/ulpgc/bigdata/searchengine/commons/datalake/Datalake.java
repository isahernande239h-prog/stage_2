package es.ulpgc.bigdata.searchengine.commons.datalake;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * Datalake with the "range" layout chosen in stage 1: datalake/001000/1342.header.txt and 1342.body.txt.
 * The path only depends on the id, so ingesting a book again overwrites the same files.
 */
public class Datalake {
    public static final Duration STALE_LOCK = Duration.ofMinutes(10);

    private final Path root;
    private final Path locks;

    public Datalake(Path dataDir) {
        this.root = dataDir.resolve("datalake");
        this.locks = root.resolve(".locks");
        try {
            Files.createDirectories(locks);
        } catch (IOException e) {
            throw new IllegalStateException("cannot create " + locks, e);
        }
    }

    public Path root() {
        return root;
    }

    public static String bucket(int bookId) {
        return String.format("%06d", bookId / 1000 * 1000);
    }

    public Path headerPath(int bookId) {
        return root.resolve(bucket(bookId)).resolve(bookId + ".header.txt");
    }

    public Path bodyPath(int bookId) {
        return root.resolve(bucket(bookId)).resolve(bookId + ".body.txt");
    }

    /** Path returned by the API, relative to the data folder. */
    public static String publicPath(int bookId) {
        return "datalake/" + bucket(bookId) + "/" + bookId;
    }

    public boolean isComplete(int bookId) {
        return Files.isRegularFile(headerPath(bookId)) && Files.isRegularFile(bodyPath(bookId));
    }

    /** Writes both files as .tmp and renames them. The book is only complete at the end. */
    public void write(int bookId, String header, String body) throws IOException {
        Path headerPath = headerPath(bookId), bodyPath = bodyPath(bookId);
        Files.createDirectories(headerPath.getParent());
        Path bodyTmp = bodyPath.resolveSibling(bodyPath.getFileName() + ".tmp");
        Path headerTmp = headerPath.resolveSibling(headerPath.getFileName() + ".tmp");
        Files.write(bodyTmp, body.getBytes(StandardCharsets.UTF_8));
        Files.write(headerTmp, header.getBytes(StandardCharsets.UTF_8));
        Files.move(bodyTmp, bodyPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        Files.move(headerTmp, headerPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    public String readHeader(int bookId) throws IOException {
        return Files.readString(headerPath(bookId), StandardCharsets.UTF_8);
    }

    public String readBody(int bookId) throws IOException {
        return Files.readString(bodyPath(bookId), StandardCharsets.UTF_8);
    }

    // ---------------- per-book lock (between processes) ----------------

    /**
     * Tries to take the book by creating datalake/.locks/<id>.lock with CREATE_NEW, which the OS
     * does atomically: if two replicas try at the same time, only one of them gets it.
     */
    public Optional<BookLock> tryLock(int bookId) throws IOException {
        Path lock = locks.resolve(bookId + ".lock");
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                Files.writeString(lock, ProcessHandle.current().pid() + " " + Instant.now(),
                        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                return Optional.of(new BookLock(lock));
            } catch (FileAlreadyExistsException e) {
                if (!isStale(lock)) return Optional.empty();
                Files.deleteIfExists(lock); // left by a process that died
            }
        }
        return Optional.empty();
    }

    public boolean isLocked(int bookId) {
        Path lock = locks.resolve(bookId + ".lock");
        return Files.exists(lock) && !isStale(lock);
    }

    private static boolean isStale(Path lock) {
        try {
            Instant modified = Files.getLastModifiedTime(lock).toInstant();
            return modified.isBefore(Instant.now().minus(STALE_LOCK));
        } catch (IOException e) {
            return false; // it's gone already: nothing to break
        }
    }

    public static final class BookLock implements AutoCloseable {
        private final Path file;

        BookLock(Path file) {
            this.file = file;
        }

        @Override
        public void close() throws IOException {
            Files.deleteIfExists(file);
        }
    }

    // ---------------- scan and cleanup ----------------

    /** Ids that have both files. */
    public Set<Integer> completeBooks() throws IOException {
        Set<Integer> ids = new TreeSet<>();
        scan((id, kinds) -> {
            if (kinds.size() == 2) ids.add(id);
        }, path -> {});
        return ids;
    }

    /**
     * Deletes the .tmp files and the loose halves left by an interrupted write, except for books
     * that another process has locked right now. Returns how many files it deleted.
     */
    public int removeLeftovers() throws IOException {
        int[] removed = {0};
        scan((id, kinds) -> {
            if (kinds.size() == 1 && !isLocked(id)) {
                for (Path p : kinds.values()) removed[0] += Files.deleteIfExists(p) ? 1 : 0;
            }
        }, tmp -> {
            String name = tmp.getFileName().toString();
            int id = Integer.parseInt(name.substring(0, name.indexOf('.')));
            if (!isLocked(id)) removed[0] += Files.deleteIfExists(tmp) ? 1 : 0;
        });
        return removed[0];
    }

    private interface BookVisitor {
        void visit(int id, Map<String, Path> kinds) throws IOException;
    }

    private interface TmpVisitor {
        void visit(Path tmp) throws IOException;
    }

    private void scan(BookVisitor books, TmpVisitor temps) throws IOException {
        if (!Files.isDirectory(root)) return;
        try (DirectoryStream<Path> buckets = Files.newDirectoryStream(root)) {
            for (Path bucket : buckets) {
                if (!Files.isDirectory(bucket) || bucket.getFileName().toString().startsWith(".")) continue;
                Map<Integer, Map<String, Path>> found = new HashMap<>();
                try (DirectoryStream<Path> files = Files.newDirectoryStream(bucket)) {
                    for (Path file : files) {
                        String name = file.getFileName().toString();
                        if (name.endsWith(".tmp")) {
                            temps.visit(file);
                            continue;
                        }
                        String[] parts = name.split("\\.");
                        if (parts.length == 3 && parts[0].matches("\\d+") && parts[2].equals("txt")
                                && (parts[1].equals("header") || parts[1].equals("body"))) {
                            found.computeIfAbsent(Integer.parseInt(parts[0]), k -> new HashMap<>()).put(parts[1], file);
                        }
                    }
                }
                for (Map.Entry<Integer, Map<String, Path>> e : found.entrySet()) books.visit(e.getKey(), e.getValue());
            }
        }
    }
}
