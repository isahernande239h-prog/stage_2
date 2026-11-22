package es.ulpgc.bigdata.searchengine.indexing;

import com.google.gson.reflect.TypeToken;
import es.ulpgc.bigdata.searchengine.commons.web.Server;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Rebuild state, shared by all the Indexing replicas:
 * datamarts/rebuild.lock (who is running it) and datamarts/rebuild_status.json (how it's going).
 */
public class RebuildTracker {
    private final Path lock;
    private final Path statusFile;

    public RebuildTracker(Path dataDir) throws IOException {
        Path dir = dataDir.resolve("datamarts");
        Files.createDirectories(dir);
        this.lock = dir.resolve("rebuild.lock");
        this.statusFile = dir.resolve("rebuild_status.json");
        clearDeadLock();
    }

    /** If the process holding the lock no longer exists (it crashed halfway), the lock is released. */
    private void clearDeadLock() throws IOException {
        if (!Files.exists(lock)) return;
        try {
            long pid = Long.parseLong(Files.readString(lock).trim());
            if (ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false)) return;
        } catch (NumberFormatException ignored) {
            // weird content: treat it as abandoned
        }
        Files.deleteIfExists(lock);
        Map<String, Object> status = read();
        if ("running".equals(status.get("state"))) {
            status.put("state", "failed");
            status.put("error", "the process running the rebuild stopped");
            write(status);
        }
    }

    public boolean tryStart() throws IOException {
        clearDeadLock();
        try {
            Files.writeString(lock, String.valueOf(ProcessHandle.current().pid()), StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE);
        } catch (FileAlreadyExistsException e) {
            return false;
        }
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("state", "running");
        status.put("started_at", Instant.now().toString());
        write(status);
        return true;
    }

    public void finish(int books, double seconds, long version) throws IOException {
        Map<String, Object> status = read();
        status.put("state", "completed");
        status.put("finished_at", Instant.now().toString());
        status.put("books_processed", books);
        status.put("elapsed_time", String.format(java.util.Locale.ROOT, "%.1fs", seconds));
        status.put("version", version);
        write(status);
        Files.deleteIfExists(lock);
    }

    public void fail(String error) {
        try {
            Map<String, Object> status = read();
            status.put("state", "failed");
            status.put("finished_at", Instant.now().toString());
            status.put("error", error);
            write(status);
            Files.deleteIfExists(lock);
        } catch (IOException ignored) {
            // not much else we can do
        }
    }

    public Map<String, Object> read() throws IOException {
        if (!Files.exists(statusFile)) {
            Map<String, Object> idle = new LinkedHashMap<>();
            idle.put("state", "idle");
            return idle;
        }
        return Server.GSON.fromJson(Files.readString(statusFile, StandardCharsets.UTF_8),
                new TypeToken<LinkedHashMap<String, Object>>() {}.getType());
    }

    private void write(Map<String, Object> status) throws IOException {
        Path tmp = statusFile.resolveSibling("rebuild_status.json.tmp");
        Files.writeString(tmp, Server.GSON.toJson(status), StandardCharsets.UTF_8);
        Files.move(tmp, statusFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
}
