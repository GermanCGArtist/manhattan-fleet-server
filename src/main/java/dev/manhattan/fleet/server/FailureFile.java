package dev.manhattan.fleet.server;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import dev.manhattan.fleet.server.FleetModels.Attempt;
import dev.manhattan.fleet.server.FleetModels.ChunkEntry;
import dev.manhattan.fleet.server.FleetModels.FleetJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * {@code world/data/manhattan-fleet-failures.jsonl}: one line per chunk attempt that did not end DONE (handed back,
 * failed, lease expired), with the bot's context. Unlike the state file it only grows, so a failure can still be
 * looked at after "retry failed", "clear finished" or a log rotation. At {@link #MAX_BYTES} it moves to {@code .1}.
 */
final class FailureFile implements FleetManager.FailureSink {
    private static final Logger LOG = LoggerFactory.getLogger("manhattan-fleet");
    static final long MAX_BYTES = 16L * 1024 * 1024;
    private static final Gson GSON = new Gson();

    private final Path path;
    private boolean warned;

    FailureFile(Path path) {
        this.path = path;
    }

    Path path() {
        return path;
    }

    @Override
    public void onFailure(FleetJob job, ChunkEntry chunk, Attempt attempt) {
        append(line(job, chunk, attempt));
    }

    static String line(FleetJob job, ChunkEntry chunk, Attempt attempt) {
        JsonObject o = new JsonObject();
        o.addProperty("ts", attempt.endMs);
        o.addProperty("jobId", job.jobId);
        o.addProperty("project", job.projectName == null ? "" : job.projectName);
        o.addProperty("chunk", chunk.chunkKey);
        o.addProperty("state", chunk.state == null ? "" : chunk.state.name());
        o.addProperty("tries", chunk.tries);
        o.add("attempt", GSON.toJsonTree(attempt));
        return GSON.toJson(o);
    }

    synchronized void append(String line) {
        try {
            Files.createDirectories(path.getParent());
            if (Files.exists(path) && Files.size(path) > MAX_BYTES) {
                Files.move(path, path.resolveSibling(path.getFileName() + ".1"), StandardCopyOption.REPLACE_EXISTING);
            }
            Files.writeString(path, line + "\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            if (!warned) {
                warned = true;
                LOG.warn("[Fleet] Could not write {}: {}", path, e.toString());
            }
        }
    }
}
