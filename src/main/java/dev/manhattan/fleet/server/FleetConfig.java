package dev.manhattan.fleet.server;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/**
 * Server-side configuration stored in {@code config/manhattan-fleet.json}.
 */
public final class FleetConfig {
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

    public List<String> editors = new ArrayList<>();
    public int leaseTtlSeconds = 30;
    public int rejoinGraceSeconds = 60;
    public int spatialBufferChunks = 1;
    /**
     * Maximum Y-bands below the highest unfinished band that terraced lookahead may descend
     * (0 = unlimited, bounded only by the 1-band-per-neighbor terrace rule; 1 = legacy 1-layer cap).
     */
    public int maxLookaheadBands = 0;
    public int chestLockTtlSeconds = 30;
    public int sleepTimeoutSeconds = 60;
    public int maxChunkRetries = 3;
    public int deferCooldownSeconds = 10;
    /** A chunk handed back because the base ran out of materials waits this long: the chests have to be refilled. */
    public int supplyCooldownSeconds = 300;
    /** A chunk whose only leftovers touch water, unchanged since the last look, waits this long before the next one. */
    public int wetCooldownSeconds = 1800;
    public int recordingFailureCooldownSeconds = 60;
    /** Offers the optional Westside companion (shift-to-grid, recipe list) to Manhattan clients. */
    public boolean westsideEnabled = true;

    public void ensureInitialized() {
        if (editors == null) editors = new ArrayList<>();
        if (leaseTtlSeconds < 5) leaseTtlSeconds = 30;
        if (rejoinGraceSeconds < 0) rejoinGraceSeconds = 60;
        if (spatialBufferChunks < 0) spatialBufferChunks = 0;
        if (maxLookaheadBands < 0) maxLookaheadBands = 0;
        if (chestLockTtlSeconds < 5) chestLockTtlSeconds = 30;
        if (sleepTimeoutSeconds < 15) sleepTimeoutSeconds = 60;
        if (maxChunkRetries < 1) maxChunkRetries = 3;
        if (deferCooldownSeconds < 0) deferCooldownSeconds = 0;
        if (supplyCooldownSeconds < 0) supplyCooldownSeconds = 0;
        if (wetCooldownSeconds < 0) wetCooldownSeconds = 0;
        if (recordingFailureCooldownSeconds < 5) recordingFailureCooldownSeconds = 60;
    }

    public boolean isEditorWhitelisted(UUID uuid, String name) {
        if (editors == null || editors.isEmpty()) return false;
        String uuidStr = uuid != null ? uuid.toString().toLowerCase(Locale.ROOT) : "";
        String nameLower = name != null ? name.toLowerCase(Locale.ROOT) : "";
        for (String entry : editors) {
            if (entry == null || entry.isBlank()) continue;
            String trimmed = entry.trim().toLowerCase(Locale.ROOT);
            if (trimmed.equals(uuidStr) || trimmed.equals(nameLower)) {
                return true;
            }
        }
        return false;
    }

    public static FleetConfig loadOrCreate(Path path) {
        if (Files.exists(path)) {
            try {
                String json = Files.readString(path, StandardCharsets.UTF_8);
                FleetConfig cfg = GSON.fromJson(json, FleetConfig.class);
                if (cfg != null) {
                    cfg.ensureInitialized();
                    return cfg;
                }
            } catch (Exception ignored) {
                // Fall back to defaults below.
            }
        }
        FleetConfig cfg = new FleetConfig();
        cfg.ensureInitialized();
        save(path, cfg);
        return cfg;
    }

    public static void save(Path path, FleetConfig cfg) {
        try {
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
            Files.writeString(tmp, GSON.toJson(cfg), StandardCharsets.UTF_8);
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            try {
                Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
                Files.writeString(tmp, GSON.toJson(cfg), StandardCharsets.UTF_8);
                Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException ignored) {
            }
        }
    }
}
