package dev.manhattan.fleet.server;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import dev.manhattan.fleet.wire.FleetWire;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * The fleet's copy of the Harlem road database (Manhattan's road engine). The server does not route; it keeps the
 * document, applies edits and damage reports, raises the revision and hands the whole document to every bot.
 *
 * <p>The document is Manhattan's {@code dev.harlem.model.RoadDb} as JSON: {@code roads}, {@code junctions},
 * {@code links}, {@code reports}, each an array of objects with an {@code id}. It is stored in
 * {@code <world>/data/manhattan-roads.json} like the fleet state: written atomically by a background thread, the
 * previous good file kept as {@code .bak}, an unreadable file moved aside to {@code .corrupt-<time>}.
 *
 * <p>Conflicts: an upsert of a road older ({@code updatedMs}) than the server's copy is ignored, so the server wins.
 */
public final class RoadCoordinator {
    private static final Logger LOG = LoggerFactory.getLogger("ManhattanFleetServer");
    private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

    public static final String OP_UPSERT_ROAD = "upsert_road";
    public static final String OP_DELETE_ROAD = "delete_road";
    public static final String OP_UPSERT_JUNCTION = "upsert_junction";
    public static final String OP_DELETE_JUNCTION = "delete_junction";
    public static final String OP_UPSERT_LINK = "upsert_link";
    public static final String OP_DELETE_LINK = "delete_link";
    public static final String OP_CLEAR_REPORT = "clear_report";

    private JsonObject db = empty();
    private Path file;
    private ExecutorService writer;

    private static JsonObject empty() {
        JsonObject o = new JsonObject();
        o.addProperty("schema", 1);
        o.addProperty("revision", 0L);
        o.add("roads", new JsonArray());
        o.add("junctions", new JsonArray());
        o.add("links", new JsonArray());
        o.add("reports", new JsonArray());
        return o;
    }

    // ------------------------------------------------------------------ persistence

    /** Loads {@code file} (or its {@code .bak}); without a usable file the database starts empty. */
    public synchronized String load(Path file) {
        this.file = file;
        if (writer == null) {
            writer = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "manhattan-roads-writer");
                t.setDaemon(true);
                return t;
            });
        }
        for (Path p : new Path[]{file, bak()}) {
            if (!Files.exists(p)) continue;
            try {
                JsonObject o = JsonParser.parseString(Files.readString(p, StandardCharsets.UTF_8)).getAsJsonObject();
                db = normalize(o);
                return "Roads loaded from " + p.getFileName() + " (" + array("roads").size() + " roads, revision " + revision() + ")";
            } catch (Exception e) {
                Path aside = moveAside(p);
                LOG.error("[Fleet] Road database {} is unreadable ({}); moved to {}", p, e.toString(), aside.getFileName());
            }
        }
        db = empty();
        return "No road database yet";
    }

    private Path bak() {
        return file.resolveSibling(file.getFileName() + ".bak");
    }

    private static Path moveAside(Path p) {
        Path aside = p.resolveSibling(p.getFileName() + ".corrupt-" + System.currentTimeMillis());
        try {
            Files.move(p, aside);
            return aside;
        } catch (IOException e) {
            return p;
        }
    }

    private void saveAsync() {
        if (file == null || writer == null) return;
        String json = GSON.toJson(db);
        Path target = file;
        writer.execute(() -> {
            try {
                Files.createDirectories(target.getParent());
                if (Files.exists(target)) Files.copy(target, bak(), StandardCopyOption.REPLACE_EXISTING);
                Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
                Files.writeString(tmp, json, StandardCharsets.UTF_8);
                try {
                    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (IOException atomicUnsupported) {
                    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException e) {
                LOG.error("[Fleet] Could not write {}: {}", target, e.toString());
            }
        });
    }

    /** Waits for pending writes (server stop, tests). */
    public synchronized void close() {
        if (writer == null) return;
        writer.shutdown();
        try {
            writer.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        writer = null;
    }

    // ------------------------------------------------------------------ the document

    public synchronized long revision() {
        return db.has("revision") ? db.get("revision").getAsLong() : 0L;
    }

    /** The {@link FleetWire#ROAD_SYNC} body: {"revision", "db"}. */
    public synchronized JsonObject syncBody() {
        JsonObject o = new JsonObject();
        o.addProperty("revision", revision());
        o.add("db", db.deepCopy());
        return o;
    }

    private JsonArray array(String name) {
        if (!db.has(name) || !db.get(name).isJsonArray()) db.add(name, new JsonArray());
        return db.getAsJsonArray(name);
    }

    private static JsonObject normalize(JsonObject o) {
        JsonObject base = empty();
        for (var e : o.entrySet()) base.add(e.getKey(), e.getValue());
        for (String name : new String[]{"roads", "junctions", "links", "reports"}) {
            if (!base.get(name).isJsonArray()) base.add(name, new JsonArray());
        }
        base.remove("unsynced");
        base.remove("pendingDeletes");
        base.remove("pendingOps");
        return base;
    }

    private static String id(JsonElement e) {
        return e != null && e.isJsonObject() && e.getAsJsonObject().has("id") ? e.getAsJsonObject().get("id").getAsString() : null;
    }

    private static int indexOf(JsonArray arr, String id) {
        for (int i = 0; i < arr.size(); i++) if (id.equals(id(arr.get(i)))) return i;
        return -1;
    }

    private void bump() {
        db.addProperty("revision", revision() + 1);
        saveAsync();
    }

    /**
     * Applies one {@link FleetWire#ROAD_EDIT}. Returns true when the database changed (then broadcast a sync).
     */
    public synchronized boolean applyEdit(JsonObject body) {
        if (body == null || !body.has("op")) return false;
        String op = body.get("op").getAsString();
        JsonObject data = body.has("data") && body.get("data").isJsonObject() ? body.getAsJsonObject("data") : new JsonObject();
        String id = id(data);
        if (id == null || id.isBlank()) return false;
        boolean changed = switch (op) {
            case OP_UPSERT_ROAD -> upsertRoad(data);
            case OP_DELETE_ROAD -> deleteRoad(id);
            case OP_UPSERT_JUNCTION -> upsert(array("junctions"), data);
            case OP_DELETE_JUNCTION -> remove(array("junctions"), id);
            case OP_UPSERT_LINK -> upsert(array("links"), data);
            case OP_DELETE_LINK -> remove(array("links"), id);
            case OP_CLEAR_REPORT -> clearReport(id);
            default -> false;
        };
        if (changed) bump();
        return changed;
    }

    private boolean upsertRoad(JsonObject road) {
        JsonArray roads = array("roads");
        int i = indexOf(roads, id(road));
        if (i >= 0) {
            long theirs = updated(roads.get(i).getAsJsonObject());
            if (updated(road) < theirs) return false;   // older than what the server has: the server wins
            roads.set(i, road.deepCopy());
        } else {
            roads.add(road.deepCopy());
        }
        return true;
    }

    private static long updated(JsonObject o) {
        return o.has("updatedMs") ? o.get("updatedMs").getAsLong() : 0L;
    }

    private boolean deleteRoad(String id) {
        JsonArray roads = array("roads");
        int i = indexOf(roads, id);
        if (i < 0) return false;
        roads.remove(i);
        String prefix = id + "/";
        JsonArray junctions = array("junctions");
        for (int j = junctions.size() - 1; j >= 0; j--) {
            JsonObject jo = junctions.get(j).getAsJsonObject();
            JsonArray members = jo.has("members") ? jo.getAsJsonArray("members") : new JsonArray();
            for (int m = members.size() - 1; m >= 0; m--) {
                JsonObject mo = members.get(m).getAsJsonObject();
                if (mo.has("carriageway") && mo.get("carriageway").getAsString().startsWith(prefix)) members.remove(m);
            }
            if (members.size() < 2) junctions.remove(j);
        }
        JsonArray links = array("links");
        for (int l = links.size() - 1; l >= 0; l--) {
            JsonObject lo = links.get(l).getAsJsonObject();
            if (refersTo(lo, "from", prefix) || refersTo(lo, "to", prefix)) links.remove(l);
        }
        JsonArray reports = array("reports");
        for (int r = reports.size() - 1; r >= 0; r--) {
            JsonObject ro = reports.get(r).getAsJsonObject();
            if (ro.has("road") && id.equals(ro.get("road").getAsString())) reports.remove(r);
        }
        return true;
    }

    private static boolean refersTo(JsonObject link, String end, String prefix) {
        if (!link.has(end) || !link.get(end).isJsonObject()) return false;
        JsonObject ref = link.getAsJsonObject(end);
        return ref.has("carriageway") && ref.get("carriageway").getAsString().startsWith(prefix);
    }

    private static boolean upsert(JsonArray arr, JsonObject item) {
        int i = indexOf(arr, id(item));
        if (i >= 0) arr.set(i, item.deepCopy());
        else arr.add(item.deepCopy());
        return true;
    }

    private static boolean remove(JsonArray arr, String id) {
        int i = indexOf(arr, id);
        if (i < 0) return false;
        arr.remove(i);
        return true;
    }

    private boolean clearReport(String reportId) {
        return remove(array("reports"), reportId);
    }

    /**
     * Applies one {@link FleetWire#ROAD_REPORT}: keeps the report (at most {@link FleetWire#MAX_ROAD_REPORTS}) and
     * marks the segment DEGRADED. Returns true when the database changed.
     */
    public synchronized boolean applyReport(JsonObject report, String botName) {
        if (report == null || id(report) == null) return false;
        JsonArray reports = array("reports");
        if (indexOf(reports, id(report)) >= 0) return false;   // a resent report
        JsonObject rep = report.deepCopy();
        if (botName != null && !botName.isBlank()) rep.addProperty("bot", botName);
        reports.add(rep);
        while (reports.size() > FleetWire.MAX_ROAD_REPORTS) reports.remove(0);
        String roadId = rep.has("road") ? rep.get("road").getAsString() : "";
        String cwId = rep.has("carriageway") ? rep.get("carriageway").getAsString() : "";
        int seg = rep.has("segment") ? rep.get("segment").getAsInt() : -1;
        JsonArray roads = array("roads");
        int ri = indexOf(roads, roadId);
        if (ri >= 0 && seg >= 0) {
            JsonObject road = roads.get(ri).getAsJsonObject();
            JsonArray cws = road.has("carriageways") ? road.getAsJsonArray("carriageways") : new JsonArray();
            int ci = indexOf(cws, cwId);
            if (ci >= 0) {
                JsonObject cw = cws.get(ci).getAsJsonObject();
                JsonArray segs = cw.has("segments") ? cw.getAsJsonArray("segments") : new JsonArray();
                if (seg < segs.size()) {
                    JsonObject s = segs.get(seg).getAsJsonObject();
                    String reason = rep.has("reason") ? rep.get("reason").getAsString() : "";
                    boolean damage = rep.has("kind") && "damage".equals(rep.get("kind").getAsString());
                    if (damage) {
                        s.addProperty("damage", reason.isEmpty() ? "damaged" : reason);   // stays open, costs more
                    } else {
                        s.addProperty("status", "DEGRADED");
                        if (!reason.isEmpty()) s.addProperty("note", reason);
                    }
                }
            }
        }
        bump();
        return true;
    }

    /** For tests and the status command. */
    public synchronized int roadCount() {
        return array("roads").size();
    }

    public synchronized int reportCount() {
        return array("reports").size();
    }
}
