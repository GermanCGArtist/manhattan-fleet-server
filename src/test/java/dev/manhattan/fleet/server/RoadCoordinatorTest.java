package dev.manhattan.fleet.server;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.nio.file.Files;
import java.nio.file.Path;

/** Offline tests for {@link RoadCoordinator}: edits, the server-wins rule, damage reports, persistence. */
final class RoadCoordinatorTest {
    private static int passed;

    private RoadCoordinatorTest() {}

    static int runAll() throws Exception {
        passed = 0;
        testUpsertDeleteAndRevision();
        testOlderRoadLoses();
        testReportDegradesSegment();
        testDamageReportKeepsSegmentOpen();
        testPersistenceAndCorruptFile();
        System.out.println("RoadCoordinatorTest: " + passed + " tests passed.");
        return passed;
    }

    private static JsonObject road(String id, long updated) {
        return JsonParser.parseString("{\"id\":\"" + id + "\",\"name\":\"A1\",\"roadClass\":\"AUTOBAHN\",\"updatedMs\":" + updated
                + ",\"carriageways\":[{\"id\":\"" + id + "/0\",\"oneWay\":true,"
                + "\"vertices\":[{\"x\":0,\"y\":64,\"z\":0},{\"x\":100,\"y\":64,\"z\":0}],"
                + "\"segments\":[{\"width\":3,\"headroom\":3,\"status\":\"OPEN\"}]}]}").getAsJsonObject();
    }

    private static JsonObject edit(String op, JsonObject data) {
        JsonObject o = new JsonObject();
        o.addProperty("op", op);
        o.add("data", data);
        return o;
    }

    private static void testUpsertDeleteAndRevision() {
        RoadCoordinator rc = new RoadCoordinator();
        check(rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, road("r-1", 10))), "upsert accepted");
        check(rc.roadCount() == 1 && rc.revision() == 1, "one road, revision 1");
        JsonObject junction = JsonParser.parseString("{\"id\":\"j-1\",\"members\":[{\"carriageway\":\"r-1/0\",\"vertex\":1},{\"carriageway\":\"r-2/0\",\"vertex\":0}]}").getAsJsonObject();
        check(rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_JUNCTION, junction)), "junction accepted");
        JsonObject del = new JsonObject();
        del.addProperty("id", "r-1");
        check(rc.applyEdit(edit(RoadCoordinator.OP_DELETE_ROAD, del)), "delete accepted");
        JsonObject db = rc.syncBody().getAsJsonObject("db");
        check(db.getAsJsonArray("roads").isEmpty(), "road gone");
        check(db.getAsJsonArray("junctions").isEmpty(), "junction of a deleted road gone");
        check(!rc.applyEdit(edit(RoadCoordinator.OP_DELETE_ROAD, del)), "deleting twice changes nothing");
        check(!rc.applyEdit(edit("nonsense", del)), "unknown op ignored");
        passed++;
    }

    private static void testOlderRoadLoses() {
        RoadCoordinator rc = new RoadCoordinator();
        rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, road("r-1", 200)));
        JsonObject older = road("r-1", 100);
        older.addProperty("name", "OLD");
        check(!rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, older)), "older edit refused");
        JsonObject newer = road("r-1", 300);
        newer.addProperty("name", "A9");
        check(rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, newer)), "newer edit accepted");
        String name = rc.syncBody().getAsJsonObject("db").getAsJsonArray("roads").get(0).getAsJsonObject().get("name").getAsString();
        check(name.equals("A9"), "newer name kept");
        passed++;
    }

    private static void testReportDegradesSegment() {
        RoadCoordinator rc = new RoadCoordinator();
        rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, road("r-1", 10)));
        JsonObject rep = JsonParser.parseString("{\"id\":\"rep-1\",\"road\":\"r-1\",\"carriageway\":\"r-1/0\",\"segment\":0,\"reason\":\"hole\"}").getAsJsonObject();
        check(rc.applyReport(rep, "Bot1"), "report accepted");
        check(!rc.applyReport(rep, "Bot1"), "resent report ignored");
        JsonObject db = rc.syncBody().getAsJsonObject("db");
        JsonObject seg = db.getAsJsonArray("roads").get(0).getAsJsonObject().getAsJsonArray("carriageways").get(0)
                .getAsJsonObject().getAsJsonArray("segments").get(0).getAsJsonObject();
        check("DEGRADED".equals(seg.get("status").getAsString()), "segment degraded");
        check(rc.reportCount() == 1, "report kept");
        JsonObject clear = new JsonObject();
        clear.addProperty("id", "rep-1");
        check(rc.applyEdit(edit(RoadCoordinator.OP_CLEAR_REPORT, clear)) && rc.reportCount() == 0, "report cleared");
        passed++;
    }

    private static void testDamageReportKeepsSegmentOpen() {
        RoadCoordinator rc = new RoadCoordinator();
        rc.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, road("r-1", 10)));
        JsonObject rep = JsonParser.parseString("{\"id\":\"rep-2\",\"kind\":\"damage\",\"road\":\"r-1\",\"carriageway\":\"r-1/0\",\"segment\":0,\"reason\":\"hole in the floor\"}").getAsJsonObject();
        check(rc.applyReport(rep, "Bot1"), "damage report accepted");
        JsonObject seg = rc.syncBody().getAsJsonObject("db").getAsJsonArray("roads").get(0).getAsJsonObject().getAsJsonArray("carriageways").get(0)
                .getAsJsonObject().getAsJsonArray("segments").get(0).getAsJsonObject();
        check(!seg.has("status") || !"DEGRADED".equals(seg.get("status").getAsString()), "damaged segment stays open");
        check("hole in the floor".equals(seg.get("damage").getAsString()), "damage noted");
        passed++;
    }

    private static void testPersistenceAndCorruptFile() throws Exception {
        Path dir = Files.createTempDirectory("fleet-roads-");
        try {
            Path file = dir.resolve("manhattan-roads.json");
            RoadCoordinator a = new RoadCoordinator();
            a.load(file);
            a.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, road("r-1", 10)));
            a.applyEdit(edit(RoadCoordinator.OP_UPSERT_ROAD, road("r-2", 10)));
            a.close();
            RoadCoordinator b = new RoadCoordinator();
            b.load(file);
            check(b.roadCount() == 2 && b.revision() == 2, "restart keeps roads and revision");
            b.close();
            Files.writeString(file, "{ not json");
            RoadCoordinator c = new RoadCoordinator();
            c.load(file);
            check(c.roadCount() >= 1, "unreadable file: the .bak is used");
            boolean aside;
            try (var s = Files.list(dir)) {
                aside = s.anyMatch(p -> p.getFileName().toString().contains(".corrupt-"));
            }
            check(aside, "unreadable file moved aside");
            c.close();
        } finally {
            FleetReliabilityTest.deleteTree(dir);
        }
        passed++;
    }

    @SuppressWarnings("unused")
    private static JsonArray arr(JsonObject o, String k) {
        return o.getAsJsonArray(k);
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("RoadCoordinatorTest failed: " + msg);
    }
}
