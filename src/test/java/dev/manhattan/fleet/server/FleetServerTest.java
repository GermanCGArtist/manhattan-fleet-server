package dev.manhattan.fleet.server;

import dev.manhattan.fleet.server.FleetModels.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Offline unit tests for {@link FleetManager}, {@link SleepCoordinator}, {@link ChestCoordinator},
 * and {@link FleetStore}. Run via {@code ./gradlew fleetTest}.
 */
public final class FleetServerTest {
    private static int passed = 0;

    public static void main(String[] args) throws Exception {
        testExplicitAndAutoPoolAssignment();
        testSpatialBufferAndRelaxation();
        testRejoinGraceInheritanceAndExpiry();
        testGracePreemptionWhenLastChunk();
        testBedPoolAssignment();
        testBedPoolBeatsStaleLocalBed();
        testPersistenceRoundTrip();
        testSleepCoordinatorNearestAndFailover();
        testChestCoordinatorLocksAndSync();
        testTaskOrderAndTopDownYBandGating();
        testDeferredPriorityCooldownAndMaxRetries();
        testOneLayerLookaheadWhenTopBandClaimed();
        testTerracedLookaheadAndDepthCap();
        testPhaseSpilloverAndExplicitBarriers();
        testIdleReasonAccuracyAndRefresh();
        testWorkerStopHoldReassignAndJobCancel();
        testDynamicScalingPoolJob();
        testDynamicScalingExplicitJob();
        testRetryFailedChunksAndReasons();
        passed += FleetQueueTest.runAll();
        passed += FleetReliabilityTest.runAll();
        passed += RecordingCoordinatorTest.runAll();
        passed += WestsideTest.runAll();
        passed += RoadCoordinatorTest.runAll();
        passed += FleetDesyncTest.runAll();
        System.out.println("FleetServerTest: ALL " + passed + " tests passed.");
    }

    private static void testExplicitAndAutoPoolAssignment() {
        AtomicLong clock = new AtomicLong(1_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);

        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of("quarry"), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of("lumber"), null, "minecraft:overworld", 10, 64, 10);
        fm.registerBot("u3", "Bot3", ClientMode.WORKER, List.of("quarry"), null, "minecraft:overworld", 2000, 64, 2000);
        fm.registerBot("u4", "Editor1", ClientMode.EDITOR, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy poolPolicy = new AssignmentPolicy();
        poolPolicy.mode = AssignmentMode.AUTO_POOL;
        poolPolicy.poolTag = "quarry";
        poolPolicy.maxBots = 2;
        poolPolicy.maxDistance = 500;

        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("t_001/0,0", 0, 0, 16, 16),
                new ChunkSpec("t_001/64,0", 2, 0, 80, 16)
        );
        fm.submitJob("proj_quarry", "Quarry", "{\"id\":\"proj_quarry\"}", "minecraft:overworld",
                poolPolicy, chunks, List.of(), "Editor1");

        // Editor cannot claim work.
        assertTrue(fm.claimWork("u4", "minecraft:overworld", 0, 64, 0, null).idle, "Editor must stay idle");
        // Bot2 lacks "quarry" tag.
        assertTrue(fm.claimWork("u2", "minecraft:overworld", 10, 64, 10, null).idle, "Wrong tag must not claim");
        // Bot3 is > 500 blocks away.
        assertTrue(fm.claimWork("u3", "minecraft:overworld", 2000, 64, 2000, null).idle, "Too far must not claim");
        // Bot1 matches tag + distance.
        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(!g1.idle && "t_001/0,0".equals(g1.chunkKey), "Bot1 should claim nearest chunk");
        assertTrue(g1.projectJson != null, "First grant must include projectJson");

        // Explicit job for Bot2 only.
        AssignmentPolicy explicit = new AssignmentPolicy();
        explicit.mode = AssignmentMode.EXPLICIT;
        explicit.explicitBots = List.of("Bot2");
        fm.submitJob("proj_wood", "Forest", "{\"id\":\"proj_wood\"}", "minecraft:overworld",
                explicit, List.of(new ChunkSpec("t_001/10,10", 0, 0, 10, 10)), List.of(), "Editor1");

        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 10, 64, 10, null);
        assertTrue(!g2.idle && "proj_wood".equals(g2.projectId), "Bot2 should claim explicit wood job");
        passed++;
    }

    private static void testSpatialBufferAndRelaxation() {
        AtomicLong clock = new AtomicLong(2_000_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.spatialBufferChunks = 1;
        FleetManager fm = new FleetManager(cfg, clock::get);

        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("c0", 0, 0, 0, 0),
                new ChunkSpec("c1", 1, 0, 32, 0),   // adjacent to c0
                new ChunkSpec("c2", 2, 0, 64, 0)    // separated from c0 by 1 chunk
        );
        fm.submitJob("p1", "Dig", "{}", "minecraft:overworld", p, chunks, List.of(), "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("c0".equals(g1.chunkKey), "Bot1 takes c0");

        // Bot2 is closer to c1, but c1 is within 1-chunk buffer of c0 -> must pick c2!
        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 20, 64, 0, null);
        assertTrue("c2".equals(g2.chunkKey), "Bot2 must respect 1-chunk spatial buffer and pick c2");

        // When Bot2 finishes c2 and only c1 remains, spatial buffer relaxes so c1 is claimed.
        fm.reportChunk("u2", g2.jobId, "c2", ChunkState.DONE, "");
        WorkGrant g3 = fm.claimWork("u2", "minecraft:overworld", 32, 64, 0, g2.projectHash);
        assertTrue("c1".equals(g3.chunkKey), "Spatial buffer must relax for final remaining chunk");
        assertTrue(g3.projectJson == null, "Cached projectHash should omit projectJson");
        passed++;
    }

    private static void testRejoinGraceInheritanceAndExpiry() {
        AtomicLong clock = new AtomicLong(3_000_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.rejoinGraceSeconds = 60;
        FleetManager fm = new FleetManager(cfg, clock::get);

        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        fm.submitJob("p1", "Dig", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c0", 0, 0, 0, 0),
                new ChunkSpec("c1", 2, 0, 64, 0)
        ), List.of(), "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("c0".equals(g1.chunkKey), "Bot1 claims c0");

        // Bot1 disconnects -> c0 enters DISCONNECTED_GRACE for 60 s.
        fm.disconnectBot("u1");
        clock.addAndGet(30_000L);

        // Bot2 claims work -> takes c1 (does not steal c0 while c1 is available).
        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("c1".equals(g2.chunkKey), "Bot2 takes c1 while c0 is in grace");

        // Bot1 rejoins at 30 s -> inherits exact chunk c0!
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 5, 64, 5);
        WorkGrant g1Rejoin = fm.claimWork("u1", "minecraft:overworld", 5, 64, 5, null);
        assertTrue("c0".equals(g1Rejoin.chunkKey) && g1Rejoin.inheritedFromGrace, "Bot1 must inherit c0 from grace");

        // Now disconnect Bot1 and let >60s pass -> c0 expires back to PENDING and Bot2 can take it.
        fm.disconnectBot("u1");
        fm.reportChunk("u2", g2.jobId, "c1", ChunkState.DONE, "");
        clock.addAndGet(65_000L);
        WorkGrant g2AfterExpiry = fm.claimWork("u2", "minecraft:overworld", 64, 64, 0, g2.projectHash);
        assertTrue("c0".equals(g2AfterExpiry.chunkKey) && !g2AfterExpiry.inheritedFromGrace,
                "Expired grace chunk must be reassigned to Bot2");
        passed++;
    }

    private static void testGracePreemptionWhenLastChunk() {
        AtomicLong clock = new AtomicLong(4_000_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.rejoinGraceSeconds = 60;
        FleetManager fm = new FleetManager(cfg, clock::get);

        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        fm.submitJob("p1", "Tiny", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c0", 0, 0, 0, 0)
        ), List.of(), "Admin");

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.disconnectBot("u1");

        // Only 1 chunk exists and it's in DISCONNECTED_GRACE -> idle Bot2 preempts it so job doesn't stall.
        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(!g2.idle && "c0".equals(g2.chunkKey), "Idle peer must preempt last remaining grace chunk");
        passed++;
    }

    private static void testBedPoolAssignment() {
        AtomicLong clock = new AtomicLong(5_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);

        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        List<int[]> beds = List.of(new int[]{10, 64, 10}, new int[]{12, 64, 10});
        fm.submitJob("p1", "Camp", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c0", 0, 0, 0, 0),
                new ChunkSpec("c1", 2, 0, 64, 0)
        ), beds, "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(g1.assignedBed != null && g2.assignedBed != null, "Both bots must receive beds");
        assertTrue(g1.assignedBed[0] != g2.assignedBed[0], "Each bot must get a distinct bed from bedPool");
        passed++;
    }

    private static void testBedPoolBeatsStaleLocalBed() {
        AtomicLong clock = new AtomicLong(5_500_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        int[] oldBase = {2380, 69, 1263};
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), oldBase, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), oldBase, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        fm.submitJob("p1", "Camp", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c0", 0, 0, 0, 0),
                new ChunkSpec("c1", 2, 0, 64, 0)
        ), List.of(new int[]{716, 69, 1321}, new int[]{716, 69, 1317}), "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(g1.assignedBed != null && g1.assignedBed[0] == 716, "Pool bed must win over a stale saved bed");
        assertTrue(g2.assignedBed != null && g2.assignedBed[0] == 716 && g1.assignedBed[2] != g2.assignedBed[2],
                "Second bot gets the other pool bed");
        BotRecord b1 = fm.botsView().stream().filter(b -> "u1".equals(b.uuid)).findFirst().orElse(null);
        assertTrue(b1 != null && b1.effectiveBed()[0] == 716, "Sleep coordinator must use the pool bed");

        // A job without a bed pool still falls back to the bot's own bed.
        fm.registerBot("u3", "Bot3", ClientMode.WORKER, List.of(), oldBase, "minecraft:overworld", 0, 64, 0);
        fm.submitJob("p2", "NoPool", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("d0", 100, 100, 1600, 1600)
        ), List.of(), "Admin");
        WorkGrant g3 = fm.claimWork("u3", "minecraft:overworld", 1600, 64, 1600, null);
        assertTrue(!g3.idle && g3.assignedBed != null && g3.assignedBed[0] == 2380, "No pool: saved bed is used");
        passed++;
    }

    private static void testPersistenceRoundTrip() throws Exception {
        AtomicLong clock = new AtomicLong(6_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        FleetJob job = fm.submitJob("p1", "Persist", "{\"id\":\"p1\"}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c0", 0, 0, 0, 0),
                new ChunkSpec("c1", 2, 0, 64, 0)
        ), List.of(new int[]{1, 64, 1}), "Admin");
        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);

        Path dir = Files.createTempDirectory("manhattan-fleet-test-");
        try {
            FleetStore store = new FleetStore(dir.resolve("manhattan-fleet.json"));
            for (FleetJob j : fm.drainUnsavedProjects()) store.saveProjectIfAbsent(j.projectHash, j.projectJson);
            store.saveNowAndFlush(fm.exportState());
            store.close();
            FleetManager reloaded = new FleetManager(new FleetConfig(), clock::get);
            FleetStore store2 = new FleetStore(dir.resolve("manhattan-fleet.json"));
            reloaded.importState(store2.load().state());
            store2.close();
            FleetJob rJob = reloaded.jobsView().get(job.jobId);
            assertTrue(rJob != null && rJob.chunks.size() == 2, "Persisted job must reload cleanly");
            assertTrue("{\"id\":\"p1\"}".equals(rJob.projectJson), "Project JSON must come back from its own file");
            assertTrue(rJob.chunks.get("c0").state == ChunkState.DISCONNECTED_GRACE,
                    "Claimed chunk must become DISCONNECTED_GRACE after server restart");
            assertTrue(reloaded.verifyOwnerIndex() == null, "Owner index must be rebuilt after a load");
        } finally {
            FleetReliabilityTest.deleteTree(dir);
        }
        passed++;
    }

    private static void testSleepCoordinatorNearestAndFailover() {
        SleepCoordinator sc = new SleepCoordinator(60_000L);
        BotRecord far = new BotRecord();
        far.uuid = "u1"; far.name = "FarBot"; far.mode = ClientMode.WORKER; far.online = true;
        far.dimension = SleepCoordinator.OVERWORLD; far.x = 500; far.y = 64; far.z = 0;
        far.assignedBed = new int[]{0, 64, 0};

        BotRecord near = new BotRecord();
        near.uuid = "u2"; near.name = "NearBot"; near.mode = ClientMode.WORKER; near.online = true;
        near.dimension = SleepCoordinator.OVERWORLD; near.x = 12; near.y = 64; near.z = 0;
        near.assignedBed = new int[]{0, 64, 0};

        List<BotRecord> bots = List.of(far, near);
        SleepCoordinator.SleepOrder order1 = sc.tick(10_000L, true, bots);
        assertTrue(order1 != null && "u2".equals(order1.botUuid()), "Nearest bot to bed must be chosen");

        // Second tick during same night must not pick a second sleeper.
        assertTrue(sc.tick(15_000L, true, bots) == null, "Only one bot should be ordered to sleep");

        // NearBot fails -> immediate failover to FarBot.
        SleepCoordinator.SleepOrder order2 = sc.onSleepStatus("u2", "FAILED", 16_000L, bots);
        assertTrue(order2 != null && "u1".equals(order2.botUuid()), "Failover must select next-nearest bot");

        // Morning resets cycle.
        sc.tick(20_000L, false, bots);
        assertTrue(sc.currentOrder() == null, "Morning must clear sleep order");
        passed++;
    }

    private static void testChestCoordinatorLocksAndSync() {
        ChestCoordinator cc = new ChestCoordinator();
        cc.reportState("minecraft:overworld", 10, 64, 20, ChestState.EMPTY, "Bot1", 1000L);
        ChestRecord rec = cc.get("minecraft:overworld", 10, 64, 20);
        assertTrue(rec != null && rec.state == ChestState.EMPTY, "Chest state should sync");

        ChestCoordinator.LockResult l1 = cc.tryLock("minecraft:overworld", 10, 64, 20, "u1", "Bot1", 30_000L, 2000L);
        assertTrue(l1.granted(), "Bot1 should acquire lock");

        ChestCoordinator.LockResult l2 = cc.tryLock("minecraft:overworld", 10, 64, 20, "u2", "Bot2", 30_000L, 5000L);
        assertTrue(!l2.granted() && "Bot1".equals(l2.lockedByName()), "Bot2 must be blocked while Bot1 holds lock");

        // After TTL expires, Bot2 acquires lock.
        ChestCoordinator.LockResult l3 = cc.tryLock("minecraft:overworld", 10, 64, 20, "u2", "Bot2", 30_000L, 35_000L);
        assertTrue(l3.granted(), "Bot2 should acquire lock after TTL expiry");
        passed++;
    }

    private static void testTaskOrderAndTopDownYBandGating() {
        AtomicLong clock = new AtomicLong(7_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;

        // Step 1 is fill_water (further away at x=100), Step 2 is clear_area with 2 columns x 2 Y-bands.
        // Step 1 must finish first; then Step 2 must clear ALL y=64 chunks across both columns before ANY y=48!
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("fill_water/100,0", 3, 0, 100, 0),
                new ChunkSpec("clear_area/0,0,48", 0, 0, 0, 0),   // bottom band of col A (closer to bot!)
                new ChunkSpec("clear_area/0,0,64", 0, 0, 0, 0),   // top band of col A
                new ChunkSpec("clear_area/32,0,48", 1, 0, 32, 0), // bottom band of col B
                new ChunkSpec("clear_area/32,0,64", 1, 0, 32, 0)  // top band of col B
        );
        fm.submitJob("p1", "Layered", "{}", "minecraft:overworld", p, chunks, List.of(), "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("fill_water/100,0".equals(g1.chunkKey), "Step 1 must run before Step 2 even if further away");
        fm.reportChunk("u1", g1.jobId, g1.chunkKey, ChunkState.DONE, "");

        WorkGrant g2 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        assertTrue("clear_area/0,0,64".equals(g2.chunkKey), "Top Y-band (64) of nearest col must be leased first");
        fm.reportChunk("u1", g2.jobId, g2.chunkKey, ChunkState.DONE, "");

        // Bot is still at x=0 (distance 0 to 0,0,48), but 32,0,64 is still unfinished on the top layer!
        WorkGrant g3 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        assertTrue("clear_area/32,0,64".equals(g3.chunkKey),
                "Must finish top Y-band across all columns before dropping to y=48, got " + g3.chunkKey);
        fm.reportChunk("u1", g3.jobId, g3.chunkKey, ChunkState.DONE, "");

        WorkGrant g4 = fm.claimWork("u1", "minecraft:overworld", 32, 64, 0, g1.projectHash);
        assertTrue("clear_area/32,0,48".equals(g4.chunkKey),
                "Bottom Y-band (48) unlocks only after entire top band is DONE");
        passed++;
    }

    private static void testDeferredPriorityCooldownAndMaxRetries() {
        AtomicLong clock = new AtomicLong(8_000_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.maxChunkRetries = 3;
        cfg.deferCooldownSeconds = 10;
        FleetManager fm = new FleetManager(cfg, clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;

        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("clear/0,0,64", 0, 0, 0, 0),
                new ChunkSpec("clear/32,0,64", 1, 0, 32, 0),
                new ChunkSpec("clear/0,0,48", 0, 0, 0, 0)
        );
        FleetJob job = fm.submitJob("p1", "DeferTest", "{}", "minecraft:overworld", p, chunks, List.of(), "Admin");

        // Try 1 on 0,0,64 -> DEFERRED (e.g. 9 blocks across a gap).
        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("clear/0,0,64".equals(g1.chunkKey), "Claims nearest top-band chunk");
        fm.reportChunk("u1", job.jobId, g1.chunkKey, ChunkState.DEFERRED, "9 left");

        // Even though bot is at x=0 and 0,0,64 is closer, PENDING 32,0,64 must be chosen next!
        WorkGrant g2 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        assertTrue("clear/32,0,64".equals(g2.chunkKey), "PENDING chunk must take priority over DEFERRED chunk");
        fm.reportChunk("u1", job.jobId, g2.chunkKey, ChunkState.DONE, "");

        // Before 10s cooldown elapses, 0,0,64 is not re-leased immediately (bot stays idle instead of spinning).
        WorkGrant gWait = fm.claimWork("u1", "minecraft:overworld", 32, 64, 0, g1.projectHash);
        assertTrue(gWait.idle, "DEFERRED chunk must wait for cooldown before retry");

        // Advance 10s -> Try 2 on 0,0,64 -> DEFERRED again.
        clock.addAndGet(10_000L);
        WorkGrant g3 = fm.claimWork("u1", "minecraft:overworld", 32, 64, 0, g1.projectHash);
        assertTrue("clear/0,0,64".equals(g3.chunkKey), "DEFERRED chunk retries after cooldown");
        fm.reportChunk("u1", job.jobId, g3.chunkKey, ChunkState.DEFERRED, "8 left"   /* changing counts: the same count again uses no retry */);

        // Advance 10s -> Try 3 (final retry) -> DEFERRED transitions to FAILED!
        clock.addAndGet(10_000L);
        WorkGrant g4 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        assertTrue("clear/0,0,64".equals(g4.chunkKey), "Third and final attempt on DEFERRED chunk");
        fm.reportChunk("u1", job.jobId, g4.chunkKey, ChunkState.DEFERRED, "7 left");
        assertTrue(job.chunks.get("clear/0,0,64").state == ChunkState.FAILED,
                "Chunk must transition to FAILED once maxChunkRetries is reached");

        // Now that y=64 has no unfinished chunks, y=48 unlocks immediately!
        WorkGrant g5 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        assertTrue("clear/0,0,48".equals(g5.chunkKey),
                "Lower Y-band must unlock once stuck top-band chunk reaches max retries");
        passed++;
    }

    private static void testOneLayerLookaheadWhenTopBandClaimed() {
        AtomicLong clock = new AtomicLong(9_000_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.maxLookaheadBands = 1; // legacy 1-layer cap
        FleetManager fm = new FleetManager(cfg, clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 64, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;

        // 2 columns x 3 Y-bands (64, 48, 32).
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("clear/0,0,64", 0, 0, 0, 0),
                new ChunkSpec("clear/0,0,48", 0, 0, 0, 0),
                new ChunkSpec("clear/0,0,32", 0, 0, 0, 0),
                new ChunkSpec("clear/64,0,64", 2, 0, 64, 0),
                new ChunkSpec("clear/64,0,48", 2, 0, 64, 0),
                new ChunkSpec("clear/64,0,32", 2, 0, 64, 0)
        );
        FleetJob job = fm.submitJob("p1", "Lookahead", "{}", "minecraft:overworld", p, chunks, List.of(), "Admin");

        // Both bots take top Y-band (64).
        WorkGrant b1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        WorkGrant b2 = fm.claimWork("u2", "minecraft:overworld", 64, 64, 0, null);
        assertTrue("clear/0,0,64".equals(b1.chunkKey), "Bot1 takes col A y=64");
        assertTrue("clear/64,0,64".equals(b2.chunkKey), "Bot2 takes col B y=64");

        // Bot1 finishes col A y=64 while Bot2 is still working on col B y=64.
        fm.reportChunk("u1", job.jobId, b1.chunkKey, ChunkState.DONE, "");

        // 1-layer lookahead: Bot1 immediately gets col A y=48 (its column above is DONE), NOT col B y=48!
        WorkGrant b1Next = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, b1.projectHash);
        assertTrue(!b1Next.idle && "clear/0,0,48".equals(b1Next.chunkKey),
                "Bot1 should look ahead 1 layer to clear/0,0,48, got " + b1Next.chunkKey);

        // With maxLookaheadBands=1, Bot1 must NOT drop 2 layers to y=32 while y=64 is still unfinished.
        fm.reportChunk("u1", job.jobId, b1Next.chunkKey, ChunkState.DONE, "");
        WorkGrant b1Wait = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, b1.projectHash);
        assertTrue(b1Wait.idle, "maxLookaheadBands=1 must block dropping 2 layers ahead (y=32) while y=64 is unfinished");
        passed++;
    }

    private static void testTerracedLookaheadAndDepthCap() {
        AtomicLong clock = new AtomicLong(9_500_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.spatialBufferChunks = 0; // test pure terrace rules without spatial buffer interference
        FleetManager fm = new FleetManager(cfg, clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 48, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;

        // 4 adjacent columns (x=0, 16, 32, 48) + 1 diagonal neighbor (16, 16) + 1 distant cluster (200, 0 with cx=0,cz=0)
        // across 4 Y-bands (64=rank0, 56=rank1, 48=rank2, 40=rank3).
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("clear/0,0,64", 0, 0, 0, 0),
                new ChunkSpec("clear/0,0,56", 0, 0, 0, 0),
                new ChunkSpec("clear/16,0,64", 1, 0, 16, 0),
                new ChunkSpec("clear/16,0,56", 1, 0, 16, 0),
                new ChunkSpec("clear/16,0,48", 1, 0, 16, 0),
                new ChunkSpec("clear/16,16,64", 1, 1, 16, 16),
                new ChunkSpec("clear/16,16,56", 1, 1, 16, 16),
                new ChunkSpec("clear/16,16,48", 1, 1, 16, 16),
                new ChunkSpec("clear/32,0,64", 2, 0, 32, 0),
                new ChunkSpec("clear/32,0,56", 2, 0, 32, 0),
                new ChunkSpec("clear/32,0,48", 2, 0, 32, 0),
                new ChunkSpec("clear/48,0,64", 3, 0, 48, 0),
                new ChunkSpec("clear/48,0,56", 3, 0, 48, 0),
                new ChunkSpec("clear/48,0,48", 3, 0, 48, 0),
                new ChunkSpec("clear/48,0,40", 3, 0, 48, 0),
                // Separate cluster far away with reset grid coords (cx=0, cz=0)
                new ChunkSpec("clear/200,0,64", 0, 0, 200, 0),
                new ChunkSpec("clear/200,0,56", 0, 0, 200, 0),
                new ChunkSpec("clear/200,0,48", 0, 0, 200, 0)
        );
        FleetJob job = fm.submitJob("p1", "Terrace", "{\"chunkSize\":16}", "minecraft:overworld",
                p, chunks, List.of(), "Admin");

        // Bot1 holds (0,0,64) indefinitely (simulating a slow/sleeping worker on topBandRank=0).
        WorkGrant hold = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("clear/0,0,64".equals(hold.chunkKey), "Bot1 holds 0,0,64");

        // Finish all other top-band (y=64) chunks with Bot2.
        for (int i = 0; i < 5; i++) {
            WorkGrant g = fm.claimWork("u2", "minecraft:overworld", 48, 64, 0, hold.projectHash);
            assertTrue(!g.idle && g.chunkKey.endsWith(",64"), "Top band clears first, got " + g.chunkKey);
            fm.reportChunk("u2", job.jobId, g.chunkKey, ChunkState.DONE, "");
        }

        // Now only (0,0,64) remains on rank 0. Finish all 5 rank-1 (y=56) chunks on other columns.
        for (int i = 0; i < 5; i++) {
            WorkGrant g = fm.claimWork("u2", "minecraft:overworld", 48, 64, 0, hold.projectHash);
            assertTrue(!g.idle && g.chunkKey.endsWith(",56"), "Rank 1 clears next, got " + g.chunkKey);
            fm.reportChunk("u2", job.jobId, g.chunkKey, ChunkState.DONE, "");
        }

        // Rank 2 (y=48):
        // - (16,0,48) is orthogonal neighbor of (0,0) at rank 0 -> BLOCKED (2 > 0 + 1).
        // - (16,16,48) is diagonal 8-neighbor of (0,0) at rank 0 -> BLOCKED (2 > 0 + 1).
        // - (32,0,48) has neighbor (16,0) at rank 2 (its y=56 is DONE!) -> ALLOWED!
        // - (48,0,48) -> ALLOWED!
        // - (200,0,48) is in a distant cluster (even though cx=0,cz=0) -> ALLOWED!
        for (int i = 0; i < 3; i++) {
            WorkGrant g = fm.claimWork("u2", "minecraft:overworld", 16, 64, 0, hold.projectHash);
            assertTrue(!g.idle && g.chunkKey.endsWith(",48"), "Terraced rank 2 unlocks on safe cols, got " + g.chunkKey);
            assertTrue(!g.chunkKey.equals("clear/16,0,48") && !g.chunkKey.equals("clear/16,16,48"),
                    "8-neighbors of held rank-0 chunk must stay blocked at rank 2, got " + g.chunkKey);
            fm.reportChunk("u2", job.jobId, g.chunkKey, ChunkState.DONE, "");
        }

        // With default maxLookaheadBands=0 (unlimited terrace), rank 3 (48,0,40) now unlocks because (32,0) is done!
        // First test that setting maxLookaheadBands=2 caps it:
        FleetConfig capped = new FleetConfig();
        capped.spatialBufferChunks = 0;
        capped.maxLookaheadBands = 2;
        fm.updateConfig(capped);
        WorkGrant cappedWait = fm.claimWork("u2", "minecraft:overworld", 48, 64, 0, hold.projectHash);
        assertTrue(cappedWait.idle, "maxLookaheadBands=2 must cap rank 3 (48,0,40) while rank 0 is held");

        // Restore unlimited terrace (0): (48,0,40) immediately unlocks!
        fm.updateConfig(cfg);
        WorkGrant rank3 = fm.claimWork("u2", "minecraft:overworld", 48, 64, 0, hold.projectHash);
        assertTrue(!rank3.idle && "clear/48,0,40".equals(rank3.chunkKey),
                "Unlimited terrace unlocks rank 3 (48,0,40), got " + rank3.chunkKey);
        fm.reportChunk("u2", job.jobId, rank3.chunkKey, ChunkState.DONE, "");

        // Now only (16,0,48), (16,16,48) (blocked by terrace) and (0,0,56) (blocked by same-col) remain -> Bot2 idles.
        WorkGrant blocked = fm.claimWork("u2", "minecraft:overworld", 16, 64, 0, hold.projectHash);
        assertTrue(blocked.idle, "Remaining chunks next to held (0,0,64) must stay terrace-blocked");
        passed++;
    }

    private static void testPhaseSpilloverAndExplicitBarriers() {
        AtomicLong clock = new AtomicLong(10_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 16, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;

        String projJson = """
                {"chunkSize":16,"tasks":[
                  {"id":"fill_1","kind":"FILL_WATER"},
                  {"id":"clear_1","kind":"CLEAR_AREA"},
                  {"id":"clear_2","kind":"CLEAR_AREA"},
                  {"id":"clear_3","kind":"CLEAR_AREA","waitForPrevious":true}
                ]}""";
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("fill_1/0,0", 0, 0, 0, 0),
                new ChunkSpec("clear_1/0,0,64", 0, 0, 0, 0),     // overlaps fill_1 -> blocked
                new ChunkSpec("clear_1/16,0,64", 1, 0, 16, 0),   // within 1-chunk margin of fill_1 -> blocked
                new ChunkSpec("clear_2/64,0,64", 4, 0, 64, 0),   // far from fill_1 -> spills over spatially!
                new ChunkSpec("clear_3/128,0,64", 8, 0, 128, 0)  // explicit waitForPrevious=true -> strictly blocked
        );
        FleetJob job = fm.submitJob("p1", "Barriers", projJson, "minecraft:overworld", p, chunks, List.of(), "Admin");

        // Bot1 claims fill_1. Bot2 is right next to clear_1/16,0,64, which is within the 1-chunk safety margin of
        // fill_1/0,0 (blocked), so Bot2 spills over to distant clear_2/64,0,64 instead!
        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue("fill_1/0,0".equals(g1.chunkKey), "Bot1 claims fill_1");
        WorkGrant g2Spill = fm.claimWork("u2", "minecraft:overworld", 16, 64, 0, null);
        assertTrue(!g2Spill.idle && "clear_2/64,0,64".equals(g2Spill.chunkKey),
                "Spatial spillover should skip overlapping/adjacent clear_1 and lease distant clear_2, got " + g2Spill.chunkKey);

        // Bot2 finishes clear_2 while Bot1 still holds fill_1:
        // - clear_1/0,0,64 and clear_1/16,0,64 are still within 1-chunk margin of fill_1 -> blocked!
        // - clear_3 has explicit waitForPrevious=true -> strictly blocked even at x=128!
        fm.reportChunk("u2", job.jobId, g2Spill.chunkKey, ChunkState.DONE, "");
        WorkGrant g2Blocked = fm.claimWork("u2", "minecraft:overworld", 16, 64, 0, g2Spill.projectHash);
        assertTrue(g2Blocked.idle,
                "Overlapping/margin chunks and explicit waitForPrevious=true must remain blocked while fill_1 is unfinished");

        // Once fill_1 is DONE, clear_1 chunks unlock, while clear_3 STILL waits for clear_1 to finish!
        fm.reportChunk("u1", job.jobId, g1.chunkKey, ChunkState.DONE, "");
        WorkGrant c1a = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        WorkGrant c1b = fm.claimWork("u2", "minecraft:overworld", 16, 64, 0, g2Spill.projectHash);
        assertTrue(c1a.chunkKey.startsWith("clear_1/") && c1b.chunkKey.startsWith("clear_1/"),
                "Both clear_1 chunks unlock once fill_1 finishes");
        fm.reportChunk("u2", job.jobId, c1b.chunkKey, ChunkState.DONE, "");

        WorkGrant c3Blocked = fm.claimWork("u2", "minecraft:overworld", 128, 64, 0, g2Spill.projectHash);
        assertTrue(c3Blocked.idle, "Explicit barrier (waitForPrevious=true) must block clear_3 until all of clear_1 finishes");

        // Once the last clear_1 chunk finishes, clear_3 unlocks!
        fm.reportChunk("u1", job.jobId, c1a.chunkKey, ChunkState.DONE, "");
        WorkGrant c3 = fm.claimWork("u2", "minecraft:overworld", 128, 64, 0, g2Spill.projectHash);
        assertTrue("clear_3/128,0,64".equals(c3.chunkKey), "clear_3 unlocks once clear_1 finishes");
        passed++;
    }

    private static void testIdleReasonAccuracyAndRefresh() {
        AtomicLong clock = new AtomicLong(10_500_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 16, 64, 0);
        fm.registerBot("u3", "Bot3", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 3;
        p.maxDistance = 0;

        // 2 top-band chunks + 1 deeper chunk directly under col 0 (so gated while col 0 is held).
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("clear/0,0,64", 0, 0, 0, 0),
                new ChunkSpec("clear/16,0,64", 1, 0, 16, 0),
                new ChunkSpec("clear/0,0,56", 0, 0, 0, 0)
        );
        FleetJob job = fm.submitJob("p1", "IdleReasons", "{}", "minecraft:overworld", p, chunks, List.of(), "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        WorkGrant g2 = fm.claimWork("u2", "minecraft:overworld", 16, 64, 0, null);
        // Bot3 goes idle while 2 chunks are in work and 1 deeper chunk is gated.
        WorkGrant g3Idle = fm.claimWork("u3", "minecraft:overworld", 32, 64, 0, null);
        assertTrue(g3Idle.idle, "Bot3 idles while both top chunks are held");
        assertTrue(fm.bot("u3").idleReason.contains("2 chunk(s) in work (terrace/barrier limit)"),
                "Idle reason should mention terrace/barrier limit with 2 in work, got: " + fm.bot("u3").idleReason);

        // Bot2 finishes its chunk -> now only 1 chunk is in work (0,0,64), and 0,0,56 is still gated.
        // Without Bot3 calling claimWork again, snapshot() must refresh Bot3's stale idleReason from 2 -> 1!
        fm.reportChunk("u2", job.jobId, g2.chunkKey, ChunkState.DONE, "");
        fm.snapshot();
        assertTrue(fm.bot("u3").idleReason.contains("1 chunk(s) in work (terrace/barrier limit)"),
                "snapshot() must refresh stale idle count to 1, got: " + fm.bot("u3").idleReason);

        // Now finish 0,0,64 and have Bot1 claim 0,0,56 (last chunk left in the job).
        fm.reportChunk("u1", job.jobId, g1.chunkKey, ChunkState.DONE, "");
        WorkGrant last = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, g1.projectHash);
        assertTrue("clear/0,0,56".equals(last.chunkKey), "Bot1 takes final chunk");
        fm.snapshot();
        assertTrue(fm.bot("u3").idleReason.contains("only 1 chunk(s) left, all in work"),
                "Final chunk idle reason should say all left are in work, got: " + fm.bot("u3").idleReason);
        passed++;
    }

    private static void testWorkerStopHoldReassignAndJobCancel() {
        AtomicLong clock = new AtomicLong(11_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;

        FleetJob j1 = fm.submitJob("p1", "Job1", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c1/0,0", 0, 0, 0, 0),
                new ChunkSpec("c1/32,0", 1, 0, 32, 0)
        ), List.of(), "Admin");
        FleetJob j2 = fm.submitJob("p2", "Job2", "{}", "minecraft:overworld", p, List.of(
                new ChunkSpec("c2/0,0", 0, 0, 0, 0)
        ), List.of(), "Admin");

        WorkGrant g1 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(j1.jobId.equals(g1.jobId), "Bot1 starts on Job1");

        // Stop & hold Bot1 -> releases its chunk back to PENDING and keeps Bot1 idle.
        assertTrue(fm.stopWorker("u1", true), "stopWorker should succeed");
        assertTrue(j1.chunks.get(g1.chunkKey).state == ChunkState.PENDING, "Released chunk must return to PENDING");
        assertTrue(fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null).idle, "Held worker must stay idle");

        // Reassign Bot1 directly to Job2 -> unholds and claims Job2!
        assertTrue(fm.reassignWorker("u1", j2.jobId), "reassignWorker should succeed");
        WorkGrant g2 = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(!g2.idle && j2.jobId.equals(g2.jobId), "Reassigned worker must claim from Job2");

        // Cancel all jobs -> returns u1 as affected, marks both CANCELLED, clearFinishedJobs removes them.
        List<String> affected = fm.cancelAllJobs();
        assertTrue(affected.contains("u1"), "cancelAllJobs must report active worker u1");
        assertTrue(fm.clearFinishedJobs() == 2, "clearFinishedJobs must remove both cancelled jobs");
        passed++;
    }

    private static List<ChunkSpec> row(String prefix, int n) {
        List<ChunkSpec> out = new java.util.ArrayList<>();
        for (int i = 0; i < n; i++) out.add(new ChunkSpec(prefix + "/" + (i * 64) + ",0", i * 4, 0, i * 64, 0));
        return out;
    }

    private static int owners(FleetManager fm, FleetJob job) {
        java.util.Set<String> s = new java.util.HashSet<>();
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.ownerUuid != null && (ce.state == ChunkState.CLAIMED || ce.state == ChunkState.DISCONNECTED_GRACE)) {
                s.add(ce.ownerUuid);
            }
        }
        return s.size();
    }

    private static void testDynamicScalingPoolJob() {
        AtomicLong clock = new AtomicLong(12_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        for (int i = 1; i <= 4; i++) {
            fm.registerBot("u" + i, "Bot" + i, ClientMode.WORKER, List.of("mine"), null, "minecraft:overworld", i * 64, 64, 0);
        }
        fm.registerBot("u5", "Bot5", ClientMode.WORKER, List.of("lumber"), null, "minecraft:overworld", 320, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.poolTag = "mine";
        p.maxBots = 2;
        p.maxDistance = 0;
        FleetJob job = fm.submitJob("pd", "Dyn", "{}", "minecraft:overworld", p, row("d", 12), List.of(), "Admin");

        assertTrue(!fm.claimWork("u1", "minecraft:overworld", 64, 64, 0, null).idle, "Bot1 claims");
        assertTrue(!fm.claimWork("u2", "minecraft:overworld", 128, 64, 0, null).idle, "Bot2 claims");
        assertTrue(fm.claimWork("u3", "minecraft:overworld", 192, 64, 0, null).idle, "Bot3 waits: pool full");

        // Scale up: Bot3 and Bot4 join without anyone stopping.
        assertTrue(fm.setMaxBots(job.jobId, 4), "scale up");
        assertTrue(!fm.claimWork("u3", "minecraft:overworld", 192, 64, 0, null).idle, "Bot3 joins after scale up");
        assertTrue(!fm.claimWork("u4", "minecraft:overworld", 256, 64, 0, null).idle, "Bot4 joins after scale up");
        assertTrue(owners(fm, job) == 4, "four workers");

        // Add a bot without the pool tag: it is allowed and the pool grows.
        assertTrue(fm.addWorkerToJob(job.jobId, "Bot5"), "add Bot5");
        assertTrue(job.assignment.maxBots == 5, "pool grew to 5, was " + job.assignment.maxBots);
        assertTrue(!fm.claimWork("u5", "minecraft:overworld", 320, 64, 0, null).idle, "Bot5 joins despite tag");
        assertTrue(owners(fm, job) == 5, "five workers");

        // Remove Bot2: its chunk goes back to the queue at once and it gets nothing new from this job.
        assertTrue(fm.removeWorkerFromJob(job.jobId, "bot2"), "Bot2 was holding a chunk");
        assertTrue(owners(fm, job) == 4, "four workers after remove");
        assertTrue(fm.claimWork("u2", "minecraft:overworld", 128, 64, 0, null).idle, "removed Bot2 stays off the job");
        assertTrue(fm.verifyOwnerIndex() == null, "owner index consistent after remove");

        // Scale down to 2: running bots finish their chunk, then only two keep working.
        assertTrue(fm.setMaxBots(job.jobId, 2), "scale down");
        assertTrue(owners(fm, job) == 4, "scale down is graceful (current chunks kept)");
        for (String u : List.of("u1", "u3", "u4", "u5")) {
            for (ChunkEntry ce : job.chunks.values()) {
                if (u.equals(ce.ownerUuid) && ce.state == ChunkState.CLAIMED) {
                    assertTrue(fm.reportChunk(u, job.jobId, ce.chunkKey, ChunkState.DONE, "", ce.leaseEpoch, null).accepted(),
                            "report for " + u);
                    break;
                }
            }
        }
        // Bot5 was added by an editor, which pins it (0.3.0): pinned bots are not counted out by the limit.
        assertTrue(job.jobId.equals(fm.bot("u5").pinnedJobId), "an added worker is pinned to the job");
        int working = 0;
        for (String u : List.of("u1", "u3", "u4")) {
            if (!fm.claimWork(u, "minecraft:overworld", 0, 64, 0, null).idle) working++;
        }
        assertTrue(working == 2, "only two pool bots get new chunks after scale down, got " + working);
        assertTrue(!fm.claimWork("u5", "minecraft:overworld", 0, 64, 0, null).idle, "the pinned Bot5 keeps working");

        // Add Bot2 back: no longer excluded.
        assertTrue(fm.addWorkerToJob(job.jobId, "Bot2"), "re-add Bot2");
        assertTrue(!job.assignment.excludedBots.contains("Bot2"), "Bot2 no longer excluded");
        assertTrue(!fm.claimWork("u2", "minecraft:overworld", 128, 64, 0, null).idle, "Bot2 is back");
        assertTrue(fm.verifyOwnerIndex() == null, "owner index consistent at the end");
        passed++;
    }

    private static void testDynamicScalingExplicitJob() {
        AtomicLong clock = new AtomicLong(13_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 64, 64, 0);

        AssignmentPolicy p = new AssignmentPolicy();
        p.mode = AssignmentMode.EXPLICIT;
        p.explicitBots = new java.util.ArrayList<>(List.of("Bot1"));
        FleetJob job = fm.submitJob("pe", "Exp", "{}", "minecraft:overworld", p, row("e", 6), List.of(), "Admin");

        assertTrue(!fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null).idle, "Bot1 claims");
        assertTrue(fm.claimWork("u2", "minecraft:overworld", 64, 64, 0, null).idle, "Bot2 not listed");

        // A held bot that is added gets released and joins.
        fm.stopWorker("u2", true);
        assertTrue(fm.addWorkerToJob(job.jobId, "u2"), "add by uuid");
        assertTrue(job.assignment.explicitBots.contains("Bot2"), "list stores the name");
        assertTrue(!fm.bot("u2").held, "add releases the hold");
        assertTrue(!fm.claimWork("u2", "minecraft:overworld", 64, 64, 0, null).idle, "Bot2 joins");

        // Replacing the whole assignment evicts bots that are no longer listed.
        AssignmentPolicy only2 = new AssignmentPolicy();
        only2.mode = AssignmentMode.EXPLICIT;
        only2.explicitBots = new java.util.ArrayList<>(List.of("Bot2"));
        List<String> evicted = fm.updateAssignmentAndEvict(job.jobId, only2);
        assertTrue(evicted.equals(List.of("u1")), "Bot1 evicted, got " + evicted);
        assertTrue(fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null).idle, "Bot1 off the job");
        assertTrue(owners(fm, job) == 1, "one worker left");
        assertTrue(fm.verifyOwnerIndex() == null, "owner index consistent");
        passed++;
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("Assertion failed: " + msg);
        }
    }

    /** A job that ended DONE with failed chunks says why, and "retry" puts those chunks back with fresh retries. */
    private static void testRetryFailedChunksAndReasons() {
        AtomicLong clock = new AtomicLong(9_000_000L);
        FleetConfig cfg = new FleetConfig();
        cfg.maxChunkRetries = 3;
        FleetManager fm = new FleetManager(cfg, clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0);
        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = 2;
        p.maxDistance = 0;
        List<ChunkSpec> chunks = List.of(
                new ChunkSpec("schem/0,0", 0, 0, 0, 0),
                new ChunkSpec("schem/16,0", 1, 0, 16, 0),
                new ChunkSpec("schem/32,0", 2, 0, 32, 0));
        FleetJob job = fm.submitJob("p1", "RetryTest", "{}", "minecraft:overworld", p, chunks, List.of(), "Admin");
        for (int i = 0; i < 3; i++) {
            WorkGrant g = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
            assertTrue(!g.idle, "a chunk is handed out");
            fm.reportChunk("u1", job.jobId, g.chunkKey,
                    i == 0 ? ChunkState.DONE : ChunkState.FAILED, i == 0 ? "" : "Not enough stone_bricks");
        }
        assertTrue(fm.jobsView().get(job.jobId).status == JobStatus.INCOMPLETE, "all chunks settled, two failed: job INCOMPLETE");
        assertTrue(fm.jobsView().get(job.jobId).statusReason.startsWith("2 of 3 chunk(s) failed"),
                "says how many failed: " + fm.jobsView().get(job.jobId).statusReason);
        fm.clearFinishedJobs();
        assertTrue(fm.jobsView().containsKey(job.jobId), "clear finished keeps an INCOMPLETE job");
        JobSummary js = fm.snapshot().jobs.get(0);
        assertTrue(js.failedChunks == 2, "two failed chunks counted");
        assertTrue(js.failReasons.size() == 1 && js.failReasons.get(0).equals("2x [supplies short] Not enough stone_bricks"),
                "fail reasons grouped: " + js.failReasons);

        assertTrue(fm.retryFailedChunks(job.jobId) == 2, "both failed chunks retried");
        assertTrue(fm.jobsView().get(job.jobId).status == JobStatus.ACTIVE, "job active again");
        WorkGrant again = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        assertTrue(!again.idle && !"schem/0,0".equals(again.chunkKey), "a retried chunk is handed out, not the done one");
        assertTrue(fm.snapshot().jobs.get(0).failReasons.isEmpty(), "no failed chunks left to explain");
        assertTrue(fm.retryFailedChunks(job.jobId) == 0, "nothing more to retry");
        passed++;
    }
}
