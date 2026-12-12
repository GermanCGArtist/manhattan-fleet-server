package dev.manhattan.fleet.server;

import dev.manhattan.fleet.server.FleetModels.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The job queue (0.3.0): bots take work from the top of the queue, editors pin bots to a job, a job can wait for the
 * jobs above it, and the server says why a bot or a job is idle.
 */
final class FleetQueueTest {
    private FleetQueueTest() {}

    private static final String OW = "minecraft:overworld";

    static int runAll() {
        int n = 0;
        testQueueRunsTopDownWithOverflow(); n++;
        testNoStickinessToTheLastJob(); n++;
        testMoveAndReorder(); n++;
        testPinSurvivesDeathAndReconnectAndIgnoresLimits(); n++;
        testPinEndsWithTheJob(); n++;
        testWaitForPrevious(); n++;
        testDefaultRangeIsUnlimitedAndRangeReason(); n++;
        testLegacyJobsGetQueuePositions(); n++;
        testPinPersists(); n++;
        testDeathKeepsTheChunkForItsBot(); n++;
        testLapsedLeaseReadoptedByHeartbeat(); n++;
        testWaitingReasonNamesCoolingChunksAndBotsBelow(); n++;
        System.out.println("FleetQueueTest: " + n + " tests passed.");
        return n;
    }

    private static AssignmentPolicy pool(int maxBots) {
        AssignmentPolicy p = new AssignmentPolicy();
        p.maxBots = maxBots;
        return p;
    }

    private static List<ChunkSpec> row(String task, int n, int x0) {
        List<ChunkSpec> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            int x = x0 + i * 64;
            out.add(new ChunkSpec(task + "/" + x + ",0", x / 16, 0, x, 0));
        }
        return out;
    }

    private static FleetManager fleet(AtomicLong clock, int bots) {
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        for (int i = 1; i <= bots; i++) {
            fm.registerBot("u" + i, "Bot" + i, ClientMode.WORKER, List.of(), null, OW, 0, 64, 0);
        }
        return fm;
    }

    private static WorkGrant claim(FleetManager fm, String uuid) {
        return fm.claimWork(uuid, OW, 0, 64, 0, null);
    }

    private static void finish(FleetManager fm, String uuid, WorkGrant g) {
        assertTrue(fm.reportChunk(uuid, g.jobId, g.chunkKey, ChunkState.DONE, "", g.leaseEpoch, null).accepted(),
                "report of " + g.chunkKey + " must be accepted");
    }

    /** The first job takes as many bots as it allows; only the rest go to the next one. */
    private static void testQueueRunsTopDownWithOverflow() {
        AtomicLong clock = new AtomicLong(100_000_000L);
        FleetManager fm = fleet(clock, 3);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(2), row("a", 6, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob b = fm.submitJob("b", "B", "{}", OW, pool(2), row("b", 6, 2000), List.of(), "Ed");

        WorkGrant g1 = claim(fm, "u1");
        WorkGrant g2 = claim(fm, "u2");
        WorkGrant g3 = claim(fm, "u3");
        assertTrue(a.jobId.equals(g1.jobId) && a.jobId.equals(g2.jobId), "the top job takes its 2 bots first");
        assertTrue(b.jobId.equals(g3.jobId), "the third bot overflows to the next job");

        // Bot1 finishes: it goes back to the top job, which still has room for it.
        finish(fm, "u1", g1);
        assertTrue(a.jobId.equals(claim(fm, "u1").jobId), "a finished bot returns to the top job");
    }

    /** Before 0.3.0 a bot preferred the job it last worked on, so a job above never got it back. */
    private static void testNoStickinessToTheLastJob() {
        AtomicLong clock = new AtomicLong(101_000_000L);
        FleetManager fm = fleet(clock, 1);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(1), row("a", 1, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob b = fm.submitJob("b", "B", "{}", OW, pool(1), row("b", 3, 0), List.of(), "Ed");
        fm.pauseJob(a.jobId);
        WorkGrant g = claim(fm, "u1");
        assertTrue(b.jobId.equals(g.jobId), "with A paused the bot works on B");
        finish(fm, "u1", g);
        fm.resumeJob(a.jobId);
        assertTrue(a.jobId.equals(claim(fm, "u1").jobId), "once A runs again it comes first, not the last job");
    }

    private static void testMoveAndReorder() {
        AtomicLong clock = new AtomicLong(102_000_000L);
        FleetManager fm = fleet(clock, 1);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(1), row("a", 3, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob b = fm.submitJob("b", "B", "{}", OW, pool(1), row("b", 3, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob c = fm.submitJob("c", "C", "{}", OW, pool(1), row("c", 3, 0), List.of(), "Ed");

        assertTrue(fm.moveJob(c.jobId, "top"), "move to top");
        assertTrue(c.jobId.equals(claim(fm, "u1").jobId), "the job moved to the top is worked on first");
        List<FleetJob> order = fm.orderedJobs();
        assertTrue(order.get(0) == c && order.get(1) == a && order.get(2) == b, "order is C, A, B");

        assertTrue(fm.reorderJobs(List.of(b.jobId, a.jobId)), "reorder");
        order = fm.orderedJobs();
        assertTrue(order.get(0) == b && order.get(1) == a && order.get(2) == c, "listed jobs first, the rest after");
        assertTrue(fm.moveJob(b.jobId, "down"), "move down");
        assertTrue(fm.orderedJobs().get(0) == a, "B moved below A");

        FleetSnapshot snap = fm.snapshot();
        assertTrue(snap.jobs.get(0).jobId.equals(a.jobId) && snap.jobs.get(0).queueIndex == 1,
                "the snapshot lists jobs in queue order with their place");
    }

    /** The bug from 2026-12-03: an assigned bot died, reconnected and went straight back to its old job. */
    private static void testPinSurvivesDeathAndReconnectAndIgnoresLimits() {
        AtomicLong clock = new AtomicLong(103_000_000L);
        FleetManager fm = fleet(clock, 2);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(4), row("a", 6, 0), List.of(), "Ed");
        clock.addAndGet(10);
        AssignmentPolicy far = pool(1);
        far.maxDistance = 100;
        FleetJob b = fm.submitJob("b", "B", "{}", OW, far, row("b", 4, 5000), List.of(), "Ed");

        WorkGrant g = claim(fm, "u1");
        assertTrue(a.jobId.equals(g.jobId), "starts on the top job");
        WorkGrant other = claim(fm, "u2");
        assertTrue(a.jobId.equals(other.jobId), "Bot2 also works on A");

        assertTrue(fm.reassignWorker("u1", b.jobId), "pin Bot1 to B");
        assertTrue(a.chunks.get(g.chunkKey).state == ChunkState.PENDING, "its chunk of A goes back to the queue");
        fm.onBotDeath("u1");
        fm.disconnectBot("u1");
        clock.addAndGet(5_000);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, OW, 0, 64, 0);
        WorkGrant pinned = claim(fm, "u1");
        assertTrue(!pinned.idle && b.jobId.equals(pinned.jobId),
                "after death and reconnect the pinned bot still works on B (far away, B 'full' does not matter)");

        // While its job has nothing free (B2 Los2, 2026-12-12: chunks cooling down after a failed try), a pinned bot
        // helps the queue, keeps its pin, and goes back to its job once that has work again.
        finish(fm, "u1", pinned);
        for (ChunkEntry ce : b.chunks.values()) {
            if (ce.state == ChunkState.PENDING) {
                ce.state = ChunkState.DEFERRED;
                ce.tries = 1;
                ce.nextRetryAtMs = clock.get() + 60_000L;
            }
        }
        WorkGrant meanwhile = claim(fm, "u1");
        assertTrue(!meanwhile.idle && a.jobId.equals(meanwhile.jobId), "a pinned bot with nothing to do on B takes A");
        assertTrue(b.jobId.equals(fm.bot("u1").pinnedJobId), "and stays pinned to B");
        clock.addAndGet(61_000L);
        finish(fm, "u1", meanwhile);
        assertTrue(b.jobId.equals(claim(fm, "u1").jobId), "once B has work again the bot goes back to it");

        // A paused pinned job still keeps its bot waiting.
        fm.pauseJob(b.jobId);
        WorkGrant waiting = claim(fm, "u1");
        assertTrue(waiting.idle || b.jobId.equals(waiting.jobId), "a paused pinned job keeps its bot (it may finish its chunk)");

        assertTrue(fm.unpinWorker("u1"), "unpin");
    }

    private static void testPinEndsWithTheJob() {
        AtomicLong clock = new AtomicLong(104_000_000L);
        FleetManager fm = fleet(clock, 1);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(1), row("a", 3, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob b = fm.submitJob("b", "B", "{}", OW, pool(1), row("b", 1, 0), List.of(), "Ed");
        fm.reassignWorker("u1", b.jobId);
        WorkGrant g = claim(fm, "u1");
        assertTrue(b.jobId.equals(g.jobId), "pinned to B");
        finish(fm, "u1", g);
        assertTrue(b.status == JobStatus.DONE, "B is done");
        assertTrue(fm.bot("u1").pinnedJobId == null, "the pin ends with the job");
        assertTrue(a.jobId.equals(claim(fm, "u1").jobId), "back to the queue");

        fm.reassignWorker("u1", a.jobId);
        fm.cancelJob(a.jobId);
        assertTrue(fm.bot("u1").pinnedJobId == null, "cancelling the job ends the pin too");
    }

    private static void testWaitForPrevious() {
        AtomicLong clock = new AtomicLong(105_000_000L);
        FleetManager fm = fleet(clock, 2);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(1), row("a", 1, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob c = fm.submitJob("c", "C", "{}", OW, pool(2), row("c", 2, 0), List.of(), "Ed");
        assertTrue(fm.setWaitForPrevious(c.jobId, true), "set wait");

        WorkGrant g1 = claim(fm, "u1");
        assertTrue(a.jobId.equals(g1.jobId), "Bot1 on A");
        WorkGrant g2 = claim(fm, "u2");
        assertTrue(g2.idle, "C waits for A, so Bot2 stays idle");
        assertTrue(fm.bot("u2").idleReason.contains("waits for " + a.jobId), "idle reason names the job waited for");
        String reason = fm.snapshot().jobs.get(1).waitingReason;
        assertTrue(reason.contains("waits until " + a.jobId), "the job says what it waits for: " + reason);

        finish(fm, "u1", g1);
        assertTrue(a.status == JobStatus.DONE, "A done");
        assertTrue(c.jobId.equals(claim(fm, "u2").jobId), "now C starts");
    }

    private static void testDefaultRangeIsUnlimitedAndRangeReason() {
        assertTrue(new AssignmentPolicy().maxDistance == 0, "new jobs take bots from any distance");
        AtomicLong clock = new AtomicLong(106_000_000L);
        FleetManager fm = fleet(clock, 1);
        AssignmentPolicy near = pool(2);
        near.maxDistance = 200;
        FleetJob a = fm.submitJob("a", "A", "{}", OW, near, row("a", 2, 3000), List.of(), "Ed");
        assertTrue(claim(fm, "u1").idle, "a bot 3000 blocks away gets nothing from a 200-block job");
        assertTrue(fm.bot("u1").idleReason.contains("too far"), "and the bot says so: " + fm.bot("u1").idleReason);
        assertTrue(fm.snapshot().jobs.get(0).waitingReason.contains("too far"), "the job says so too");
        assertTrue(fm.setMaxDistance(a.jobId, 0), "lift the range");
        assertTrue(a.jobId.equals(claim(fm, "u1").jobId), "now the bot walks over");
    }

    private static void testLegacyJobsGetQueuePositions() {
        AtomicLong clock = new AtomicLong(107_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        List<FleetJob> saved = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            FleetJob j = new FleetJob();
            j.jobId = "job_00" + (3 - i);
            j.projectJson = "{}";
            j.createdAtMs = 1000 + (3 - i);   // job_001 is the oldest
            j.chunks.put("t/0,0", new ChunkEntry(new ChunkSpec("t/0,0", 0, 0, 0, 0)));
            saved.add(j);
        }
        fm.loadPersistedJobs(saved);
        List<FleetJob> order = fm.orderedJobs();
        assertTrue(order.get(0).jobId.equals("job_001") && order.get(2).jobId.equals("job_003"),
                "jobs saved before 0.3.0 are queued in submit order");
        assertTrue(order.get(0).queuePos == 1 && order.get(2).queuePos == 3, "with positions 1..n");
    }

    private static void testPinPersists() {
        AtomicLong clock = new AtomicLong(108_000_000L);
        FleetManager fm = fleet(clock, 1);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(1), row("a", 2, 0), List.of(), "Ed");
        fm.reassignWorker("u1", a.jobId);
        FleetStore.PersistedState st = fm.exportState();
        FleetManager restarted = new FleetManager(new FleetConfig(), clock::get);
        for (FleetJob j : st.jobs) j.projectJson = "{}";
        restarted.importState(st);
        assertTrue(a.jobId.equals(restarted.bot("u1").pinnedJobId), "a pin survives a server restart");
    }

    /** A bot that dies keeps its chunk: its next heartbeat after respawning takes it back with the same epoch. */
    private static void testDeathKeepsTheChunkForItsBot() {
        AtomicLong clock = new AtomicLong(107_000_000L);
        FleetManager fm = fleet(clock, 2);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(2), row("a", 2, 0), List.of(), "Ed");
        WorkGrant g = claim(fm, "u1");
        assertTrue(!g.idle, "Bot1 gets a chunk");

        fm.onBotDeath("u1");
        ChunkEntry ce = a.chunks.get(g.chunkKey);
        assertTrue(ce.state == ChunkState.DISCONNECTED_GRACE && "u1".equals(ce.ownerUuid), "death holds the chunk");
        WorkGrant other = claim(fm, "u2");
        assertTrue(!other.idle && !g.chunkKey.equals(other.chunkKey), "Bot2 takes a free chunk, not the held one");

        clock.addAndGet(5_000);
        fm.updateHeartbeat("u1", OW, 0, 64, 0, 20, 20, 10, false, g.jobId, g.chunkKey, "WORKING", "", null,
                g.leaseEpoch);
        assertTrue(ce.state == ChunkState.CLAIMED && "u1".equals(ce.ownerUuid), "the heartbeat takes it back");
        assertTrue(g.chunkKey.equals(fm.bot("u1").activeChunkKey), "the roster shows the chunk again");
        assertTrue(ce.leaseEpoch == g.leaseEpoch, "same epoch");
        assertTrue(fm.verifyOwnerIndex() == null, "owner index intact");
        finish(fm, "u1", g);
    }

    /** A lease that lapsed while nobody took the chunk comes back on the owner's heartbeat. */
    private static void testLapsedLeaseReadoptedByHeartbeat() {
        AtomicLong clock = new AtomicLong(108_000_000L);
        FleetManager fm = fleet(clock, 1);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(1), row("a", 2, 0), List.of(), "Ed");
        WorkGrant g = claim(fm, "u1");
        clock.addAndGet(120_000);
        fm.tick(clock.get());
        ChunkEntry ce = a.chunks.get(g.chunkKey);
        assertTrue(ce.state == ChunkState.PENDING, "the lease lapsed");
        fm.updateHeartbeat("u1", OW, 0, 64, 0, 20, 20, 10, false, g.jobId, g.chunkKey, "WORKING", "", null,
                g.leaseEpoch);
        assertTrue(ce.state == ChunkState.CLAIMED && "u1".equals(ce.ownerUuid), "re-adopted by the heartbeat");
        assertTrue(fm.verifyOwnerIndex() == null, "owner index intact");
        fm.updateHeartbeat("u1", OW, 0, 64, 0, 20, 20, 10, false, g.jobId, g.chunkKey, "WORKING", "", null,
                g.leaseEpoch + 1);
        assertTrue(ce.leaseEpoch == g.leaseEpoch, "a wrong epoch changes nothing");
        finish(fm, "u1", g);
    }

    /**
     * B2 Los2, 2026-12-12: four jobs said "2 busy on jobs above" while their last chunks were cooling down after a
     * failed try and the two bots worked on a job below them.
     */
    private static void testWaitingReasonNamesCoolingChunksAndBotsBelow() {
        AtomicLong clock = new AtomicLong(109_000_000L);
        FleetManager fm = fleet(clock, 1);
        FleetJob a = fm.submitJob("a", "A", "{}", OW, pool(2), row("a", 2, 0), List.of(), "Ed");
        clock.addAndGet(10);
        FleetJob b = fm.submitJob("b", "B", "{}", OW, pool(2), row("b", 3, 2000), List.of(), "Ed");
        for (ChunkEntry ce : a.chunks.values()) {
            ce.state = ChunkState.DEFERRED;
            ce.tries = 1;
            ce.nextRetryAtMs = clock.get() + 60_000L;
        }
        WorkGrant g = claim(fm, "u1");
        assertTrue(b.jobId.equals(g.jobId), "with A cooling down the bot works on B");
        String reason = fm.snapshot().jobs.get(0).waitingReason;
        assertTrue(reason.contains("waiting to be retried") && !reason.contains("busy on jobs above"),
                "A says its chunks wait for a retry, not that bots are busy above it: " + reason);

        clock.addAndGet(61_000L);
        reason = fm.snapshot().jobs.get(0).waitingReason;
        assertTrue(reason.contains("on a job below") && !reason.contains("busy on jobs above"),
                "once A has work again, the bot on B is named as below it: " + reason);
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError("Assertion failed: " + msg);
    }
}
