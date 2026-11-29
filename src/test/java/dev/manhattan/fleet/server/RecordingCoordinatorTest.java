package dev.manhattan.fleet.server;

import dev.manhattan.fleet.server.FleetModels.*;
import dev.manhattan.fleet.server.RecordingCoordinator.RecordingOrder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Offline unit tests for {@link RecordingCoordinator} and FleetManager recording integration.
 */
final class RecordingCoordinatorTest {
    private static int passed;

    private RecordingCoordinatorTest() {}

    static int runAll() throws Exception {
        passed = 0;
        testPolicyClampingAndBatonGrant();
        testSkipsNonFlashbackHeldAndNonWorkers();
        testDisconnectAndDeathImmediateHandoff();
        testJobSwitchHandoff();
        testFailedStatus60sCooldownFailover();
        testJobCompletionPauseCancelDisableStop();
        testManualRotateAndHandoff();
        testRestartPersistenceAndSnapshotFields();
        System.out.println("RecordingCoordinatorTest: " + passed + " tests passed.");
        return passed;
    }

    private static void testPolicyClampingAndBatonGrant() {
        RecordingPolicy low = new RecordingPolicy();
        low.enabled = true;
        low.segmentSeconds = 5;
        low.maxRecorders = 0;
        low.ensureInitialized();
        check(low.segmentSeconds == 30, "segmentSeconds clamped to min 30");
        check(low.maxRecorders == 1, "maxRecorders clamped to min 1");

        RecordingPolicy high = new RecordingPolicy();
        high.segmentSeconds = 9999;
        high.ensureInitialized();
        check(high.segmentSeconds == 3600, "segmentSeconds clamped to max 3600");

        AtomicLong clock = new AtomicLong(1_700_000_000_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u2", "CamBot", ClientMode.BOTH, List.of(), null, "minecraft:overworld", 32, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 2;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        rp.segmentSeconds = 300;
        rp.preferredBots = List.of("CamBot");

        FleetJob job = fm.submitJob("p1", "RecTest", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0), new ChunkSpec("t/32,0", 1, 0, 32, 0)),
                List.of(), "Editor", rp);

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.claimWork("u2", "minecraft:overworld", 32, 64, 0, null);

        List<RecordingOrder> orders = fm.tickRecording(clock.get());
        check(orders.size() == 1, "Exactly 1 START order issued for maxRecorders=1, got " + orders.size());
        RecordingOrder o = orders.get(0);
        check("START".equals(o.action()), "Action must be START");
        check("u2".equals(o.botUuid()), "Preferred bot CamBot must be chosen, got " + o.botName());
        check("main".equals(o.slotId()), "Default slotId must be main");
        check(o.segmentSeq() == 1, "First segmentSeq must be 1");
        check(o.segmentSeconds() == 300, "segmentSeconds must match policy");
        check(o.sessionId() != null && o.sessionId().endsWith("_" + job.jobId) && o.sessionId().length() > job.jobId.length() + 10,
                "sessionId must follow <yyyyMMdd_HHmmss>_<jobId>, got " + o.sessionId());
        check(job.nextSegmentSeq == 2, "nextSegmentSeq must advance to 2");

        // Second tick must not duplicate START.
        check(fm.tickRecording(clock.addAndGet(1000L)).isEmpty(), "Stable recorder gets no duplicate START");
        passed++;
    }

    private static void testSkipsNonFlashbackHeldAndNonWorkers() {
        AtomicLong clock = new AtomicLong(1_700_000_100_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "NoFB", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                false, "", null, null, 0);
        fm.registerBot("u2", "EditorFB", ClientMode.EDITOR, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u3", "HeldFB", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u4", "GoodFB", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 64, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 4;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        fm.submitJob("p1", "FilterTest", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0),
                        new ChunkSpec("t/32,0", 1, 0, 32, 0),
                        new ChunkSpec("t/64,0", 2, 0, 64, 0)),
                List.of(), "Editor", rp);

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.claimWork("u3", "minecraft:overworld", 32, 64, 0, null);
        fm.stopWorker("u3", true); // held

        // Only NoFB and HeldFB are on/near the job so far -> no eligible recorder yet.
        check(fm.tickRecording(clock.get()).isEmpty(), "Must skip non-Flashback, editor, and held bots");

        fm.claimWork("u4", "minecraft:overworld", 64, 64, 0, null);
        List<RecordingOrder> orders = fm.tickRecording(clock.addAndGet(1000L));
        check(orders.size() == 1 && "u4".equals(orders.get(0).botUuid()),
                "GoodFB must be selected once working on job");
        passed++;
    }

    private static void testDisconnectAndDeathImmediateHandoff() {
        AtomicLong clock = new AtomicLong(1_700_000_200_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u3", "Bot3", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 64, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 3;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        FleetJob job = fm.submitJob("p1", "HandoffTest", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0),
                        new ChunkSpec("t/32,0", 1, 0, 32, 0),
                        new ChunkSpec("t/64,0", 2, 0, 64, 0)),
                List.of(), "Editor", rp);

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.claimWork("u2", "minecraft:overworld", 32, 64, 0, null);
        fm.claimWork("u3", "minecraft:overworld", 64, 64, 0, null);

        List<RecordingOrder> initial = fm.tickRecording(clock.get());
        check(initial.size() == 1 && "u1".equals(initial.get(0).botUuid()), "Bot1 starts recording");

        // Disconnect/kick Bot1 -> immediate handoff without waiting for tick!
        fm.disconnectBot("u1");
        List<RecordingOrder> dcOrders = fm.drainRecordingOrders();
        check(dcOrders.size() == 1, "Disconnect of offline bot emits 1 START handoff, got " + dcOrders.size());
        RecordingOrder h1 = dcOrders.get(0);
        check("START".equals(h1.action()) && "u2".equals(h1.botUuid()) && "handoff".equals(h1.reason()) && h1.segmentSeq() == 2,
                "Bot2 immediately takes baton on disconnect: " + h1);

        // Death of Bot2 -> immediate handoff to Bot3!
        fm.onBotDeath("u2");
        List<RecordingOrder> deathOrders = fm.drainRecordingOrders();
        check(deathOrders.stream().anyMatch(o -> "STOP".equals(o.action()) && "u2".equals(o.botUuid())),
                "Online dying bot receives STOP");
        check(deathOrders.stream().anyMatch(o -> "START".equals(o.action()) && "u3".equals(o.botUuid()) && "handoff".equals(o.reason())),
                "Bot3 immediately receives START handoff on Bot2 death");
        check(job.activeRecorders.size() == 1 && "u3".equals(job.activeRecorders.get(0).botUuid),
                "Active recorder slot updated to Bot3");
        passed++;
    }

    private static void testJobSwitchHandoff() {
        AtomicLong clock = new AtomicLong(1_700_000_300_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 2;
        ap.maxDistance = 0;
        RecordingPolicy rp1 = new RecordingPolicy();
        rp1.enabled = true;
        FleetJob job1 = fm.submitJob("p1", "Job1", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("j1/0,0", 0, 0, 0, 0), new ChunkSpec("j1/32,0", 1, 0, 32, 0)),
                List.of(), "Editor", rp1);
        RecordingPolicy rp2 = new RecordingPolicy();
        rp2.enabled = false;
        FleetJob job2 = fm.submitJob("p2", "Job2", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("j2/0,0", 0, 0, 0, 0)),
                List.of(), "Editor", rp2);

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.claimWork("u2", "minecraft:overworld", 32, 64, 0, null);
        List<RecordingOrder> start = fm.tickRecording(clock.get());
        check(start.size() == 1 && "u1".equals(start.get(0).botUuid()), "Bot1 records Job1");

        // Reassign Bot1 from Job1 to Job2 -> Job1 must STOP Bot1 with reason=job_switch and START Bot2!
        fm.reassignWorker("u1", job2.jobId);
        List<RecordingOrder> switchOrders = fm.tickRecording(clock.addAndGet(1000L));
        check(switchOrders.stream().anyMatch(o -> "STOP".equals(o.action()) && "u1".equals(o.botUuid())
                        && job1.jobId.equals(o.jobId()) && "job_switch".equals(o.reason())),
                "Bot1 receives STOP reason=job_switch on Job1: " + switchOrders);
        check(switchOrders.stream().anyMatch(o -> "START".equals(o.action()) && "u2".equals(o.botUuid())
                        && job1.jobId.equals(o.jobId()) && "handoff".equals(o.reason())),
                "Bot2 receives START reason=handoff on Job1: " + switchOrders);
        passed++;
    }

    private static void testFailedStatus60sCooldownFailover() {
        AtomicLong clock = new AtomicLong(1_700_000_400_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 2;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        FleetJob job = fm.submitJob("p1", "FailTest", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0), new ChunkSpec("t/32,0", 1, 0, 32, 0)),
                List.of(), "Editor", rp);

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.claimWork("u2", "minecraft:overworld", 32, 64, 0, null);
        List<RecordingOrder> start = fm.tickRecording(clock.get());
        String sid = start.get(0).sessionId();
        check("u1".equals(start.get(0).botUuid()), "Bot1 starts");

        // Normal status update adjusts slot state & seq & elapsed.
        check(fm.onRecordingStatus("u1", job.jobId, sid, "main", 1, "RECORDING", 200, "").isEmpty(),
                "RECORDING status emits no orders");
        check("RECORDING".equals(job.activeRecorders.get(0).state) && job.activeRecorders.get(0).elapsedSec == 10,
                "Slot state and elapsedSec updated");

        // FAILED status -> 60s cooldown on (job, u1) and immediate handoff to u2.
        List<RecordingOrder> failOrders = fm.onRecordingStatus(
                "u1", job.jobId, sid, "main", 1, "FAILED", 200, "disk full");
        check(failOrders.size() == 1 && "START".equals(failOrders.get(0).action())
                        && "u2".equals(failOrders.get(0).botUuid()) && "handoff".equals(failOrders.get(0).reason()),
                "FAILED triggers immediate handoff to Bot2: " + failOrders);

        // If Bot2 also disconnects at +10s, Bot1 is STILL in 60s cooldown and must NOT be picked!
        clock.addAndGet(10_000L);
        fm.disconnectBot("u2");
        check(fm.drainRecordingOrders().isEmpty(), "Bot1 still on 60s cooldown -> no orders");
        check(fm.tickRecording(clock.get()).isEmpty(), "Bot1 still on 60s cooldown on tick");

        // After 60s cooldown expires (+51s more -> total +61s), Bot1 becomes eligible again!
        clock.addAndGet(51_000L);
        List<RecordingOrder> recovered = fm.tickRecording(clock.get());
        check(recovered.size() == 1 && "START".equals(recovered.get(0).action()) && "u1".equals(recovered.get(0).botUuid()),
                "Bot1 eligible again after 60s cooldown expires: " + recovered);
        passed++;
    }

    private static void testJobCompletionPauseCancelDisableStop() {
        AtomicLong clock = new AtomicLong(1_700_000_500_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 1;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        FleetJob job = fm.submitJob("p1", "Lifecycle", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0)), List.of(), "Editor", rp);
        WorkGrant g = fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        check(fm.tickRecording(clock.get()).size() == 1, "Starts recording");

        // Pause -> STOP job_paused
        fm.pauseJob(job.jobId);
        List<RecordingOrder> paused = fm.tickRecording(clock.addAndGet(1000L));
        check(paused.size() == 1 && "STOP".equals(paused.get(0).action()) && "job_paused".equals(paused.get(0).reason()),
                "Pause stops recording with job_paused");
        check(job.activeRecorders.isEmpty(), "activeRecorders cleared on pause");

        // Resume -> START again
        fm.resumeJob(job.jobId);
        check(fm.tickRecording(clock.addAndGet(1000L)).size() == 1, "Resume restarts recording");

        // Disable via setRecording -> STOP disabled
        List<RecordingOrder> disabled = fm.setRecording(job.jobId, false, null);
        check(disabled.size() == 1 && "STOP".equals(disabled.get(0).action()) && "disabled".equals(disabled.get(0).reason()),
                "Disable stops recording with reason=disabled");

        // Re-enable -> START, then complete chunk -> STOP job_done
        check(fm.setRecording(job.jobId, true, 120).size() == 1, "Re-enable starts recording");
        fm.reportChunk("u1", job.jobId, g.chunkKey, ChunkState.DONE, "", g.leaseEpoch, "m1");
        check(job.status == JobStatus.DONE, "Job is DONE");
        List<RecordingOrder> done = fm.tickRecording(clock.addAndGet(1000L));
        check(done.size() == 1 && "STOP".equals(done.get(0).action()) && "job_done".equals(done.get(0).reason()),
                "Completion stops recording with job_done");

        // Cancelled job -> STOP job_cancelled
        FleetJob job2 = fm.submitJob("p2", "CancelRec", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0)), List.of(), "Editor", rp);
        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        check(fm.tickRecording(clock.addAndGet(1000L)).size() == 1, "Job2 starts recording");
        fm.cancelJob(job2.jobId);
        List<RecordingOrder> cancelled = fm.tickRecording(clock.addAndGet(1000L));
        check(cancelled.size() == 1 && "STOP".equals(cancelled.get(0).action()) && "job_cancelled".equals(cancelled.get(0).reason()),
                "Cancel stops recording with job_cancelled");
        passed++;
    }

    private static void testManualRotateAndHandoff() {
        AtomicLong clock = new AtomicLong(1_700_000_600_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);
        fm.registerBot("u2", "Bot2", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 32, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 2;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        FleetJob job = fm.submitJob("p1", "ManualOps", "{}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0), new ChunkSpec("t/32,0", 1, 0, 32, 0)),
                List.of(), "Editor", rp);
        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        fm.claimWork("u2", "minecraft:overworld", 32, 64, 0, null);
        fm.tickRecording(clock.get());

        List<RecordingOrder> rot = fm.rotateRecording(job.jobId);
        check(rot.size() == 1 && "ROTATE".equals(rot.get(0).action()) && "u1".equals(rot.get(0).botUuid()) && rot.get(0).segmentSeq() == 2,
                "Rotate emits ROTATE with incremented segmentSeq=2: " + rot);

        List<RecordingOrder> handoff = fm.handoffRecording(job.jobId, "Bot2");
        check(handoff.size() == 2, "Handoff emits STOP old + START new");
        check("STOP".equals(handoff.get(0).action()) && "u1".equals(handoff.get(0).botUuid()) && "handoff".equals(handoff.get(0).reason()),
                "First order is STOP Bot1");
        check("START".equals(handoff.get(1).action()) && "u2".equals(handoff.get(1).botUuid()) && handoff.get(1).segmentSeq() == 3,
                "Second order is START Bot2 with seq=3");
        passed++;
    }

    private static void testRestartPersistenceAndSnapshotFields() throws Exception {
        AtomicLong clock = new AtomicLong(1_700_000_700_000L);
        FleetManager fm = new FleetManager(new FleetConfig(), clock::get);
        fm.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                true, "0.43.6", null, null, 0);

        AssignmentPolicy ap = new AssignmentPolicy();
        ap.maxBots = 1;
        ap.maxDistance = 0;
        RecordingPolicy rp = new RecordingPolicy();
        rp.enabled = true;
        rp.segmentSeconds = 420;
        rp.preferredBots = List.of("Bot1");
        FleetJob job = fm.submitJob("p1", "PersistRec", "{\"id\":\"p1\"}", "minecraft:overworld", ap,
                List.of(new ChunkSpec("t/0,0", 0, 0, 0, 0)), List.of(), "Editor", rp);

        fm.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
        List<RecordingOrder> start = fm.tickRecording(clock.get());
        String origSession = start.get(0).sessionId();
        fm.updateHeartbeat("u1", "minecraft:overworld", 0, 64, 0, 20.0, 20, 36, false,
                job.jobId, "t/0,0", "WORKING", "", null, 0L, true, "0.43.6", job.jobId, "main", 45);

        FleetSnapshot snap = fm.snapshot();
        JobSummary js = snap.jobs.get(0);
        check(js.recordingEnabled && js.segmentSeconds == 420 && origSession.equals(js.recordingSessionId),
                "Snapshot job summary includes recording metadata");
        check(js.activeRecorders.size() == 1 && js.activeRecorders.get(0).elapsedSec == 45,
                "Snapshot job summary includes activeRecorders with updated elapsedSec");
        BotRecord bSnap = snap.bots.get(0);
        check(bSnap.hasFlashback && job.jobId.equals(bSnap.recordingJobId) && bSnap.recordingElapsedSec == 45,
                "Snapshot bot summary includes hasFlashback, recordingJobId, recordingElapsedSec");

        Path dir = Files.createTempDirectory("manhattan-rec-persist-");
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
            check(rJob != null && rJob.recording.enabled && rJob.recording.segmentSeconds == 420,
                    "RecordingPolicy must survive restart");
            check(origSession.equals(rJob.recordingSessionId),
                    "recordingSessionId must survive restart: " + rJob.recordingSessionId);
            check(rJob.nextSegmentSeq == 2,
                    "nextSegmentSeq must survive restart, got " + rJob.nextSegmentSeq);
            check(rJob.activeRecorders.isEmpty(),
                    "Stale activeRecorders must be cleared on server restart");

            reloaded.registerBot("u1", "Bot1", ClientMode.WORKER, List.of(), null, "minecraft:overworld", 0, 64, 0,
                    true, "0.43.6", null, null, 0);
            reloaded.claimWork("u1", "minecraft:overworld", 0, 64, 0, null);
            List<RecordingOrder> afterRestart = reloaded.tickRecording(clock.addAndGet(5000L));
            check(afterRestart.size() == 1 && origSession.equals(afterRestart.get(0).sessionId())
                            && afterRestart.get(0).segmentSeq() == 2,
                    "After restart, recording resumes same sessionId with nextSegmentSeq=2: " + afterRestart);
        } finally {
            FleetReliabilityTest.deleteTree(dir);
        }
        passed++;
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("RecordingCoordinatorTest failed: " + msg);
    }
}
