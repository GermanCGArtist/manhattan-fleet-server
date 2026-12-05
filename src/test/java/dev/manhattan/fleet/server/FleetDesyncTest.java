package dev.manhattan.fleet.server;

import dev.manhattan.fleet.server.FleetModels.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Client/server desync tests: the real {@link FleetManager} against a model of the real Manhattan client
 * ({@code FleetClient}), wired the way {@code FleetServerMod} wires them, with message latency, deaths, freezes,
 * disconnects, Editor actions and server restarts.
 *
 * <p>After every step the harness checks that the roster tells the truth about what each bot is doing:
 * <ul>
 *   <li><b>phantom idle</b> - a bot works a chunk the server does not show it on (the "IDLE while digging" bug);</li>
 *   <li><b>ghost work</b> - the server shows a bot on a chunk while the bot has no work;</li>
 *   <li><b>double work</b> - two bots work the same chunk;</li>
 *   <li><b>silent idle</b> - a claim answered "idle" with no reason;</li>
 *   <li>refused reports (work thrown away), lost chunks and owner-index drift.</li>
 * </ul>
 * A short mismatch is normal (a heartbeat is 3 s, plus latency); only one that lasts longer than {@link #TOLERANCE_MS}
 * counts.
 *
 * <p>The client model follows {@code FleetClient}: it keeps its grant through a death (it walks back to the chunk after
 * respawning), drops it on a disconnect and on a matching {@code stop}, sends a heartbeat every 3 s naming its grant and
 * epoch, resends unacknowledged reports, and asks for the next chunk with each DONE/DEFERRED report.
 */
final class FleetDesyncTest {
    private FleetDesyncTest() {}

    static final String OW = "minecraft:overworld";
    static final long STEP_MS = 250L;
    static final long HEARTBEAT_MS = 3_000L;
    static final long TOLERANCE_MS = 10_000L;

    static int runAll() {
        List<String> failed = new ArrayList<>();
        int n = 0;
        n += run(failed, FleetDesyncTest::testDeathMidChunk);
        n += run(failed, FleetDesyncTest::testDeathWithLongRecoveryAlone);
        n += run(failed, FleetDesyncTest::testDeathWithLongRecoveryChunkTakenByAnother);
        n += run(failed, FleetDesyncTest::testFreezeLeaseLapsesAlone);
        n += run(failed, FleetDesyncTest::testFreezeLeaseLapsesChunkTakenByAnother);
        n += run(failed, FleetDesyncTest::testEditorActions);
        n += run(failed, FleetDesyncTest::testDisconnectShortAndLong);
        n += run(failed, FleetDesyncTest::testServerRestart);
        n += run(failed, FleetDesyncTest::testDeathDuringHandOff);
        n += run(failed, FleetDesyncTest::testJobReaddedWithSameChunkKeys);
        n += run(failed, FleetDesyncTest::testChaos);
        if (!failed.isEmpty()) throw new AssertionError("FleetDesyncTest: " + failed.size() + " failed\n"
                + String.join("\n", failed));
        System.out.println("FleetDesyncTest: " + n + " tests passed.");
        return n;
    }

    private static int run(List<String> failed, Runnable test) {
        try {
            test.run();
            return 1;
        } catch (AssertionError e) {
            failed.add(e.getMessage());
            return 0;
        }
    }

    // ------------------------------------------------------------------ scenarios

    /** A bot dies mid-chunk and is back 5 s later: it keeps the chunk, the roster never loses it. */
    private static void testDeathMidChunk() {
        Sim s = new Sim(1, 2);
        s.job("a", 6);
        s.at(20_000, () -> s.death("u1", 5_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("death mid-chunk", true);
    }

    /** Dead, then busy surviving for 2 min (past the 60 s grace) with nobody else around: it keeps the chunk. */
    private static void testDeathWithLongRecoveryAlone() {
        Sim s = new Sim(2, 1);
        s.job("a", 3);
        s.at(20_000, () -> s.death("u1", 120_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("long recovery alone", true);
    }

    /**
     * Dead and busy past the grace while an idle bot takes the chunk: the dead bot must be told, not keep digging a
     * chunk that is someone else's.
     */
    private static void testDeathWithLongRecoveryChunkTakenByAnother() {
        Sim s = new Sim(3, 2);
        s.job("a", 2);
        s.at(20_000, () -> s.death("u1", 120_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("long recovery, chunk taken", false);
    }

    /** The game freezes for 45 s (no heartbeats, the lease runs out); nobody takes the chunk: it keeps it. */
    private static void testFreezeLeaseLapsesAlone() {
        Sim s = new Sim(4, 1);
        s.job("a", 3);
        s.at(15_000, () -> s.freeze("u1", 45_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("freeze alone", true);
    }

    /** The game freezes for 45 s and another bot takes the lapsed chunk: the frozen bot must be told once back. */
    private static void testFreezeLeaseLapsesChunkTakenByAnother() {
        Sim s = new Sim(5, 2);
        s.job("a", 2);
        s.at(15_000, () -> s.freeze("u1", 45_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("freeze, chunk taken", false);
    }

    /** Release, hold, resume, reassign, pause, resume and cancel while bots work. */
    private static void testEditorActions() {
        Sim s = new Sim(6, 3);
        String a = s.job("a", 10);
        String b = s.job("b", 6);
        s.at(20_000, () -> s.release("u1"));
        s.at(40_000, () -> s.hold("u2"));
        s.at(70_000, () -> s.resume("u2"));
        s.at(90_000, () -> s.reassign("u3", b));
        s.at(120_000, () -> s.pauseJob(a));
        s.at(160_000, () -> s.resumeJob(a));
        s.at(200_000, () -> s.unpin("u3"));
        s.runToEnd(40 * 60_000L);
        s.assertClean("editor actions", false);

        Sim c = new Sim(7, 3);
        String x = c.job("x", 12);
        c.job("y", 4);
        c.at(30_000, () -> c.cancelJob(x));
        c.runToEnd(30 * 60_000L);
        c.assertClean("cancel", false);
    }

    /**
     * B2 Los2, 2026-12-05: every job was cancelled and the project added again. The new job has the same chunk keys and
     * starts at epoch 1 again, so a bot drops each lease it already reported under the old job as a late copy. The
     * server must not keep re-sending (and renewing) that same lease: the bot stood still for good, shown WORKING.
     */
    private static void testJobReaddedWithSameChunkKeys() {
        Sim s = new Sim(11, 2);
        String old = s.job("los2", 10);
        s.at(4 * 60_000L, () -> {
            s.cancelJob(old);
            s.job("los2", 10);
        });
        s.runToEnd(40 * 60_000L);
        s.assertClean("job re-added with the same chunk keys", false);
    }

    /** A 10 s disconnect (inside the grace) and a 2 min one (past it). */
    private static void testDisconnectShortAndLong() {
        Sim s = new Sim(8, 2);
        s.job("a", 8);
        s.at(20_000, () -> s.disconnect("u1", 10_000));
        s.at(90_000, () -> s.disconnect("u2", 120_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("disconnects", false);
    }

    /** The fleet server restarts while every bot holds a chunk. */
    private static void testServerRestart() {
        Sim s = new Sim(9, 3);
        s.job("a", 9);
        s.at(25_000, () -> s.restartServer(8_000));
        s.runToEnd(30 * 60_000L);
        s.assertClean("server restart", false);
    }

    /** A bot dies right after reporting DONE, while the hand-off lease is still on its way. */
    private static void testDeathDuringHandOff() {
        Sim s = new Sim(10, 2);
        s.job("a", 6);
        s.onReport = (sim, uuid) -> {
            if ("u1".equals(uuid) && sim.handOffDeaths++ < 2) sim.death(uuid, 4_000);
        };
        s.runToEnd(30 * 60_000L);
        s.assertClean("death during hand-off", true);
    }

    /** Random deaths, freezes, disconnects, Editor actions and a restart, many seeds. */
    private static void testChaos() {
        List<String> bad = new ArrayList<>();
        for (long seed = 100; seed < 124; seed++) {
            Sim s = new Sim(seed, 5);
            List<String> jobs = List.of(s.job("a", 14), s.job("b", 10), s.job("c", 8));
            Random r = new Random(seed * 31);
            for (long t = 10_000; t < 20 * 60_000L; t += 2_000 + r.nextInt(8_000)) {
                String u = "u" + (1 + r.nextInt(5));
                String j = jobs.get(r.nextInt(jobs.size()));
                int roll = r.nextInt(100);
                if (roll < 25) s.at(t, () -> s.death(u, 2_000 + r.nextInt(r.nextInt(4) == 0 ? 150_000 : 8_000)));
                else if (roll < 40) s.at(t, () -> s.freeze(u, 5_000 + r.nextInt(60_000)));
                else if (roll < 50) s.at(t, () -> s.disconnect(u, 3_000 + r.nextInt(120_000)));
                else if (roll < 56) s.at(t, () -> s.release(u));
                else if (roll < 60) s.at(t, () -> s.hold(u));
                else if (roll < 68) s.at(t, () -> s.resume(u));
                else if (roll < 72) s.at(t, () -> s.reassign(u, j));
                else if (roll < 78) s.at(t, () -> s.unpin(u));
                else if (roll < 81) s.at(t, () -> s.pauseJob(j));
                else if (roll < 88) s.at(t, () -> s.resumeJob(j));
                else if (roll < 90) s.at(t, () -> s.restartServer(3_000 + r.nextInt(10_000)));
                else if (roll < 95) s.at(t, () -> s.stuck(u, 5_000 + r.nextInt(40_000)));
            }
            // afterwards: everyone back to work so the jobs can finish
            s.at(20 * 60_000L + 1, () -> {
                for (String u : s.clients.keySet()) {
                    s.resume(u);
                    s.unpin(u);
                }
                for (String j : jobs) s.resumeJob(j);
            });
            s.runToEnd(90 * 60_000L);
            try {
                s.assertClean("chaos seed " + seed, false);
            } catch (AssertionError e) {
                bad.add(e.getMessage());
            }
        }
        if (!bad.isEmpty()) throw new AssertionError(bad.size() + " chaos seed(s) failed\n" + String.join("\n", bad));
    }

    // ------------------------------------------------------------------ the simulation

    private record Msg(long at, String kind, Object body) {}

    private record Report(String msgId, String jobId, String chunkKey, ChunkState outcome, long epoch,
                          boolean wantNext, long[] nextSend) {}

    private record Heartbeat(String jobId, String chunkKey, long epoch, String phase) {}

    private record Claim(String claimId) {}

    private record Stop(String jobId, String reason) {}

    private record Ack(String msgId, boolean accepted, String reason, String chunkKey) {}

    /** The Manhattan client, as far as the fleet protocol goes. */
    private static final class Client {
        final String uuid;
        final String name;
        boolean online = true;
        long offlineUntil;
        WorkGrant grant;
        long workLeftMs;
        boolean claimInFlight;
        long lastClaimMs = -1_000_000L;
        String pendingClaimId;
        long nextHeartbeat;
        long nextOutbox;
        long frozenUntil;      // game frozen: no ticks at all
        long noProgressUntil;  // dead / respawning / fighting / swimming: ticks and heartbeats, no digging
        final Map<String, Report> outbox = new LinkedHashMap<>();
        final Set<String> reported = new HashSet<>();
        final ArrayDeque<Msg> toServer = new ArrayDeque<>();
        final ArrayDeque<Msg> toClient = new ArrayDeque<>();
        int msgSeq;
        int claimSeq;
        long mismatchSince = -1;
        long ghostSince = -1;

        Client(String uuid, String name) {
            this.uuid = uuid;
            this.name = name;
        }

        boolean frozen(long now) {
            return now < frozenUntil;
        }
    }

    interface ReportHook {
        void reported(Sim sim, String uuid);
    }

    static final class Sim {
        final AtomicLong clock = new AtomicLong(1_800_000_000_000L);
        final long start = clock.get();
        final Random rnd;
        FleetManager fm;
        boolean serverDown;
        long serverUpAt;
        Path storeDir;
        final Map<String, Client> clients = new LinkedHashMap<>();
        final List<String> jobIds = new ArrayList<>();
        final TreeMap<Long, List<Runnable>> events = new TreeMap<>();
        final List<String> violations = new ArrayList<>();
        final Map<String, Long> doubleSince = new HashMap<>();
        int refused;
        int handOffDeaths;
        ReportHook onReport;

        Sim(long seed, int bots) {
            rnd = new Random(seed);
            fm = new FleetManager(new FleetConfig(), clock::get);
            for (int i = 1; i <= bots; i++) {
                Client c = new Client("u" + i, "Bot" + i);
                clients.put(c.uuid, c);
                hello(c);
            }
        }

        long now() {
            return clock.get();
        }

        String job(String name, int chunks) {
            List<ChunkSpec> specs = new ArrayList<>();
            for (int i = 0; i < chunks; i++) {
                int x = i * 64;
                specs.add(new ChunkSpec(name + "/" + x + ",0", x / 16, 0, x, 0));
            }
            AssignmentPolicy p = new AssignmentPolicy();
            p.maxBots = 8;
            FleetJob j = fm.submitJob(name, name.toUpperCase(Locale.ROOT), "{}", OW, p, specs, List.of(), "Ed");
            jobIds.add(j.jobId);
            clock.addAndGet(1);
            return j.jobId;
        }

        void at(long offsetMs, Runnable r) {
            events.computeIfAbsent(start + offsetMs, k -> new ArrayList<>()).add(r);
        }

        // ---- messaging (one TCP connection per bot: in order, with latency)

        private void toServer(Client c, String kind, Object body) {
            if (!c.online) return;
            long at = Math.max(now() + 20 + rnd.nextInt(800), c.toServer.isEmpty() ? 0 : c.toServer.peekLast().at());
            c.toServer.add(new Msg(at, kind, body));
        }

        private void toClient(Client c, String kind, Object body) {
            if (!c.online || serverDown) return;
            long at = Math.max(now() + 20 + rnd.nextInt(800), c.toClient.isEmpty() ? 0 : c.toClient.peekLast().at());
            c.toClient.add(new Msg(at, kind, body));
        }

        // ---- server side (mirrors FleetServerMod)

        private void hello(Client c) {
            fm.registerBot(c.uuid, c.name, ClientMode.WORKER, List.of(), null, OW, 0, 64, 0);
        }

        private void serverHandle(Client c, Msg m) {
            switch (m.kind()) {
                case "claim" -> {
                    WorkGrant g = fm.claimWork(c.uuid, OW, 0, 64, 0, null);
                    g.claimId = ((Claim) m.body()).claimId();
                    if (g.idle) {
                        BotRecord b = fm.bot(c.uuid);
                        if (b != null && !b.held && (b.idleReason == null || b.idleReason.isBlank())) {
                            violation("silent idle: " + c.name + " got no work and no reason");
                        }
                    }
                    toClient(c, "lease", g);
                }
                case "heartbeat" -> {
                    Heartbeat h = (Heartbeat) m.body();
                    String lost = fm.updateHeartbeat(c.uuid, OW, 0, 64, 0, 20, 20, 10, false, h.jobId(), h.chunkKey(),
                            h.phase(), "", null, h.epoch(), false, "", null, null, 0);
                    if (lost != null) {
                        lostStops.add(c.name + ": " + lost);
                        toClient(c, "stop", new Stop(h.jobId(), lost));
                    }
                }
                case "report" -> {
                    Report r = (Report) m.body();
                    ReportResult res = fm.reportChunk(c.uuid, r.jobId(), r.chunkKey(), r.outcome(), "sim", r.epoch(),
                            r.msgId(), null);
                    toClient(c, "ack", new Ack(r.msgId(), res.accepted(), res.reason(), r.chunkKey()));
                    if (r.wantNext() && res.accepted() && !res.duplicate()) {
                        WorkGrant next = fm.claimWork(c.uuid, OW, 0, 64, 0, null);
                        toClient(c, "lease", next);
                    }
                    if (onReport != null) onReport.reported(this, c.uuid);
                }
                default -> throw new IllegalStateException(m.kind());
            }
        }

        private void sendStop(String uuid, String jobId, String reason) {
            toClient(clients.get(uuid), "stop", new Stop(jobId, reason));
        }

        // ---- events

        void death(String uuid, long recoveryMs) {
            Client c = clients.get(uuid);
            if (!c.online || serverDown) return;
            fm.onBotDeath(uuid);
            c.noProgressUntil = Math.max(c.noProgressUntil, now() + recoveryMs);
        }

        void stuck(String uuid, long ms) {
            Client c = clients.get(uuid);
            c.noProgressUntil = Math.max(c.noProgressUntil, now() + ms);
        }

        void freeze(String uuid, long ms) {
            Client c = clients.get(uuid);
            c.frozenUntil = Math.max(c.frozenUntil, now() + ms);
        }

        void disconnect(String uuid, long offlineMs) {
            Client c = clients.get(uuid);
            if (!c.online) return;
            if (!serverDown) fm.disconnectBot(uuid);
            goOffline(c, now() + offlineMs);
        }

        private void goOffline(Client c, long until) {
            c.online = false;
            c.offlineUntil = until;
            c.toServer.clear();
            c.toClient.clear();
            // FleetClient.resetSession: the grant and the claim are gone, the outbox stays
            c.grant = null;
            c.claimInFlight = false;
            c.pendingClaimId = null;
            c.mismatchSince = -1;
            c.ghostSince = -1;
        }

        void restartServer(long downMs) {
            if (serverDown) return;
            try {
                if (storeDir == null) storeDir = Files.createTempDirectory("fleet-desync-"); // one store, like the server
                Path dir = storeDir;
                FleetStore store = new FleetStore(dir.resolve("manhattan-fleet.json"));
                for (FleetJob j : fm.drainUnsavedProjects()) store.saveProjectIfAbsent(j.projectHash, j.projectJson);
                store.saveNowAndFlush(fm.exportState());
                store.close();
                FleetManager reloaded = new FleetManager(new FleetConfig(), clock::get);
                FleetStore store2 = new FleetStore(dir.resolve("manhattan-fleet.json"));
                reloaded.importState(store2.load().state());
                store2.close();
                fm = reloaded;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            serverDown = true;
            serverUpAt = now() + downMs;
            for (Client c : clients.values()) {
                if (c.online) goOffline(c, serverUpAt + rnd.nextInt(5_000));
            }
        }

        void release(String uuid) {
            if (!serverDown && fm.stopWorker(uuid, false)) sendStop(uuid, "", "Chunk released by Ed");
        }

        void hold(String uuid) {
            if (!serverDown && fm.stopWorker(uuid, true)) sendStop(uuid, "", "Stopped & held by Ed");
        }

        void resume(String uuid) {
            if (!serverDown) fm.resumeWorker(uuid);
        }

        void unpin(String uuid) {
            if (!serverDown) fm.unpinWorker(uuid);
        }

        void reassign(String uuid, String jobId) {
            if (!serverDown && fm.reassignWorker(uuid, jobId)) sendStop(uuid, "", "Reassigned to " + jobId + " by Ed");
        }

        void pauseJob(String jobId) {
            if (!serverDown) fm.pauseJob(jobId);
        }

        void resumeJob(String jobId) {
            if (!serverDown) fm.resumeJob(jobId);
        }

        void cancelJob(String jobId) {
            if (serverDown) return;
            for (String u : fm.cancelJobAndListWorkers(jobId)) sendStop(u, jobId, "Job " + jobId + " cancelled by Ed");
        }

        // ---- client side (mirrors FleetClient)

        private void clientHandle(Client c, Msg m) {
            switch (m.kind()) {
                case "lease" -> acceptLease(c, (WorkGrant) m.body());
                case "stop" -> {
                    Stop s = (Stop) m.body();
                    boolean matches = s.jobId().isBlank() || (c.grant != null && s.jobId().equals(c.grant.jobId));
                    if (matches) {
                        c.grant = null;
                        c.claimInFlight = false;
                        c.lastClaimMs = 0L;
                    }
                }
                case "ack" -> {
                    Ack a = (Ack) m.body();
                    c.outbox.remove(a.msgId());
                    if (!a.accepted()) {
                        refused++;
                        refusedReasons.add(c.name + " " + a.chunkKey() + ": " + a.reason());
                    }
                }
                default -> throw new IllegalStateException(m.kind());
            }
        }

        final List<String> refusedReasons = new ArrayList<>();
        /** Bots told to drop a chunk they were digging: right when another bot has it, wasted work otherwise. */
        final List<String> lostStops = new ArrayList<>();

        private void acceptLease(Client c, WorkGrant g) {
            if (g.claimId != null && c.pendingClaimId != null && !g.claimId.equals(c.pendingClaimId)) {
                if (g.idle) return;
            }
            c.claimInFlight = false;
            c.pendingClaimId = null;
            if (g.idle) return;
            if (c.reported.contains(g.chunkKey + "#" + g.leaseEpoch)) return;
            if (c.grant != null && !g.chunkKey.equals(c.grant.chunkKey)) return; // keeps the current one
            boolean fresh = c.grant == null || !g.chunkKey.equals(c.grant.chunkKey);
            c.grant = g;
            if (fresh) c.workLeftMs = 15_000 + rnd.nextInt(45_000);
        }

        private void clientTick(Client c) {
            long now = now();
            if (!c.online) {
                if (!serverDown && now >= c.offlineUntil) {
                    c.online = true;
                    hello(c);
                    c.nextHeartbeat = now;
                    c.lastClaimMs = -1_000_000L;
                }
                return;
            }
            if (c.frozen(now)) return;

            if (now >= c.nextHeartbeat) {
                c.nextHeartbeat = now + HEARTBEAT_MS;
                if (c.grant != null) {
                    toServer(c, "heartbeat", new Heartbeat(c.grant.jobId, c.grant.chunkKey, c.grant.leaseEpoch, "WORKING"));
                } else {
                    toServer(c, "heartbeat", new Heartbeat(null, null, 0L, "IDLE"));
                }
            }
            if (now >= c.nextOutbox) {
                c.nextOutbox = now + 3_000L;
                for (Report r : c.outbox.values()) toServer(c, "report", r);
            }

            if (c.grant != null) {
                if (now >= c.noProgressUntil) c.workLeftMs -= STEP_MS;
                if (c.workLeftMs <= 0) {
                    WorkGrant g = c.grant;
                    boolean defer = rnd.nextInt(10) == 0;
                    Report r = new Report(c.uuid + "-" + (++c.msgSeq), g.jobId, g.chunkKey,
                            defer ? ChunkState.DEFERRED : ChunkState.DONE, g.leaseEpoch, true, new long[]{0});
                    c.reported.add(g.chunkKey + "#" + g.leaseEpoch);
                    c.outbox.put(r.msgId(), r);
                    toServer(c, "report", r);
                    c.grant = null;
                    c.claimInFlight = true; // the hand-off answers like a claim
                    c.lastClaimMs = now;
                }
            } else {
                boolean due = c.claimInFlight ? now - c.lastClaimMs >= 4_000L : now - c.lastClaimMs >= 2_500L;
                if (due) {
                    c.claimInFlight = true;
                    c.lastClaimMs = now;
                    c.pendingClaimId = c.uuid + "-claim-" + (++c.claimSeq);
                    toServer(c, "claim", new Claim(c.pendingClaimId));
                }
            }
        }

        // ---- the loop

        void runToEnd(long maxMs) {
            long end = start + maxMs;
            long serverTickAt = now();
            while (now() < end) {
                long now = now();
                // scripted events
                while (!events.isEmpty() && events.firstKey() <= now) {
                    for (Runnable r : events.pollFirstEntry().getValue()) r.run();
                }
                if (serverDown && now >= serverUpAt) serverDown = false;

                // deliveries
                for (Client c : clients.values()) {
                    if (!serverDown) {
                        while (!c.toServer.isEmpty() && c.toServer.peekFirst().at() <= now && c.online) {
                            serverHandle(c, c.toServer.pollFirst());
                        }
                    }
                    while (!c.toClient.isEmpty() && c.toClient.peekFirst().at() <= now && !c.frozen(now)) {
                        clientHandle(c, c.toClient.pollFirst());
                    }
                }
                if (!serverDown && now >= serverTickAt) {
                    serverTickAt = now + 1_000L;
                    fm.tick(now);
                }
                for (Client c : clients.values()) clientTick(c);
                if (!serverDown) checkInvariants();

                if (events.isEmpty() && allSettled() && clients.values().stream().allMatch(c -> c.outbox.isEmpty())) break;
                clock.addAndGet(STEP_MS);
            }
        }

        boolean allSettled() {
            for (FleetJob j : fm.jobsView().values()) {
                if (j.status == JobStatus.CANCELLED) continue;
                for (ChunkEntry ce : j.chunks.values()) {
                    if (ce.state != ChunkState.DONE && ce.state != ChunkState.FAILED) return false;
                }
            }
            return true;
        }

        private void checkInvariants() {
            long now = now();
            Map<String, List<Client>> onChunk = new HashMap<>();
            for (Client c : clients.values()) {
                if (!c.online || c.frozen(now)) {
                    c.mismatchSince = -1;
                    c.ghostSince = -1;
                    continue;
                }
                BotRecord b = fm.bot(c.uuid);
                if (b == null) continue;
                if (c.grant != null) {
                    onChunk.computeIfAbsent(c.grant.jobId + "|" + c.grant.chunkKey, k -> new ArrayList<>()).add(c);
                    FleetJob job = fm.jobsView().get(c.grant.jobId);
                    ChunkEntry ce = job == null ? null : job.chunks.get(c.grant.chunkKey);
                    boolean truthful = c.grant.chunkKey.equals(b.activeChunkKey) && ce != null
                            && ce.state == ChunkState.CLAIMED && c.uuid.equals(ce.ownerUuid);
                    if (truthful) {
                        c.mismatchSince = -1;
                    } else if (c.mismatchSince < 0) {
                        c.mismatchSince = now;
                    } else if (now - c.mismatchSince > TOLERANCE_MS) {
                        violation("phantom idle: " + c.name + " works " + c.grant.chunkKey + " (epoch "
                                + c.grant.leaseEpoch + ") but the server shows chunk=" + b.activeChunkKey + " phase="
                                + b.phase + ", chunk " + (ce == null ? "gone" : ce.state + " owner=" + ce.ownerName
                                + " epoch " + ce.leaseEpoch));
                        c.mismatchSince = -1;
                    }
                    c.ghostSince = -1;
                } else {
                    c.mismatchSince = -1;
                    boolean ghost = b.activeChunkKey != null && !b.held;
                    if (!ghost) {
                        c.ghostSince = -1;
                    } else if (c.ghostSince < 0) {
                        c.ghostSince = now;
                    } else if (now - c.ghostSince > TOLERANCE_MS) {
                        violation("ghost work: the server shows " + c.name + " on " + b.activeChunkKey
                                + " but the bot has no work");
                        c.ghostSince = -1;
                    }
                }
            }
            Set<String> seen = new HashSet<>();
            for (Map.Entry<String, List<Client>> e : onChunk.entrySet()) {
                if (e.getValue().size() < 2) continue;
                seen.add(e.getKey());
                long since = doubleSince.computeIfAbsent(e.getKey(), k -> now);
                if (now - since > TOLERANCE_MS) {
                    StringBuilder who = new StringBuilder();
                    for (Client c : e.getValue()) who.append(c.name).append(" (epoch ").append(c.grant.leaseEpoch).append(") ");
                    violation("double work on " + e.getKey() + ": " + who.toString().trim());
                    doubleSince.put(e.getKey(), now);
                }
            }
            doubleSince.keySet().retainAll(seen);
            String idx = fm.verifyOwnerIndex();
            if (idx != null) violation("owner index: " + idx);
        }

        private void violation(String v) {
            long t = (now() - start) / 1000;
            if (violations.size() < 200) violations.add("t=" + t + "s " + v);
        }

        void assertClean(String name, boolean noRefusals) {
            List<String> problems = new ArrayList<>(violations);
            if (!allSettled()) {
                StringBuilder left = new StringBuilder();
                for (FleetJob j : fm.jobsView().values()) {
                    for (ChunkEntry ce : j.chunks.values()) {
                        if (ce.state != ChunkState.DONE && ce.state != ChunkState.FAILED) {
                            left.append(ce.chunkKey).append('=').append(ce.state).append(' ');
                        }
                    }
                }
                StringBuilder bots = new StringBuilder();
                for (Client c : clients.values()) {
                    BotRecord b = fm.bot(c.uuid);
                    bots.append("\n    ").append(c.name).append(c.online ? "" : " OFFLINE")
                            .append(" client=").append(c.grant == null ? "-" : c.grant.chunkKey + "#" + c.grant.leaseEpoch)
                            .append(c.claimInFlight ? " claiming" : "")
                            .append(" | server phase=").append(b == null ? "?" : b.phase)
                            .append(" chunk=").append(b == null ? "?" : b.activeChunkKey)
                            .append(" held=").append(b != null && b.held)
                            .append(" pinned=").append(b == null ? "?" : b.pinnedJobId)
                            .append(" why=").append(b == null ? "?" : b.idleReason);
                }
                StringBuilder js = new StringBuilder();
                for (FleetJob j : fm.jobsView().values()) js.append(j.jobId).append('=').append(j.status).append(' ');
                problems.add("jobs never finished: " + left.toString().trim() + "\n    jobs: " + js + bots);
            }
            if (noRefusals && refused > 0) problems.add(refused + " report(s) refused: " + refusedReasons);
            if (noRefusals && !lostStops.isEmpty()) problems.add(lostStops.size() + " bot(s) lost their chunk: " + lostStops);
            if (!problems.isEmpty()) {
                StringBuilder sb = new StringBuilder(name + ": " + problems.size() + " problem(s)");
                for (int i = 0; i < Math.min(12, problems.size()); i++) sb.append("\n  ").append(problems.get(i));
                throw new AssertionError(sb.toString());
            }
        }
    }
}
