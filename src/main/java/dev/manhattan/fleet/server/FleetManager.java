package dev.manhattan.fleet.server;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import dev.manhattan.fleet.server.FleetModels.*;
import dev.manhattan.fleet.wire.FleetWire;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Pure-Java fleet coordinator managing concurrent jobs, assignment policies, chunk leases,
 * 60-second rejoin grace, 1-chunk spatial separation, bed-pool assignments, and snapshots.
 *
 * <p>Reliability rules (protocol v2):
 * <ul>
 *   <li>Every grant raises the chunk's {@code leaseEpoch}. A report or lease renewal must name the current
 *       epoch, so a bot whose lease ran out can never finish or fail a chunk someone else now holds.</li>
 *   <li>Reports carry a {@code msgId}; the last one applied is kept on the chunk (and saved), so a report
 *       resent after a lost acknowledgement or a restart is answered again without being applied twice.</li>
 *   <li>A bot whose lease expired while nobody else took the chunk may still report it (same epoch).</li>
 * </ul>
 */
public final class FleetManager {
    private FleetConfig config;
    private final LongSupplier clockMs;
    private final SleepCoordinator sleepCoordinator;
    private final ChestCoordinator chestCoordinator;
    private final RecordingCoordinator recordingCoordinator;

    private final Map<String, FleetJob> jobs = new LinkedHashMap<>();
    private final Map<String, BotRecord> bots = new LinkedHashMap<>();
    private final Map<String, ProjectMeta> projectMetaCache = new HashMap<>();
    private final List<RecordingCoordinator.RecordingOrder> pendingRecordingOrders = new ArrayList<>();
    private int jobCounter = 1;
    private boolean dirty = false;
    private long lastTickMs = Long.MIN_VALUE;
    /** Shared hazards (death sites), newest last. */
    private final List<HazardRecord> hazards = new ArrayList<>();
    /**
     * Owner index: bot uuid -> chunks it owns (CLAIMED or DISCONNECTED_GRACE). Every owner change goes through
     * {@link #setOwner} / {@link #clearChunkOwner}, so it only has to be rebuilt after a load.
     */
    private final Map<String, LinkedHashMap<String, OwnedRef>> owned = new HashMap<>();
    /** Jobs submitted since the last save whose project still has to be written to disk. */
    private final List<FleetJob> unsavedProjects = new ArrayList<>();

    private static final int DEFAULT_CHUNK_SIZE = 16;

    private record TaskMeta(String id, String kind, Boolean waitForPrevious) {}

    private record ProjectMeta(int chunkSize, Map<String, TaskMeta> tasks) {}

    private record EligibleTask(String taskId, boolean spatiallyGated, List<String> precedingTaskIds) {}

    private record OwnedRef(FleetJob job, ChunkEntry ce) {
        String key() {
            return job.jobId + "|" + ce.chunkKey;
        }
    }

    public FleetManager(FleetConfig config, LongSupplier clockMs) {
        this.config = Objects.requireNonNull(config, "config");
        this.config.ensureInitialized();
        this.clockMs = Objects.requireNonNull(clockMs, "clockMs");
        this.sleepCoordinator = new SleepCoordinator(config.sleepTimeoutSeconds * 1000L);
        this.chestCoordinator = new ChestCoordinator();
        this.recordingCoordinator = new RecordingCoordinator(config.recordingFailureCooldownSeconds * 1000L);
    }

    /** Applies a reloaded {@code config/manhattan-fleet.json} (leases, grace, buffer, retries...). */
    public void updateConfig(FleetConfig newConfig) {
        if (newConfig == null) return;
        newConfig.ensureInitialized();
        this.config = newConfig;
        this.recordingCoordinator.setFailureCooldownMs(newConfig.recordingFailureCooldownSeconds * 1000L);
    }

    public FleetConfig config() {
        return config;
    }

    public SleepCoordinator sleepCoordinator() {
        return sleepCoordinator;
    }

    public ChestCoordinator chestCoordinator() {
        return chestCoordinator;
    }

    public RecordingCoordinator recordingCoordinator() {
        return recordingCoordinator;
    }

    public boolean consumeDirty() {
        boolean was = dirty;
        dirty = false;
        return was;
    }

    /** Marks state as changed (for changes made through the chest coordinator). */
    public void markDirty() {
        dirty = true;
    }

    public Map<String, FleetJob> jobsView() {
        return Collections.unmodifiableMap(jobs);
    }

    public Collection<BotRecord> botsView() {
        return Collections.unmodifiableCollection(bots.values());
    }

    public BotRecord bot(String uuid) {
        return bots.get(uuid);
    }

    // ------------------------------------------------------------------ Persistence

    public void loadPersistedJobs(List<FleetJob> persisted) {
        jobs.clear();
        pendingRecordingOrders.clear();
        recordingCoordinator.clearCooldowns();
        int maxNum = 0;
        if (persisted != null) {
            long now = clockMs.getAsLong();
            long graceMs = config.rejoinGraceSeconds * 1000L;
            for (FleetJob job : persisted) {
                if (job == null || job.jobId == null || job.jobId.isBlank()) continue;
                job.ensureInitialized();
                job.activeRecorders.clear();
                // On server restart, convert any stale CLAIMED leases into DISCONNECTED_GRACE so
                // auto-reconnecting bots can still inherit their chunk during the grace window.
                for (ChunkEntry ce : job.chunks.values()) {
                    if (ce.state == ChunkState.CLAIMED) {
                        if (graceMs > 0 && ce.ownerUuid != null) {
                            ce.state = ChunkState.DISCONNECTED_GRACE;
                            ce.graceExpiresAtMs = now + graceMs;
                        } else {
                            resetChunk(ce, ChunkState.PENDING);
                        }
                    } else if (ce.state == ChunkState.DEFERRED && ce.tries >= config.maxChunkRetries) {
                        resetChunk(ce, ChunkState.FAILED);
                        if (ce.reason == null || ce.reason.isBlank()) {
                            ce.reason = "max retries " + config.maxChunkRetries;
                        }
                        dirty = true;
                    }
                }
                jobs.put(job.jobId, job);
                if (job.jobId.startsWith("job_")) {
                    try {
                        maxNum = Math.max(maxNum, Integer.parseInt(job.jobId.substring(4)));
                    } catch (NumberFormatException ignored) {
                        // a hand-named job id: it simply does not count for the next number
                    }
                }
            }
        }
        jobCounter = Math.max(jobCounter, maxNum + 1);
        normalizeQueuePositions();
        rebuildOwnerIndex();
        for (FleetJob job : jobs.values()) checkJobCompletion(job);
    }

    /** Restores everything a {@link FleetStore} saved: jobs, bots (all offline), hazards and chest stock. */
    public void importState(FleetStore.PersistedState st) {
        if (st == null) return;
        loadPersistedJobs(st.jobs);
        jobCounter = Math.max(jobCounter, st.jobCounter);
        bots.clear();
        if (st.bots != null) {
            for (FleetStore.PersistedBot pb : st.bots) {
                if (pb == null || pb.uuid == null || pb.uuid.isBlank()) continue;
                BotRecord b = new BotRecord();
                b.uuid = pb.uuid;
                b.name = pb.name;
                b.mode = pb.mode == null ? ClientMode.LOCAL : pb.mode;
                b.tags = pb.tags != null ? new ArrayList<>(pb.tags) : new ArrayList<>();
                b.held = pb.held;
                b.activeJobId = pb.activeJobId;
                b.pinnedJobId = pb.pinnedJobId;
                b.assignedBed = pb.assignedBed != null && pb.assignedBed.length == 3 ? pb.assignedBed.clone() : null;
                b.online = false;
                b.phase = b.held ? "HELD" : "OFFLINE";
                bots.put(b.uuid, b);
            }
        }
        hazards.clear();
        if (st.hazards != null) {
            for (HazardRecord h : st.hazards) if (h != null) hazards.add(h);
        }
        pruneHazards(clockMs.getAsLong());
        chestCoordinator.importChests(st.chests);
    }

    /** Everything worth keeping over a restart, for {@link FleetStore#saveAsync}. */
    public FleetStore.PersistedState exportState() {
        FleetStore.PersistedState st = new FleetStore.PersistedState();
        st.jobCounter = jobCounter;
        st.jobs.addAll(jobs.values());
        for (BotRecord b : bots.values()) {
            FleetStore.PersistedBot pb = new FleetStore.PersistedBot();
            pb.uuid = b.uuid;
            pb.name = b.name;
            pb.mode = b.mode;
            pb.tags = new ArrayList<>(b.tags);
            pb.held = b.held;
            pb.activeJobId = b.activeJobId;
            pb.pinnedJobId = b.pinnedJobId;
            pb.assignedBed = b.assignedBed;
            st.bots.add(pb);
        }
        st.hazards.addAll(hazards);
        st.chests.addAll(chestCoordinator.exportChests());
        return st;
    }

    /** Jobs whose project still has to be written by the store; clears the list. */
    public List<FleetJob> drainUnsavedProjects() {
        List<FleetJob> out = new ArrayList<>(unsavedProjects);
        unsavedProjects.clear();
        return out;
    }

    // ------------------------------------------------------------------ Owner index

    private void rebuildOwnerIndex() {
        owned.clear();
        for (FleetJob job : jobs.values()) {
            for (ChunkEntry ce : job.chunks.values()) {
                boolean owns = ce.state == ChunkState.CLAIMED || ce.state == ChunkState.DISCONNECTED_GRACE;
                if (owns && ce.ownerUuid != null) {
                    indexAdd(ce.ownerUuid, job, ce);
                } else if (owns) {
                    resetChunk(ce, ChunkState.PENDING);
                } else if (ce.ownerUuid != null) {
                    ce.ownerUuid = null;
                    ce.ownerName = null;
                }
            }
        }
    }

    private void indexAdd(String uuid, FleetJob job, ChunkEntry ce) {
        OwnedRef ref = new OwnedRef(job, ce);
        owned.computeIfAbsent(uuid, k -> new LinkedHashMap<>()).put(ref.key(), ref);
    }

    private void indexRemove(String uuid, FleetJob job, ChunkEntry ce) {
        if (uuid == null) return;
        LinkedHashMap<String, OwnedRef> m = owned.get(uuid);
        if (m == null) return;
        m.remove(job.jobId + "|" + ce.chunkKey);
        if (m.isEmpty()) owned.remove(uuid);
    }

    /** Chunks a bot owns right now (a copy, so states may change while iterating). */
    private List<OwnedRef> ownedBy(String uuid) {
        LinkedHashMap<String, OwnedRef> m = owned.get(uuid);
        return m == null ? List.of() : new ArrayList<>(m.values());
    }

    /** Distinct owners of chunks of {@code job}, not counting {@code exceptUuid}. */
    private int ownersOf(FleetJob job, String exceptUuid) {
        int n = 0;
        for (Map.Entry<String, LinkedHashMap<String, OwnedRef>> e : owned.entrySet()) {
            if (e.getKey().equals(exceptUuid)) continue;
            for (OwnedRef r : e.getValue().values()) {
                if (r.job() == job) {
                    n++;
                    break;
                }
            }
        }
        return n;
    }

    /** Checks the owner index against the chunk states (tests). Returns null when they agree. */
    String verifyOwnerIndex() {
        int indexed = 0;
        for (var m : owned.values()) indexed += m.size();
        int actual = 0;
        for (FleetJob job : jobs.values()) {
            for (ChunkEntry ce : job.chunks.values()) {
                boolean shouldOwn = ce.state == ChunkState.CLAIMED || ce.state == ChunkState.DISCONNECTED_GRACE;
                if (shouldOwn != (ce.ownerUuid != null)) {
                    return job.jobId + "/" + ce.chunkKey + " state " + ce.state + " owner " + ce.ownerUuid;
                }
                if (ce.ownerUuid == null) continue;
                actual++;
                var m = owned.get(ce.ownerUuid);
                if (m == null || !m.containsKey(job.jobId + "|" + ce.chunkKey)) {
                    return "index misses " + job.jobId + "/" + ce.chunkKey + " of " + ce.ownerName;
                }
            }
        }
        return indexed == actual ? null : "index holds " + indexed + " chunk(s), states say " + actual;
    }

    // ------------------------------------------------------------------ Bot Lifecycle

    public BotRecord registerBot(String uuid, String name, ClientMode mode, List<String> tags, int[] localBed,
                                 String dimension, int x, int y, int z) {
        return registerBot(uuid, name, mode, tags, localBed, dimension, x, y, z, false, "", null, null, 0);
    }

    public BotRecord registerBot(String uuid, String name, ClientMode mode, List<String> tags, int[] localBed,
                                 String dimension, int x, int y, int z,
                                 boolean hasFlashback, String flashbackVersion,
                                 String recordingJobId, String recordingSlotId, int recordingElapsedSec) {
        long now = clockMs.getAsLong();
        BotRecord rec = bots.computeIfAbsent(uuid, k -> {
            BotRecord b = new BotRecord();
            b.uuid = uuid;
            return b;
        });
        rec.name = name;
        rec.mode = mode == null ? ClientMode.LOCAL : mode;
        rec.tags = tags != null ? new ArrayList<>(tags) : new ArrayList<>();
        rec.online = true;
        rec.dimension = dimension != null ? dimension : "minecraft:overworld";
        rec.x = x;
        rec.y = y;
        rec.z = z;
        rec.localBed = (localBed != null && localBed.length == 3) ? localBed.clone() : null;
        rec.lastHeartbeatMs = now;
        rec.disconnectedAtMs = 0L;
        rec.hasFlashback = hasFlashback;
        rec.flashbackVersion = flashbackVersion != null ? flashbackVersion : "";
        rec.recordingJobId = (recordingJobId != null && !recordingJobId.isBlank()) ? recordingJobId : null;
        rec.recordingSlotId = (recordingSlotId != null && !recordingSlotId.isBlank()) ? recordingSlotId : null;
        rec.recordingElapsedSec = Math.max(0, recordingElapsedSec);
        if (rec.held) rec.phase = "HELD";
        dirty = true;
        return rec;
    }

    public SleepCoordinator.SleepOrder disconnectBot(String uuid) {
        long now = clockMs.getAsLong();
        BotRecord bot = bots.get(uuid);
        if (bot != null) {
            bot.online = false;
            bot.disconnectedAtMs = now;
            bot.phase = "OFFLINE";
            bot.recordingJobId = null;
            bot.recordingSlotId = null;
            bot.recordingElapsedSec = 0;
        }

        // Put any active CLAIMED chunk into DISCONNECTED_GRACE so a rejoining bot inherits it.
        long graceMs = config.rejoinGraceSeconds * 1000L;
        for (OwnedRef r : ownedBy(uuid)) {
            ChunkEntry ce = r.ce();
            if (ce.state == ChunkState.CLAIMED) {
                if (graceMs > 0) {
                    ce.state = ChunkState.DISCONNECTED_GRACE;
                    ce.graceExpiresAtMs = now + graceMs;
                } else {
                    clearChunkOwner(r.job(), ce, ChunkState.PENDING);
                }
                dirty = true;
            }
        }

        chestCoordinator.releaseAllForBot(uuid);
        chestCoordinator.dropReservationsOf(uuid);
        List<RecordingCoordinator.RecordingOrder> recOrders =
                recordingCoordinator.onBotUnavailable(uuid, now, jobs.values(), bots.values());
        if (!recOrders.isEmpty()) {
            pendingRecordingOrders.addAll(recOrders);
            dirty = true;
        }
        return sleepCoordinator.onBotUnavailable(uuid, now, bots.values());
    }

    public SleepCoordinator.SleepOrder onBotDeath(String uuid) {
        long now = clockMs.getAsLong();
        BotRecord bot = bots.get(uuid);
        if (bot != null) {
            bot.inDanger = true;
            bot.activeChunkKey = null;
            bot.phase = "DEAD";
            bot.alertSummary = "Died; chunk held for its return";
            bot.recordingJobId = null;
            bot.recordingSlotId = null;
            bot.recordingElapsedSec = 0;
        }
        // The client keeps its grant through a death and goes back to the same chunk after respawning, so the
        // chunk is held like after a disconnect: the bot's next heartbeat (or claim) takes it back, same epoch.
        // Releasing it outright left the bot working a chunk the roster showed as free (IDLE, stale reports).
        long graceMs = config.rejoinGraceSeconds * 1000L;
        for (OwnedRef r : ownedBy(uuid)) {
            ChunkEntry ce = r.ce();
            if (ce.state == ChunkState.CLAIMED && graceMs > 0) {
                ce.state = ChunkState.DISCONNECTED_GRACE;
                ce.graceExpiresAtMs = now + graceMs;
            } else if (ce.state != ChunkState.DISCONNECTED_GRACE) {
                clearChunkOwner(r.job(), ce, ChunkState.PENDING);
            }
            dirty = true;
        }
        chestCoordinator.releaseAllForBot(uuid);
        chestCoordinator.dropReservationsOf(uuid);
        List<RecordingCoordinator.RecordingOrder> recOrders =
                recordingCoordinator.onBotUnavailable(uuid, now, jobs.values(), bots.values());
        if (!recOrders.isEmpty()) {
            pendingRecordingOrders.addAll(recOrders);
            dirty = true;
        }
        return sleepCoordinator.onBotUnavailable(uuid, now, bots.values());
    }

    public void updateHeartbeat(String uuid, String dimension, int x, int y, int z,
                                double health, int food, int freeSlots, boolean inDanger,
                                String activeJobId, String activeChunkKey, String phase,
                                String alertSummary, int[] localBed) {
        updateHeartbeat(uuid, dimension, x, y, z, health, food, freeSlots, inDanger, activeJobId, activeChunkKey,
                phase, alertSummary, localBed, 0L);
    }

    /** Heartbeat; renews the bot's lease only when {@code leaseEpoch} names the current grant (0 = any). */
    public void updateHeartbeat(String uuid, String dimension, int x, int y, int z,
                                double health, int food, int freeSlots, boolean inDanger,
                                String activeJobId, String activeChunkKey, String phase,
                                String alertSummary, int[] localBed, long leaseEpoch) {
        updateHeartbeat(uuid, dimension, x, y, z, health, food, freeSlots, inDanger, activeJobId, activeChunkKey,
                phase, alertSummary, localBed, leaseEpoch, null, null, null, null, 0);
    }

    /**
     * Heartbeat including optional Flashback recording state. Returns why the bot must stop when it names a chunk it
     * no longer holds (see {@link #lostLeaseReason}), else null.
     */
    public String updateHeartbeat(String uuid, String dimension, int x, int y, int z,
                                double health, int food, int freeSlots, boolean inDanger,
                                String activeJobId, String activeChunkKey, String phase,
                                String alertSummary, int[] localBed, long leaseEpoch,
                                Boolean hasFlashback, String flashbackVersion,
                                String recordingJobId, String recordingSlotId, int recordingElapsedSec) {
        long now = clockMs.getAsLong();
        BotRecord bot = bots.get(uuid);
        if (bot == null) return null;
        bot.online = true;
        if (dimension != null && !dimension.isBlank()) bot.dimension = dimension;
        bot.x = x;
        bot.y = y;
        bot.z = z;
        bot.health = health;
        bot.food = food;
        bot.freeSlots = freeSlots;
        bot.inDanger = inDanger;
        if (phase != null && !bot.held) bot.phase = phase;
        if (alertSummary != null) bot.alertSummary = alertSummary;
        if (localBed != null && localBed.length == 3) bot.localBed = localBed.clone();
        if (hasFlashback != null) bot.hasFlashback = hasFlashback;
        if (flashbackVersion != null) bot.flashbackVersion = flashbackVersion;
        bot.recordingJobId = (recordingJobId != null && !recordingJobId.isBlank()) ? recordingJobId : null;
        bot.recordingSlotId = (recordingSlotId != null && !recordingSlotId.isBlank()) ? recordingSlotId : null;
        bot.recordingElapsedSec = Math.max(0, recordingElapsedSec);
        bot.lastHeartbeatMs = now;

        if (bot.recordingJobId != null) {
            FleetJob recJob = jobs.get(bot.recordingJobId);
            if (recJob != null && recJob.activeRecorders != null) {
                for (RecordingSlot slot : recJob.activeRecorders) {
                    if (slot != null && uuid.equals(slot.botUuid)
                            && (bot.recordingSlotId == null || bot.recordingSlotId.equals(slot.slotId))) {
                        slot.elapsedSec = bot.recordingElapsedSec;
                    }
                }
            }
        }

        // Renew the active lease when it is the one this bot holds.
        if (activeJobId == null || activeChunkKey == null) return null;
        FleetJob job = jobs.get(activeJobId);
        ChunkEntry ce = job == null ? null : job.chunks.get(activeChunkKey);
        if (ce != null && ce.state == ChunkState.CLAIMED && uuid.equals(ce.ownerUuid)
                && (leaseEpoch <= 0 || leaseEpoch == ce.leaseEpoch)) {
            ce.leaseExpiresAtMs = now + config.leaseTtlSeconds * 1000L;
            restoreRosterChunk(bot, job, ce);
            return null;
        }
        if (ce != null && canReadopt(bot, job, ce, leaseEpoch, now)) {
            // Back from a death (chunk held in grace) or from a lapsed lease nobody else took: the bot is
            // still on this chunk, so it keeps it with the same epoch and its reports stay valid.
            setOwner(job, ce, bot);
            ce.state = ChunkState.CLAIMED;
            ce.leaseExpiresAtMs = now + config.leaseTtlSeconds * 1000L;
            ce.graceExpiresAtMs = 0L;
            ce.nextRetryAtMs = 0L;
            restoreRosterChunk(bot, job, ce);
            dirty = true;
            return null;
        }
        return lostLeaseReason(bot, job, ce, activeJobId, activeChunkKey, leaseEpoch);
    }

    /**
     * Why a bot that names {@code chunkKey} in its heartbeat no longer holds it, or null when that is not certain (it
     * still owns the chunk under a newer epoch, or already owns other work, so the heartbeat crossed a hand-off or a
     * stop on the wire). The bot is told to stop: otherwise it digs a chunk someone else has, its report is refused,
     * and the roster shows it IDLE all the while.
     */
    private String lostLeaseReason(BotRecord bot, FleetJob job, ChunkEntry ce, String jobId, String chunkKey,
                                   long leaseEpoch) {
        if (leaseEpoch <= 0) return null;                          // an old client: no epoch, no certainty
        if (ce != null && bot.uuid.equals(ce.ownerUuid)) return null; // its own chunk under a newer grant
        if (!ownedBy(bot.uuid).isEmpty()) return null;             // it has newer work: this heartbeat is stale
        String why;
        if (job == null || ce == null) why = "the job is gone";
        else if (job.status.ended()) why = "the job ended (" + job.status.name().toLowerCase(Locale.ROOT) + ")";
        else if (ce.state == ChunkState.DONE) why = "the chunk is already done";
        else if (ce.ownerUuid != null) why = "the chunk now belongs to " + ce.ownerName;
        else why = "the lease ran out (" + ce.state.name().toLowerCase(Locale.ROOT) + ")";
        return "Lost the lease on " + chunkKey + " of " + jobId + ": " + why + ".";
    }

    /** Whether a heartbeat naming {@code ce} at {@code leaseEpoch} may take the chunk back for {@code bot}. */
    private boolean canReadopt(BotRecord bot, FleetJob job, ChunkEntry ce, long leaseEpoch, long now) {
        if (leaseEpoch <= 0 || leaseEpoch != ce.leaseEpoch) return false;
        // a paused job keeps the chunks its bots are on (they finish them), so a paused one is taken back too
        if ((job.status != JobStatus.ACTIVE && job.status != JobStatus.PAUSED) || bot.held) return false;
        // its own chunk held through a reconnect stays its own, pin or not (a pinned bot may be helping the queue)
        if (ce.state == ChunkState.DISCONNECTED_GRACE) return bot.uuid.equals(ce.ownerUuid);
        if (bot.pinnedJobId != null && !bot.pinnedJobId.equals(job.jobId) && pinHolds(bot, now)) return false;
        if (ce.state != ChunkState.PENDING || ce.ownerUuid != null) return false;
        return ownedBy(bot.uuid).isEmpty(); // a lapsed lease: only while the bot holds nothing else
    }

    private static void restoreRosterChunk(BotRecord bot, FleetJob job, ChunkEntry ce) {
        bot.activeJobId = job.jobId;
        bot.activeChunkKey = ce.chunkKey;
        bot.idleReason = "";
    }

    // ------------------------------------------------------------------ Job Management

    public FleetJob submitJob(String projectId, String projectName, String projectJson, String dimension,
                              AssignmentPolicy assignment, List<ChunkSpec> chunks, List<int[]> bedPool,
                              String createdBy) {
        return submitJob(projectId, projectName, projectJson, dimension, assignment, chunks, bedPool, createdBy, null);
    }

    public FleetJob submitJob(String projectId, String projectName, String projectJson, String dimension,
                              AssignmentPolicy assignment, List<ChunkSpec> chunks, List<int[]> bedPool,
                              String createdBy, RecordingPolicy recording) {
        long now = clockMs.getAsLong();
        FleetJob job = new FleetJob();
        job.jobId = String.format(Locale.ROOT, "job_%03d", jobCounter++);
        job.projectId = projectId != null ? projectId : job.jobId;
        job.projectName = (projectName != null && !projectName.isBlank()) ? projectName : job.projectId;
        job.projectJson = projectJson != null ? projectJson : "{}";
        job.projectHash = sha256Short(job.projectJson);
        job.dimension = (dimension != null && !dimension.isBlank()) ? dimension : "minecraft:overworld";
        job.status = JobStatus.ACTIVE;
        job.assignment = assignment != null ? assignment : new AssignmentPolicy();
        job.assignment.ensureInitialized();
        job.recording = recording != null ? recording : new RecordingPolicy();
        job.recording.ensureInitialized();
        job.createdBy = createdBy != null ? createdBy : "";
        job.createdAtMs = now;
        job.queuePos = nextQueuePos();
        if (bedPool != null) {
            for (int[] b : bedPool) {
                if (b != null && b.length == 3) {
                    job.bedPool.add(new int[]{b[0], b[1], b[2]});
                }
            }
        }
        if (chunks != null) {
            for (ChunkSpec spec : chunks) {
                if (spec == null || spec.chunkKey == null || spec.chunkKey.isBlank()) continue;
                job.chunks.put(spec.chunkKey, new ChunkEntry(spec));
            }
        }
        if (job.chunks.isEmpty()) {
            job.status = JobStatus.DONE;
        }
        // The same chunks in two running jobs: their bots take each other's chunks and do the work twice (B2 Los2,
        // 2026-12-09: job_204 and job_205, one project submitted twice). The new one waits for the old one.
        FleetJob overlap = job.status == JobStatus.ACTIVE ? overlappingJob(job) : null;
        if (overlap != null) {
            job.waitForPrevious = true;
            job.statusReason = "covers the same chunks as " + overlap.jobId + ": waits until it is finished";
        }
        jobs.put(job.jobId, job);
        unsavedProjects.add(job);
        dirty = true;
        return job;
    }

    public boolean pauseJob(String jobId) {
        FleetJob job = jobs.get(jobId);
        if (job == null || job.status != JobStatus.ACTIVE) return false;
        job.status = JobStatus.PAUSED;
        dirty = true;
        return true;
    }

    public boolean resumeJob(String jobId) {
        FleetJob job = jobs.get(jobId);
        if (job == null || job.status != JobStatus.PAUSED) return false;
        if (job.projectJson == null) return false; // project file missing: nothing to hand to workers
        job.status = JobStatus.ACTIVE;
        job.statusReason = "";
        dirty = true;
        return true;
    }

    /**
     * Puts a job's FAILED chunks back in the queue with fresh retries (their last reason is kept until they are worked
     * on again). A job that was DONE only because the rest had failed becomes ACTIVE again. Returns how many.
     */
    public int retryFailedChunks(String jobId) {
        FleetJob job = jobs.get(jobId);
        if (job == null || job.status == JobStatus.CANCELLED) return 0;
        if (job.projectJson == null) return 0;   // project file missing: nothing to hand to workers
        int n = 0;
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.state != ChunkState.FAILED) continue;
            resetChunk(ce, ChunkState.PENDING);
            ce.tries = 0;
            ce.supplyShort = 0;
            ce.wetUnchanged = 0;
            ce.reopenedByDig = 0;
            ce.reopenedByFill = 0;
            n++;
        }
        if (n > 0 && (job.status == JobStatus.DONE || job.status == JobStatus.INCOMPLETE)) {
            job.status = JobStatus.ACTIVE;
            job.statusReason = "";
        }
        if (n > 0) dirty = true;
        return n;
    }

    public boolean cancelJob(String jobId) {
        return !cancelJobAndListWorkers(jobId).isEmpty()
                || (jobs.get(jobId) != null && jobs.get(jobId).status == JobStatus.CANCELLED);
    }

    /** Cancels a job, releases its leases, and returns UUIDs of workers that were actively running it. */
    public List<String> cancelJobAndListWorkers(String jobId) {
        FleetJob job = jobs.get(jobId);
        if (job == null || job.status == JobStatus.CANCELLED) return List.of();
        Set<String> affected = new LinkedHashSet<>();
        job.status = JobStatus.CANCELLED;
        clearPinsTo(jobId);
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.state == ChunkState.CLAIMED || ce.state == ChunkState.DISCONNECTED_GRACE) {
                if (ce.ownerUuid != null) affected.add(ce.ownerUuid);
                clearChunkOwner(job, ce, ChunkState.PENDING);
            }
        }
        for (BotRecord bot : bots.values()) {
            if (jobId.equals(bot.activeJobId)) {
                affected.add(bot.uuid);
                bot.activeJobId = null;
                bot.activeChunkKey = null;
                if (!bot.held) bot.phase = "IDLE";
            }
        }
        dirty = true;
        return new ArrayList<>(affected);
    }

    /** Cancels all ACTIVE/PAUSED jobs and returns UUIDs of all affected workers. */
    public List<String> cancelAllJobs() {
        Set<String> affected = new LinkedHashSet<>();
        for (FleetJob job : new ArrayList<>(jobs.values())) {
            if (job.status == JobStatus.ACTIVE || job.status == JobStatus.PAUSED) {
                affected.addAll(cancelJobAndListWorkers(job.jobId));
            }
        }
        return new ArrayList<>(affected);
    }

    /** Removes all DONE and CANCELLED jobs from the server queue (an INCOMPLETE job stays: it still has work left). */
    public int clearFinishedJobs() {
        int removed = 0;
        Iterator<Map.Entry<String, FleetJob>> it = jobs.entrySet().iterator();
        while (it.hasNext()) {
            FleetJob job = it.next().getValue();
            if (job.status == JobStatus.DONE || job.status == JobStatus.CANCELLED) {
                if (job.activeRecorders != null && !job.activeRecorders.isEmpty()) {
                    pendingRecordingOrders.addAll(
                            recordingCoordinator.tick(clockMs.getAsLong(), List.of(job), bots.values()));
                }
                for (ChunkEntry ce : job.chunks.values()) {
                    if (ce.ownerUuid != null) clearChunkOwner(job, ce, ce.state);
                }
                clearPinsTo(job.jobId);
                it.remove();
                removed++;
            }
        }
        if (removed > 0) dirty = true;
        return removed;
    }

    /** Releases a worker's active chunk lease and optionally holds it idle until resumed or reassigned. */
    public boolean stopWorker(String botUuid, boolean hold) {
        BotRecord bot = bots.get(botUuid);
        if (bot == null) return false;
        releaseAllChunksForBot(botUuid);
        bot.activeJobId = null;
        bot.activeChunkKey = null;
        bot.held = hold;
        bot.phase = hold ? "HELD" : "IDLE";
        dirty = true;
        return true;
    }

    /** Releases a held worker back into the active pool. */
    public boolean resumeWorker(String botUuid) {
        BotRecord bot = bots.get(botUuid);
        if (bot == null) return false;
        bot.held = false;
        if ("HELD".equals(bot.phase)) bot.phase = "IDLE";
        dirty = true;
        return true;
    }

    /**
     * Pins a worker to {@code targetJobId}: its current chunk goes back to the queue and from now on it only works on
     * that job, whatever the queue order, distance, pool tag or bot limit say, until the job ends or the worker is
     * unpinned. (Before 0.3.0 this was only a preference the next claim could ignore: a bot that died or reconnected
     * went straight back to its old job.) A paused job keeps its pinned bots waiting.
     */
    public boolean reassignWorker(String botUuid, String targetJobId) {
        BotRecord bot = bots.get(botUuid);
        FleetJob target = jobs.get(targetJobId);
        if (bot == null || target == null) return false;
        if (target.status != JobStatus.ACTIVE && target.status != JobStatus.PAUSED) return false;
        releaseAllChunksForBot(botUuid);
        bot.held = false;
        bot.activeChunkKey = null;
        bot.activeJobId = targetJobId;
        bot.pinnedJobId = targetJobId;
        bot.idleReason = "";
        bot.phase = "IDLE";
        if (target.assignment.mode == AssignmentMode.EXPLICIT) {
            boolean listed = false;
            for (String s : target.assignment.explicitBots) {
                if (s != null && (s.equalsIgnoreCase(bot.name) || s.equalsIgnoreCase(bot.uuid))) {
                    listed = true;
                    break;
                }
            }
            if (!listed && bot.name != null && !bot.name.isBlank()) {
                target.assignment.explicitBots = new ArrayList<>(target.assignment.explicitBots);
                target.assignment.explicitBots.add(bot.name);
            }
        }
        dirty = true;
        return true;
    }

    /** Sends a pinned worker back to the queue. Returns false for an unknown bot. */
    public boolean unpinWorker(String botUuid) {
        BotRecord bot = bots.get(botUuid);
        if (bot == null) return false;
        bot.pinnedJobId = null;
        dirty = true;
        return true;
    }

    private void clearPinsTo(String jobId) {
        for (BotRecord b : bots.values()) {
            if (jobId.equals(b.pinnedJobId)) {
                b.pinnedJobId = null;
                dirty = true;
            }
        }
    }

    // ------------------------------------------------------------------ Queue order

    /** Jobs in queue order: lowest {@code queuePos} first, then oldest first. */
    public List<FleetJob> orderedJobs() {
        List<FleetJob> out = new ArrayList<>(jobs.values());
        out.sort(Comparator.comparingLong((FleetJob j) -> j.queuePos).thenComparingLong(j -> j.createdAtMs));
        return out;
    }

    private long nextQueuePos() {
        long max = 0;
        for (FleetJob j : jobs.values()) max = Math.max(max, j.queuePos);
        return max + 1;
    }

    /** Jobs saved by servers before 0.3.0 have no queue position: give them one in submit order. */
    private void normalizeQueuePositions() {
        List<FleetJob> list = new ArrayList<>(jobs.values());
        list.sort(Comparator.comparingLong((FleetJob j) -> j.queuePos <= 0 ? Long.MAX_VALUE : j.queuePos)
                .thenComparingLong(j -> j.createdAtMs));
        long pos = 1;
        for (FleetJob j : list) {
            if (j.queuePos != pos) {
                j.queuePos = pos;
                dirty = true;
            }
            pos++;
        }
    }

    /**
     * Puts the listed jobs in this order (first = worked on first). Jobs not listed keep their relative order and go
     * after them. Unknown ids are ignored. Returns false when nothing was listed that exists.
     */
    public boolean reorderJobs(List<String> jobIds) {
        if (jobIds == null) return false;
        List<FleetJob> listed = new ArrayList<>();
        for (String id : jobIds) {
            FleetJob j = id == null ? null : jobs.get(id);
            if (j != null && !listed.contains(j)) listed.add(j);
        }
        if (listed.isEmpty()) return false;
        List<FleetJob> rest = orderedJobs();
        rest.removeAll(listed);
        long pos = 1;
        for (FleetJob j : listed) j.queuePos = pos++;
        for (FleetJob j : rest) j.queuePos = pos++;
        dirty = true;
        return true;
    }

    /**
     * Moves a job in the queue: {@code "up"}, {@code "down"}, {@code "top"} or {@code "bottom"}.
     * Returns false for an unknown job or direction.
     */
    public boolean moveJob(String jobId, String where) {
        FleetJob job = jobs.get(jobId);
        if (job == null || where == null) return false;
        List<FleetJob> order = orderedJobs();
        int i = order.indexOf(job);
        int target = switch (where.toLowerCase(Locale.ROOT)) {
            case "up" -> Math.max(0, i - 1);
            case "down" -> Math.min(order.size() - 1, i + 1);
            case "top" -> 0;
            case "bottom" -> order.size() - 1;
            default -> -1;
        };
        if (target < 0) return false;
        order.remove(i);
        order.add(target, job);
        List<String> ids = new ArrayList<>();
        for (FleetJob j : order) ids.add(j.jobId);
        return reorderJobs(ids);
    }

    /** Makes a job wait until every job above it is finished (or lets it overlap again). */
    public boolean setWaitForPrevious(String jobId, boolean wait) {
        FleetJob job = jobs.get(jobId);
        if (job == null) return false;
        job.waitForPrevious = wait;
        dirty = true;
        return true;
    }

    /** Sets how far (blocks) a bot may be from a chunk of this job to be given it; 0 = any distance. */
    public boolean setMaxDistance(String jobId, int maxDistance) {
        FleetJob job = jobs.get(jobId);
        if (job == null || maxDistance < 0) return false;
        AssignmentPolicy p = copyPolicy(job.assignment);
        p.maxDistance = maxDistance;
        updateAssignmentAndEvict(jobId, p);
        return true;
    }

    /** Records what a bot's client says it is doing (shown in the roster). */
    public void setBotStep(String uuid, String step) {
        BotRecord bot = bots.get(uuid);
        if (bot == null) return;
        String clean = step == null ? "" : step.strip();
        if (clean.length() > 120) clean = clean.substring(0, 117) + "...";
        bot.step = clean;
    }

    /** The first job above {@code job} in the queue that is not finished yet, or null. */
    /** An unfinished job in the same dimension with any of {@code job}'s chunk keys, or null. */
    FleetJob overlappingJob(FleetJob job) {
        for (FleetJob j : jobs.values()) {
            if (j == job || (j.status != JobStatus.ACTIVE && j.status != JobStatus.PAUSED)) continue;
            if (!j.dimension.equals(job.dimension)) continue;
            for (String key : job.chunks.keySet()) {
                if (j.chunks.containsKey(key)) return j;
            }
        }
        return null;
    }

    private FleetJob unfinishedBefore(FleetJob job) {
        for (FleetJob j : orderedJobs()) {
            if (j == job) return null;
            if (j.status == JobStatus.ACTIVE || j.status == JobStatus.PAUSED) return j;
        }
        return null;
    }

    private void releaseAllChunksForBot(String botUuid) {
        for (OwnedRef r : ownedBy(botUuid)) {
            clearChunkOwner(r.job(), r.ce(), ChunkState.PENDING);
        }
    }

    public boolean updateAssignment(String jobId, AssignmentPolicy policy) {
        return updateAssignmentAndEvict(jobId, policy) != null;
    }

    /**
     * Replaces a running job's assignment (scale up or down, add or remove bots). Bots that are no longer allowed
     * on the job at all (dropped from the explicit list, excluded, or without the pool tag) lose their chunks of
     * this job at once; they are returned so the caller can tell them to stop. Bots that are still allowed but
     * over a lowered {@code maxBots} finish their current chunk and then get no new one (graceful scale-down).
     *
     * @return the uuids of the bots that were taken off the job, or null when the job does not exist
     */
    public List<String> updateAssignmentAndEvict(String jobId, AssignmentPolicy policy) {
        FleetJob job = jobs.get(jobId);
        if (job == null || policy == null) return null;
        policy.ensureInitialized();
        job.assignment = policy;
        List<String> evicted = new ArrayList<>();
        for (String uuid : new ArrayList<>(owned.keySet())) {
            BotRecord bot = bots.get(uuid);
            if (bot != null && isBotAllowedOnJob(bot, job)) continue;
            boolean any = false;
            for (OwnedRef r : ownedBy(uuid)) {
                if (r.job() != job) continue;
                clearChunkOwner(job, r.ce(), ChunkState.PENDING);
                any = true;
            }
            if (any) {
                evicted.add(uuid);
                if (bot != null) {
                    bot.activeChunkKey = null;
                    if ("WORKING".equals(bot.phase)) bot.phase = "IDLE";
                }
            }
        }
        for (BotRecord bot : bots.values()) {
            if (jobId.equals(bot.activeJobId) && !isBotAllowedOnJob(bot, job)) bot.activeJobId = null;
        }
        dirty = true;
        return evicted;
    }

    /** Finds a known bot by uuid or (case-insensitive) name. */
    public BotRecord findBot(String nameOrUuid) {
        if (nameOrUuid == null || nameOrUuid.isBlank()) return null;
        BotRecord byUuid = bots.get(nameOrUuid);
        if (byUuid != null) return byUuid;
        for (BotRecord b : bots.values()) {
            if (b.name != null && b.name.equalsIgnoreCase(nameOrUuid)) return b;
        }
        return null;
    }

    /** Sets how many bots may work on an AUTO_POOL job at once. Lowering it drains gracefully. */
    public boolean setMaxBots(String jobId, int maxBots) {
        FleetJob job = jobs.get(jobId);
        if (job == null || maxBots < 1) return false;
        AssignmentPolicy p = copyPolicy(job.assignment);
        p.maxBots = maxBots;
        updateAssignmentAndEvict(jobId, p);
        return true;
    }

    /**
     * Adds a bot to a running job: explicit jobs get it on their list; pool jobs stop excluding it, allow it
     * without the tag if needed, and raise {@code maxBots} when the pool is full. A held bot is released and the
     * job becomes its preferred one; a bot busy on another job keeps its chunk and comes over when it is free.
     * Bots that never connected can be added by name.
     */
    public boolean addWorkerToJob(String jobId, String nameOrUuid) {
        FleetJob job = jobs.get(jobId);
        if (job == null || nameOrUuid == null || nameOrUuid.isBlank()) return false;
        BotRecord bot = findBot(nameOrUuid);
        String ref = bot != null && bot.name != null && !bot.name.isBlank() ? bot.name : nameOrUuid;
        AssignmentPolicy p = copyPolicy(job.assignment);
        if (p.mode == AssignmentMode.EXPLICIT) {
            if (!listContains(p.explicitBots, bot, nameOrUuid)) p.explicitBots.add(ref);
        } else {
            removeFromList(p.excludedBots, bot, nameOrUuid);
            boolean tagged = p.poolTag.isBlank() || (bot != null && hasTag(bot, p.poolTag));
            if (!tagged && !listContains(p.extraBots, bot, nameOrUuid)) p.extraBots.add(ref);
            int owners = ownersOf(job, bot != null ? bot.uuid : "");
            if (owners >= p.maxBots) p.maxBots = owners + 1;
        }
        updateAssignmentAndEvict(jobId, p);
        if (bot != null) {
            bot.held = false;
            if ("HELD".equals(bot.phase)) bot.phase = "IDLE";
            if (bot.activeChunkKey == null) bot.activeJobId = jobId;
            // the editor put this bot on this job: it stays there (a chunk it holds elsewhere is finished first)
            bot.pinnedJobId = jobId;
            bot.idleReason = "";
        }
        dirty = true;
        return true;
    }

    /**
     * Takes a bot off a running job at once: its chunks of this job go back to the queue and it gets no new ones
     * (explicit jobs drop it from the list, pool jobs exclude it). It stays free for other jobs.
     *
     * @return true when the bot was holding a chunk of this job (so it should be told to stop)
     */
    public boolean removeWorkerFromJob(String jobId, String nameOrUuid) {
        FleetJob job = jobs.get(jobId);
        if (job == null || nameOrUuid == null || nameOrUuid.isBlank()) return false;
        BotRecord bot = findBot(nameOrUuid);
        AssignmentPolicy p = copyPolicy(job.assignment);
        removeFromList(p.explicitBots, bot, nameOrUuid);
        removeFromList(p.extraBots, bot, nameOrUuid);
        if (p.mode == AssignmentMode.AUTO_POOL && !listContains(p.excludedBots, bot, nameOrUuid)) {
            p.excludedBots.add(bot != null && bot.name != null && !bot.name.isBlank() ? bot.name : nameOrUuid);
        }
        List<String> evicted = updateAssignmentAndEvict(jobId, p);
        if (bot != null && jobId.equals(bot.pinnedJobId)) bot.pinnedJobId = null;
        return bot != null && evicted != null && evicted.contains(bot.uuid);
    }

    private static AssignmentPolicy copyPolicy(AssignmentPolicy src) {
        AssignmentPolicy p = new AssignmentPolicy();
        if (src != null) {
            src.ensureInitialized();
            p.mode = src.mode;
            p.explicitBots = new ArrayList<>(src.explicitBots);
            p.poolTag = src.poolTag;
            p.maxBots = src.maxBots;
            p.maxDistance = src.maxDistance;
            p.priority = src.priority;
            p.extraBots = new ArrayList<>(src.extraBots);
            p.excludedBots = new ArrayList<>(src.excludedBots);
        }
        p.ensureInitialized();
        return p;
    }

    private static boolean matchesBot(String entry, BotRecord bot, String ref) {
        if (entry == null) return false;
        if (entry.equalsIgnoreCase(ref)) return true;
        return bot != null && (entry.equalsIgnoreCase(bot.name) || entry.equalsIgnoreCase(bot.uuid));
    }

    private static boolean listContains(List<String> list, BotRecord bot, String ref) {
        for (String s : list) if (matchesBot(s, bot, ref)) return true;
        return false;
    }

    private static void removeFromList(List<String> list, BotRecord bot, String ref) {
        list.removeIf(s -> matchesBot(s, bot, ref));
    }

    private static boolean hasTag(BotRecord bot, String tag) {
        if (bot.tags == null) return false;
        for (String t : bot.tags) if (tag.equalsIgnoreCase(t)) return true;
        return false;
    }

    // ------------------------------------------------------------------ Chunk Claiming & Reporting

    public WorkGrant claimWork(String botUuid, String dimension, int x, int y, int z, String knownProjectHash) {
        long now = clockMs.getAsLong();
        tickIfDue(now);

        BotRecord bot = bots.get(botUuid);
        if (bot == null || !bot.online) return WorkGrant.idle();
        if (bot.mode != ClientMode.WORKER && bot.mode != ClientMode.BOTH) return WorkGrant.idle();
        if (bot.held) {
            bot.phase = "HELD";
            return WorkGrant.idle();
        }

        bot.dimension = dimension != null ? dimension : bot.dimension;
        bot.x = x;
        bot.y = y;
        bot.z = z;
        bot.lastHeartbeatMs = now;

        // 1. Rejoin grace inheritance: if this bot owns an unexpired DISCONNECTED_GRACE (or still CLAIMED)
        //    chunk on an ACTIVE job in the same dimension, hand back the exact same chunk immediately.
        for (OwnedRef r : ownedBy(botUuid)) {
            FleetJob job = r.job();
            ChunkEntry ce = r.ce();
            if (job.status != JobStatus.ACTIVE || !job.dimension.equals(bot.dimension)) continue;
            boolean wasGrace = ce.state == ChunkState.DISCONNECTED_GRACE;
            // A bot that claims while it still holds a CLAIMED chunk has lost track of it. Re-sending the same epoch
            // can look like a lease it already reported (B2 Los2, 2026-12-05: a re-added job reused the chunk keys,
            // the bot dropped the lease, and every claim re-sent and renewed it, so it stood still for good while the
            // panel said WORKING). A new epoch is always taken; a report under the old one is answered as stale.
            return grantChunk(bot, job, ce, knownProjectHash, now, wasGrace, !wasGrace);
        }

        // 2. Pinned by an editor: only that job, whatever the queue order, distance, tag or bot limit say.
        if (bot.pinnedJobId != null) {
            FleetJob pinned = jobs.get(bot.pinnedJobId);
            if (pinned == null || pinned.status.ended()) {
                bot.pinnedJobId = null; // the job ended: back to the queue
                dirty = true;
            } else {
                String why;
                if (pinned.status == JobStatus.PAUSED) {
                    why = "pinned to " + pinned.jobId + ", which is paused";
                } else if (pinned.projectJson == null) {
                    why = "pinned to " + pinned.jobId + ", whose project file is missing on the server";
                } else if (!pinned.dimension.equals(bot.dimension)) {
                    why = "pinned to " + pinned.jobId + " in " + shortDim(pinned.dimension) + "; the bot is in "
                            + shortDim(bot.dimension);
                } else {
                    ChunkEntry chosen = pickChunkForBot(bot, pinned, now, true);
                    if (chosen != null) return grantChunk(bot, pinned, chosen, knownProjectHash, now, false, true);
                    // Nothing to hand out right now (its chunks wait for a retry, or are all in work): the bot helps
                    // the queue meanwhile and comes back after that chunk (B2 Los2, 2026-12-12: two bots pinned to
                    // job_208 stood idle while its five chunks cooled down).
                    why = null;
                }
                if (why != null) return idle(bot, why);
            }
        }

        // 3. The queue, in order: the first job (from the top) that has a chunk for this bot gets it. A job further
        //    down only gets the bots the jobs above it cannot use (bot limit reached, every free chunk taken).
        List<String> skipped = new ArrayList<>();
        for (FleetJob job : orderedJobs()) {
            if (job.status != JobStatus.ACTIVE) continue;
            if (job.projectJson == null) {
                skipped.add(job.jobId + ": project file missing");
                continue;
            }
            if (!job.dimension.equals(bot.dimension)) continue;
            if (job.waitForPrevious) {
                FleetJob before = unfinishedBefore(job);
                if (before != null) {
                    skipped.add(job.jobId + ": waits for " + before.jobId);
                    continue;
                }
            }
            if (!isBotAllowedOnJob(bot, job)) {
                skipped.add(job.jobId + ": " + notAllowedReason(job));
                continue;
            }
            if (job.assignment.mode != AssignmentMode.EXPLICIT && ownersOf(job, bot.uuid) >= job.assignment.maxBots) {
                skipped.add(job.jobId + ": full (" + job.assignment.maxBots + " bots)");
                continue;
            }
            ChunkEntry chosen = pickChunkForBot(bot, job, now, false);
            if (chosen != null) {
                return grantChunk(bot, job, chosen, knownProjectHash, now, false, true);
            }
            skipped.add(job.jobId + ": " + noChunkForBotReason(bot, job, now));
        }
        return idle(bot, skipped.isEmpty() ? "no active job in " + shortDim(bot.dimension)
                : String.join("; ", skipped.subList(0, Math.min(4, skipped.size())))
                + (skipped.size() > 4 ? "; +" + (skipped.size() - 4) + " more" : ""));
    }

    private WorkGrant idle(BotRecord bot, String why) {
        bot.activeChunkKey = null;
        bot.phase = "IDLE";
        bot.idleReason = why == null ? "" : why;
        return WorkGrant.idle();
    }

    private static String shortDim(String dim) {
        if (dim == null) return "?";
        int c = dim.indexOf(':');
        return c >= 0 ? dim.substring(c + 1) : dim;
    }

    private static String notAllowedReason(FleetJob job) {
        AssignmentPolicy p = job.assignment;
        if (p.mode == AssignmentMode.EXPLICIT) return "not on its bot list";
        if (p.poolTag != null && !p.poolTag.isBlank()) return "needs pool tag '" + p.poolTag + "'";
        return "bot excluded";
    }

    /** Why a job that would take this bot has no chunk for it right now. */
    private String noChunkForBotReason(BotRecord bot, FleetJob job, long nowMs) {
        int maxDist = job.assignment.mode == AssignmentMode.AUTO_POOL ? job.assignment.maxDistance : 0;
        if (maxDist > 0) {
            double nearest = Double.MAX_VALUE;
            boolean anyFree = false;
            for (ChunkEntry ce : job.chunks.values()) {
                if (!isFreeNow(ce, nowMs)) continue;
                anyFree = true;
                nearest = Math.min(nearest, Math.sqrt(distSq2D(bot.x, bot.z, ce.centerX, ce.centerZ)));
            }
            if (anyFree && nearest > maxDist) {
                return "too far (" + (int) nearest + " > " + maxDist + " blocks)";
            }
        }
        return noFreeChunkReason(job, nowMs);
    }

    /** Why a job has no chunk to hand out right now. */
    private String noFreeChunkReason(FleetJob job, long nowMs) {
        int held = 0;
        int cooling = 0;
        int gated = 0;
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.state == ChunkState.CLAIMED || ce.state == ChunkState.DISCONNECTED_GRACE) held++;
            else if (ce.state == ChunkState.DEFERRED && nowMs < ce.nextRetryAtMs) cooling++;
            else if (isFreeNow(ce, nowMs)) gated++;
        }
        if (held > 0 && gated > 0) return "waiting on " + held + " chunk(s) in work (terrace/barrier limit)";
        if (held > 0 && cooling > 0) return held + " chunk(s) in work, " + cooling + " waiting to be retried";
        if (held > 0) return "only " + held + " chunk(s) left, all in work";
        if (cooling > 0) return cooling + " chunk(s) waiting to be retried after a failed try";
        return "no chunk left to hand out";
    }

    private boolean isFreeNow(ChunkEntry ce, long nowMs) {
        if (ce.state == ChunkState.PENDING) return true;
        return ce.state == ChunkState.DEFERRED && ce.tries < config.maxChunkRetries && nowMs >= ce.nextRetryAtMs;
    }

    /** Old entry point (no epoch, no message id): kept for tests and tools. */
    public boolean reportChunk(String botUuid, String jobId, String chunkKey, ChunkState outcome, String reason) {
        return reportChunk(botUuid, jobId, chunkKey, outcome, reason, 0L, null).accepted();
    }

    /**
     * Applies a chunk report. Answered in every case (the caller sends the result back as report_ack):
     * <ul>
     *   <li>the same {@code msgId} again: accepted as a duplicate, nothing changes;</li>
     *   <li>an epoch that is not the chunk's current one: rejected as stale;</li>
     *   <li>a chunk held by another bot, or already finished: rejected (DONE on a DONE chunk is a duplicate).</li>
     * </ul>
     */
    public ReportResult reportChunk(String botUuid, String jobId, String chunkKey, ChunkState outcome, String reason,
                                    long leaseEpoch, String msgId) {
        return reportChunk(botUuid, jobId, chunkKey, outcome, reason, leaseEpoch, msgId, null);
    }

    /** As above, with what the bot saw when it gave up (kept in the chunk's attempts and the failure file). */
    public ReportResult reportChunk(String botUuid, String jobId, String chunkKey, ChunkState outcome, String reason,
                                    long leaseEpoch, String msgId, ReportContext ctx) {
        FleetJob job = jobs.get(jobId);
        if (job == null) return ReportResult.reject("unknown job " + jobId);
        ChunkEntry ce = job.chunks.get(chunkKey);
        if (ce == null) return ReportResult.reject("unknown chunk " + chunkKey);
        if (msgId != null && !msgId.isBlank() && msgId.equals(ce.lastReportId)) return ReportResult.dup();
        if (outcome == null) outcome = ChunkState.DEFERRED;
        if (outcome != ChunkState.DONE && outcome != ChunkState.DEFERRED && outcome != ChunkState.FAILED) {
            return ReportResult.reject("bad outcome " + outcome);
        }
        if (leaseEpoch > 0 && leaseEpoch != ce.leaseEpoch) {
            return ReportResult.reject("stale lease (epoch " + leaseEpoch + ", current " + ce.leaseEpoch + ")");
        }
        if (ce.ownerUuid != null && !ce.ownerUuid.equals(botUuid)) {
            return ReportResult.reject("chunk is held by " + ce.ownerName);
        }
        if (ce.state == ChunkState.DONE || ce.state == ChunkState.FAILED) {
            if (ce.state == ChunkState.DONE && outcome == ChunkState.DONE && botUuid.equals(ce.doneBy)) {
                return ReportResult.dup();
            }
            return ReportResult.reject("chunk already " + ce.state);
        }
        if (leaseEpoch <= 0 && ce.ownerUuid == null && ce.state != ChunkState.PENDING
                && ce.state != ChunkState.DEFERRED) {
            return ReportResult.reject("no lease");
        }

        // A bot that never got near the chunk says nothing about the chunk (B2 Los1 East, 2026-12-04: bots stuck 550
        // blocks short handed back 33 chunks as "chunk not loaded" and failed 7 for good). Such a hand-back uses no
        // retry, up to UNREACHED_LIMIT x the retries, so a chunk no bot can get to still ends.
        boolean unreached = outcome == ChunkState.DEFERRED && isUnreached(ce, reason, ctx)
                && ce.unreached < config.maxChunkRetries * UNREACHED_LIMIT;
        // Neither does a bot whose base ran out of materials (B2 Los2, 2026-12-08: empty dirt chests failed eight fill
        // chunks): the chunk waits for the chests to be refilled, up to SUPPLY_LIMIT x the retries.
        boolean supplyShort = !unreached && outcome == ChunkState.DEFERRED && isSupplyShort(reason)
                && ce.supplyShort < config.maxChunkRetries * SUPPLY_LIMIT;
        // A chunk whose only leftovers touch water outside anything the fleet fills never changes by itself (B2 Los2,
        // 2026-12-09: bots handed 16 such chunks back in 0 s each from 200 blocks away and failed them in minutes).
        // The same wet count again uses no retry and waits wetCooldownSeconds; after WET_LIMIT such looks the chunk
        // fails at once with a reason that says what a person has to do.
        // A plain "N left" coming back with the same N is the same: the bots cannot get at those blocks (B2 Los2,
        // 2026-12-09: one water cell on a tunnel fill's edge and one wall block failed their chunks as "1 left").
        boolean countLeft = !unreached && !supplyShort && outcome == ChunkState.DEFERRED && isCountLeftover(reason);
        boolean wet = !unreached && !supplyShort && outcome == ChunkState.DEFERRED && (isWetLeftover(reason) || countLeft);
        boolean wetRepeat = wet && sameLeftover(reason, ce.reason);
        boolean wetGiveUp = wetRepeat && ce.wetUnchanged >= WET_LIMIT;
        // A bot that hands back chunk after chunk without doing anything on any of them is stuck, not the chunks
        // (2026-12-09: a bot in a pit at 2626, 57, 1256 handed back ten West Trench chunks, every block "could not
        // get at", one retry each). From the second such chunk in a row on, the hand-back uses no retry.
        BotRecord hander = bots.get(botUuid);
        boolean nothingDone = outcome == ChunkState.DEFERRED && isNothingDone(reason);
        boolean botStuck = false;
        if (hander != null) {
            hander.nothingDoneStreak = nothingDone ? hander.nothingDoneStreak + 1 : 0;
            botStuck = nothingDone && !unreached && !supplyShort && !wetRepeat
                    && hander.nothingDoneStreak >= STUCK_STREAK && ce.unreached < config.maxChunkRetries * UNREACHED_LIMIT;
        }
        if (!wet) ce.wetUnchanged = 0;
        // A dig that stopped next to water has just opened up ground that the water fill over the same columns could
        // not get at before (U1 East Airport, 2026-12-10: 28 fill chunks failed "unchanged after 3 looks" with their
        // water 10 blocks under rock; the dig at y 49 then dug down to it and stopped "next to water", and nothing
        // ever filled it). The fill chunks over it get another go, and this hand-back uses no retry: the spatial gate
        // keeps the dig chunk back until they are through.
        int reopened = !wetRepeat && !botStuck && outcome == ChunkState.DEFERRED && mentionsWater(reason)
                ? reopenFillsUnder(job, ce, reason) : 0;
        if (botStuck) {
            ce.unreached++;
            reason = reason + " - " + hander.name + " did nothing on " + hander.nothingDoneStreak
                    + " chunks in a row: the bot is stuck at " + hander.x + ", " + hander.y + ", " + hander.z;
        } else if (wetGiveUp) {
            outcome = ChunkState.FAILED;
            reason = reason + (isWetLeftover(reason)
                    ? " - unchanged after " + (WET_LIMIT + 1) + " looks: fill or wall off that water"
                            + " (or move the area's edge), then retry the failed chunks"
                    : " - unchanged after " + (WET_LIMIT + 1) + " looks: the bots cannot get at these blocks;"
                            + " do them by hand (or move the area's edge), then retry the failed chunks");
        } else if (wetRepeat) {
            ce.wetUnchanged++;
        } else if (reopened > 0) {
            ce.wetUnchanged = 0;
            reason = reason + REOPEN_NOTE + reopened + " chunk(s) over it first";
        } else if (wet) {
            ce.wetUnchanged = 0;
            ce.tries++;
        } else if (supplyShort) {
            ce.supplyShort++;
        } else if (unreached) {
            ce.unreached++;
            if (reason != null && !reason.startsWith("could not reach")) {
                reason = "could not reach the chunk (" + reason + ", bot " + Math.round(Math.sqrt(
                        distSq2D(ctx.pos[0], ctx.pos[2], ce.centerX, ce.centerZ))) + " blocks away)";
            }
        } else {
            ce.tries++;
        }
        ce.reason = reason;
        ce.lastReportId = (msgId == null || msgId.isBlank()) ? null : msgId;
        BotRecord reporter = bots.get(botUuid);
        String botName = ce.ownerName != null ? ce.ownerName : reporter != null ? reporter.name : botUuid;
        Attempt attempt = recordAttempt(ce, botName, outcome.name(), reason, ctx);
        if (outcome == ChunkState.DONE) {
            clearChunkOwner(job, ce, ChunkState.DONE);
            ce.doneCount++;
            ce.doneBy = botUuid;
        } else if (outcome == ChunkState.FAILED) {
            clearChunkOwner(job, ce, ChunkState.FAILED);
        } else if (ce.tries >= config.maxChunkRetries) {
            clearChunkOwner(job, ce, ChunkState.FAILED);
            ce.reason = (reason != null && !reason.isBlank())
                    ? reason + " (max retries " + config.maxChunkRetries + ")"
                    : "max retries " + config.maxChunkRetries;
            attempt.outcome = ChunkState.FAILED.name();
        } else {
            clearChunkOwner(job, ce, ChunkState.DEFERRED);
            ce.nextRetryAtMs = clockMs.getAsLong()
                    + (supplyShort ? config.supplyCooldownSeconds
                        : wetRepeat ? config.wetCooldownSeconds : config.deferCooldownSeconds) * 1000L;
        }

        BotRecord bot = bots.get(botUuid);
        if (bot != null && chunkKey.equals(bot.activeChunkKey)) {
            bot.activeChunkKey = null;
        }
        if (outcome != ChunkState.DONE) emitFailure(job, ce, attempt);
        // A water fill that placed blocks may have put them into a dig chunk that was already done: water that had
        // flowed into the dug trench became dirt, and grass grew over it (U1 East Airport job_206, dig B22 job_210,
        // 2026-12-12: dirt mounds in finished trenches whose chunks stayed DONE). Those dig chunks get another look.
        if (outcome == ChunkState.DONE && !isAlreadyEmpty(reason)) reopenDigsUnder(job, ce);

        checkJobCompletion(job);
        dirty = true;
        return ReportResult.ok();
    }

    /** Added to a dig's hand-back that opened fill chunks again (left out when comparing leftovers). */
    private static final String REOPEN_NOTE = " - the water fill gets another go at ";

    /** Times a dig may open one water-fill chunk again; after that its hand-backs count as usual. */
    static final int REOPEN_LIMIT = 2;

    /** The hand-back says blocks were left because of water beside them. */
    static boolean mentionsWater(String reason) {
        return reason != null && reason.contains("next to water");
    }

    /**
     * Opens the water-fill chunks of the job whose columns overlap {@code dug} again (each at most
     * {@link #REOPEN_LIMIT} times): failed or done ones go back to PENDING, waiting ones may be tried at once.
     * Returns how many it opened. Only a chunk of a task that is not itself a water fill opens any.
     */
    int reopenFillsUnder(FleetJob job, ChunkEntry dug, String why) {
        ProjectMeta meta = projectMetaFor(job);
        if (isFillTask(meta, taskIdOf(dug.chunkKey))) return 0;
        int[] at = originOf(dug.chunkKey);
        if (at == null) return 0;
        int size = meta.chunkSize();
        int n = 0;
        for (ChunkEntry f : job.chunks.values()) {
            if (f == dug || f.reopenedByDig >= REOPEN_LIMIT || !isFillTask(meta, taskIdOf(f.chunkKey))) continue;
            if (f.state == ChunkState.CLAIMED || f.state == ChunkState.DISCONNECTED_GRACE || f.state == ChunkState.PENDING) continue;
            int[] o = originOf(f.chunkKey);
            if (o == null || Math.abs(o[0] - at[0]) >= size || Math.abs(o[1] - at[1]) >= size) continue;
            ChunkState was = f.state;
            resetChunk(f, was == ChunkState.DEFERRED ? ChunkState.DEFERRED : ChunkState.PENDING);
            f.tries = 0;
            f.wetUnchanged = 0;
            f.doneCount = 0;
            f.doneBy = null;
            f.reopenedByDig++;
            f.reason = "opened again: " + dug.chunkKey + " dug down to water here (" + clip(why, 80) + ")";
            Attempt a = recordAttempt(f, "server", "REOPENED", f.reason, null);
            a.category = "";
            a.startMs = a.endMs;
            n++;
        }
        return n;
    }

    /** Times a water fill may open one done dig chunk again; after that it stays done. */
    static final int REVERIFY_LIMIT = 2;

    /** A DONE report for a chunk that had nothing to do ("already empty"): it placed nothing anywhere. */
    static boolean isAlreadyEmpty(String reason) {
        return reason != null && reason.trim().startsWith("already empty");
    }

    /**
     * After a water-fill chunk is done: the DONE dig ({@code clear_area}) chunks of the job whose columns overlap it
     * go back to PENDING for another look (each at most {@link #REVERIFY_LIMIT} times), and the next bot there digs
     * out what the fill put in. Returns how many it opened. Only a chunk of a water-fill task opens any.
     */
    int reopenDigsUnder(FleetJob job, ChunkEntry filled) {
        ProjectMeta meta = projectMetaFor(job);
        if (!isFillTask(meta, taskIdOf(filled.chunkKey))) return 0;
        int[] at = originOf(filled.chunkKey);
        if (at == null) return 0;
        int size = meta.chunkSize();
        int n = 0;
        for (ChunkEntry d : job.chunks.values()) {
            if (d == filled || d.state != ChunkState.DONE || d.reopenedByFill >= REVERIFY_LIMIT
                    || !isDigTask(meta, taskIdOf(d.chunkKey))) continue;
            int[] o = originOf(d.chunkKey);
            if (o == null || Math.abs(o[0] - at[0]) >= size || Math.abs(o[1] - at[1]) >= size) continue;
            resetChunk(d, ChunkState.PENDING);
            d.tries = 0;
            d.wetUnchanged = 0;
            d.doneCount = 0;
            d.doneBy = null;
            d.leaseEpoch++;   // a late DONE for the old lease no longer counts
            d.reopenedByFill++;
            d.reason = "opened again: the water fill " + filled.chunkKey + " placed blocks over it";
            Attempt a = recordAttempt(d, "server", "REOPENED", d.reason, null);
            a.category = "";
            a.startMs = a.endMs;
            n++;
        }
        if (n > 0) dirty = true;
        return n;
    }

    private static boolean isDigTask(ProjectMeta meta, String taskId) {
        TaskMeta m = meta.tasks().get(taskId);
        return m != null && m.kind() != null && m.kind().equalsIgnoreCase("clear_area");
    }

    /** DONE chunk keys of one task of the job (sent with each lease so every worker keeps out of them). */
    static List<String> doneKeysOfTask(FleetJob job, String taskId) {
        List<String> out = new ArrayList<>();
        String prefix = taskId == null || taskId.isEmpty() ? null : taskId + "/";
        for (ChunkEntry c : job.chunks.values()) {
            if (c.state != ChunkState.DONE || c.chunkKey == null) continue;
            if (prefix == null ? c.chunkKey.contains("/") : !c.chunkKey.startsWith(prefix)) continue;
            out.add(c.chunkKey);
        }
        return out;
    }

    private static boolean isFillTask(ProjectMeta meta, String taskId) {
        TaskMeta m = meta.tasks().get(taskId);
        return m != null && m.kind() != null && m.kind().equalsIgnoreCase("fill_water");
    }

    /** The x, z a chunk key starts at ("task/x,z" or "task/x,z,y"), or null. */
    static int[] originOf(String chunkKey) {
        if (chunkKey == null) return null;
        String coords = chunkKey.substring(chunkKey.indexOf('/') + 1);
        String[] parts = coords.split(",");
        if (parts.length < 2) return null;
        try {
            return new int[] {Integer.parseInt(parts[0].trim()), Integer.parseInt(parts[1].trim())};
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Hand-backs that use no retry: this many times the retry limit, then they count again. */
    static final int UNREACHED_LIMIT = 3;
    /** Supply hand-backs that use no retry: this many times the retry limit (with the long cooldown, hours). */
    static final int SUPPLY_LIMIT = 4;

    /** Unchanged wet hand-backs that use no retry before the chunk fails with a "needs a person" reason. */
    static final int WET_LIMIT = 2;

    /** True for a bot's "N left next to water or lava ..." hand-back. */
    static boolean isWetLeftover(String reason) {
        return reason != null && reason.contains("left next to water or lava");
    }

    /** Hand-backs in a row with nothing done after which a bot counts as stuck (its hand-backs use no retry). */
    static final int STUCK_STREAK = 2;

    private static final java.util.regex.Pattern COUNT_LEFT =
            java.util.regex.Pattern.compile("^(?:nothing done: )?\\d+ left(?: after verification)?(?: \\(and \\d+ next to water or lava\\))?$");

    /** True for a plain "N left" hand-back (also "nothing done: N left", "... (and M next to water or lava)"). */
    static boolean isCountLeftover(String reason) {
        return reason != null && COUNT_LEFT.matcher(reason).matches();
    }

    /** True for a hand-back whose run lowered nothing the chunk had left (client 2.35.3+). */
    static boolean isNothingDone(String reason) {
        return reason != null && reason.startsWith("nothing done: ");
    }

    /**
     * The same leftover as last time, whether or not either run did anything. A bot does not always manage to count
     * the blocks next to water (B2 Los2, 2026-12-11: tunnel/3369 came back as "1 left" and "nothing done: 1 left (and
     * 10 next to water or lava)" by turns, so every other look used a retry and the chunk failed on "max retries"
     * instead of the reason that says a person has to do it): when only one of the two names them, the rest decides.
     * What the server added to the last reason (max retries, unchanged after, reopened fills) does not count either.
     */
    static boolean sameLeftover(String reason, String previous) {
        if (reason == null || previous == null) return false;
        String a = stripNothingDone(reason), b = stripNothingDone(previous);
        if (a.equals(b)) return true;
        java.util.regex.Matcher ma = WET_TAIL.matcher(a), mb = WET_TAIL.matcher(b);
        boolean wa = ma.find(), wb = mb.find();
        if (wa && wb) return false;   // both counted the wet blocks, and something differs
        String ca = wa ? a.substring(0, ma.start()) : a, cb = wb ? b.substring(0, mb.start()) : b;
        return !ca.isEmpty() && ca.equals(cb);
    }

    private static final java.util.regex.Pattern WET_TAIL = java.util.regex.Pattern.compile(" \\(and \\d+ next to water or lava\\)$");
    private static final java.util.regex.Pattern SERVER_TAIL =
            java.util.regex.Pattern.compile("( - unchanged after .*| - \\S+ did nothing on .*| \\(max retries \\d+\\))$");

    private static String stripNothingDone(String r) {
        int note = r.indexOf(REOPEN_NOTE);
        if (note >= 0) r = r.substring(0, note);
        r = SERVER_TAIL.matcher(r).replaceFirst("");
        return r.startsWith("nothing done: ") ? r.substring("nothing done: ".length()) : r;
    }

    /** True for a bot's "supplies short: ..." hand-back (its base ran out of materials, not the chunk's fault). */
    static boolean isSupplyShort(String reason) {
        return reason != null && reason.startsWith("supplies short");
    }
    /** A bot this far from a chunk's centre did not get there (its chunk-load range is far smaller). */
    static final double UNREACHED_DISTANCE = 96.0;

    /** True if the bot reporting {@code reason} never got near the chunk. */
    static boolean isUnreached(ChunkEntry ce, String reason, ReportContext ctx) {
        if (FailureCategory.classify(reason, null) == FailureCategory.UNREACHED) return true;
        // older bots say "chunk not loaded" from anywhere: their position tells
        if (reason == null || !reason.contains("not loaded") || ctx == null || ctx.pos == null || ctx.pos.length != 3) {
            return false;
        }
        return distSq2D(ctx.pos[0], ctx.pos[2], ce.centerX, ce.centerZ) > UNREACHED_DISTANCE * UNREACHED_DISTANCE;
    }

    // ------------------------------------------------------------------ Failure records

    /** Called with every attempt that did not end DONE (for the failure file next to the state file). */
    public interface FailureSink {
        void onFailure(FleetJob job, ChunkEntry chunk, Attempt attempt);
    }

    private FailureSink failureSink;

    public void setFailureSink(FailureSink sink) {
        this.failureSink = sink;
    }

    private void emitFailure(FleetJob job, ChunkEntry ce, Attempt a) {
        if (failureSink == null) return;
        try {
            failureSink.onFailure(job, ce, a);
        } catch (RuntimeException ignored) {
            // the failure file is a diagnostic: it never breaks a report
        }
    }

    /** Ends the chunk's current lease in its attempt list (newest last, capped, older ones without events). */
    private Attempt recordAttempt(ChunkEntry ce, String botName, String outcome, String reason, ReportContext ctx) {
        if (ce.attempts == null) ce.attempts = new ArrayList<>();
        Attempt a = new Attempt();
        a.epoch = ce.leaseEpoch;
        a.bot = botName == null ? "" : botName;
        a.startMs = ce.leaseStartMs;
        a.endMs = clockMs.getAsLong();
        a.outcome = outcome;
        a.reason = clip(reason, 300);
        if (ctx != null) {
            a.step = clip(ctx.step, 120);
            a.dimension = clip(ctx.dimension, 60);
            a.pos = ctx.pos != null && ctx.pos.length == 3 ? ctx.pos.clone() : null;
            if (ctx.events != null) {
                int from = Math.max(0, ctx.events.size() - FailureLog.MAX_EVENTS);
                for (String e : ctx.events.subList(from, ctx.events.size())) {
                    if (e != null && !e.isBlank()) a.events.add(clip(e, 240));
                }
            }
        }
        a.category = "DONE".equals(outcome) ? "" : FailureCategory.classify(reason, a.step).name();
        ce.attempts.add(a);
        while (ce.attempts.size() > FailureLog.MAX_ATTEMPTS) ce.attempts.remove(0);
        for (int i = 0; i < ce.attempts.size() - FailureLog.ATTEMPTS_WITH_EVENTS; i++) {
            ce.attempts.get(i).events = new ArrayList<>();
        }
        ce.leaseStartMs = 0L;
        return a;
    }

    private static String clip(String s, int max) {
        if (s == null) return "";
        String t = s.strip();
        return t.length() <= max ? t : t.substring(0, max - 3) + "...";
    }

    /** The category of a chunk's last failed or handed-back attempt (or of its reason, for chunks from before). */
    static FailureCategory categoryOf(ChunkEntry ce) {
        if (ce.attempts != null) {
            for (int i = ce.attempts.size() - 1; i >= 0; i--) {
                Attempt a = ce.attempts.get(i);
                if (a.category == null || a.category.isBlank()) continue;
                try {
                    return FailureCategory.valueOf(a.category);
                } catch (IllegalArgumentException ignored) {
                    break;
                }
            }
        }
        return FailureCategory.classify(ce.reason, null);
    }

    /** Every chunk of a job that failed or was handed back at least once, failed ones first; null for an unknown job. */
    public FailureLog failureLog(String jobId) {
        FleetJob job = jobs.get(jobId);
        if (job == null) return null;
        FailureLog log = new FailureLog();
        log.jobId = job.jobId;
        log.projectName = job.projectName;
        log.generatedAtMs = clockMs.getAsLong();
        List<ChunkFailure> failed = new ArrayList<>();
        List<ChunkFailure> retrying = new ArrayList<>();
        for (ChunkEntry ce : job.chunks.values()) {
            boolean everFailed = ce.attempts != null && ce.attempts.stream().anyMatch(a -> !"DONE".equals(a.outcome));
            if (ce.state != ChunkState.FAILED && !everFailed) continue;
            ChunkFailure cf = new ChunkFailure();
            cf.chunkKey = ce.chunkKey;
            cf.state = ce.state;
            cf.tries = ce.tries;
            cf.reason = ce.reason == null ? "" : ce.reason;
            cf.category = categoryOf(ce).name();
            cf.centerX = ce.centerX;
            cf.centerZ = ce.centerZ;
            if (ce.attempts != null) cf.attempts.addAll(ce.attempts);
            if (ce.state == ChunkState.FAILED) failed.add(cf); else retrying.add(cf);
        }
        log.failedChunks = failed.size();
        log.retryingChunks = retrying.size();
        for (ChunkFailure cf : failed) if (log.chunks.size() < FailureLog.MAX_CHUNKS) log.chunks.add(cf);
        for (ChunkFailure cf : retrying) if (log.chunks.size() < FailureLog.MAX_CHUNKS) log.chunks.add(cf);
        return log;
    }

    // ------------------------------------------------------------------ Hazards

    /** Records a shared hazard; returns it, or null when one at the same spot is already known. */
    public HazardRecord reportHazard(String botName, String dimension, int x, int y, int z, String kind) {
        long now = clockMs.getAsLong();
        pruneHazards(now);
        for (HazardRecord h : hazards) {
            if (Objects.equals(h.dimension, dimension) && Math.abs(h.x - x) <= 2 && Math.abs(h.y - y) <= 2
                    && Math.abs(h.z - z) <= 2 && now - h.timestampMs < 60_000L) {
                return null;
            }
        }
        HazardRecord h = new HazardRecord();
        h.dimension = dimension == null ? "minecraft:overworld" : dimension;
        h.x = x;
        h.y = y;
        h.z = z;
        h.kind = kind == null || kind.isBlank() ? "death" : kind;
        h.reportedBy = botName;
        h.timestampMs = now;
        hazards.add(h);
        while (hazards.size() > FleetWire.MAX_HAZARDS) hazards.remove(0);
        dirty = true;
        return h;
    }

    public List<HazardRecord> hazards() {
        pruneHazards(clockMs.getAsLong());
        return new ArrayList<>(hazards);
    }

    private void pruneHazards(long now) {
        if (hazards.removeIf(h -> now - h.timestampMs > FleetWire.HAZARD_TTL_MS)) dirty = true;
    }

    // ------------------------------------------------------------------ Maintenance Tick

    /** {@link #tick} at most every 250 ms (claims call it, and many bots claim at once). */
    private void tickIfDue(long nowMs) {
        if (lastTickMs != Long.MIN_VALUE && nowMs - lastTickMs < 250L && nowMs >= lastTickMs) return;
        tick(nowMs);
    }

    public void tick(long nowMs) {
        lastTickMs = nowMs;
        chestCoordinator.expireLocks(nowMs);
        if (chestCoordinator.expireReservations(nowMs)) dirty = true;

        for (Map.Entry<String, LinkedHashMap<String, OwnedRef>> e : new ArrayList<>(owned.entrySet())) {
            for (OwnedRef r : new ArrayList<>(e.getValue().values())) {
                ChunkEntry ce = r.ce();
                if (ce.state == ChunkState.CLAIMED && ce.leaseExpiresAtMs > 0 && nowMs >= ce.leaseExpiresAtMs) {
                    expireLease(r.job(), ce, "lease expired: " + ce.ownerName + " stopped renewing it");
                    dirty = true;
                } else if (ce.state == ChunkState.DISCONNECTED_GRACE && ce.graceExpiresAtMs > 0
                        && nowMs >= ce.graceExpiresAtMs) {
                    expireLease(r.job(), ce, "lease expired: " + ce.ownerName + " went offline and did not come back in time");
                    dirty = true;
                }
            }
        }
        for (FleetJob job : jobs.values()) checkJobCompletion(job);
    }

    // ------------------------------------------------------------------ Recording Coordination

    public List<RecordingCoordinator.RecordingOrder> drainRecordingOrders() {
        if (pendingRecordingOrders.isEmpty()) return List.of();
        List<RecordingCoordinator.RecordingOrder> out = new ArrayList<>(pendingRecordingOrders);
        pendingRecordingOrders.clear();
        return out;
    }

    public List<RecordingCoordinator.RecordingOrder> tickRecording(long nowMs) {
        List<RecordingCoordinator.RecordingOrder> out = new ArrayList<>(drainRecordingOrders());
        List<RecordingCoordinator.RecordingOrder> ticked =
                recordingCoordinator.tick(nowMs, jobs.values(), bots.values());
        if (!ticked.isEmpty()) {
            out.addAll(ticked);
            dirty = true;
        }
        return out;
    }

    public List<RecordingCoordinator.RecordingOrder> onRecordingStatus(
            String botUuid,
            String jobId,
            String sessionId,
            String slotId,
            int segmentSeq,
            String state,
            int durationTicks,
            String error
    ) {
        long now = clockMs.getAsLong();
        List<RecordingCoordinator.RecordingOrder> out = recordingCoordinator.onRecordingStatus(
                botUuid, jobId, sessionId, slotId, segmentSeq, state, durationTicks, error,
                now, jobs.values(), bots.values());
        dirty = true;
        return out;
    }

    public List<RecordingCoordinator.RecordingOrder> setRecording(
            String jobId,
            Boolean enabled,
            Integer segmentSeconds
    ) {
        return setRecording(jobId, enabled, segmentSeconds, null, null);
    }

    public List<RecordingCoordinator.RecordingOrder> setRecording(
            String jobId,
            Boolean enabled,
            Integer segmentSeconds,
            Integer maxRecorders,
            List<String> preferredBots
    ) {
        FleetJob job = jobs.get(jobId);
        if (job == null) return List.of();
        job.ensureInitialized();
        if (enabled != null) job.recording.enabled = enabled;
        if (segmentSeconds != null) job.recording.segmentSeconds = segmentSeconds;
        if (maxRecorders != null) job.recording.maxRecorders = maxRecorders;
        if (preferredBots != null) job.recording.preferredBots = new ArrayList<>(preferredBots);
        job.recording.ensureInitialized();
        dirty = true;
        return tickRecording(clockMs.getAsLong());
    }

    public List<RecordingCoordinator.RecordingOrder> rotateRecording(String jobId) {
        FleetJob job = jobs.get(jobId);
        if (job == null) return List.of();
        List<RecordingCoordinator.RecordingOrder> orders = recordingCoordinator.requestRotate(job);
        if (!orders.isEmpty()) dirty = true;
        return orders;
    }

    public List<RecordingCoordinator.RecordingOrder> handoffRecording(String jobId, String preferredBotNameOrNull) {
        FleetJob job = jobs.get(jobId);
        if (job == null) return List.of();
        List<RecordingCoordinator.RecordingOrder> orders = recordingCoordinator.requestHandoff(
                job, preferredBotNameOrNull, clockMs.getAsLong(), bots.values());
        if (!orders.isEmpty()) dirty = true;
        return orders;
    }

    public FleetSnapshot snapshot() {
        long nowMs = clockMs.getAsLong();
        refreshIdleReasons(nowMs);
        FleetSnapshot snap = new FleetSnapshot();
        snap.serverTimeMs = nowMs;
        snap.designatedSleeperUuid = sleepCoordinator.designatedSleeperUuid();
        snap.designatedSleeperName = sleepCoordinator.designatedSleeperName();
        snap.bots.addAll(bots.values());

        int queueIndex = 0;
        for (FleetJob job : orderedJobs()) {
            JobSummary js = new JobSummary();
            js.queueIndex = ++queueIndex;
            js.waitForPrevious = job.waitForPrevious;
            js.createdBy = job.createdBy;
            js.createdAtMs = job.createdAtMs;
            for (BotRecord b : bots.values()) {
                if (job.jobId.equals(b.pinnedJobId) && b.name != null) js.pinnedWorkers.add(b.name);
            }
            js.jobId = job.jobId;
            js.projectId = job.projectId;
            js.projectName = job.projectName;
            js.dimension = job.dimension;
            js.status = job.status;
            js.statusReason = job.statusReason;
            js.assignment = job.assignment;
            js.totalChunks = job.chunks.size();
            js.recordingEnabled = job.recording != null && job.recording.enabled;
            js.segmentSeconds = job.recording != null ? job.recording.segmentSeconds : 600;
            js.recordingSessionId = job.recordingSessionId != null ? job.recordingSessionId : "";
            if (job.activeRecorders != null) {
                for (RecordingSlot slot : job.activeRecorders) {
                    if (slot == null) continue;
                    RecordingSlot copy = new RecordingSlot();
                    copy.slotId = slot.slotId;
                    copy.botUuid = slot.botUuid;
                    copy.botName = slot.botName;
                    copy.segmentSeq = slot.segmentSeq;
                    copy.assignedAtMs = slot.assignedAtMs;
                    copy.elapsedSec = slot.elapsedSec;
                    copy.state = slot.state;
                    js.activeRecorders.add(copy);
                }
            }

            Set<String> workerNames = new LinkedHashSet<>();
            for (ChunkEntry ce : job.chunks.values()) {
                switch (ce.state) {
                    case DONE -> js.doneChunks++;
                    case FAILED -> js.failedChunks++;
                    case PENDING, DEFERRED -> js.pendingChunks++;
                    case CLAIMED, DISCONNECTED_GRACE -> {
                        js.claimedChunks++;
                        if (ce.ownerName != null) workerNames.add(ce.ownerName);
                        PeerClaim pc = new PeerClaim();
                        pc.jobId = job.jobId;
                        pc.chunkKey = ce.chunkKey;
                        pc.cx = ce.cx;
                        pc.cz = ce.cz;
                        pc.centerX = ce.centerX;
                        pc.centerZ = ce.centerZ;
                        pc.ownerName = ce.ownerName;
                        pc.state = ce.state;
                        pc.leaseEpoch = ce.leaseEpoch;
                        snap.activeClaims.add(pc);
                    }
                    default -> {}
                }
            }
            js.activeWorkers.addAll(workerNames);
            if (job.status == JobStatus.ACTIVE && js.claimedChunks == 0 && js.pendingChunks > 0) {
                js.waitingReason = waitingReason(job, nowMs);
            } else if (job.status == JobStatus.PAUSED) {
                js.waitingReason = "paused";
            }
            // why chunks failed: the most common reasons first, so a job that ended "DONE" with chunks missing says why
            Map<String, Integer> reasons = new LinkedHashMap<>();
            for (ChunkEntry ce : job.chunks.values()) {
                if (ce.state != ChunkState.FAILED) continue;
                String r = ce.reason == null || ce.reason.isBlank() ? "no reason given" : ce.reason.strip();
                if (r.length() > 140) r = r.substring(0, 137) + "...";
                reasons.merge("[" + categoryOf(ce).label + "] " + r, 1, Integer::sum);
            }
            reasons.entrySet().stream()
                    .sorted((a, b) -> b.getValue() - a.getValue())
                    .limit(6)
                    .forEach(e -> js.failReasons.add(e.getValue() + "x " + e.getKey()));
            snap.jobs.add(js);
        }
        return snap;
    }

    /** Recomputes idle reasons for online, unheld idle workers so the roster never shows stale counts. */
    private void refreshIdleReasons(long nowMs) {
        for (BotRecord bot : bots.values()) {
            if (!bot.online || bot.held) continue;
            if (bot.mode != ClientMode.WORKER && bot.mode != ClientMode.BOTH) continue;
            if (bot.activeChunkKey != null || !"IDLE".equals(bot.phase)) continue;
            bot.idleReason = computeIdleReason(bot, nowMs);
        }
    }

    /** Read-only mirror of {@link #claimWork}'s idle diagnostics; returns "" when work is currently claimable. */
    private String computeIdleReason(BotRecord bot, long nowMs) {
        if (bot.pinnedJobId != null) {
            FleetJob pinned = jobs.get(bot.pinnedJobId);
            if (pinned != null && !pinned.status.ended()) {
                if (pinned.status == JobStatus.PAUSED) return "pinned to " + pinned.jobId + ", which is paused";
                if (pinned.projectJson == null) return "pinned to " + pinned.jobId + ", whose project file is missing on the server";
                if (!pinned.dimension.equals(bot.dimension)) {
                    return "pinned to " + pinned.jobId + " in " + shortDim(pinned.dimension) + "; the bot is in "
                            + shortDim(bot.dimension);
                }
                if (pickChunkForBot(bot, pinned, nowMs, true) != null) return "";
                String queue = queueIdleReason(bot, nowMs);
                return queue.isEmpty() ? "" : "pinned to " + pinned.jobId + ": " + noFreeChunkReason(pinned, nowMs)
                        + "; meanwhile the queue: " + queue;
            }
        }
        return queueIdleReason(bot, nowMs);
    }

    /** Why the queue (not a pin) has nothing for this bot; "" when it has. */
    private String queueIdleReason(BotRecord bot, long nowMs) {
        List<String> skipped = new ArrayList<>();
        for (FleetJob job : orderedJobs()) {
            if (job.status != JobStatus.ACTIVE) continue;
            if (job.projectJson == null) {
                skipped.add(job.jobId + ": project file missing");
                continue;
            }
            if (!job.dimension.equals(bot.dimension)) continue;
            if (job.waitForPrevious) {
                FleetJob before = unfinishedBefore(job);
                if (before != null) {
                    skipped.add(job.jobId + ": waits for " + before.jobId);
                    continue;
                }
            }
            if (!isBotAllowedOnJob(bot, job)) {
                skipped.add(job.jobId + ": " + notAllowedReason(job));
                continue;
            }
            if (job.assignment.mode != AssignmentMode.EXPLICIT && ownersOf(job, bot.uuid) >= job.assignment.maxBots) {
                skipped.add(job.jobId + ": full (" + job.assignment.maxBots + " bots)");
                continue;
            }
            if (pickChunkForBot(bot, job, nowMs, false) != null) return "";
            skipped.add(job.jobId + ": " + noChunkForBotReason(bot, job, nowMs));
        }
        return skipped.isEmpty() ? "no active job in " + shortDim(bot.dimension)
                : String.join("; ", skipped.subList(0, Math.min(4, skipped.size())))
                + (skipped.size() > 4 ? "; +" + (skipped.size() - 4) + " more" : "");
    }

    /** Why an active job with work left has no bot on it. */
    private String waitingReason(FleetJob job, long nowMs) {
        if (job.projectJson == null) return "the project file is missing on the server: resubmit the project";
        if (job.waitForPrevious) {
            FleetJob before = unfinishedBefore(job);
            if (before != null) return "waits until " + before.jobId + " (and every job above) is finished";
        }
        // Nothing to hand out right now (its last chunks wait out a retry, or are all in work): that is the reason,
        // whatever the bots do (B2 Los2, 2026-12-12: four jobs said "2 busy on jobs above" while their last chunks
        // were cooling down and the two bots worked on a job below them).
        boolean anyFree = false;
        for (ChunkEntry ce : job.chunks.values()) {
            if (isFreeNow(ce, nowMs)) { anyFree = true; break; }
        }
        if (!anyFree) return noFreeChunkReason(job, nowMs);
        List<FleetJob> order = orderedJobs();
        int myPos = order.indexOf(job);
        int workers = 0, busy = 0, busyBelow = 0, held = 0, pinnedElsewhere = 0, notAllowed = 0;
        String freeBotReason = null;
        for (BotRecord b : bots.values()) {
            if (!b.online || (b.mode != ClientMode.WORKER && b.mode != ClientMode.BOTH)) continue;
            if (!job.dimension.equals(b.dimension)) continue;
            workers++;
            if (b.held) { held++; continue; }
            if (b.pinnedJobId != null && !b.pinnedJobId.equals(job.jobId) && pinHolds(b, nowMs)) { pinnedElsewhere++; continue; }
            if (!isBotAllowedOnJob(b, job)) { notAllowed++; continue; }
            if (b.activeChunkKey != null) {
                FleetJob on = b.activeJobId != null ? jobs.get(b.activeJobId) : null;
                // a bot on a job below finishes its chunk there and then comes up to this one
                if (on != null && order.indexOf(on) > myPos) busyBelow++;
                else busy++;
                continue;
            }
            if (freeBotReason == null && b.idleReason != null) {
                int at = b.idleReason.indexOf(job.jobId + ": ");
                if (at >= 0) {
                    String part = b.idleReason.substring(at + job.jobId.length() + 2);
                    int semi = part.indexOf(';');
                    freeBotReason = b.name + ": " + (semi >= 0 ? part.substring(0, semi) : part);
                }
            }
        }
        if (workers == 0) return "no online worker in " + shortDim(job.dimension);
        if (freeBotReason != null) return freeBotReason;
        List<String> parts = new ArrayList<>();
        if (busy > 0) parts.add(busy + " busy on jobs above");
        if (busyBelow > 0) parts.add(busyBelow + " finishing a chunk on a job below, then coming here");
        if (pinnedElsewhere > 0) parts.add(pinnedElsewhere + " pinned to other jobs");
        if (held > 0) parts.add(held + " held");
        if (notAllowed > 0) parts.add(notAllowed + " not allowed (" + notAllowedReason(job) + ")");
        if (parts.isEmpty()) return noFreeChunkReason(job, nowMs);
        return "waiting for a free bot: " + String.join(", ", parts);
    }

    // ------------------------------------------------------------------ Internals

    /** Whether the job's assignment lets this bot work on it at all (ignores maxBots). */
    /**
     * Whether a bot's pin keeps it on its job right now. A pinned job that is running but has nothing to hand out (its
     * chunks wait for a retry, or are all in work) lets the bot help the queue until it has work again. A paused job,
     * one in another dimension or one whose project is missing keeps its bot waiting, as before.
     */
    private boolean pinHolds(BotRecord bot, long nowMs) {
        if (bot.pinnedJobId == null) return false;
        FleetJob pinned = jobs.get(bot.pinnedJobId);
        if (pinned == null || pinned.status.ended()) return false;
        if (pinned.status != JobStatus.ACTIVE || pinned.projectJson == null || !pinned.dimension.equals(bot.dimension)) return true;
        return pickChunkForBot(bot, pinned, nowMs, true) != null;
    }

    private boolean isBotAllowedOnJob(BotRecord bot, FleetJob job) {
        AssignmentPolicy p = job.assignment;
        p.ensureInitialized();
        if (p.mode == AssignmentMode.EXPLICIT) return listContains(p.explicitBots, bot, bot.uuid);
        // AUTO_POOL mode
        if (listContains(p.excludedBots, bot, bot.uuid)) return false;
        if (listContains(p.extraBots, bot, bot.uuid)) return true;
        return p.poolTag == null || p.poolTag.isBlank() || hasTag(bot, p.poolTag);
    }

    private ChunkEntry pickChunkForBot(BotRecord bot, FleetJob job, long nowMs, boolean anyDistance) {
        ProjectMeta meta = projectMetaFor(job);
        List<EligibleTask> eligible = eligibleTasks(job, meta);
        for (EligibleTask task : eligible) {
            ChunkEntry picked = pickChunkInTask(bot, job, task, meta.chunkSize(), nowMs, anyDistance);
            if (picked != null) return picked;
        }
        return null;
    }

    /**
     * Returns ordered unfinished tasks eligible for leasing right now:
     * <ul>
     *   <li>The earliest unfinished task is always eligible without spatial gating.</li>
     *   <li>An explicit {@code waitForPrevious == true} stops scanning (strict whole-task barrier).</li>
     *   <li>An implicit kind change ({@code waitForPrevious == null} and {@code kind} differs) crosses into
     *       spatial spillover mode: chunks of that task are eligible once no unfinished chunk in any earlier
     *       task before the barrier lies within their XZ footprint + 1-chunk safety margin.</li>
     *   <li>Same-kind tasks or explicit {@code waitForPrevious == false} inherit the current spatial gate.</li>
     * </ul>
     */
    private List<EligibleTask> eligibleTasks(FleetJob job, ProjectMeta meta) {
        List<String> unfinished = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.state != ChunkState.DONE && ce.state != ChunkState.FAILED) {
                String tid = taskIdOf(ce.chunkKey);
                if (seen.add(tid)) unfinished.add(tid);
            }
        }
        if (unfinished.isEmpty()) return List.of();

        List<EligibleTask> eligible = new ArrayList<>();
        String firstId = unfinished.get(0);
        eligible.add(new EligibleTask(firstId, false, List.of()));
        if (unfinished.size() == 1) return eligible;

        Map<String, TaskMeta> metaById = meta.tasks();
        if (metaById.isEmpty()) return eligible;
        TaskMeta firstMeta = metaById.get(firstId);
        String activeKind = firstMeta != null ? firstMeta.kind() : null;

        List<String> seenSoFar = new ArrayList<>();
        seenSoFar.add(firstId);
        List<String> barrierTasks = List.of();

        for (int i = 1; i < unfinished.size(); i++) {
            String tid = unfinished.get(i);
            TaskMeta m = metaById.get(tid);
            if (m == null) break;
            if (Boolean.TRUE.equals(m.waitForPrevious())) break;
            if (m.waitForPrevious() == null) {
                if (activeKind == null || m.kind() == null || !activeKind.equalsIgnoreCase(m.kind())) {
                    barrierTasks = List.copyOf(seenSoFar);
                    activeKind = m.kind();
                }
            }
            eligible.add(new EligibleTask(tid, !barrierTasks.isEmpty(), barrierTasks));
            seenSoFar.add(tid);
        }
        return eligible;
    }

    private ProjectMeta projectMetaFor(FleetJob job) {
        if (job == null || job.projectJson == null || job.projectJson.isBlank()) {
            return new ProjectMeta(DEFAULT_CHUNK_SIZE, Map.of());
        }
        String cacheKey = (job.projectHash != null && !job.projectHash.isBlank()) ? job.projectHash : job.jobId;
        ProjectMeta cached = projectMetaCache.get(cacheKey);
        if (cached != null) return cached;
        int chunkSize = DEFAULT_CHUNK_SIZE;
        Map<String, TaskMeta> parsed = new LinkedHashMap<>();
        try {
            JsonObject root = JsonParser.parseString(job.projectJson).getAsJsonObject();
            if (root.has("chunkSize") && !root.get("chunkSize").isJsonNull()) {
                int cs = root.get("chunkSize").getAsInt();
                if (cs > 0) chunkSize = cs;
            }
            if (root.has("tasks") && root.get("tasks").isJsonArray()) {
                JsonArray arr = root.getAsJsonArray("tasks");
                for (JsonElement el : arr) {
                    if (!el.isJsonObject()) continue;
                    JsonObject obj = el.getAsJsonObject();
                    String id = obj.has("id") && !obj.get("id").isJsonNull() ? obj.get("id").getAsString() : null;
                    if (id == null || id.isBlank()) continue;
                    String kind = obj.has("kind") && !obj.get("kind").isJsonNull() ? obj.get("kind").getAsString() : null;
                    Boolean waitPrev = null;
                    if (obj.has("waitForPrevious") && !obj.get("waitForPrevious").isJsonNull()) {
                        waitPrev = obj.get("waitForPrevious").getAsBoolean();
                    }
                    parsed.put(id, new TaskMeta(id, kind, waitPrev));
                }
            }
        } catch (Exception e) {
            // not a Manhattan project (tests submit "{}"): no task metadata, the first unfinished task runs alone
            parsed.clear();
        }
        ProjectMeta meta = new ProjectMeta(chunkSize, parsed);
        projectMetaCache.put(cacheKey, meta);
        return meta;
    }

    private ChunkEntry pickChunkInTask(BotRecord bot, FleetJob job, EligibleTask task, int chunkSize,
                                       long nowMs, boolean anyDistance) {
        String activeTaskId = task.taskId();
        int maxDist = !anyDistance && job.assignment.mode == AssignmentMode.AUTO_POOL ? job.assignment.maxDistance : 0;
        double maxDistSq = maxDist > 0 ? (double) maxDist * maxDist : Double.MAX_VALUE;

        // Spatial spillover gate: collect unfinished chunks from earlier barrier tasks.
        List<ChunkEntry> blockingChunks = List.of();
        int spatialMargin = (int) Math.ceil(chunkSize * 1.5);
        if (task.spatiallyGated() && !task.precedingTaskIds().isEmpty()) {
            Set<String> prevSet = new HashSet<>(task.precedingTaskIds());
            List<ChunkEntry> blockers = new ArrayList<>();
            for (ChunkEntry ce : job.chunks.values()) {
                if (ce.state == ChunkState.DONE || ce.state == ChunkState.FAILED) continue;
                if (prevSet.contains(taskIdOf(ce.chunkKey))) blockers.add(ce);
            }
            blockingChunks = blockers;
        }

        // Collect all distinct Y-bands of this task (including DONE/FAILED) so band ranks stay geometrically stable.
        TreeSet<Integer> allBandsDesc = new TreeSet<>(Comparator.reverseOrder());
        for (ChunkEntry ce : job.chunks.values()) {
            if (!activeTaskId.equals(taskIdOf(ce.chunkKey))) continue;
            Integer y = parseBandY(ce.chunkKey);
            if (y != null) allBandsDesc.add(y);
        }
        Map<Integer, Integer> bandRank = new HashMap<>();
        int rankIdx = 0;
        for (Integer y : allBandsDesc) {
            bandRank.put(y, rankIdx++);
        }

        // Hybrid terraced Y-band gating:
        //   - Rank 0 is the highest Y-band; topBandRank is the smallest rank with any unfinished chunk.
        //   - On topBandRank, all free chunks are eligible first (strict top-down preference).
        //   - Below topBandRank, a chunk at (col, rank) is eligible when:
        //       1. All bands above it in the same column are DONE/FAILED (rank == topUnfinishedRankByCol[col]),
        //       2. Every unfinished 8-neighbor column in world XZ is at most 1 band higher (rank <= otherRank + 1),
        //       3. If config.maxLookaheadBands > 0, rank - topBandRank <= config.maxLookaheadBands.
        Integer topBandRank = null;
        Map<String, Integer> topUnfinishedRankByCol = new HashMap<>();
        Map<String, int[]> colCenters = new HashMap<>();
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.state == ChunkState.DONE || ce.state == ChunkState.FAILED) continue;
            if (!activeTaskId.equals(taskIdOf(ce.chunkKey))) continue;
            Integer y = parseBandY(ce.chunkKey);
            if (y != null) {
                int r = bandRank.get(y);
                String col = columnKeyOf(ce.chunkKey);
                topUnfinishedRankByCol.merge(col, r, Math::min);
                colCenters.putIfAbsent(col, new int[]{ce.centerX, ce.centerZ});
                if (topBandRank == null || r < topBandRank) {
                    topBandRank = r;
                }
            }
        }

        List<ChunkEntry> activeOthers = new ArrayList<>();
        List<ChunkEntry> availablePending = new ArrayList<>();
        List<ChunkEntry> availableDeferred = new ArrayList<>();
        List<ChunkEntry> gracePreemptable = new ArrayList<>();
        Map<Integer, List<ChunkEntry>> lookaheadPendingByRank = new TreeMap<>();
        Map<Integer, List<ChunkEntry>> lookaheadDeferredByRank = new TreeMap<>();
        Map<Integer, List<ChunkEntry>> lookaheadGraceByRank = new TreeMap<>();

        for (ChunkEntry ce : job.chunks.values()) {
            if (!activeTaskId.equals(taskIdOf(ce.chunkKey))) continue;
            if (ce.state == ChunkState.CLAIMED && !bot.uuid.equals(ce.ownerUuid)) {
                activeOthers.add(ce);
                continue;
            }
            if (ce.state == ChunkState.DONE || ce.state == ChunkState.FAILED) continue;
            if (ce.state == ChunkState.CLAIMED) continue; // owned by this bot
            if (ce.state == ChunkState.DEFERRED && (ce.tries >= config.maxChunkRetries || nowMs < ce.nextRetryAtMs)) {
                continue;
            }
            if (ce.state == ChunkState.DISCONNECTED_GRACE && bot.uuid.equals(ce.ownerUuid)) continue;
            if (distSq2D(bot.x, bot.z, ce.centerX, ce.centerZ) > maxDistSq) continue;
            if (!blockingChunks.isEmpty() && isSpatiallyBlocked(ce, blockingChunks, spatialMargin)) continue;

            Integer y = parseBandY(ce.chunkKey);
            Integer rank = y != null ? bandRank.get(y) : null;
            boolean onTopBand = topBandRank == null || rank == null || rank.equals(topBandRank);

            if (onTopBand) {
                if (ce.state == ChunkState.PENDING) availablePending.add(ce);
                else if (ce.state == ChunkState.DEFERRED) availableDeferred.add(ce);
                else if (ce.state == ChunkState.DISCONNECTED_GRACE) gracePreemptable.add(ce);
            } else if (isEligibleTerracedLookahead(ce, rank, topBandRank, topUnfinishedRankByCol, colCenters, chunkSize)) {
                if (ce.state == ChunkState.PENDING) {
                    lookaheadPendingByRank.computeIfAbsent(rank, k -> new ArrayList<>()).add(ce);
                } else if (ce.state == ChunkState.DEFERRED) {
                    lookaheadDeferredByRank.computeIfAbsent(rank, k -> new ArrayList<>()).add(ce);
                } else if (ce.state == ChunkState.DISCONNECTED_GRACE) {
                    lookaheadGraceByRank.computeIfAbsent(rank, k -> new ArrayList<>()).add(ce);
                }
            }
        }

        int buffer = config.spatialBufferChunks;

        // Pass 1 & 2: Fresh PENDING chunks on topBandRank always take priority.
        ChunkEntry picked = pickNearest(bot, availablePending, activeOthers, buffer);
        if (picked != null) return picked;

        // Pass 3 & 4: Retry DEFERRED chunks on topBandRank.
        picked = pickNearest(bot, availableDeferred, activeOthers, buffer);
        if (picked != null) return picked;

        // Pass 5: Preempt a DISCONNECTED_GRACE chunk on topBandRank before looking ahead.
        ChunkEntry bestGrace = pickNearestSimple(bot, gracePreemptable);
        if (bestGrace != null) return bestGrace;

        // Pass 6+: Terraced lookahead, strictly highest available band first (ascending rank).
        TreeSet<Integer> lookaheadRanks = new TreeSet<>();
        lookaheadRanks.addAll(lookaheadPendingByRank.keySet());
        lookaheadRanks.addAll(lookaheadDeferredByRank.keySet());
        lookaheadRanks.addAll(lookaheadGraceByRank.keySet());
        for (Integer rank : lookaheadRanks) {
            List<ChunkEntry> pend = lookaheadPendingByRank.get(rank);
            if (pend != null) {
                picked = pickNearest(bot, pend, activeOthers, buffer);
                if (picked != null) return picked;
            }
            List<ChunkEntry> def = lookaheadDeferredByRank.get(rank);
            if (def != null) {
                picked = pickNearest(bot, def, activeOthers, buffer);
                if (picked != null) return picked;
            }
            List<ChunkEntry> grace = lookaheadGraceByRank.get(rank);
            if (grace != null) {
                picked = pickNearestSimple(bot, grace);
                if (picked != null) return picked;
            }
        }
        return null;
    }

    private static ChunkEntry pickNearestSimple(BotRecord bot, List<ChunkEntry> candidates) {
        ChunkEntry best = null;
        double bestDist = Double.MAX_VALUE;
        for (ChunkEntry ce : candidates) {
            double d = distSq2D(bot.x, bot.z, ce.centerX, ce.centerZ);
            if (d < bestDist) {
                bestDist = d;
                best = ce;
            }
        }
        return best;
    }

    private static boolean isSpatiallyBlocked(ChunkEntry candidate, List<ChunkEntry> blockingChunks, int margin) {
        for (ChunkEntry b : blockingChunks) {
            if (Math.abs(candidate.centerX - b.centerX) <= margin
                    && Math.abs(candidate.centerZ - b.centerZ) <= margin) {
                return true;
            }
        }
        return false;
    }

    private boolean isEligibleTerracedLookahead(ChunkEntry ce, int rank, int topBandRank,
                                                Map<String, Integer> topUnfinishedRankByCol,
                                                Map<String, int[]> colCenters, int chunkSize) {
        if (config.maxLookaheadBands > 0 && rank - topBandRank > config.maxLookaheadBands) {
            return false;
        }
        String col = columnKeyOf(ce.chunkKey);
        Integer colTopRank = topUnfinishedRankByCol.get(col);
        if (colTopRank != null && rank != colTopRank) {
            return false;
        }
        int neighborDist = chunkSize + 1;
        for (Map.Entry<String, Integer> e : topUnfinishedRankByCol.entrySet()) {
            if (e.getKey().equals(col)) continue;
            int[] nc = colCenters.get(e.getKey());
            if (nc == null) continue;
            if (Math.abs(ce.centerX - nc[0]) <= neighborDist && Math.abs(ce.centerZ - nc[1]) <= neighborDist) {
                if (rank > e.getValue() + 1) {
                    return false;
                }
            }
        }
        return true;
    }

    private static ChunkEntry pickNearest(BotRecord bot, List<ChunkEntry> candidates,
                                          List<ChunkEntry> activeOthers, int buffer) {
        if (candidates.isEmpty()) return null;
        if (buffer > 0 && !activeOthers.isEmpty()) {
            ChunkEntry bestBuffered = null;
            double bestBufferedDist = Double.MAX_VALUE;
            for (ChunkEntry ce : candidates) {
                if (isWithinSpatialBuffer(ce, activeOthers, buffer)) continue;
                double d = distSq2D(bot.x, bot.z, ce.centerX, ce.centerZ);
                if (d < bestBufferedDist) {
                    bestBufferedDist = d;
                    bestBuffered = ce;
                }
            }
            if (bestBuffered != null) return bestBuffered;
        }
        ChunkEntry bestAny = null;
        double bestAnyDist = Double.MAX_VALUE;
        for (ChunkEntry ce : candidates) {
            double d = distSq2D(bot.x, bot.z, ce.centerX, ce.centerZ);
            if (d < bestAnyDist) {
                bestAnyDist = d;
                bestAny = ce;
            }
        }
        return bestAny;
    }

    private WorkGrant grantChunk(BotRecord bot, FleetJob job, ChunkEntry ce, String knownProjectHash,
                                 long nowMs, boolean inheritedFromGrace, boolean newEpoch) {
        if (ce.ownerUuid != null && !ce.ownerUuid.equals(bot.uuid)) {
            indexRemove(ce.ownerUuid, job, ce); // grace pre-emption: the old owner loses it
        }
        if (newEpoch || ce.leaseEpoch <= 0) ce.leaseEpoch++;
        if (newEpoch || ce.leaseStartMs <= 0) ce.leaseStartMs = nowMs;
        setOwner(job, ce, bot);
        ce.state = ChunkState.CLAIMED;
        ce.leaseExpiresAtMs = nowMs + config.leaseTtlSeconds * 1000L;
        ce.graceExpiresAtMs = 0L;
        ce.nextRetryAtMs = 0L;

        bot.activeJobId = job.jobId;
        bot.activeChunkKey = ce.chunkKey;
        bot.phase = "WORKING";
        bot.idleReason = "";

        int[] bed = assignBedIfNeeded(bot, job);

        WorkGrant grant = new WorkGrant();
        grant.idle = false;
        grant.jobId = job.jobId;
        grant.projectId = job.projectId;
        grant.projectHash = job.projectHash;
        grant.projectJson = !Objects.equals(knownProjectHash, job.projectHash) ? job.projectJson : null;
        grant.chunkKey = ce.chunkKey;
        grant.cx = ce.cx;
        grant.cz = ce.cz;
        grant.assignedBed = bed;
        grant.leaseExpiresAtMs = ce.leaseExpiresAtMs;
        grant.inheritedFromGrace = inheritedFromGrace;
        grant.leaseEpoch = ce.leaseEpoch;
        grant.doneChunkKeys = doneKeysOfTask(job, taskIdOf(ce.chunkKey));

        dirty = true;
        return grant;
    }

    /**
     * The job's bed pool wins over the bot's own saved bed: a bot's saved bed is often left over from an
     * old base far away, and preferring it sent every bot across the map to sleep. The saved bed is only
     * used when the job has no bed pool (or every pool bed is taken).
     */
    private int[] assignBedIfNeeded(BotRecord bot, FleetJob job) {
        int[] existing = job.botBeds.get(bot.uuid);
        if (existing != null && existing.length == 3) {
            bot.assignedBed = existing.clone();
            return existing.clone();
        }
        if (job.bedPool == null || job.bedPool.isEmpty()) {
            return localBedFallback(bot);
        }
        for (int[] candidate : job.bedPool) {
            if (candidate == null || candidate.length != 3) continue;
            boolean taken = false;
            for (Map.Entry<String, int[]> e : job.botBeds.entrySet()) {
                if (!e.getKey().equals(bot.uuid) && Arrays.equals(e.getValue(), candidate)) {
                    taken = true;
                    break;
                }
            }
            if (!taken) {
                int[] copy = candidate.clone();
                job.botBeds.put(bot.uuid, copy);
                bot.assignedBed = copy.clone();
                return copy;
            }
        }
        return localBedFallback(bot);
    }

    private static int[] localBedFallback(BotRecord bot) {
        // No pool bed for this job: drop any pool bed left from an earlier job so the sleep coordinator
        // does not send the bot back to it.
        bot.assignedBed = null;
        return (bot.localBed != null && bot.localBed.length == 3) ? bot.localBed.clone() : null;
    }

    private void checkJobCompletion(FleetJob job) {
        if (job.status != JobStatus.ACTIVE) return;
        int failed = 0;
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce.state != ChunkState.DONE && ce.state != ChunkState.FAILED) {
                return;
            }
            if (ce.state == ChunkState.FAILED) failed++;
        }
        // a FAILED chunk is settled, not finished: the job ends INCOMPLETE so it does not pass for done with work left
        if (failed > 0) {
            job.status = JobStatus.INCOMPLETE;
            job.statusReason = failed + " of " + job.chunks.size() + " chunk(s) failed - retry them to finish the job";
        } else {
            job.status = JobStatus.DONE;
        }
        clearPinsTo(job.jobId);
        dirty = true;
    }

    private static String taskIdOf(String chunkKey) {
        if (chunkKey == null) return "";
        int slash = chunkKey.indexOf('/');
        return slash >= 0 ? chunkKey.substring(0, slash) : "";
    }

    private static Integer parseBandY(String chunkKey) {
        if (chunkKey == null) return null;
        int slash = chunkKey.indexOf('/');
        String coords = slash >= 0 ? chunkKey.substring(slash + 1) : chunkKey;
        int c1 = coords.indexOf(',');
        if (c1 < 0) return null;
        int c2 = coords.indexOf(',', c1 + 1);
        if (c2 < 0) return null;
        try {
            return Integer.parseInt(coords.substring(c2 + 1).trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String columnKeyOf(String chunkKey) {
        if (chunkKey == null) return "";
        int slash = chunkKey.indexOf('/');
        String prefix = slash >= 0 ? chunkKey.substring(0, slash + 1) : "";
        String coords = slash >= 0 ? chunkKey.substring(slash + 1) : chunkKey;
        int c1 = coords.indexOf(',');
        if (c1 < 0) return chunkKey;
        int c2 = coords.indexOf(',', c1 + 1);
        return c2 < 0 ? chunkKey : prefix + coords.substring(0, c2);
    }

    private static boolean isWithinSpatialBuffer(ChunkEntry candidate, List<ChunkEntry> activeOthers, int buffer) {
        for (ChunkEntry other : activeOthers) {
            int dx = Math.abs(candidate.cx - other.cx);
            int dz = Math.abs(candidate.cz - other.cz);
            if (Math.max(dx, dz) <= buffer) {
                return true;
            }
        }
        return false;
    }

    private static double distSq2D(int x1, int z1, int x2, int z2) {
        double dx = x1 - x2;
        double dz = z1 - z2;
        return dx * dx + dz * dz;
    }

    private void setOwner(FleetJob job, ChunkEntry ce, BotRecord bot) {
        if (ce.ownerUuid != null && !ce.ownerUuid.equals(bot.uuid)) indexRemove(ce.ownerUuid, job, ce);
        ce.ownerUuid = bot.uuid;
        ce.ownerName = bot.name;
        indexAdd(bot.uuid, job, ce);
    }

    /** A lease nobody reported on: recorded as an EXPIRED attempt (no retry is used up), the chunk goes back. */
    private void expireLease(FleetJob job, ChunkEntry ce, String why) {
        Attempt a = recordAttempt(ce, ce.ownerName, "EXPIRED", why, null);
        clearChunkOwner(job, ce, ChunkState.PENDING);
        emitFailure(job, ce, a);
    }

    /** Every owner release goes through here so the owner index stays right. */
    private void clearChunkOwner(FleetJob job, ChunkEntry ce, ChunkState newState) {
        indexRemove(ce.ownerUuid, job, ce);
        resetChunk(ce, newState);
    }

    private static void resetChunk(ChunkEntry ce, ChunkState newState) {
        ce.state = newState;
        ce.ownerUuid = null;
        ce.ownerName = null;
        ce.leaseExpiresAtMs = 0L;
        ce.graceExpiresAtMs = 0L;
        ce.nextRetryAtMs = 0L;
    }

    static String sha256Short(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                sb.append(String.format(Locale.ROOT, "%02x", hash[i]));
            }
            return sb.toString();
        } catch (Exception e) {
            return Integer.toHexString(input.hashCode());
        }
    }
}
