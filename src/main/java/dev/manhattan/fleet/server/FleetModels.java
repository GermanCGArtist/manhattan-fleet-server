package dev.manhattan.fleet.server;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Pure-Java Gson models for fleet jobs, chunk leases, bot registry, chest sync, and snapshots.
 */
public final class FleetModels {
    private FleetModels() {}

    public static final int PROTOCOL_VERSION = dev.manhattan.fleet.wire.FleetWire.PROTOCOL_VERSION;

    public enum ClientMode {
        LOCAL,
        EDITOR,
        WORKER,
        BOTH
    }

    public enum AssignmentMode {
        EXPLICIT,
        AUTO_POOL
    }

    public enum JobStatus {
        ACTIVE,
        PAUSED,
        DONE,
        /**
         * Every chunk settled, but some FAILED: the job stopped with work left standing (B2 East, 2026-12-04, looked
         * DONE with dozens of chunks never dug). "Retry failed chunks" makes it ACTIVE again.
         */
        INCOMPLETE,
        CANCELLED;

        /** No more work is handed out for it: DONE, INCOMPLETE or CANCELLED. */
        public boolean ended() {
            return this == DONE || this == INCOMPLETE || this == CANCELLED;
        }
    }

    public enum ChunkState {
        PENDING,
        CLAIMED,
        DISCONNECTED_GRACE,
        DONE,
        DEFERRED,
        FAILED
    }

    public enum ChestState {
        AVAILABLE,
        EMPTY,
        FULL
    }

    public static final class AssignmentPolicy {
        public AssignmentMode mode = AssignmentMode.AUTO_POOL;
        public List<String> explicitBots = new ArrayList<>();
        public String poolTag = "";
        public int maxBots = 2;
        /** Blocks a bot may be from a chunk to be given it; 0 = any distance (the default since 0.3.0). */
        public int maxDistance = 0;
        public int priority = 0;
        /** AUTO_POOL: bots (name or uuid) allowed on the job even without the pool tag. */
        public List<String> extraBots = new ArrayList<>();
        /** AUTO_POOL: bots (name or uuid) never given chunks of this job, even with the pool tag. */
        public List<String> excludedBots = new ArrayList<>();

        public void ensureInitialized() {
            if (mode == null) mode = AssignmentMode.AUTO_POOL;
            if (explicitBots == null) explicitBots = new ArrayList<>();
            if (extraBots == null) extraBots = new ArrayList<>();
            if (excludedBots == null) excludedBots = new ArrayList<>();
            if (poolTag == null) poolTag = "";
            if (maxBots < 1) maxBots = 1;
            if (maxDistance < 0) maxDistance = 0;
        }
    }

    public static final class RecordingPolicy {
        public boolean enabled = false;
        public int segmentSeconds = 600;
        public int maxRecorders = 1;
        public List<String> preferredBots = new ArrayList<>();

        public void ensureInitialized() {
            if (segmentSeconds < 30) segmentSeconds = 30;
            if (segmentSeconds > 3600) segmentSeconds = 3600;
            if (maxRecorders < 1) maxRecorders = 1;
            if (preferredBots == null) preferredBots = new ArrayList<>();
        }
    }

    public static final class RecordingSlot {
        public String slotId = "main";
        public String botUuid;
        public String botName;
        public int segmentSeq;
        public long assignedAtMs;
        public int elapsedSec;
        public String state = "ASSIGNED";
    }

    public static final class ChunkSpec {
        public String chunkKey;
        public int cx;
        public int cz;
        public int centerX;
        public int centerZ;

        public ChunkSpec() {}

        public ChunkSpec(String chunkKey, int cx, int cz, int centerX, int centerZ) {
            this.chunkKey = chunkKey;
            this.cx = cx;
            this.cz = cz;
            this.centerX = centerX;
            this.centerZ = centerZ;
        }
    }

    public static final class ChunkEntry {
        public String chunkKey;
        public int cx;
        public int cz;
        public int centerX;
        public int centerZ;
        public ChunkState state = ChunkState.PENDING;
        public String ownerUuid;
        public String ownerName;
        public long leaseExpiresAtMs;
        public long graceExpiresAtMs;
        public long nextRetryAtMs;
        public int tries;
        /** Hand-backs from bots that never got near the chunk; they use no retry (up to a cap, see FleetManager). */
        public int unreached;
        /** Hand-backs because the bot's base ran out of materials ("supplies short: ..."); they use no retry either. */
        public int supplyShort;
        /** Hand-backs that found the same blocks still left next to water as the last one; they use no retry. */
        public int wetUnchanged;
        /** Times a later dig over the same ground opened this water-fill chunk again (bounded, see FleetManager). */
        public int reopenedByDig;
        /** Times a finished water fill over the same columns opened this done dig chunk again for another look. */
        public int reopenedByFill;
        public String reason;
        /** Raised on every grant; a report or lease renewal must name the current epoch. */
        public long leaseEpoch;
        /** {@code msgId} of the last report applied to this chunk, so a resent report is answered, not applied again. */
        public String lastReportId;
        /** Accepted DONE reports (must end at exactly 1; more means work was done twice). */
        public int doneCount;
        public String doneBy;
        /** When the current lease began (a grace rejoin keeps it). */
        public long leaseStartMs;
        /** What happened on the last {@link FailureLog#MAX_ATTEMPTS} leases of this chunk, oldest first. */
        public List<Attempt> attempts = new ArrayList<>();

        public ChunkEntry() {}

        public ChunkEntry(ChunkSpec spec) {
            this.chunkKey = spec.chunkKey;
            this.cx = spec.cx;
            this.cz = spec.cz;
            this.centerX = spec.centerX;
            this.centerZ = spec.centerZ;
            this.state = ChunkState.PENDING;
        }
    }

    public static final class FleetJob {
        public String jobId;
        public String projectId;
        public String projectName;
        public String projectHash;
        /** Not written to the state file: projects are stored once per hash next to it (see FleetStore). */
        public transient String projectJson;
        public String dimension = "minecraft:overworld";
        public JobStatus status = JobStatus.ACTIVE;
        /** Why the job is in its status when the server put it there (e.g. a missing project file). */
        public String statusReason = "";
        public AssignmentPolicy assignment = new AssignmentPolicy();
        public String createdBy = "";
        public long createdAtMs;
        public List<int[]> bedPool = new ArrayList<>();
        public Map<String, ChunkEntry> chunks = new LinkedHashMap<>();
        /** Place in the server's job queue: bots take work from the lowest position first (0 = not set yet). */
        public long queuePos;
        /** Do not start this job before every job above it in the queue is finished (done or cancelled). */
        public boolean waitForPrevious;
        /** botUuid -> assigned bed [x, y, z] from bedPool. */
        public Map<String, int[]> botBeds = new LinkedHashMap<>();
        public RecordingPolicy recording = new RecordingPolicy();
        public String recordingSessionId = "";
        public int nextSegmentSeq = 1;
        public List<RecordingSlot> activeRecorders = new ArrayList<>();

        public void ensureInitialized() {
            if (dimension == null || dimension.isBlank()) dimension = "minecraft:overworld";
            if (status == null) status = JobStatus.ACTIVE;
            if (assignment == null) assignment = new AssignmentPolicy();
            assignment.ensureInitialized();
            if (bedPool == null) bedPool = new ArrayList<>();
            if (chunks == null) chunks = new LinkedHashMap<>();
            if (botBeds == null) botBeds = new LinkedHashMap<>();
            if (statusReason == null) statusReason = "";
            if (recording == null) recording = new RecordingPolicy();
            recording.ensureInitialized();
            if (recordingSessionId == null) recordingSessionId = "";
            if (nextSegmentSeq < 1) nextSegmentSeq = 1;
            if (activeRecorders == null) activeRecorders = new ArrayList<>();
        }
    }

    public static final class BotRecord {
        public String uuid;
        public String name;
        public ClientMode mode = ClientMode.LOCAL;
        public List<String> tags = new ArrayList<>();
        public boolean online;
        public String dimension = "minecraft:overworld";
        public int x;
        public int y;
        public int z;
        public double health = 20.0;
        public int food = 20;
        public int freeSlots = 36;
        public boolean inDanger;
        public boolean held;
        public String activeJobId;
        public String activeChunkKey;
        public String phase = "IDLE";
        public String alertSummary = "";
        public int[] localBed;
        public int[] assignedBed;
        public long lastHeartbeatMs;
        public long disconnectedAtMs;
        public boolean hasFlashback;
        public String flashbackVersion = "";
        public String recordingJobId;
        public String recordingSlotId;
        public int recordingElapsedSec;
        /** Job this bot was assigned to by an editor: it works only there until the job ends or it is unpinned. */
        public String pinnedJobId;
        /** Chunks in a row this bot handed back with nothing done (not saved: a restart starts over). */
        public transient int nothingDoneStreak;
        /** What the bot does right now, as its client describes it ("clear_area 7/56", "restocking", ...). */
        public String step = "";
        /** Why the last claim found no work for this bot (empty while it works). */
        public String idleReason = "";

        /** The bed from the job's bed pool comes first; the bot's own saved bed is the fallback. */
        public int[] effectiveBed() {
            if (assignedBed != null && assignedBed.length == 3) return assignedBed;
            if (localBed != null && localBed.length == 3) return localBed;
            return null;
        }
    }

    public static final class WorkGrant {
        public boolean idle;
        public String jobId;
        public String projectId;
        public String projectHash;
        /** Included only when the worker does not already cache this projectHash. */
        public String projectJson;
        public String chunkKey;
        public int cx;
        public int cz;
        public int[] assignedBed;
        public long leaseExpiresAtMs;
        public boolean inheritedFromGrace;
        /** Must be sent back with every report and heartbeat for this chunk. */
        public long leaseEpoch;
        /** Echo of the {@code claimId} of the request this grant answers (null for a hand-off). */
        public String claimId;
        /**
         * Chunks of the leased chunk's task that are DONE (by any bot): the worker keeps its blocks out of them, so a
         * bot that did not finish them does not bridge or pillar over a finished trench.
         */
        public List<String> doneChunkKeys = new ArrayList<>();

        public static WorkGrant idle() {
            WorkGrant g = new WorkGrant();
            g.idle = true;
            return g;
        }
    }

    public static final class ChestRecord {
        public String dimension;
        public int x;
        public int y;
        public int z;
        public ChestState state = ChestState.AVAILABLE;
        public String updatedBy;
        public long updatedAtMs;
        public String lockedByUuid;
        public String lockedByName;
        public long lockExpiresAtMs;
        /** Item id -> count as last seen inside the chest by a bot. */
        public Map<String, Integer> stock = new LinkedHashMap<>();
        public long stockAtMs;
        public String stockBy;
        /** Live reservations (expired ones are dropped on every change). */
        public List<Reservation> reservations = new ArrayList<>();

        public String key() {
            return dimension + ":" + x + "," + y + "," + z;
        }
    }

    public static final class Reservation {
        public String botUuid;
        public String botName;
        public String item;
        public int count;
        public long expiresAtMs;
    }

    /** A place the fleet should avoid (a bot died there). */
    public static final class HazardRecord {
        public String dimension;
        public int x;
        public int y;
        public int z;
        public String kind = "death";
        public String reportedBy;
        public long timestampMs;
    }

    /**
     * One lease of a chunk and how it ended: reported by the bot (DONE, DEFERRED, FAILED) or by the server (EXPIRED:
     * the bot stopped renewing or did not come back in time). Kept across "retry failed", so a chunk tells its story.
     */
    public static final class Attempt {
        public long epoch;
        public String bot = "";
        public long startMs;
        public long endMs;
        public String outcome = "";
        /** {@link FailureCategory} name, filled in by the server. */
        public String category = "";
        public String reason = "";
        /** The bot's step text when it gave up (e.g. "Emergency escape"). */
        public String step = "";
        public String dimension = "";
        /** Where the bot was, or null. */
        public int[] pos;
        /** The bot's last notable messages, oldest first ("23x ..." for repeats). */
        public List<String> events = new ArrayList<>();
    }

    /** What a bot sends with a report besides outcome and reason (all optional; old bots send nothing). */
    public static final class ReportContext {
        public String step;
        public String dimension;
        public int[] pos;
        public List<String> events;
    }

    /** The answer to job_control "failures": every chunk of a job that failed or was handed back, with its attempts. */
    public static final class FailureLog {
        public static final int MAX_ATTEMPTS = 8;
        /** Older attempts drop their events to keep the state file small. */
        public static final int ATTEMPTS_WITH_EVENTS = 3;
        public static final int MAX_EVENTS = 24;
        public static final int MAX_CHUNKS = 200;

        public String jobId;
        public String projectName;
        public long generatedAtMs;
        public int failedChunks;
        public int retryingChunks;
        public List<ChunkFailure> chunks = new ArrayList<>();
    }

    public static final class ChunkFailure {
        public String chunkKey;
        public ChunkState state;
        public int tries;
        public String category = "";
        public String reason = "";
        public int centerX;
        public int centerZ;
        public List<Attempt> attempts = new ArrayList<>();
    }

    /** Result of a chunk report: always answered with a report_ack. */
    public record ReportResult(boolean accepted, boolean duplicate, String reason) {
        public static ReportResult ok() { return new ReportResult(true, false, ""); }
        public static ReportResult dup() { return new ReportResult(true, true, "duplicate"); }
        public static ReportResult reject(String why) { return new ReportResult(false, false, why); }
    }

    public static final class JobSummary {
        public String jobId;
        public String projectId;
        public String projectName;
        public String dimension;
        public JobStatus status;
        public AssignmentPolicy assignment;
        public int totalChunks;
        public int doneChunks;
        public int claimedChunks;
        public int failedChunks;
        public String statusReason = "";
        public List<String> activeWorkers = new ArrayList<>();
        /** Why chunks failed, most common first: "3x <reason>" (empty when none did). */
        public List<String> failReasons = new ArrayList<>();
        public boolean recordingEnabled;
        public int segmentSeconds = 600;
        public String recordingSessionId = "";
        public List<RecordingSlot> activeRecorders = new ArrayList<>();
        /** 1-based place in the queue (jobs are sent in this order). */
        public int queueIndex;
        public boolean waitForPrevious;
        /** Chunks nobody holds yet (pending, or waiting for a retry). */
        public int pendingChunks;
        /** Why no bot works on this job right now (empty when one does, or when it is not active). */
        public String waitingReason = "";
        /** Bots pinned to this job by an editor. */
        public List<String> pinnedWorkers = new ArrayList<>();
        public String createdBy = "";
        public long createdAtMs;
    }

    public static final class PeerClaim {
        public String jobId;
        public String chunkKey;
        public int cx;
        public int cz;
        public int centerX;
        public int centerZ;
        public String ownerName;
        public ChunkState state;
        public long leaseEpoch;
    }

    public static final class FleetSnapshot {
        public long serverTimeMs;
        public String designatedSleeperUuid;
        public String designatedSleeperName;
        public List<BotRecord> bots = new ArrayList<>();
        public List<JobSummary> jobs = new ArrayList<>();
        public List<PeerClaim> activeClaims = new ArrayList<>();
    }
}
