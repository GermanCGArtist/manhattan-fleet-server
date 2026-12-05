package dev.manhattan.fleet.server;

import dev.manhattan.fleet.server.FleetModels.BotRecord;
import dev.manhattan.fleet.server.FleetModels.ChunkEntry;
import dev.manhattan.fleet.server.FleetModels.ChunkState;
import dev.manhattan.fleet.server.FleetModels.ClientMode;
import dev.manhattan.fleet.server.FleetModels.FleetJob;
import dev.manhattan.fleet.server.FleetModels.JobStatus;
import dev.manhattan.fleet.server.FleetModels.RecordingSlot;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Coordinates Flashback replay recording across the fleet: assigns one active recorder per slot
 * (default 1 {@code main} slot per job) among Flashback-capable workers on the job, rotates segments,
 * and hands off the recording baton immediately on disconnect, death, job switch, or failure.
 */
public final class RecordingCoordinator {
    public static final long DEFAULT_FAILURE_COOLDOWN_MS = 60_000L;
    private static final DateTimeFormatter SESSION_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss").withZone(ZoneOffset.UTC);

    public record RecordingOrder(
            String action,
            String botUuid,
            String botName,
            String jobId,
            String projectName,
            String sessionId,
            String slotId,
            int segmentSeq,
            int segmentSeconds,
            String reason
    ) {}

    private long failureCooldownMs;
    /** "jobId|botUuid" -> epoch ms until which the bot is cooled down after a FAILED status. */
    private final Map<String, Long> failureCooldownUntilMs = new HashMap<>();

    public RecordingCoordinator() {
        this(DEFAULT_FAILURE_COOLDOWN_MS);
    }

    public RecordingCoordinator(long failureCooldownMs) {
        this.failureCooldownMs = Math.max(1_000L, failureCooldownMs);
    }

    public void setFailureCooldownMs(long failureCooldownMs) {
        this.failureCooldownMs = Math.max(1_000L, failureCooldownMs);
    }

    public void clearCooldowns() {
        failureCooldownUntilMs.clear();
    }

    public boolean isOnCooldown(String jobId, String botUuid, long nowMs) {
        if (jobId == null || botUuid == null) return false;
        Long until = failureCooldownUntilMs.get(cooldownKey(jobId, botUuid));
        return until != null && nowMs < until;
    }

    /**
     * Advances recording coordination across all jobs: stops recorders on finished/paused/cancelled/disabled
     * jobs, drops bots that disconnected/switched jobs/lost Flashback, and fills vacant slots.
     */
    public List<RecordingOrder> tick(long nowMs, Collection<FleetJob> jobs, Collection<BotRecord> bots) {
        if (jobs == null || jobs.isEmpty()) return List.of();
        pruneExpiredCooldowns(nowMs);
        Map<String, BotRecord> botMap = indexBots(bots);
        List<RecordingOrder> orders = new ArrayList<>();
        Set<String> jobsWithDroppedSlot = new HashSet<>();

        // Pass 1: stop inactive/disabled jobs and drop invalid active slots before assigning replacements.
        for (FleetJob job : jobs) {
            if (job == null) continue;
            job.ensureInitialized();
            if (job.status != JobStatus.ACTIVE || !job.recording.enabled) {
                if (!job.activeRecorders.isEmpty()) {
                    String reason = switch (job.status) {
                        case DONE, INCOMPLETE -> "job_done";
                        case PAUSED -> "job_paused";
                        case CANCELLED -> "job_cancelled";
                        default -> "disabled";
                    };
                    for (RecordingSlot slot : job.activeRecorders) {
                        orders.add(stopOrder(job, slot, reason));
                        clearBotRecordingIfMatches(botMap.get(slot.botUuid), job.jobId);
                    }
                    job.activeRecorders.clear();
                }
                continue;
            }

            ensureSessionId(job, nowMs);
            Iterator<RecordingSlot> it = job.activeRecorders.iterator();
            while (it.hasNext()) {
                RecordingSlot slot = it.next();
                if (slot == null || slot.botUuid == null || slot.botUuid.isBlank()) {
                    it.remove();
                    continue;
                }
                BotRecord bot = botMap.get(slot.botUuid);
                int idx = slotIndex(slot.slotId);
                boolean slotOutOfRange = idx < 0 || idx >= job.recording.maxRecorders;
                boolean stillValid = bot != null
                        && bot.online
                        && isEligibleBase(bot)
                        && isWorkingOnJob(bot, job)
                        && !isOnCooldown(job.jobId, bot.uuid, nowMs);
                if (slotOutOfRange || !stillValid) {
                    if (bot != null && bot.online) {
                        orders.add(stopOrder(job, slot, slotOutOfRange ? "disabled" : "job_switch"));
                    }
                    clearBotRecordingIfMatches(bot, job.jobId);
                    it.remove();
                    jobsWithDroppedSlot.add(job.jobId);
                }
            }
        }

        // Pass 2: fill vacant slots up to maxRecorders for active recording-enabled jobs.
        Set<String> assignedBotUuids = collectAssignedBotUuids(jobs);
        for (FleetJob job : jobs) {
            if (job == null || job.status != JobStatus.ACTIVE || !job.recording.enabled) continue;
            String startReason = jobsWithDroppedSlot.contains(job.jobId) ? "handoff" : "assigned";
            fillVacantSlots(job, nowMs, bots, assignedBotUuids, null, startReason, orders);
        }

        return orders;
    }

    /** Called on disconnect, kick, or death; immediately hands off any active recording slots. */
    public List<RecordingOrder> onBotUnavailable(
            String botUuid,
            long nowMs,
            Collection<FleetJob> jobs,
            Collection<BotRecord> bots
    ) {
        if (botUuid == null || botUuid.isBlank() || jobs == null || jobs.isEmpty()) return List.of();
        pruneExpiredCooldowns(nowMs);
        Map<String, BotRecord> botMap = indexBots(bots);
        BotRecord unavailableBot = botMap.get(botUuid);
        List<RecordingOrder> orders = new ArrayList<>();
        List<FleetJob> affectedJobs = new ArrayList<>();

        for (FleetJob job : jobs) {
            if (job == null) continue;
            job.ensureInitialized();
            boolean removed = false;
            Iterator<RecordingSlot> it = job.activeRecorders.iterator();
            while (it.hasNext()) {
                RecordingSlot slot = it.next();
                if (slot != null && botUuid.equals(slot.botUuid)) {
                    if (unavailableBot != null && unavailableBot.online) {
                        orders.add(stopOrder(job, slot, "handoff"));
                    }
                    clearBotRecordingIfMatches(unavailableBot, job.jobId);
                    it.remove();
                    removed = true;
                }
            }
            if (removed && job.status == JobStatus.ACTIVE && job.recording.enabled) {
                affectedJobs.add(job);
            }
        }

        if (!affectedJobs.isEmpty()) {
            Set<String> assignedBotUuids = collectAssignedBotUuids(jobs);
            Set<String> excluded = Set.of(botUuid);
            for (FleetJob job : affectedJobs) {
                ensureSessionId(job, nowMs);
                fillVacantSlots(job, nowMs, bots, assignedBotUuids, excluded, "handoff", orders);
            }
        }

        return orders;
    }

    /**
     * Handles a {@code RECORDING_STATUS} report from a bot. Updates slot state/sequence, and on
     * {@code FAILED} places {@code (jobId, botUuid)} on 60 s cooldown and immediately hands off.
     */
    public List<RecordingOrder> onRecordingStatus(
            String botUuid,
            String jobId,
            String sessionId,
            String slotId,
            int segmentSeq,
            String state,
            int durationTicks,
            String error,
            long nowMs,
            Collection<FleetJob> jobs,
            Collection<BotRecord> bots
    ) {
        if (botUuid == null || botUuid.isBlank() || jobId == null || jobId.isBlank() || jobs == null) {
            return List.of();
        }
        FleetJob job = findJob(jobs, jobId);
        if (job == null) return List.of();
        job.ensureInitialized();

        if (sessionId != null && !sessionId.isBlank()
                && !job.recordingSessionId.isBlank()
                && !sessionId.equals(job.recordingSessionId)) {
            return List.of();
        }

        RecordingSlot slot = findSlot(job, botUuid, slotId);
        if (slot == null) return List.of();

        // Ignore stale async export reports for earlier segments.
        if (segmentSeq > 0 && segmentSeq < slot.segmentSeq) {
            return List.of();
        }

        if (state != null && !state.isBlank()) {
            slot.state = state.trim().toUpperCase(Locale.ROOT);
        }
        if (segmentSeq > 0) {
            slot.segmentSeq = segmentSeq;
            if (segmentSeq >= job.nextSegmentSeq) {
                job.nextSegmentSeq = segmentSeq + 1;
            }
        }
        if (durationTicks >= 0) {
            slot.elapsedSec = durationTicks / 20;
        }

        if (!"FAILED".equalsIgnoreCase(state)) {
            return List.of();
        }

        failureCooldownUntilMs.put(cooldownKey(job.jobId, botUuid), nowMs + failureCooldownMs);
        job.activeRecorders.remove(slot);
        BotRecord bot = indexBots(bots).get(botUuid);
        clearBotRecordingIfMatches(bot, job.jobId);

        List<RecordingOrder> orders = new ArrayList<>();
        if (job.status == JobStatus.ACTIVE && job.recording.enabled) {
            ensureSessionId(job, nowMs);
            Set<String> assignedBotUuids = collectAssignedBotUuids(jobs);
            fillVacantSlots(job, nowMs, bots, assignedBotUuids, null, "handoff", orders);
        }
        return orders;
    }

    /** Emits {@code ROTATE} orders to all currently active recording slots of {@code job}. */
    public List<RecordingOrder> requestRotate(FleetJob job) {
        if (job == null || job.status != JobStatus.ACTIVE) return List.of();
        job.ensureInitialized();
        if (!job.recording.enabled || job.activeRecorders.isEmpty()) return List.of();

        List<RecordingOrder> orders = new ArrayList<>(job.activeRecorders.size());
        for (RecordingSlot slot : job.activeRecorders) {
            int seq = job.nextSegmentSeq++;
            slot.segmentSeq = seq;
            slot.elapsedSec = 0;
            orders.add(new RecordingOrder(
                    "ROTATE",
                    slot.botUuid,
                    slot.botName,
                    job.jobId,
                    job.projectName,
                    job.recordingSessionId,
                    slot.slotId,
                    seq,
                    job.recording.segmentSeconds,
                    "rotation"
            ));
        }
        return orders;
    }

    /**
     * Hands off recording on {@code job} to {@code preferredBotNameOrNull} (or the next best eligible
     * worker on the job if null/blank). Returns empty if no eligible replacement is available.
     */
    public List<RecordingOrder> requestHandoff(
            FleetJob job,
            String preferredBotNameOrNull,
            long nowMs,
            Collection<BotRecord> bots
    ) {
        if (job == null || job.status != JobStatus.ACTIVE) return List.of();
        job.ensureInitialized();
        if (!job.recording.enabled || bots == null) return List.of();

        pruneExpiredCooldowns(nowMs);
        Set<String> currentlyRecordingOnJob = new HashSet<>();
        for (RecordingSlot s : job.activeRecorders) {
            if (s != null && s.botUuid != null) currentlyRecordingOnJob.add(s.botUuid);
        }

        BotRecord target = null;
        if (preferredBotNameOrNull != null && !preferredBotNameOrNull.isBlank()) {
            BotRecord named = findBotByNameOrUuid(bots, preferredBotNameOrNull);
            if (named != null
                    && !currentlyRecordingOnJob.contains(named.uuid)
                    && isEligibleForJob(named, job, nowMs)) {
                target = named;
            }
        } else {
            target = pickBestCandidate(job, bots, currentlyRecordingOnJob, nowMs);
        }

        if (target == null) {
            return List.of();
        }

        ensureSessionId(job, nowMs);
        List<RecordingOrder> orders = new ArrayList<>(2);
        String slotId = "main";
        RecordingSlot oldSlot = findSlotById(job, "main");
        if (oldSlot == null && !job.activeRecorders.isEmpty()) {
            oldSlot = job.activeRecorders.get(0);
        }
        if (oldSlot != null) {
            slotId = oldSlot.slotId;
            orders.add(stopOrder(job, oldSlot, "handoff"));
            job.activeRecorders.remove(oldSlot);
            BotRecord oldBot = indexBots(bots).get(oldSlot.botUuid);
            clearBotRecordingIfMatches(oldBot, job.jobId);
        }

        RecordingSlot nextSlot = assignSlot(job, target, slotId, nowMs);
        orders.add(startOrder(job, nextSlot, "handoff"));
        return orders;
    }

    // ------------------------------------------------------------------ Internals

    private void fillVacantSlots(
            FleetJob job,
            long nowMs,
            Collection<BotRecord> bots,
            Set<String> assignedBotUuids,
            Set<String> extraExcluded,
            String reason,
            List<RecordingOrder> orders
    ) {
        if (bots == null || bots.isEmpty()) return;
        int maxRecorders = Math.max(1, job.recording.maxRecorders);
        for (int i = 0; i < maxRecorders; i++) {
            String slotId = slotIdForIndex(i);
            if (findSlotById(job, slotId) != null) continue;

            Set<String> excluded = new HashSet<>(assignedBotUuids);
            if (extraExcluded != null) excluded.addAll(extraExcluded);
            BotRecord candidate = pickBestCandidate(job, bots, excluded, nowMs);
            if (candidate == null) break;

            RecordingSlot slot = assignSlot(job, candidate, slotId, nowMs);
            assignedBotUuids.add(candidate.uuid);
            orders.add(startOrder(job, slot, reason));
        }
    }

    private RecordingSlot assignSlot(FleetJob job, BotRecord bot, String slotId, long nowMs) {
        RecordingSlot slot = new RecordingSlot();
        slot.slotId = slotId;
        slot.botUuid = bot.uuid;
        slot.botName = bot.name;
        slot.segmentSeq = job.nextSegmentSeq++;
        slot.assignedAtMs = nowMs;
        slot.elapsedSec = 0;
        slot.state = "ASSIGNED";
        job.activeRecorders.add(slot);
        return slot;
    }

    private BotRecord pickBestCandidate(
            FleetJob job,
            Collection<BotRecord> bots,
            Set<String> excludedUuids,
            long nowMs
    ) {
        BotRecord best = null;
        int bestPrefIdx = Integer.MAX_VALUE;
        boolean bestOwnsChunk = false;

        for (BotRecord bot : bots) {
            if (bot == null || bot.uuid == null) continue;
            if (excludedUuids != null && excludedUuids.contains(bot.uuid)) continue;
            if (!isEligibleForJob(bot, job, nowMs)) continue;

            int prefIdx = preferredIndex(bot, job.recording.preferredBots);
            boolean ownsChunk = ownsChunkOnJob(bot.uuid, job);

            if (best == null) {
                best = bot;
                bestPrefIdx = prefIdx;
                bestOwnsChunk = ownsChunk;
                continue;
            }
            if (prefIdx != bestPrefIdx) {
                if (prefIdx < bestPrefIdx) {
                    best = bot;
                    bestPrefIdx = prefIdx;
                    bestOwnsChunk = ownsChunk;
                }
                continue;
            }
            if (ownsChunk != bestOwnsChunk) {
                if (ownsChunk) {
                    best = bot;
                    bestOwnsChunk = true;
                }
                continue;
            }
            String aName = bot.name != null ? bot.name : bot.uuid;
            String bName = best.name != null ? best.name : best.uuid;
            if (aName.compareToIgnoreCase(bName) < 0) {
                best = bot;
            }
        }
        return best;
    }

    private boolean isEligibleForJob(BotRecord bot, FleetJob job, long nowMs) {
        if (bot == null || !bot.online) return false;
        if (!isEligibleBase(bot)) return false;
        if (isOnCooldown(job.jobId, bot.uuid, nowMs)) return false;
        return isWorkingOnJob(bot, job);
    }

    private static boolean isEligibleBase(BotRecord bot) {
        if (!bot.hasFlashback) return false;
        if (bot.mode != ClientMode.WORKER && bot.mode != ClientMode.BOTH) return false;
        if (bot.held) return false;
        return !"DEAD".equalsIgnoreCase(bot.phase);
    }

    private static boolean isWorkingOnJob(BotRecord bot, FleetJob job) {
        if (bot == null || job == null || job.jobId == null) return false;
        if (job.jobId.equals(bot.activeJobId)) return true;
        return ownsChunkOnJob(bot.uuid, job);
    }

    private static boolean ownsChunkOnJob(String botUuid, FleetJob job) {
        if (botUuid == null || job == null || job.chunks == null) return false;
        for (ChunkEntry ce : job.chunks.values()) {
            if (ce != null && ce.state == ChunkState.CLAIMED && botUuid.equals(ce.ownerUuid)) {
                return true;
            }
        }
        return false;
    }

    private static int preferredIndex(BotRecord bot, List<String> preferredBots) {
        if (preferredBots == null || preferredBots.isEmpty()) return Integer.MAX_VALUE;
        for (int i = 0; i < preferredBots.size(); i++) {
            String entry = preferredBots.get(i);
            if (entry == null || entry.isBlank()) continue;
            if (entry.equalsIgnoreCase(bot.uuid) || (bot.name != null && entry.equalsIgnoreCase(bot.name))) {
                return i;
            }
        }
        return Integer.MAX_VALUE;
    }

    private static void ensureSessionId(FleetJob job, long nowMs) {
        if (job.recordingSessionId == null || job.recordingSessionId.isBlank()) {
            job.recordingSessionId = SESSION_FMT.format(Instant.ofEpochMilli(nowMs)) + "_" + job.jobId;
        }
    }

    public static String slotIdForIndex(int index) {
        return index <= 0 ? "main" : "zone_" + index;
    }

    private static int slotIndex(String slotId) {
        if (slotId == null || "main".equals(slotId)) return 0;
        if (slotId.startsWith("zone_")) {
            try {
                return Integer.parseInt(slotId.substring(5));
            } catch (NumberFormatException ignored) {
                return -1;
            }
        }
        return -1;
    }

    private static RecordingSlot findSlotById(FleetJob job, String slotId) {
        for (RecordingSlot s : job.activeRecorders) {
            if (s != null && slotId.equals(s.slotId)) return s;
        }
        return null;
    }

    private static RecordingSlot findSlot(FleetJob job, String botUuid, String slotId) {
        RecordingSlot fallback = null;
        for (RecordingSlot s : job.activeRecorders) {
            if (s == null || !botUuid.equals(s.botUuid)) continue;
            if (slotId == null || slotId.isBlank() || slotId.equals(s.slotId)) return s;
            if (fallback == null) fallback = s;
        }
        return fallback;
    }

    private static FleetJob findJob(Collection<FleetJob> jobs, String jobId) {
        for (FleetJob j : jobs) {
            if (j != null && jobId.equals(j.jobId)) return j;
        }
        return null;
    }

    private static BotRecord findBotByNameOrUuid(Collection<BotRecord> bots, String ref) {
        if (ref == null || ref.isBlank()) return null;
        for (BotRecord b : bots) {
            if (b != null && ref.equalsIgnoreCase(b.uuid)) return b;
        }
        for (BotRecord b : bots) {
            if (b != null && b.name != null && ref.equalsIgnoreCase(b.name)) return b;
        }
        return null;
    }

    private static Map<String, BotRecord> indexBots(Collection<BotRecord> bots) {
        Map<String, BotRecord> map = new HashMap<>();
        if (bots != null) {
            for (BotRecord b : bots) {
                if (b != null && b.uuid != null) map.put(b.uuid, b);
            }
        }
        return map;
    }

    private static Set<String> collectAssignedBotUuids(Collection<FleetJob> jobs) {
        Set<String> set = new HashSet<>();
        for (FleetJob j : jobs) {
            if (j == null || j.activeRecorders == null) continue;
            for (RecordingSlot s : j.activeRecorders) {
                if (s != null && s.botUuid != null) set.add(s.botUuid);
            }
        }
        return set;
    }

    private static void clearBotRecordingIfMatches(BotRecord bot, String jobId) {
        if (bot == null) return;
        if (jobId == null || jobId.equals(bot.recordingJobId)) {
            bot.recordingJobId = null;
            bot.recordingSlotId = null;
            bot.recordingElapsedSec = 0;
        }
    }

    private static RecordingOrder startOrder(FleetJob job, RecordingSlot slot, String reason) {
        return new RecordingOrder(
                "START",
                slot.botUuid,
                slot.botName,
                job.jobId,
                job.projectName,
                job.recordingSessionId,
                slot.slotId,
                slot.segmentSeq,
                job.recording.segmentSeconds,
                reason
        );
    }

    private static RecordingOrder stopOrder(FleetJob job, RecordingSlot slot, String reason) {
        return new RecordingOrder(
                "STOP",
                slot.botUuid,
                slot.botName,
                job.jobId,
                job.projectName,
                job.recordingSessionId,
                slot.slotId,
                slot.segmentSeq,
                job.recording.segmentSeconds,
                reason
        );
    }

    private void pruneExpiredCooldowns(long nowMs) {
        failureCooldownUntilMs.entrySet().removeIf(e -> nowMs >= e.getValue());
    }

    private static String cooldownKey(String jobId, String botUuid) {
        return jobId + "|" + botUuid;
    }
}
