package dev.manhattan.fleet.server;

import java.util.Locale;

/**
 * Sorts a chunk's failure reason into a few kinds, so a job's "why" can say "9x bot stuck in water" instead of nine
 * slightly different sentences, and so the fix is easy to pick: a stuck bot is not a hard chunk.
 * Works on the free text every bot version sends (and on the bot's step, when a new bot sends it).
 */
public enum FailureCategory {
    /** Stalled twice in the same place: the bot is stuck, not the chunk. */
    BOT_STUCK("bot stuck"),
    /** The bot never got to the chunk (stuck far away on the way): uses no retry, see FleetManager. */
    UNREACHED("bot could not get there"),
    /** Air, lava, water escape: the bot was fighting for its life instead of working. */
    EMERGENCY("emergency (water, air, lava)"),
    /** The bot's queue sat paused (a partial or error policy, an editor). */
    QUEUE_PAUSED("queue paused"),
    /** No movement and no new step for the stall time. */
    STALL("no progress"),
    /** Restock, supply chest, tools or materials short. */
    SUPPLIES("supplies short"),
    /** The bot died or ran out of beds. */
    DEATH("death or no bed"),
    /** A safety halt on the bot. */
    SAFETY_HALT("safety halt"),
    /** Part of the chunk was not loaded when the bot checked it. */
    NOT_LOADED("chunk not loaded"),
    /** The work ran but blocks were left (water, protected, unreachable). */
    LEFT_OVER("work left over"),
    /** The task itself stopped with an error. */
    TASK_ERROR("task error"),
    /** The lease ran out: the bot went offline or stopped renewing. */
    LEASE_LOST("bot went away"),
    /** Cancelled or reassigned by an editor. */
    EDITOR("stopped by an editor"),
    OTHER("other");

    public final String label;

    FailureCategory(String label) {
        this.label = label;
    }

    /** The category for a report's reason and (optional) step text. */
    public static FailureCategory classify(String reason, String step) {
        String r = reason == null ? "" : reason.toLowerCase(Locale.ROOT);
        String st = step == null ? "" : step.toLowerCase(Locale.ROOT);
        String all = r + " | " + st;
        if (r.startsWith("could not reach")) return UNREACHED;
        if (r.startsWith("supplies short")) return SUPPLIES;
        if (r.contains("stuck at") || r.contains("bot is stuck")) return BOT_STUCK;
        // the step names the task ("... - fill water"): only words for a real emergency count there, else every
        // problem of a water task was one (B2 Los2, 2026-12-08: empty chests and left-over blocks all said EMERGENCY)
        boolean leftNextToWater = r.contains("next to water or lava");
        if (containsAny(st, "emergency", "escape", "drown")
                || (!leftNextToWater && (containsAny(r, "emergency", "escape", "drown", "lava", "water")
                        || r.matches("(?s).*\\bair\\b.*")))) {
            return EMERGENCY;
        }
        if (containsAny(all, "(paused)", "pausing", "| paused")) return QUEUE_PAUSED;
        if (containsAny(r, "safety halt", "halting", "halted")) return SAFETY_HALT;
        if (containsAny(r, "lease expired", "did not come back", "went offline", "disconnected")) return LEASE_LOST;
        if (containsAny(r, "cancelled by", "reassigned", "removed from")) return EDITOR;
        if (containsAny(r, "bed", "died", "death", "killed", "slain")) return DEATH;
        if (containsAny(all, "restock", "supply", "short on", "not enough", "material", "missing item", "no pickaxe", "no tool")) return SUPPLIES;
        if (r.contains("no progress")) return STALL;
        if (r.contains("not loaded")) return NOT_LOADED;
        if (r.matches(".*\\b\\d+ left.*") || containsAny(r, "left after", "partial", "remaining", "unfinished")) return LEFT_OVER;
        if (containsAny(r, "error", "failed", "exception", "unknown chunk")) return TASK_ERROR;
        return OTHER;
    }

    private static boolean containsAny(String s, String... parts) {
        for (String p : parts) if (s.contains(p)) return true;
        return false;
    }
}
