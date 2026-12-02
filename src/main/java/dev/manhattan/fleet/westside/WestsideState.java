package dev.manhattan.fleet.westside;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-player Westside state: the shift-to-grid opt-in and the pending patterns. Lives only while the player is
 * online ({@link #clear} on disconnect) and is never saved.
 */
public final class WestsideState {
    /** Pending pattern of one open menu: item id -> menu slot indices a shift-click of that item may fill. */
    public record Pending(int containerId, Map<String, List<Integer>> slotsByItem) {}

    private static final Map<UUID, Boolean> OPTED_IN = new ConcurrentHashMap<>();
    private static final Map<UUID, Pending> PATTERNS = new ConcurrentHashMap<>();
    private static volatile boolean enabled = true;

    private WestsideState() {}

    /** Server-wide switch ({@code westsideEnabled} in the config). When off, nobody gets shift-to-grid. */
    public static void setEnabled(boolean on) {
        enabled = on;
        if (!on) {
            OPTED_IN.clear();
            PATTERNS.clear();
        }
    }

    public static boolean enabled() {
        return enabled;
    }

    public static void setShiftToGrid(UUID player, boolean on) {
        if (on && enabled) {
            OPTED_IN.put(player, Boolean.TRUE);
        } else {
            OPTED_IN.remove(player);
            PATTERNS.remove(player);
        }
    }

    public static boolean shiftToGrid(UUID player) {
        return enabled && OPTED_IN.containsKey(player);
    }

    /**
     * Records the empty grid slots a shift-click of {@code item} may fill in menu {@code containerId}.
     * A pattern for another menu replaces the old one; an empty slot list forgets {@code item}; a blank item forgets
     * every pattern of the player.
     */
    public static void setPattern(UUID player, int containerId, String item, List<Integer> slots) {
        if (item == null || item.isBlank()) {
            PATTERNS.remove(player);
            return;
        }
        Pending cur = PATTERNS.get(player);
        Map<String, List<Integer>> map = cur != null && cur.containerId() == containerId
                ? new HashMap<>(cur.slotsByItem()) : new HashMap<>();
        if (slots == null || slots.isEmpty()) {
            map.remove(item);
        } else {
            map.put(item, List.copyOf(slots));
        }
        if (map.isEmpty()) {
            PATTERNS.remove(player);
        } else {
            PATTERNS.put(player, new Pending(containerId, Map.copyOf(map)));
        }
    }

    /** The pattern slots for {@code item} in menu {@code containerId}, or an empty list. */
    public static List<Integer> patternSlots(UUID player, int containerId, String item) {
        Pending p = PATTERNS.get(player);
        if (p == null || p.containerId() != containerId) return List.of();
        return p.slotsByItem().getOrDefault(item, List.of());
    }

    /** Forgets the pattern of {@code item} once a shift-click used it. */
    public static void consumePattern(UUID player, int containerId, String item) {
        Pending p = PATTERNS.get(player);
        if (p == null || p.containerId() != containerId) return;
        setPattern(player, containerId, item, List.of());
    }

    public static void clear(UUID player) {
        OPTED_IN.remove(player);
        PATTERNS.remove(player);
    }

    public static void clearAll() {
        OPTED_IN.clear();
        PATTERNS.clear();
    }
}
