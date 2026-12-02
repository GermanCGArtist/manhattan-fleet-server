package dev.manhattan.fleet.westside;

/**
 * The even-split rule of shift-to-grid, free of Minecraft types so it can be tested offline.
 *
 * <p>Items are added in whole rounds: every round raises all target slots that sit at the current lowest count
 * (and are below their cap) by the same amount. A round that cannot give every one of those slots the same amount
 * is not started; what is left stays in the source slot. So after a shift-click the target slots are as level as
 * their caps allow and never more uneven than before, which is what a crafting grid wants (crafts = lowest slot).
 *
 * <p>Examples (counts, cap 64): {@code [0,0,0] + 10 -> [3,3,3]}, 1 left; {@code [2,0,0] + 5 -> [2,2,2]}, 1 left;
 * {@code [5,0,0] + 1 -> unchanged}, 1 left; {@code [60,0] + 64 -> [62,62]}, 0 left.
 */
public final class GridSpread {
    private GridSpread() {}

    /**
     * Computes how many items to add to each target slot.
     *
     * @param available items in the source slot
     * @param counts    current count of each target slot (same item, or 0 for an empty slot)
     * @param caps      the most each target slot may hold for this item
     * @return items to add per slot (same length as {@code counts}); their sum never exceeds {@code available}
     */
    public static int[] spread(int available, int[] counts, int[] caps) {
        int n = counts.length;
        if (caps.length != n) throw new IllegalArgumentException("counts and caps differ in length");
        int[] level = new int[n];
        for (int i = 0; i < n; i++) level[i] = Math.max(0, counts[i]);
        int remaining = Math.max(0, available);

        while (remaining > 0) {
            // The lowest level among slots that still have room.
            int low = Integer.MAX_VALUE;
            for (int i = 0; i < n; i++) {
                if (level[i] < caps[i] && level[i] < low) low = level[i];
            }
            if (low == Integer.MAX_VALUE) break; // every slot is full

            int group = 0;
            int nextLevel = Integer.MAX_VALUE; // the next higher level, or the lowest cap in the group
            for (int i = 0; i < n; i++) {
                if (level[i] >= caps[i]) continue;
                if (level[i] == low) {
                    group++;
                    nextLevel = Math.min(nextLevel, caps[i]);
                } else {
                    nextLevel = Math.min(nextLevel, level[i]);
                }
            }
            int perSlot = Math.min(nextLevel - low, remaining / group);
            if (perSlot <= 0) break; // not enough for a whole round
            for (int i = 0; i < n; i++) {
                if (level[i] < caps[i] && level[i] == low) level[i] += perSlot;
            }
            remaining -= perSlot * group;
        }

        int[] add = new int[n];
        for (int i = 0; i < n; i++) add[i] = level[i] - Math.max(0, counts[i]);
        return add;
    }
}
