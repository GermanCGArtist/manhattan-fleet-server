package dev.manhattan.fleet.server;

import dev.manhattan.fleet.westside.GridSpread;
import dev.manhattan.fleet.westside.WestsideState;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** Offline tests for the Westside companion: the even-split rule and the per-player state. */
final class WestsideTest {
    private static int passed;

    private WestsideTest() {}

    static int runAll() {
        passed = 0;
        testEvenSplitIntoEmptySlots();
        testLevelsUnevenSlotsFirst();
        testWholeRoundsOnly();
        testCapsAndFullSlots();
        testNeverOverspends();
        testOptInAndPatterns();
        System.out.println("WestsideTest: " + passed + " tests passed.");
        return passed;
    }

    private static void testEvenSplitIntoEmptySlots() {
        expect(GridSpread.spread(64, new int[]{0, 0, 0}, caps(3, 64)), 21, 21, 21);
        expect(GridSpread.spread(10, new int[]{0, 0, 0}, caps(3, 64)), 3, 3, 3);
        expect(GridSpread.spread(9, new int[]{0, 0, 0, 0, 0, 0, 0, 0, 0}, caps(9, 64)), 1, 1, 1, 1, 1, 1, 1, 1, 1);
        expect(GridSpread.spread(5, new int[]{0}, caps(1, 64)), 5);
        passed++;
    }

    private static void testLevelsUnevenSlotsFirst() {
        // The low slots are raised to the others first, then all rise together.
        expect(GridSpread.spread(5, new int[]{2, 0, 0}, caps(3, 64)), 0, 2, 2);
        expect(GridSpread.spread(10, new int[]{2, 0, 0}, caps(3, 64)), 2, 4, 4);
        expect(GridSpread.spread(64, new int[]{60, 0}, caps(2, 64)), 2, 62);
        passed++;
    }

    private static void testWholeRoundsOnly() {
        // Not enough to give every lowest slot one more: nothing moves, the item stays in the source.
        expect(GridSpread.spread(1, new int[]{5, 0, 0}, caps(3, 64)), 0, 0, 0);
        expect(GridSpread.spread(2, new int[]{0, 0, 0}, caps(3, 64)), 0, 0, 0);
        expect(GridSpread.spread(0, new int[]{0, 0}, caps(2, 64)), 0, 0);
        passed++;
    }

    private static void testCapsAndFullSlots() {
        // A full slot takes nothing; the rest still split evenly.
        expect(GridSpread.spread(10, new int[]{64, 0, 0}, caps(3, 64)), 0, 5, 5);
        // Ender pearls (cap 16): fill to the cap, keep the rest.
        expect(GridSpread.spread(64, new int[]{0, 0}, caps(2, 16)), 16, 16);
        // One slot with a lower cap stops early; the others keep rising.
        expect(GridSpread.spread(30, new int[]{0, 0, 0}, new int[]{4, 64, 64}), 4, 13, 13);
        expect(GridSpread.spread(5, new int[]{64, 64}, caps(2, 64)), 0, 0);
        passed++;
    }

    private static void testNeverOverspends() {
        java.util.Random rnd = new java.util.Random(42);
        for (int round = 0; round < 2000; round++) {
            int n = 1 + rnd.nextInt(9);
            int[] counts = new int[n];
            int[] caps = new int[n];
            for (int i = 0; i < n; i++) {
                caps[i] = rnd.nextBoolean() ? 64 : 1 + rnd.nextInt(64);
                counts[i] = rnd.nextInt(caps[i] + 1);
            }
            int available = rnd.nextInt(65);
            int[] add = GridSpread.spread(available, counts, caps);
            int sum = 0;
            int minBefore = Integer.MAX_VALUE;
            int minAfter = Integer.MAX_VALUE;
            for (int i = 0; i < n; i++) {
                check(add[i] >= 0, "negative add");
                check(counts[i] + add[i] <= caps[i], "over cap");
                sum += add[i];
                minBefore = Math.min(minBefore, counts[i]);
                minAfter = Math.min(minAfter, counts[i] + add[i]);
            }
            check(sum <= available, "spent more than available");
            check(minAfter >= minBefore, "lowest slot went down");
            // Spread never makes the open slots more uneven: no slot that received items ends above another
            // open slot that could still take items by more than the levels it had before.
            for (int i = 0; i < n; i++) {
                for (int j = 0; j < n; j++) {
                    if (add[i] > 0 && counts[j] + add[j] < caps[j]) {
                        check(counts[i] + add[i] <= Math.max(counts[i], counts[j] + add[j]),
                                "raised a slot above an open lower one");
                    }
                }
            }
        }
        passed++;
    }

    private static void testOptInAndPatterns() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        WestsideState.setEnabled(true);
        check(!WestsideState.shiftToGrid(a), "nobody is opted in by default");
        WestsideState.setShiftToGrid(a, true);
        check(WestsideState.shiftToGrid(a) && !WestsideState.shiftToGrid(b), "opt-in is per player");

        WestsideState.setPattern(a, 3, "minecraft:oak_planks", List.of(1, 2, 4, 5));
        WestsideState.setPattern(a, 3, "minecraft:stick", List.of(8));
        check(WestsideState.patternSlots(a, 3, "minecraft:oak_planks").equals(List.of(1, 2, 4, 5)), "pattern kept");
        check(WestsideState.patternSlots(a, 4, "minecraft:oak_planks").isEmpty(), "pattern is per menu");
        check(WestsideState.patternSlots(b, 3, "minecraft:oak_planks").isEmpty(), "pattern is per player");
        WestsideState.consumePattern(a, 3, "minecraft:oak_planks");
        check(WestsideState.patternSlots(a, 3, "minecraft:oak_planks").isEmpty(), "used pattern is forgotten");
        check(WestsideState.patternSlots(a, 3, "minecraft:stick").equals(List.of(8)), "other items stay");
        WestsideState.setPattern(a, 5, "minecraft:cobblestone", List.of(1));
        check(WestsideState.patternSlots(a, 3, "minecraft:stick").isEmpty(), "a new menu replaces the old patterns");

        WestsideState.clear(a);
        check(!WestsideState.shiftToGrid(a), "disconnect clears the opt-in");
        check(WestsideState.patternSlots(a, 5, "minecraft:cobblestone").isEmpty(), "disconnect clears patterns");

        WestsideState.setShiftToGrid(a, true);
        WestsideState.setEnabled(false);
        check(!WestsideState.shiftToGrid(a), "disabled server opts everybody out");
        WestsideState.setShiftToGrid(a, true);
        check(!WestsideState.shiftToGrid(a), "no opt-in while disabled");
        WestsideState.setEnabled(true);
        passed++;
    }

    private static int[] caps(int n, int cap) {
        int[] c = new int[n];
        Arrays.fill(c, cap);
        return c;
    }

    private static void expect(int[] got, int... want) {
        check(Arrays.equals(got, want), "expected " + Arrays.toString(want) + ", got " + Arrays.toString(got));
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("WestsideTest failed: " + msg);
    }
}
