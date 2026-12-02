package dev.manhattan.fleet.westside;

import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.entity.player.Inventory;
import net.minecraft.world.entity.player.Player;
import net.minecraft.world.inventory.AbstractCraftingMenu;
import net.minecraft.world.inventory.Slot;
import net.minecraft.world.item.ItemStack;

import java.util.ArrayList;
import java.util.List;

/**
 * Shift-to-grid: for opted-in players, a shift-click on a player inventory slot in a crafting table or the player's
 * own 2x2 grid spreads the stack evenly ({@link GridSpread}) over the grid slots that already hold the same item,
 * or, when none do, over the empty grid slots of the pending pattern for that item. Leftovers stay in the source.
 */
public final class ShiftToGrid {
    private ShiftToGrid() {}

    /**
     * Handles a quick-move. Returns {@code true} when Westside took it (the caller then returns
     * {@link ItemStack#EMPTY}, which also stops vanilla's repeat loop), {@code false} to let vanilla run.
     */
    public static boolean tryQuickMove(AbstractCraftingMenu menu, Player player, int index) {
        if (!(player instanceof ServerPlayer sp) || !WestsideState.shiftToGrid(sp.getUUID())) return false;
        if (index < 0 || index >= menu.slots.size()) return false;
        Slot source = menu.slots.get(index);
        // Only the player's main inventory and hotbar; never armor, offhand, the grid or the result slot.
        if (!(source.container instanceof Inventory) || source.getContainerSlot() >= Inventory.INVENTORY_SIZE) {
            return false;
        }
        ItemStack stack = source.getItem();
        if (stack.isEmpty() || !source.mayPickup(player)) return false;

        List<Slot> grid = menu.getInputGridSlots();
        List<Slot> targets = new ArrayList<>();
        for (Slot s : grid) {
            ItemStack in = s.getItem();
            if (!in.isEmpty() && ItemStack.isSameItemSameComponents(in, stack) && s.mayPlace(stack)) targets.add(s);
        }
        String itemId = itemId(stack);
        boolean fromPattern = false;
        if (targets.isEmpty()) {
            for (int slotIndex : WestsideState.patternSlots(sp.getUUID(), menu.containerId, itemId)) {
                if (slotIndex < 0 || slotIndex >= menu.slots.size()) continue;
                Slot s = menu.slots.get(slotIndex);
                if (grid.contains(s) && !targets.contains(s) && s.getItem().isEmpty() && s.mayPlace(stack)) {
                    targets.add(s);
                }
            }
            fromPattern = true;
        }
        if (targets.isEmpty()) return false; // nothing to spread onto: vanilla shift-click

        int[] counts = new int[targets.size()];
        int[] caps = new int[targets.size()];
        for (int i = 0; i < targets.size(); i++) {
            Slot t = targets.get(i);
            counts[i] = t.getItem().getCount();
            caps[i] = t.getMaxStackSize(stack);
        }
        int[] add = GridSpread.spread(stack.getCount(), counts, caps);

        int total = 0;
        ItemStack[] next = new ItemStack[targets.size()];
        for (int i = 0; i < targets.size(); i++) {
            if (add[i] <= 0) continue;
            ItemStack cur = targets.get(i).getItem();
            next[i] = cur.isEmpty() ? stack.copyWithCount(add[i]) : cur.copyWithCount(cur.getCount() + add[i]);
            total += add[i];
        }
        if (total > 0) {
            int left = stack.getCount() - total;
            source.set(left > 0 ? stack.copyWithCount(left) : ItemStack.EMPTY);
            for (int i = 0; i < targets.size(); i++) {
                if (next[i] != null) targets.get(i).set(next[i]);
            }
            if (fromPattern) WestsideState.consumePattern(sp.getUUID(), menu.containerId, itemId);
        }
        return true;
    }

    public static String itemId(ItemStack stack) {
        return BuiltInRegistries.ITEM.getKey(stack.getItem()).toString();
    }
}
