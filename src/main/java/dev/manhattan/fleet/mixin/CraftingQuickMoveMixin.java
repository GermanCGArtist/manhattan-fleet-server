package dev.manhattan.fleet.mixin;

import dev.manhattan.fleet.westside.ShiftToGrid;
import net.minecraft.world.entity.player.Player;
import net.minecraft.world.inventory.AbstractCraftingMenu;
import net.minecraft.world.inventory.CraftingMenu;
import net.minecraft.world.inventory.InventoryMenu;
import net.minecraft.world.item.ItemStack;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfoReturnable;

/**
 * Westside shift-to-grid on the crafting table and the player's 2x2 grid. Only players who opted in with
 * {@code westside_hello {shiftToGrid: true}} are affected; everyone else keeps vanilla shift-click.
 */
@Mixin({CraftingMenu.class, InventoryMenu.class})
public abstract class CraftingQuickMoveMixin {
    @Inject(method = "quickMoveStack", at = @At("HEAD"), cancellable = true)
    private void westside$shiftToGrid(Player player, int index, CallbackInfoReturnable<ItemStack> cir) {
        if (ShiftToGrid.tryQuickMove((AbstractCraftingMenu) (Object) this, player, index)) {
            cir.setReturnValue(ItemStack.EMPTY);
        }
    }
}
