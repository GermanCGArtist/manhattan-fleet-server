package dev.manhattan.fleet.westside;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import dev.manhattan.fleet.mixin.ShapedRecipeAccessor;
import dev.manhattan.fleet.mixin.ShapelessRecipeAccessor;
import net.minecraft.core.Holder;
import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.server.MinecraftServer;
import net.minecraft.world.item.Item;
import net.minecraft.world.item.ItemStackTemplate;
import net.minecraft.world.item.crafting.Ingredient;
import net.minecraft.world.item.crafting.Recipe;
import net.minecraft.world.item.crafting.RecipeHolder;
import net.minecraft.world.item.crafting.ShapedRecipe;
import net.minecraft.world.item.crafting.ShapelessRecipe;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Builds the Westside recipe list from the server's {@code RecipeManager}: plain shaped and shapeless crafting
 * recipes only (special/custom types such as dyeing, map cloning, transmute and firework recipes are skipped).
 * Ingredients become explicit item-id sets (tags expanded). The list is cached until the recipes reload.
 */
public final class WestsideRecipes {
    private static final Gson GSON = new Gson();

    /** The list split into parts that each fit {@link WestsideWire#RECIPE_PART_CHARS}. */
    public record RecipeList(String hash, int total, List<JsonArray> parts) {}

    private static Object cachedFor;
    private static RecipeList cached;

    private WestsideRecipes() {}

    /** The current recipe list (rebuilt when the server's recipe manager changed, e.g. after {@code /reload}). */
    public static synchronized RecipeList get(MinecraftServer server) {
        Object manager = server.getRecipeManager();
        if (cached == null || cachedFor != manager) {
            cached = build(server.getRecipeManager().getRecipes());
            cachedFor = manager;
        }
        return cached;
    }

    static RecipeList build(java.util.Collection<RecipeHolder<?>> holders) {
        List<RecipeHolder<?>> sorted = new ArrayList<>(holders);
        sorted.sort(Comparator.comparing(h -> h.id().identifier().toString()));

        List<JsonObject> recipes = new ArrayList<>();
        for (RecipeHolder<?> holder : sorted) {
            JsonObject json = toJson(holder.id().identifier().toString(), holder.value());
            if (json != null) recipes.add(json);
        }

        List<JsonArray> parts = new ArrayList<>();
        JsonArray part = new JsonArray();
        int partChars = 0;
        StringBuilder all = new StringBuilder();
        for (JsonObject r : recipes) {
            String s = GSON.toJson(r);
            all.append(s).append('\n');
            if (partChars > 0 && partChars + s.length() > WestsideWire.RECIPE_PART_CHARS) {
                parts.add(part);
                part = new JsonArray();
                partChars = 0;
            }
            part.add(r);
            partChars += s.length() + 1;
        }
        parts.add(part); // always at least one (possibly empty) part
        return new RecipeList(sha1(all.toString()), recipes.size(), List.copyOf(parts));
    }

    /** One recipe as JSON, or {@code null} for a type Westside does not describe. */
    private static JsonObject toJson(String id, Recipe<?> recipe) {
        ItemStackTemplate result;
        boolean shaped;
        int width = 0;
        int height = 0;
        List<Optional<Ingredient>> cells;
        if (recipe instanceof ShapedRecipe s) {
            result = ((ShapedRecipeAccessor) s).westside$result();
            shaped = true;
            width = s.getWidth();
            height = s.getHeight();
            cells = s.getIngredients();
        } else if (recipe instanceof ShapelessRecipe s) {
            result = ((ShapelessRecipeAccessor) s).westside$result();
            shaped = false;
            cells = new ArrayList<>();
            for (Ingredient ing : ((ShapelessRecipeAccessor) s).westside$ingredients()) cells.add(Optional.of(ing));
        } else {
            return null;
        }
        if (result == null || result.count() <= 0) return null;

        JsonArray cellsJson = new JsonArray();
        TreeMap<String, String> remainders = new TreeMap<>();
        for (Optional<Ingredient> cell : cells) {
            if (cell.isEmpty() || cell.get().isEmpty()) {
                cellsJson.add(JsonNull.INSTANCE);
                continue;
            }
            TreeSet<String> ids = new TreeSet<>();
            cell.get().items().forEach(h -> {
                Item item = h.value();
                String itemId = itemId(item);
                ids.add(itemId);
                ItemStackTemplate rem = item.getCraftingRemainder();
                if (rem != null && rem.count() > 0) remainders.put(itemId, itemId(rem.item().value()));
            });
            if (ids.isEmpty()) return null; // an ingredient nothing can satisfy (e.g. a disabled feature's item)
            JsonArray set = new JsonArray();
            ids.forEach(set::add);
            cellsJson.add(set);
        }

        JsonObject json = new JsonObject();
        json.addProperty("id", id);
        json.addProperty("output", itemId(result.item()));
        json.addProperty("count", result.count());
        json.addProperty("shaped", shaped);
        json.addProperty("width", width);
        json.addProperty("height", height);
        json.add("cells", cellsJson);
        JsonObject rem = new JsonObject();
        remainders.forEach(rem::addProperty);
        json.add("remainders", rem);
        return json;
    }

    private static String itemId(Holder<Item> holder) {
        return itemId(holder.value());
    }

    private static String itemId(Item item) {
        return BuiltInRegistries.ITEM.getKey(item).toString();
    }

    private static String sha1(String s) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-1");
            return HexFormat.of().formatHex(md.digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            return Integer.toHexString(s.hashCode());
        }
    }
}
