package dev.manhattan.fleet.westside;

/**
 * Message names and limits of the optional Westside companion (crafting/inventory helpers for Manhattan's
 * {@code dev.westside} engine).
 *
 * <p>Westside messages ride the normal fleet envelope ({@code {"v", "type", "body"}} on {@code manhattan_fleet:msg})
 * but are kept out of {@code FleetWire} on purpose: that file must stay byte-identical with Manhattan's copy, and
 * Westside is an optional extension both sides can ignore. A client learns the server speaks Westside from the
 * {@code westside} object in {@code welcome} (key {@link #WELCOME_KEY}); a server without the companion simply
 * never sends it and ignores {@code westside_*} messages.
 */
public final class WestsideWire {
    private WestsideWire() {}

    /** Westside protocol version; raised when an old peer could misread a Westside message. */
    public static final int VERSION = 1;

    // ------------------------------------------------------------------ client -> server
    /** {@code {shiftToGrid: bool}}: opts this player in (or out) of shift-to-grid. Answered with {@link #WELCOME}. */
    public static final String HELLO = "westside_hello";
    /** {@code {requestId?, knownHash?}}: asks for the crafting recipe list. Answered with {@link #RECIPES}. */
    public static final String RECIPES_REQ = "westside_recipes_req";
    /** {@code {containerId, item, slots:[menu slot index...]}}: empty grid slots a shift-click of {@code item} may fill. */
    public static final String PATTERN = "westside_pattern";

    // ------------------------------------------------------------------ server -> client
    /** Answer to {@link #HELLO}: {@code {version, shiftToGrid, recipes}} as now in effect for this player. */
    public static final String WELCOME = "westside_welcome";
    /** One part of the recipe list: {@code {requestId, hash, part, parts, total, unchanged, recipes:[...]}}. */
    public static final String RECIPES = "westside_recipes";

    /** Key of the capability object inside the fleet {@code welcome} body. */
    public static final String WELCOME_KEY = "westside";

    /** Recipes per {@link #RECIPES} part are packed up to about this many JSON characters (before gzip framing). */
    public static final int RECIPE_PART_CHARS = 192 * 1024;
    /** At most this many slots in one {@link #PATTERN}. */
    public static final int MAX_PATTERN_SLOTS = 9;
}
