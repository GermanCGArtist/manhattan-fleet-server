# Manhattan Fleet Server

A lean, coordination-only server-side Fabric companion mod for [Manhattan](https://github.com/GermanCGArtist/Manhattan) multi-bot fleets on Minecraft 26.3 (Java 25).

## Features

- **Legit coordination-only:** Never peeks at unloaded chunks or chest inventories directly. All world state comes from client reports.
- **Editor / Worker / Both modes:** Submit Projects from an Editor client and log off—workers continue autonomously and survive server restarts.
- **Flexible bot targeting:** Assign jobs to explicit bots, tag/pool groups, or auto-assign with `maxBots` and `maxDistance` guardrails across multiple concurrent jobs.
- **Lease-based chunk distribution:** 1-chunk spatial separation between active workers, 60 s rejoin grace window on disconnect (with automatic preemption when idle peers have no other work), and instant release on death.
- **Coordinated 1-player sleeping:** Picks the single worker nearest its bed while all other bots keep working, with automatic failover if the chosen sleeper fails or disconnects.
- **Shared chest sync & locks:** Propagates client-reported empty/full chest state and enforces short 1-bot-per-chest locks.
- **Dynamic scaling (0.2.2+):** add or remove workers and change a job's `maxBots` while it runs. New Worker-mode
  bots join on their own; a removed bot's chunk goes straight back to the queue; lowering `maxBots` lets the extra
  bots finish their current chunk first.
- **Failed chunks (0.2.3+):** the job summary carries why chunks failed (grouped, most common first), and
  `retry_failed` / `/fleet retry <jobId>` puts them back in the queue with fresh tries (a DONE job becomes active
  again). Manhattan 2.16.12+ shows both in the Fleet panel.
- **Coordinated Flashback replay recording (protocol v3, 0.2.4+):** schedules active workers onto recording slots with automatic segment rotation, seamless handover on kick, death, job switch, or failure (using `recordingFailureCooldownSeconds`), and `/fleet record` server commands.
- **Camp beds first (0.2.5+):** a job's `bedPool` bed is assigned before the bot's own saved bed, so a bed left
  over from an old base no longer sends bots across the map to sleep. The saved bed is used only when the job has
  no free pool bed.
- **An ordered queue (0.3.0+):** jobs run top first; the top job takes the bots it can use (up to `maxBots`, while
  it has a free chunk for them) and the rest overflow to the next job. Jobs are reordered by drag and drop in
  Manhattan 2.23.0+ or `/fleet move`, can wait for every job above them (`waitForPrevious`), and say why no bot
  works on them. Bots no longer stick to the last job they worked on, and `maxDistance` defaults to 0 (any
  distance; before it was a silent 500 blocks).
- **Pinned bots (0.3.0+):** assigning or adding a bot to a job pins it there until the job ends or it is unpinned.
  The pin ignores queue order, range, tags and `maxBots`, and survives deaths, reconnects and server restarts. Since 0.10.2 a
  pinned bot whose job has nothing to hand out right now helps the queue until it has. Each
  bot reports what it is doing, and the server says why an idle bot is idle.
- **Clear errors remotely:** the Editor sends `worker_control` `clear_errors`; the server relays it to the bot,
  which drops its safety halt, last error and cooldown. A Hold stays. The welcome says `clearErrors: true`.
- **Server commands:** `/fleet status`, `/fleet workers`, `/fleet pause|resume|cancel|retry <jobId>`,
  `/fleet scale <jobId> <maxBots>`, `/fleet add <jobId> <bot>`, `/fleet remove <jobId> <bot>`,
  `/fleet hold <bot>`, `/fleet unhold <bot>`, `/fleet queue`, `/fleet move <jobId> <up|down|top|bottom>`,
  `/fleet pin <bot> <jobId>`, `/fleet unpin <bot>`, `/fleet reload`.

- **Harlem roads (0.4.0+, protocol v4):** the server keeps Manhattan's road database
  (`<world>/data/manhattan-roads.json`, with `.bak`), applies edits from operators (`road_edit`; an older change to
  a road loses) and reports from bots (`road_report`: a piece a bot could not pass becomes DEGRADED; since 0.4.1 a report of
  kind `damage` only marks the piece damaged and keeps it open), and sends the whole
  database to every bot after welcome and after each change (`road_sync`).

## Reliability (protocol v2, 0.2.0+)

Needs Manhattan 2.15.0+ on every client (an older client gets a message naming both versions).

- **Lease epochs:** every grant raises the chunk's epoch; reports and lease renewals must name it, so a bot whose
  lease ran out can never finish or fail a chunk another bot now holds.
- **Acknowledged, idempotent reports:** clients resend chunk reports from a saved outbox until a `report_ack`
  arrives; the last `msgId` per chunk is kept (and saved), so a resent report is answered, never applied twice.
- **Hand-off:** a finished chunk is answered with the next lease in the same round trip.
- **Safe persistence:** `<world>/data/manhattan-fleet.json` is written on a background thread, the previous good
  file is kept as `.bak`, an unreadable file is moved aside (`.corrupt-<time>`) and never overwritten, projects are
  stored once per hash in `manhattan-fleet-projects/`. Bots (held, tags, sticky job), shared hazards and chest stock
  survive restarts. A job whose project file is missing is paused with a reason.
- **Multi-bot awareness:** path intents (the next steps of each bot's path) are relayed to bots within 160 blocks
  (4 per second per bot, never stored); deaths are shared as hazards; chest contents seen by bots are shared as stock
  with 90 s item reservations.
- **Owner index:** claims, renewals and releases no longer scan every chunk of every job.
- **Done chunks for every bot (0.10.0+):** each lease carries `doneChunkKeys`, the DONE chunks of the leased chunk's
  task (by any bot). Manhattan 2.37.0+ keeps its blocks out of them, so no bot bridges or pillars over another bot's
  finished trench.
- **Fill over a finished dig (0.10.0+):** when a water-fill chunk is done (and was not "already empty"), the DONE
  `clear_area` chunks of the same job over the same columns open again (at most twice each), so the dirt the fill put
  into a finished trench is dug out again.
- **Compressed & chunked packets (0.2.1+):** large Fleet job payloads are automatically gzip-compressed and chunked under Minecraft's 32 KB C2S packet limit.

## Westside companion (optional)

Westside is Manhattan's inventory/crafting engine (`dev.westside`). It works on any vanilla server with plain
clicks; when this mod is present it gets two extras: **shift-to-grid** (one shift-click fills a crafting grid) and
the **exact server recipe list**. Turn it off with `"westsideEnabled": false` in the config (`/fleet reload`).

Westside messages use the normal fleet envelope `{"v": 3, "type": "...", "body": {...}}` on `manhattan_fleet:msg`
(large ones are gzip-chunked as `packet_chunk` like every other message). Their names live in
`dev/manhattan/fleet/westside/WestsideWire.java`, not in `FleetWire.java`, so the shared wire contract stays
byte-identical with Manhattan; a server without the companion never advertises it and ignores `westside_*`.

**Capabilities.** The fleet `welcome` carries

```json
"westside": {"version": 1, "shiftToGrid": true, "recipes": true, "shiftToGridActive": false}
```

No `westside` key means no companion: use plain clicks.

**Client → server**

| type | body | effect |
|---|---|---|
| `westside_hello` | `{"shiftToGrid": true}` | Opts this player in (or out with `false`) of shift-to-grid. Answered with `westside_welcome`. Cleared on disconnect. |
| `westside_recipes_req` | `{"requestId": "r1", "knownHash": "<hash or empty>"}` | Asks for the recipe list. Answered with `westside_recipes`. |
| `westside_pattern` | `{"containerId": 3, "item": "minecraft:oak_planks", "slots": [1, 2, 4, 5]}` | Empty grid slots (menu slot indices) a shift-click of `item` may fill. One message per item; a pattern for another `containerId` replaces all older ones; `slots: []` forgets that item; `item: ""` forgets all. At most 9 slots. |

**Server → client**

| type | body |
|---|---|
| `westside_welcome` | `{"version": 1, "shiftToGrid": true, "recipes": true, "shiftToGridActive": true}` (`shiftToGridActive` = this player's opt-in now in effect) |
| `westside_recipes` | `{"requestId", "hash", "part": 0, "parts": 3, "total": 1100, "unchanged": false, "recipes": [...]}` |

`westside_recipes` comes in `parts` messages (`part` 0..parts-1, in order; each packs up to ~192 KB of recipe
JSON). When `knownHash` equals the current `hash`, a single part with `unchanged: true` and no recipes is sent. Each
recipe:

```json
{"id": "minecraft:oak_planks", "output": "minecraft:oak_planks", "count": 4, "shaped": false,
 "width": 0, "height": 0, "cells": [["minecraft:oak_log", "minecraft:oak_wood", "..."]],
 "remainders": {}}
{"id": "minecraft:cake", "output": "minecraft:cake", "count": 1, "shaped": true, "width": 3, "height": 3,
 "cells": [["minecraft:milk_bucket"], ["minecraft:milk_bucket"], ["minecraft:milk_bucket"],
           ["minecraft:sugar"], ["minecraft:egg"], ["minecraft:sugar"],
           ["minecraft:wheat"], ["minecraft:wheat"], ["minecraft:wheat"]],
 "remainders": {"minecraft:milk_bucket": "minecraft:bucket"}}
```

- Only plain shaped and shapeless crafting recipes; special/custom types (dyeing, map cloning, firework, transmute,
  ...) are skipped. Recipes are sorted by `id`; the list is rebuilt after `/reload`.
- `cells` of a shaped recipe: `width × height` entries row by row, `null` for an empty cell. Of a shapeless recipe:
  one entry per ingredient (no `null`), `width` and `height` are 0.
- Each cell is the explicit set of item ids that satisfy it (tags expanded, sorted).
- `remainders` maps an ingredient item to what stays in the grid after crafting (e.g. bucket).

**Shift-to-grid** (opted-in players only; everyone else keeps vanilla shift-click). In a crafting table or the
player's own 2×2 grid, a shift-click on a main-inventory or hotbar slot:

1. spreads the stack over the grid slots that already hold the same item (same components);
2. if none do, over the empty grid slots the pending `westside_pattern` marks for that item in this menu (the
   pattern for that item is then used up);
3. if neither applies, vanilla shift-click runs.

The split is even, in whole rounds: the grid slots at the lowest count are all raised by the same amount, never
past the item's stack size; what would make them uneven stays in the source slot (10 into 3 empty slots → 3/3/3,
1 left; 2 into 3 slots → nothing moves). Send `westside_pattern` before the click; payloads and clicks are
handled in the order they arrive.

## Related Suite Mods

- **[Manhattan](https://github.com/GermanCGArtist/Manhattan)** — Client automation scripting, Midtown path engine, and fleet UI
- **[Liskov](https://github.com/GermanCGArtist/Liskov)** — Shared ImGui UI host, Drives filesystem, VCS, and `liskov:sync`
- **[Vitruvius](https://github.com/GermanCGArtist/Vitruvius)** — Blender-style 3D schematic scene editor (`F6`)
- **Neurath** — Transit network diagram, JourneyMap vector overlay, and Spectate mode (`N` / `V`)

The wire contract lives in `src/main/java/dev/manhattan/fleet/wire/FleetWire.java` and is byte-identical with
Manhattan's copy; `./gradlew fleetTest` compares both when the checkouts sit side by side.

## Configuration

`config/manhattan-fleet.json` (auto-created on first launch):

```json
{
  "editors": [],
  "leaseTtlSeconds": 30,
  "rejoinGraceSeconds": 60,
  "spatialBufferChunks": 1,
  "chestLockTtlSeconds": 30,
  "sleepTimeoutSeconds": 60,
  "maxChunkRetries": 3,
  "deferCooldownSeconds": 10,
  "recordingFailureCooldownSeconds": 60,
  "westsideEnabled": true
}
```

Editors are authorized if they have server op level ≥ 2 **or** their username/UUID is listed in `editors`.

## Building & Testing

```bash
./gradlew build
./gradlew fleetTest
```

Output jars: `build/libs/manhattan-fleet-server-<version>.jar`, and the test-only
`build/libs/manhattan-fleet-benchbridge-<version>.jar` used by Manhattan's Deming fleet scenarios (never install it
on a real server).

`fleetTest` runs the coordinator tests plus a seeded chaos simulation: up to 32 simulated bots over a network that
drops, duplicates and reorders messages, with disconnects, deaths, stalls past the lease and server restarts from
the saved files; every chunk must end DONE exactly once.

## License

MIT — see [LICENSE](LICENSE).
