# Gridbound Realms • Tactical update

The game entry is `game/Gridbound_RPG_MMO.html`. Serve the updated loader, core, JS extensions and all nine WebP sheets together. The loader assembles the extensions inside the existing game module before boot. Keep the existing hub and sign-in files in place.

## Playing

In town, click to walk and open the map for fast navigation to services. In a dungeon or arena, select **Move** (V) to see reachable tiles. The movement budget starts at four before equipment. Orange tiles cost extra. Select a tile, inspect the route and press **Confirm** (Enter). A move spends one action. You can queue one action during recovery. Escape cancels an uncommitted plan.

Choose an attack, select a tile and inspect the pattern. Press R to rotate directional attacks. G selects Guard. Enemy warnings mark dangerous tiles. Watch the attack countdown while you plan. Elemental hits prime enemies for 14 seconds. Try Water followed by Lightning or Frost with a second player, or change your active element through Mastery. Changing equipment or switching elements in combat costs recovery time.

Wardrobe previews all sets. The live game only equips owned items. Inventory handles upgrades and selection among several copies. Mastery tracks the equipped weapon and chosen element. K opens the abilities menu. Saved builds use the existing inventory item IDs.

## Test setup

Use Node 22 or newer, Chrome, Java and the Firebase CLI. These scripts use `playwright-core` and `firebase@10.7.1` installed in a test workspace. Set CHROME_PATH to the local browser executable outside the default Windows installation. Run from the repository root.

```sh
node --test game/gridbound-network.test.cjs
node game/gridbound-smoke.cjs
node game/gridbound-tests/practice.cjs Gridbound-Practice.html
firebase emulators:exec --only database --project demo-gridbound --config game/gridbound-tests/firebase.json "node game/gridbound-tests/browser.cjs"
```

To include the 50-client SDK exercise set the environment variable `GRIDBOUND_EMULATOR_TEST=1` and run the following command.

```sh
firebase emulators:exec --only database --project demo-gridbound --config game/gridbound-tests/firebase.json "node --test game/gridbound-network.test.cjs"
```

The practice builder creates a portable HTML file with local guest gear and a resettable encounter. It omits Firebase and account initialization. Its limited training room skips online objectives, merchants, progression, rewards and matchmaking.

## Rollout checks

The active-room protocol key changes to `gridbound-tactical-v1`. Existing clients remain in their previous room namespace. Durable profile and checkpoint storage remain in the existing Firestore paths. Test sign-in, profile save/reload, room commands, controller handoff and reward claims against the target project's actual rules before release. Never deploy the demo-only rules.

The 50-client test uses lightweight SDK clients and the 32-seat draft is a matchmaking transaction. Neither measures full-match device performance or production capacity. The game still uses an elected client controller. Hostile-client protection and trusted competitive adjudication require separate backend work.
