# Gridbound Realms • Tactical update

The game entry is `game/Gridbound_RPG_MMO.html`. Serve the updated loader, core, JS extensions and all nine WebP sheets together. The loader assembles the extensions inside the existing game module before boot. Keep the existing hub and sign-in files in place.

## Playing

Tap the ground to walk in town. In a dungeon or arena, tap a reachable tile to move or an enemy in range to attack. Both take one action. Blue tiles show where you can move. Orange tiles cost extra. Your movement budget starts at four before equipment. Hover to preview a route or attack. **Move** (V) makes the grid brighter.

Choose an ability and tap its target to use it. Guard (G), Swap and self-casts fire from the action bar. During recovery, your next valid tap queues one action. Tap another target to replace it or use × or Escape to cancel. Queued weapon strikes follow their original opponent while in range. Area spells stay on the chosen tile. For keyboard play, use the arrow keys or WASD to aim, R to rotate a directional attack and Enter to act.

Enemy warnings mark dangerous tiles. Watch the countdown while you plan. Elemental hits prime enemies for 14 seconds. Try Water followed by Lightning or Frost with a second player, or change your active element through Mastery. Changing equipment or switching elements in combat costs recovery time.

Wardrobe previews all sets. The live game only equips owned items. Inventory handles upgrades and selection among several copies. Mastery tracks the equipped weapon and chosen element. K opens the abilities menu. Saved builds use the existing inventory item IDs. Use Undo after overwriting a build or refunding a tree. Reinvesting in that tree clears its refund backup.

In Inventory, hold a bulk sale button for 1.2 seconds and release to sell eligible items. Release early or move off the button to cancel. Equipped, locked and favorite gear stays protected.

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
