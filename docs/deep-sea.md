# Deep Sea · Feeding Frenzy

Launch Deep Sea from the Magic lobby or open `game/deep_sea.html` with its sibling `game/deep-sea/` folder. The game builds its indexed creature meshes, textures, underwater lighting and audio locally. The desktop pack builder includes the same source and assets.

## Playing

Your fish swims forward. Follow the mint prey marker and swim into smaller fish to eat. Larger meals add more mass, quick catches build a feeding chain, and new jaws increase the size you can swallow. Regional hunts replenish food reserves and earn adaptations. A grown fish can return to the reef and hunt species that used to threaten it.

- On desktop, click the water for mouse steering or steer with I/J/K/L. A/D strafe, Shift sprints, Space or left click chomps, Q uses an unlocked burst, and E activates an equipped special.
- On touch screens, steer with the left stick, hold the right sprint control, and tap the special when ready.
- Press P or Escape, or use the Pause button, to open the dive chart, change sound, or resume. Time stops during pause and evolution choices.

## Ocean and survival

Each dive receives a world seed. Add `?seed=12345` to the game URL to revisit that geography. The pause chart uses the same terrain and landmark positions as the simulation.

| Coastal habitat | What to look for |
| --- | --- |
| Coral Gardens | Starter shoals, branching fans, clams and table corals |
| Giant Kelp Forest | Cover for a fish cruising low without sprinting |
| Sable Wrecks | A sunken hull, resident morays and a crosscurrent |
| Glass Sponge Cathedral | Plankton-rich water around the tall glass sponges |
| Black Smoker Field | A chimney that signals before its plume rises |
| Lantern Trench | A whale-fall skeleton, luminous prey and hunters that hear sprinting |

Swim past the coastal trench in any direction to enter open water. The seabed continues descending as you travel outward. Brine Hollows, Leviathan Ossuaries and Basalt Rifts bring their own terrain, forage and currents. Completing a feeding ground plots the next offshore tier. You can also leave the route, cross sectors, return to the coast or continue growing. Food and predator encounters can end a run.

Below roughly 390 m in offshore waters, look for megafauna. A Cathedral Whale can push you with its wake. A Riftglass Siphonophore lights its bells before its filaments discharge. The Crown of the Deep flares before committing to a charge. Cross its path during the warning, or take advantage of its recovery. These creatures participate in feeding once your fish grows large enough.

## Rendering and validation

The WebGL renderer streams nearby seabed and scenery. Articulated meshes share their geometry across schools. Camera-relative rendering preserves distant precision, and Auto, Vivid and Fast adjust rendering detail. A Canvas renderer keeps the same simulation playable when WebGL is unavailable. Evolution, feeding, predator tells and giant encounters follow the simulation clock.

Run the gameplay and model checks from the repository root.

```sh
node --test tests/deep-sea-living.test.cjs tests/deep-sea-overhaul.test.cjs
node tests/deep-sea-browser.cjs
```

The browser checks use Playwright and exercise desktop and emulated touch controls, actual GPU output, the dive chart, quality, sound, restart and graphics fallback. `DEEP_SEA_PLAYWRIGHT` and `DEEP_SEA_BROWSER` select an installed browser runtime. `DEEP_SEA_OUTPUTS` is optional.
