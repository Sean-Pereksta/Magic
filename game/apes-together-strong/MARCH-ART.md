# Directional characters and action animation

The game ships 64 character sheets. Each of the six troop species has six complete armored bodies. Each of the three Kings has five royal outfits. The remaining sheets cover nine unarmored apes and four human classes.

The 51 armored WebP files in `assets/visual/march` are finished game assets. Each contains the whole character in 170 frames. Rows face south, southeast, east, northeast and north. Mirroring supplies the other three directions. Columns contain rest (0), stride (1–12), actions (13–23), impact (24–26) and collapse (27–33). Held equipment uses the grip positions in `manifest.json`.

When replacing a sheet, update its source and check its dimensions, hand positions and action origins in the manifest. Keep the source, finished sheet, manifest and rebuilt game in the same change. The older optional base animation tools rebuild only unarmored and human sheets. Run `python tools/bake-march.py` followed by `python tools/bake-actions.py` with Pillow and NumPy installed if regenerating those originals.

### Locomotion and ground contact

Keep the painted sources under `assets/march`. The old general-purpose bake
overwrites the specialized poses. If you use it, follow it with the commands
below. These tools use Node with `sharp` and `@napi-rs/canvas`. The normal game
build reads the finished sheets directly.

```sh
node tools/bake-orangutan.cjs
node tools/bake-monarchs.cjs
node tools/bake-troops.cjs
node tools/compact-fitted.cjs
node tools/measure-contacts.cjs
```

The three founding Kings use 140-pixel cells in the same 112-unit coordinate
system. The base orangutan takes its action frames from `orangutan-actions.webp`
and its hand and foot textures from `apes.webp`. The 56 other sheets use the original artwork in `rest-and-actions`.
`bake-troops.cjs` reposes the twelve stride columns using species-specific
pivots, weight transfer, limb timing and armor fit. It keeps the original
rest and combat frames. The compact atlas is built from the fitted poses.
All 60 ape appearances use the same directional contact convention.
The contact measurement records the planted limbs
for each stride and verifies the source hashes at build time. If you change
a sheet, update its contact data before building.

`coat-art.js` caches appearances by outfit, species, pose, coat and resolution.
The small face and crest paintings occupy 96-pixel cells in `lineages.webp`.
Rows 1–6 hold two individuals for each species and three views per individual.
The final two rows contain four helmet crests in three views. Cosmetics do not
alter inventory or require more save data.

## In-game artwork

[March animation](docs/armor/armored-march.gif) · [Village armor](docs/armor/village-armor.png) · [Regional armor](docs/armor/regional-armor.png) · [Royal armor](docs/armor/royal-armor.png)

## Build and verify

Run these commands from the game source directory.

```sh
node build.cjs
node build.cjs --check
node --test tests/painted-actions.test.cjs tests/painted-previews.test.cjs
node tests/march-browser.cjs
node tests/ground-art-browser.cjs
node tests/action-continuity-browser.cjs
```

The browser tests require Playwright and Chromium. Set CHROMIUM_PATH to use an installed Chrome executable.
