# Directional characters and action animation

The game ships 64 character sheets. Each of the six troop species has six complete armored bodies. Each of the three Kings has five royal outfits. The remaining sheets cover nine unarmored apes and four human classes.

The 51 armored WebP files in `assets/visual/march` are finished source assets. Each contains the whole character in 170 frames. Rows face south, southeast, east, northeast and north. Mirroring supplies the other three directions. Columns contain rest (0), stride (1–12), actions (13–23), impact (24–26) and collapse (27–33). Held equipment uses the grip positions in `manifest.json`.

When replacing a sheet, update its hash, dimensions, hand positions and action origins in the manifest. Run `python tools/compact-armor.py` after changing armored artwork to refresh the startup atlas. Keep the sheet, manifest and rebuilt game in the same change. The two optional base animation tools rebuild only unarmored and human sheets. Run `python tools/bake-march.py` followed by `python tools/bake-actions.py` with Pillow and NumPy installed.

## In-game artwork

[March animation](docs/armor/armored-march.gif) · [Village armor](docs/armor/village-armor.png) · [Regional armor](docs/armor/regional-armor.png) · [Royal armor](docs/armor/royal-armor.png)

## Build and verify

Run these commands from the game source directory.

```sh
node build.cjs
node build.cjs --check
node --test tests/painted-actions.test.cjs tests/painted-previews.test.cjs
node tests/march-browser.cjs
node tests/action-continuity-browser.cjs
```

The browser tests require Playwright and Chromium. Set CHROMIUM_PATH to use an installed Chrome executable.
