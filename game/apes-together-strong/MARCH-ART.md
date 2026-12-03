# Directional characters and action animation

The playable game embeds only the 46 current character sheets. Historical character images remain in the source tree for archival tests. No runtime action or equipment preview needs them.

The three painted turnarounds in assets/march cover six species, three Kings and four soldier classes. Each row runs south, southeast, east, northeast and north. The renderer mirrors three views after projecting movement into screen space. The gear sheet supplies 32 pieces fitted to the new bodies for three follower tiers and five royal sets per tribe.

## Rebuild

Run these commands from the game source directory with Python, Pillow, NumPy and Node installed.

```sh
python tools/bake-march.py
python tools/bake-actions.py
node build.cjs
node build.cjs --check
node --test tests/painted-actions.test.cjs tests/painted-previews.test.cjs
node tests/march-browser.cjs
node tests/action-continuity-browser.cjs
```

Run both Python steps in order. The first creates the resting pose and 12 distance-driven stride frames. The second appends 21 action frames to each direction. It registers crop origins, scale and hand positions so extended arms and falling bodies keep their world position. Commit the resulting sheets, manifest and rebuilt game together.

The browser tests require Playwright and Chromium. CHROMIUM_PATH can point to an installed Chrome executable. They trace the actual image sources, including cached equipment composites, delayed armor loading, reduced motion and fallen actors.
