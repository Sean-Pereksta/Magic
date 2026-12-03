# Directional movement

The three source turnarounds in assets/march cover six species, three Kings and four soldier classes. Each row runs south, southeast, east, northeast and north. The renderer mirrors three views after projecting movement into screen space.

Run python tools/bake-march.py with Pillow and NumPy from a complete checkout to regenerate assets/visual/march. Commit the sheets and manifest together. The compiler also samples the unlocked armor silhouettes from the existing armor artwork. Each row starts with a resting pose followed by twelve stride frames. The renderer advances by distance traveled. All frames use the same ground origin and include grip coordinates for held equipment. Dedicated climbing, work, attack and collapse artwork remains available.

Run node build.cjs and node build.cjs --check. With Playwright and Chromium installed, run node tests/march-browser.cjs and node tests/mobile-commands-browser.cjs. CHROMIUM_PATH can point to an installed Chrome executable.

