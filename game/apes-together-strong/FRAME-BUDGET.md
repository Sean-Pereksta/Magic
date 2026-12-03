# Frame pacing

The normal simulation runs at 60 ticks per second. Sustained slow frames switch it to 30 ticks per second, preserving elapsed time in each update. It returns to 60 after recovery. This changes timing granularity during heavy fights. Rendering remains independent.

Crowded scenes reuse a bounded terrain image during small camera movements. Zoom and terrain changes invalidate it. Water continues to animate. The strategic map covers the world, so the renderer skips the hidden world while simulation continues. Paused menus refresh the background four times a second.

Crowd separation rejects distant cells early. Perception avoids sorting the entire crowd when it can decide earlier. Navigation reuses walkability results within a search.

Run the following from the game source directory with Playwright installed. Set CHROMIUM_PATH when using system Chrome.

```
node build.cjs
node tests/frame-budget-browser.cjs
node tests/crowd-browser-benchmark.cjs city ../apes-together-strong.html 180 40 0
node tests/crowd-browser-benchmark.cjs city ../apes-together-strong.html 180 200 30
```

The benchmark uses the same starting seed for each run. Reinforcements, movement and frame timing can change active counts. Compare average FPS, 95th percentile frame time and simulated seconds per wall second.
