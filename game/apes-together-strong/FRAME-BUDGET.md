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

## Measured results

Chrome, 1280 × 720, city lockdown, 181 sampled frames per run. The second pair ran in reverse order. Numbers are measured average FPS.

| Starting group | Previous build, runs 1 / 2 | Updated build, runs 1 / 2 |
| --- | ---: | ---: |
| 40 followers | 31.1 / 57.6 | 59.5 / 58.9 |
| 200 followers and 30 extra defenders | 34.2 / 33.7 | 43.1 / 35.2 |

The first smaller baseline overlapped other browser checks and is less comparable. Large encounters varied in defender count. Across both heavy runs the previous build had eight frames over 50 ms and the update had two. Median simulation cost fell from 8.8 ms in both runs to 5.6 and 7.1 ms. The updated runs advanced 0.998–1.009 simulation seconds per real second. These short desktop tests do not establish phone performance or a minimum frame rate.
