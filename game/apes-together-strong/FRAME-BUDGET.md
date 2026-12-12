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

## Crowded city follow-up

Nearby actor searches use numeric grid columns, skip empty strips and stop early for yes/no checks. Movement reuses the last chunk readiness check until the loaded chunks change. Collision cells use numeric keys within range and keep the unbounded fallback.

Wide views fit more terrain tiles into the existing pixel budget by reducing distant tile resolution. Small camera movements reuse covered ground. The strategic map caches discovered terrain separately from moving markers. Stationary duplicate frames, HUD writes and ambient audio updates do less work. Periodic saves use spare browser time when available, with a one-second deadline. Manual saves remain immediate.

Desktop Chrome at 1280 × 720, city lockdown, same seed and starting counts. Each pair ran in both orders. Live reinforcements varied. The 200-follower runs sampled 181 frames each and the 500-follower runs sampled 151 each.

| Followers + extra defenders | Previous FPS | Updated FPS | Previous p95 frame ms | Updated p95 frame ms |
| --- | --- | --- | --- | --- |
| 200 + 30 | 41.7 / 45.3 | 58.5 / 58.6 | 33.4 / 33.4 | 25.8 / 26.8 |
| 500 + 80 | 19.9 / 12.3 | 21.0 / 20.6 | 66.8 / 116.6 | 83.2 / 83.2 |

The second extreme baseline had a 1.3-second stall, so averaging those two baseline runs overstates the typical improvement. The first extreme comparison had worse p95 latency after the change. Both updated extreme runs still spent about 29 ms per frame drawing and advanced 0.93–0.95 game seconds per real second. These measurements are device-specific. No population limits were changed.

```
node tests/crowd-browser-benchmark.cjs city ../apes-together-strong.html 150 500 80
node --test tests/frame-scheduling.test.cjs tests/spatial-columns.test.cjs tests/world-query-cache.test.cjs tests/crowd-query.test.cjs tests/crowd-render.test.cjs tests/horde-commands.test.cjs
```

## Regional growth and large recalls

Under sustained crowd pressure, peaceful settlement work and idle guards
share time across ticks. At 1,200 or more apes, quiet outer ranks more than
280 paces from the King can spread movement across five ticks. At 1,500 apes
this distance drops to 115 paces for quiet followers. Nearby separation checks
reuse spatial cell lookups within the step. Actors retain
elapsed time and the renderer interpolates positions. A charge, an explicit
force order or a village attack wakes the corresponding workers. Projectile
collision checks still run on every step. Chunk readiness keeps up to 128
padded rectangles, invalidated on additions, removals and resets. Near rivers
the movement check uses a conservative bound on the slope of both banks.
Any uncertain crossing still runs the full terrain test.

Run the portable regressions and the optional CPU benchmark from the game
source directory. To compare with another revision, pass its source directory
as the benchmark's first argument.

```
node --test tests/realm-scale.test.cjs
node tests/realm-scale-bench.cjs
```

The test uses five settlements of 100 residents to unlock 2,000 places,
then adds 1,500 residents or followers. In the second case it calls all 2,000
into the field at once. The comparison allows the same actor count on the
old revision by raising its ceiling in the isolated benchmark process.
Both runs use the same seed and crowd pressure flag, simulate 150 ticks at
1/30 second, and measure the final 125. One Node 24 run produced these CPU
times in milliseconds per simulation tick.

| Scenario | Previous mean | Updated mean | Previous p95 | Updated p95 |
| --- | ---: | ---: | ---: | ---: |
| 2,000 residents across five cities | 31.64 | 18.53 | 42.85 | 28.66 |
| Full recall of 2,000 | 56.60 | 48.61 | 79.04 | 82.59 |

Timing varies with workload and machine. The full recall still exceeds the
33.3 ms frame budget before drawing. This test excludes rendering, sound,
UI updates and real phone hardware.
