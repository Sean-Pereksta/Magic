# Crowded city performance

Run `node build.cjs` and then `node tests/crowd-browser-benchmark.cjs city` with Playwright installed. Set CHROMIUM_PATH to a local Chrome executable if needed. The benchmark stages a lockdown and keeps participants alive to sustain the load.

Two sequential local Chrome runs at 1280 × 720 sampled 121 frames each with 212 apes and a changing number of defenders.

| Metric | Before scheduling changes | After |
| --- | ---: | ---: |
| Median frame | 66.7 ms | 33.4 ms |
| 95th percentile frame | 99.8 ms | 50.1 ms |
| Frames over 50 ms | 101 | 12 |
| Median simulation | 35.3 ms | 13.5 ms |
| Median drawing | 25.0 ms | 18.1 ms |

Under sustained pressure with at least 120 apes, ordinary follower updates are staggered and interpolated. The world canvas can temporarily render at reduced resolution. Interface text stays at native resolution. These figures describe one desktop setup. Browser load, hardware and troop composition affect frame times. Physical phones were not benchmarked.

A repeat with a median of 54 humans and a peak of 60 measured a 66.7 ms median and 99.8 ms at the 95th percentile. Heavy encounters therefore varied from roughly 15 to 30 FPS. The busiest fights still show visible slowdown.

## Final textured street build

At 1280 × 720, 121 sampled frames during lockdown gave these results. Counts are medians during each run.

| Apes | Humans | Median frame | 95th percentile | Approximate FPS from median |
| ---: | ---: | ---: | ---: | ---: |
| 40 | 50 | 33.3 ms | 49.9 ms | 30 |
| 212 | 52 | 50.1 ms | 75.9 ms | 20 |

To repeat the smaller test from the game source directory run `node tests/crowd-browser-benchmark.cjs city ../apes-together-strong.html 120 40`. Change the last argument to 200 for the larger starting group. Active counts vary during simulation.
