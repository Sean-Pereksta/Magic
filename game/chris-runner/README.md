# Chris Runner — Prism expansion

The existing `game/chrisrunner.html` entry point remains buildless. Deploy its `chris-runner/` scripts, stylesheet, and `asset-manifest.json` together. Three.js remains pinned to 0.160.0.

## Cloudflare graphics and startup

All 262 self-contained GLBs load from `https://pub-b0a47452b499401bb0642836b2fe3501.r2.dev/`: five runners, twelve pursuer/creature models, 128 obstacle variants, 64 ground tiles, 48 props, and five pickups. The bucket contains the six graphics folders directly at its root. The manifest ships with the game; it does not need to be uploaded to R2.

`graphics.js` validates the local manifest, downloads with five concurrent requests, reports model/byte progress, verifies SHA-256 checksums, and parses the pack's embedded glTF 2.0 subset. `boot.js` creates the world and preview only after every asset is ready. The menu and programmatic starts stay gated while loading. Failed downloads show an actionable error and a Retry button; successful cache entries survive retry. There is no silent primitive-model fallback in production startup.

The public R2 bucket must allow cross-origin GET/HEAD requests from the game domain (or * for this public graphics-only bucket). No Cloudflare credentials or API keys are included in the game.

## Menu and model integration

The responsive menu shows eight runner roles, abilities, strengths, and weaknesses; a live GLB preview; clear solo/local-versus choices; saved replay loading; and expandable controls. Cards support keyboard navigation and visible focus. Reduced-motion settings pause preview movement. Touch controls stay hidden until play begins.

`art-actors.js` maps authored joint names to the existing movement animation, keeps character proportions and second-player coloring, and preserves police lasers, stalker warnings, torch attacks, and spirit-dog outlines. The GLBs also contain Idle/Run/Sprint/Jump clips; gameplay drives the named pivots rather than mixing both systems. `art-world.js` instances repeated terrain/scenery while preserving obstacle collision envelopes, route logic, and moving hazard warnings.

The cache owns shared geometry/materials. Cleanup skips resources marked `runnerAssetShared`; actor recolors use private materials. Preview switching, pickups, restarts, and chunk cleanup release only instance-owned resources. The generation build is `chris-runner-prism-v2`; older builds' replays are rejected because cosmetic generation consumes a different random sequence.

## Controls and characters

Movement and the upright follow camera are retained. Player 1 uses Space for the selected character's special and Shift for sprint. Player 2 uses O for special and Enter for sprint. On touch screens, tap the existing sprint button in under 180 ms for the special; hold it to sprint. Cancellation, lost pointer capture, focus loss, and hidden tabs release sprint. Low energy uses a vignette and a recovery threshold to avoid alternating run/sprint speeds each frame.

| Character | Ability | Energy | Tradeoff |
| --- | --- | --- | --- |
| Chris | Repulse: push and briefly stun nearby enemies | 30 | Efficient endurance; short reach |
| Dawit | Dash: fast, collision-checked movement | 30 | Fastest runner; higher sprint drain |
| Jay | Sidestep: directional dodge with a brief shield | 20 | Excellent lateral movement; slower forward pace |
| Anthony | Parkour: animated vault over marked obstacles | 50 | Athletic, agile; expensive ability |
| Tyler | Love, 12s cooldown | 0 | Hug the nearest human within 12 yards. The ally clears a path and falls after five seconds. |
| Justin | Scooter, 20s cooldown from activation | 0 | Five seconds of protected automatic steering along the open route |
| Severing | Matrix, 10s cooldown | 0 | Blink toward movement input or the last heading, up to 25 yards |
| Kevon | Smash: destroy marked terrain and surge through | 25 | Heavy build and afro; slowest runner |

Amber braces mark breakable/vaultable obstacles. Solid capped obstacles remain impassable. Invalid targets or blocked landings spend no energy. Low hurdles in optional parkour routes automatically vault for every runner; Anthony traverses faster and can clear taller marked barriers. Specials activate once per press, with per-player cooldowns.

## Sections and environments

The active `planRunnerSection` / `addRunnerSection` pipeline carries each exit into the next entry. Corridors can travel through the left, center, or right. The planner reserves the complete swept route, including two runners at ±1.3 units and a 1-unit collision radius, across neighboring obstacle rows and chunk boundaries. It supports parkour, slalom, pursuit encounters, narrowing passages, shortcuts, S-curves, zigzags, alternating gates, splits, rare gauntlets, sprinting stretches, and recovery. Around half of challenge sections block the center. Complexity increases gradually without raising enemy caps. Consecutive challenge kinds differ.

Gold orbs move the runner forward, aiming for 25 yards and choosing nearby clear ground when blocked. Both warps check loaded terrain, closed and moving walls, fire, dream hazards and the other player. They clear nearby AI threats and guard against capture for two seconds. If no landing exists the orb stays available. Distance comes from actual movement.

Roads and obstacles use six cached surface finishes including asphalt, pavers, rock, terrain, timber and metal. The renderer generates them locally, adds UVs to the shared meshes and uses mipmaps to keep the distant surface stable. Desktop materials use baked normal maps. Mobile keeps relief on metal and timber. A single recycled particle buffer holds up to 640 desktop or 288 mobile sparks, halos, trails and shockwaves. Reduced motion disables this layer. A gradient sky, layered ridges, contact shadows and luminous route arrows carry across all worlds.

The three new runners customize the existing Dawit rig with private materials, adjusted proportions and accessories. Severing has a bald head, a curved green visor and a broader build. His silhouette changes leave the shared player collision radius and movement stats intact.

The renderer builds the skyline and layered horizon locally. The sun's shadow camera follows the lead runner. Roadside hills, trees and coral use instancing, and each hiding patch uses one mesh for all its grass blades. Distant obstacles switch to simple proxies. Mobile skips dynamic shadows, uses simpler foliage and halves the number of drifting particles. Reduced motion disables the drift and pauses the aurora and underwater rays.

Optional edge routes offer gold behind obstacle rows; the wider cyan corridor remains usable by ordinary movement. Amber obstacles retain Smash, Parkour, and automatic low-hurdle traversal. Recovery occurs at least every seventh section, offers energy, and spawns no new enemies. Pursuit waves warn on approach. Existing pursuers can still follow into a recovery section.

All ten original environments remain, with ten additional realms:

| Realm | Scenery and situation |
| --- | --- |
| Aurora Pass | Luminous ice curtains and timed gates |
| Petal Shrine | Flowering cherry trees and swinging barriers |
| Solar Foundry | Solar rings and flare vents |
| Sunken Reef | Coral fans and rising tidal gates |
| Haunted Carnival | Broken booths, carousel platforms, occasional Ferris wheels, warm eerie lights, swinging panels, ambushers |
| Volcanic Rift | Dark crags, lava fissures, rising embers, amber warning rings before vent eruptions, heavy/ranged threats |
| Crystal Caverns | Faceted crystals, overhead cavern ribs, narrow routes, warning-before-collapse shards, jumpers |
| Neon Grid | Circuit roads, holographic towers, pulsing energy gates, fast cyber-styled pursuers |
| Storm Harbor | Dock containers, cranes, pier debris, slanting rain and wind, shifting cargo, heavy blockers |
| Clockwork Citadel | Brass towers, rotating gears, timed piston doors, mechanical pursuers |

Realm transitions align to six chunks (252 yards), with open entrance arches and blended sky, fog, and lighting. The five-realm introduction reaches Dream at 1,008 yards. Seeded selection then visits the remaining realms in varied order before using absence-weighted selection with a four-realm repeat exclusion. The schedule is independent of query order and cosmetic animation. Every realm appears in the first twenty visits.

New moving situations remain inside conservative collision envelopes outside the reserved route. Energy gates and piston doors stay open while either runner occupies their clearance area. Dream eruption placement also excludes the entire swept corridor and skips a hazard when no fair placement exists. The safe route guarantees terrain clearance, not immunity from pursuing enemies or voluntarily entering hazards.

## Models and animation

Enemy classes use distinct equipment, proportions, clothing, and silhouettes: layered jackets/backpacks, athletic sprinters, armored heavies, hooded ambushers, shield blockers, padded jumpers, equipped throwers, and caped elites. Seeded position variants alter hair, skin, height, stripes, and accessories. Realm accessories add carnival hats and clockwork/cyber details. Existing dogs, police, desert stalkers, and chase conversion remain.

Lightweight knee/elbow rigs use alternating stance/return phases and two-bone leg positioning. Cadence follows measured movement, with blended speed, turning, torso lean, exhaustion, jump preparation, airborne poses, landing compression, and recovery. Heavy, fast, and elite poses differ. Canines blend diagonal trot pairs into front/rear gallop coordination with spine, head, and tail motion.

Dream dogs use opaque contrasting bodies, pulsing eyes, restrained trails, and icy-cyan inverted-hull outlines on the torso, chest, head, snout, ears, tail, and every leg. The outline bypasses atmospheric fog, retains depth testing, and stays enabled on mobile. A subtle outer violet layer is desktop-only. Solid obstacles continue to occlude the dog.

## Resource management

Scenery and static model details use instancing; model materials and limb geometry are shared within each resource owner. Removed chunks, enemies, controlled chasers, projectiles, debris, and temporary effects dispose GPU resources. Distant animation updates accumulate elapsed time, small facial details and shadows reduce at distance, and fully fogged chunks stop submitting geometry. Mobile retains reduced pixel ratio, 512px shadows, fewer particles, and fewer scenery effects. Dog outlines and all gameplay generation remain independent of graphics detail. Visual animation consumes no gameplay randomness.

Replay format version is now 2 and the generation build is `chris-runner-realms-v5`. Older files are explicitly rejected. New seeded starts reproduce terrain and realm order. The existing wall-clock/snapshot replay mechanism remains; exact simulation replay at every frame rate is not claimed.

## Validation

Dependency-free syntax and 10,000-section route tests:

```sh
node --test game/chris-runner/upgrade.test.cjs
```

Full integration tests use the same Three.js browser build as the game:

```sh
curl -fL https://cdn.jsdelivr.net/npm/three@0.160.0/build/three.min.js -o /tmp/chris-runner-three.js
THREE_SOURCE=/tmp/chris-runner-three.js node --test game/chris-runner/upgrade.test.cjs
```

The gameplay tests cover 10,000 connected sections with both players' full collision clearance, center-blocking frequency, seeded realm variety, abilities, blocked landings, automatic hurdles, touch cancellation, enemy behavior/models, dog outline materials, animation transitions, all hazard phases, occupied-door safety, two-player chase/tag swapping, seeded restart, and 300 chunks / 12,600 yards of bounded cleanup. Integration checks use real Three.js scene objects with a simulated DOM.

Optional browser tooling (no runtime dependency):

```sh
THREE_SOURCE=/tmp/chris-runner-three.js node game/chris-runner/browser-smoke.cjs
```

Set `PLAYWRIGHT_PATH` if Playwright is outside the project's dependency path, `CHROME_PATH` to use an installed Chromium browser, and `RUNNER_CAPTURE_DIR` to save screenshots and rendering metrics. `RUNNER_TEST_REALMS=dream,carnival` limits a targeted rerun. `RUNNER_TEST_ROOT` can point to an unmodified checkout for the forest/Dream comparison.

Headless Chromium checks desktop and mobile rendering across all twenty realms, real keyboard input, all five character selections, and both player modes. Startup tests hold one model at 261/262 to prove the gate, verify missing-file retry downloads only that model, and check responsive menu controls and reduced motion. A separate live run reads all 262 models from the public Cloudflare host with browser CORS enforcement. Screenshots were visually inspected. Software-renderer submission timings are not hardware frame-rate benchmarks; physical-phone frame rate remains manual QA.

Additional asset and startup tests:

```sh
THREE_SOURCE=/tmp/chris-runner-three.js RUNNER_PACK_ROOT=/path/to/extracted/chris-runner/cartoon-v1 node --test game/chris-runner/graphics.test.cjs
THREE_SOURCE=/tmp/chris-runner-three.js RUNNER_ASSET_ROOT=/path/to/extracted/chris-runner/cartoon-v1 node game/chris-runner/startup-smoke.cjs
```

Set `RUNNER_LIVE_ASSETS=1` on startup-smoke to include the live Cloudflare check. Set `RUNNER_ASSET_ROOT` on browser-smoke to use the extracted asset pack as deterministic network fixtures. Without it, browser-smoke reads the public R2 assets. Both browser checks support the existing `PLAYWRIGHT_PATH`, `CHROME_PATH`, and `RUNNER_CAPTURE_DIR` options.
