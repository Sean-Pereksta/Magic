# Jesus Runner — The Path of Miracles

A single-player Canvas platformer at `/game/jesus/`. Start a new Journey, continue a checkpoint or open Region Select to inspect a destination. The Journal lists permanent gifts, miracle effects, discovered combinations, regional treasure counts and personal records. Open **Journal → Enemy guide** to study each region’s three champions and guardian. Switch between Ready, Windup and Strike to compare silhouettes and learn the timing cues.

## Journey

| Region | Landmark | Guardian | Permanent reward |
| --- | --- | --- | --- |
| Galilee Countryside | Hilltop vineyard | Thornbound Beast | Sandals of Swiftness |
| Sea of Galilee | Harbor lighthouse | Leviathan of the Deep | Water Walking |
| Judean Wilderness | Canyon refuge | The Pit Lord | Shield of Faith |
| Jordan River Valley | Great watermill | Flood Warden | River’s Grace |
| Ancient City | Royal aqueduct | Iron Centurion | Holy Light |
| Ancient Catacombs | Buried temple | The Forgotten Keeper | Lantern of Revelation |
| Mountain Pass | Summit sanctuary | The Crag Colossus | Angel Wings |
| Cedar Forest | The great cedar | The Ancient Briar | Shepherd’s Call |
| Ancient Ruins | Rotating temple | The Temple Judge | Bread of Life |
| Gardens of Gethsemane | Moonlit city walls | The Shadow of Doubt | Divine Peace |
| Storm Highlands | Lightning towers | The Storm Herald | Fire Rain |
| Gates of Heaven | The celestial gates | The Celestial Trial | Glory of Heaven |

Each seeded journey approaches a landmark through named districts. The route planner draws from a shared library of terrain, moving crossings, timed trials, eight exploration chambers and six reconnecting forks. Each region has its own itinerary, signature sequence, trio of regional enemies and three-phase guardian. The lower paths include optional healing springs. Watch for alternate high routes, concealed rewards, levers and guardian-held keys. At a guardian, land on the marked beacon for a longer opening and two extra damage on your next hit.

### Precision courses

Each new Journey chapter has two marked courses. Choose the high route for treasure and a power or the lower crossing for healing after a timed obstacle. The four designs are Millstone Ascent, The Shifting Docks, The Broken Canopy and The Sundial. Watch how the lift lines up with the next step, then land with the center of the runner’s feet on the glowing plate. Flying over it or standing on a conjured platform leaves the gate closed. A safe floor lets you retry the climb. Harder variants shorten the support cycle, narrow the landing zone from 90 to 64 to 48 world pixels and introduce collapsing steps and staggered hazards.

Peaceful adds protection, slows threats and places extra checkpoints. Journey uses four hearts. Trials and Master limit healing and raise the route tier. Master also accelerates threats. One Life uses a separate checkpoint slot and requires reaching the end of the twelve-region campaign without dying. Starting over retains earned gifts and records.

## Controls

| Action | Default keyboard | Touch |
| --- | --- | --- |
| Move | A / D or left / right arrows | Movement pad |
| Jump or glide | Space, W or up arrow | Jump |
| Dash | Shift or X | Dash |
| Cast | Q or E | Blessing |
| Look below or dive | S or down arrow | Pull the pad down |
| Drop through | Down + jump | Pad down + jump |
| Slide | Down + dash | Pad down + dash |
| Pause | Escape or P | Pause |
| Debug overlay | F1 | — |

Hold jump for height or release it for a short hop. Push toward a low ledge to vault up. Push against a wall to slide, jump away or dash toward it while holding jump for a brief wall run. Catch a vine on the way down, hold jump to climb, tap again to leap or press down to release. Jump out of water or dive beneath the surface. Keyboard bindings and separate portrait and landscape touch positions and sizes are available under Controls.

Sixteen temporary blessings and six rare miracles activate on contact. Pair compatible pickups to trigger one of eight automatic combinations. The pause screen shows all active effects. Fire Rain charges take priority over regenerating Holy Light. Out-of-range casts preserve charges.

## Endless Adventure

Travel inland from Galilee, across the valleys, into the mountains and on toward the celestial gates. A new cycle begins after all twelve destinations. Each stage contains a seeded special event drawn from ten possibilities, including a beast pursuit, shifting flood, avalanche and hidden treasury. Every third stage ends in a guardian encounter followed by three upgrade choices. Upgrades last for that run. Once the upgrade pool is nearly exhausted, supply bundles keep later choices useful.

Ten world units equal one meter. Only new forward progress counts. Arena transfers, backtracking and stage loads add no distance. Local scores and the optional existing Firebase score adapter use the original score units.

## Hosting, art and audio

Serve the repository root over HTTP and open `/game/jesus/`. No build step is needed.

```sh
python -m http.server 8080
```

Serve the **art/** directory alongside the game. The local WebP sheets include the runner’s 24 actions, 36 regional enemies, 22 roaming enemies, 12 guardians, the pursuit wolf, the map, regional panoramas, architecture, hazards, pickups and spell effects. The game loads the current regional actors or guardian on demand. Warnings and contact markers use live simulation geometry. The game also uses the existing [R2 image host](https://pub-3219e1df016149619783f45bf63280c8.r2.dev) and the local catalogs in `js/assets/`. Existing tiles, props, projectile effects and mechanism animations work alongside the new paintings. Missing actor sheets fall back to the original animations. Required sheets must match the catalog dimensions. The loader keeps four gameplay chunks resident and reuses shared art. Automatic, Low, Medium and High graphics and reduced motion are available in Settings.

Web Audio starts on a user gesture. Twelve regional scores use synthesized instruments, ambience and encounter cues. Music and effects have separate volume controls. Audio failure leaves the game playable.

## Save compatibility

The browser key remains `jesusRunnerJourneyV3`. The `campaign` field distinguishes the twelve-region map. Existing region IDs, record keys, challenge records, permanent abilities and unlocked destinations carry over. Layouts 1 through 5 retain their original content identities. New chapters use layout 6. Continuing a checkpoint preserves that chapter’s route. Entering a region from the map generates the new precision courses. Saves include the chapter as well as the art biome, since multiple destinations share art. The Journal keeps the best fraction of collectibles and secrets independently, recording the actual counts from each attempt. Settings, keyboard bindings and touch layouts remain local to the current browser and origin.

## Verification

From this directory, run `npm test` with Node.js 22 or later. After changes to physics or route geometry, rebuild the controller and geometry fingerprints with `node tests/build-route-proofs.mjs` before running the suite.

The tests include atlas coverage and registration, 96 two-route precision replays, fixed-step traversal proofs at four starting phases, sealed gates, legacy layout fingerprints, power interactions, optional springs, seeded route and event coverage, chapter save and retry flows, 12 guardian fights, 36 regional enemies, art and audio checks, and sustained movement simulation. The guardian simulations use a large health buffer to verify attack windows. The endurance test relocates the player through streamed sections. Check balance and frame rate on target devices during playtesting.
