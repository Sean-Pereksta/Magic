# The Orchard That Counted Us

A society once assigned every monkey a job, a household and a daily ration.
Six years after the bells fell silent, a post runner brings you a letter
addressed to the missing. The trails through the city are open again.

## A first walk

Open **Monkey Trails · Wild Companions** from Magic’s Games library. Read
**Postage due** before signing in, choose a companion, or use **Practice**.
Practice uses directional taps and a separate local save. Its **GPS map**
and **Path** options let you try both presentations without providing a fix.

* **Outdoors** uses a north-up fantasy map. Accepted east and north displacement
  moves the camera in two dimensions. The map shows the region, local trail
  and encounters. It has no street data or real-world routing. Pick a safe
  route yourself and stop to play.
* **Pedometer** uses a perspective painting. Each 750-foot journey has an
  approach, a crossing and an arrival. Follow the light to the landmark.
  Movement comes from foreground phone motion. The stick selects a heading.
* **Switching** keeps the first sensor counting until the second has a fresh
  baseline. The handoff sample earns no distance. Denial, cancellation or an
  18-second acquisition timeout keeps the old source. Hiding the page pauses
  tracking. Reopening never credits the unseen interval.

Open **Quests** beside the journey meter. **Claim all** collects the currently
ready rewards together and gives one receipt. A visit waits for your choice
of gift. **Places** lists local destinations and events. **Trail** shows
goals that carry across regions. Select another region to see its requirements.

## The story on your route

Each of the 13 chapters follows its region’s seven quest receipts. The
prologue, 91 scenes, 13 decisions and three endings use an illustrated
journal. A choice first asks for confirmation. Its effects return in later
conversations. The journal lets you catch up, switch off automatic scenes
and reread pages. While a tracker is active, the story waits for you.

After a decision, the next eligible crossing shows the street that choice
created. If you are already on the crossing, it stays in place until the
next journey. Complete the changed crossing to receive a letter and open
it beside **Quests** or in **Letters from home**. The street comes back every
third journey. Each decision has two different routes and letters. Reading a
page or letter cannot spend resources, roll another encounter or pay a quest
a second time.

## Companions and combat

* The field guide covers 123 species, including 25 Ultras. **Forms & moves**
  previews Base, Awakened, Elder and Ascendant appearances, directions,
  strikes, special moves and reactions. Preview choices preserve the real
  companion’s skills and resources. Evolving on the team screen shows the
  changed stats, mastery and abilities.
* **Team → Quick equip** shows available slots and gear comparisons.
  Equipment and crafted regional relics have separate ownership records.
* **Team → Sidekicks** supports Bridgeback, Nacreon and Orrakai as carriers.
  Use **Try all pairs** to inspect any rider. In a real pairing, choose a
  conscious reserve at camp or expedition setup. A transfer identifies the
  previous carrier. The two monkeys share health and spend their own energy.
  Select the lead’s move and a rider move, then confirm the turn.
* Standard encounters calculate each round once. Playback shows movement,
  guard, damage and reactions. Skipping or replaying an exchange does not
  reroll it. Tribe bosses accept ten actions and leave the crew intact.
  In Practice, **Tribe** opens a training hall with the guardians, guest
  pairs and mirror duels. These fights give no online rewards.

## What lasts

The 13 regions have 26 destinations and 78 stamp tasks. Each region’s
itinerary cycles through 864 combinations of entrance, direction, crossing,
arrival, lighting and task. The art set has 91 regular walk scenes plus 26
decision-specific crossings. Variations reuse paintings.

Matching pairs, Echo trail, Lantern row, Perfect balance, Waterworks and
Mural repair give each region six activities. Repaired murals go into the
collection. Completing the rotating Scout, Fighter and Keeper challenges
earns sun seeds. The four persistent upgrades affect fruit at departure,
walking XP, workshop materials and walking recovery. Their costs rise and
their effects grow more slowly at high ranks. Ranks use safe integers with
no designed end tier. Purchases take effect on the next expedition.

The recipe book shows missing ingredients, source regions and available
quantities. Pin a recipe, make supplies in batches or craft and equip one of
13 regional relics. Each relic has five ranks. These recipes sit alongside
the existing 135 equipment definitions and interactive forge.

## Online play

The site uses the existing Firebase configuration and encrypted checkpoint
format. Existing saves derive story progress from quest receipts. Distance,
mail, gear, upgrades and expedition progress share the same checkpoint.
A stale device cannot silently merge balances. Test Auth, save recovery and
the social contract in the emulators before changing the deployed rules.

* The shared rules inspected for this release accept social combat up to
  version 5. The published adapter in `social-store.mjs` stays on that
  contract. A paired crew retains its rider in the encrypted save. Online
  raids and duels use the carrier’s own actions. Paired actions are available
  in expeditions and Practice. Regional relic bonuses apply on expeditions.
* The repository rules accept combat version 6. The rules tests exercise a
  paired duel and a ten-action raid through that adapter and check that the
  other client receives the rider’s move. After the shared project supports
  version 6 and the clients are ready together, `PUBLISHED_COMBAT_VERSION`
  selects the new default. Existing tickets retain their recorded version.
  No shared rules or configuration are deployed by this change.
* A named save and password can reopen an encrypted trail on a second
  device. Social identity is bound to Firebase Auth. An anonymous session
  on another browser gets its own UID and membership. Save access in the
  legacy rules is broader than owner-only access. Scores are reported by
  the client. Treat the leaderboard as casual play.
* A transient lookup failure has two short retries. Permission denials and
  wallet operations do not use this retry path. Switching accounts cancels
  the pending identity lookup. Practice does not publish progress.

## Art and delivery

The normal site entry is `/game/monkey-trails.html`. Ship the game directory
and retain the shared modules. The static web version needs no compilation.

`paint-atlas.mjs` maps 560 transparent WebP sheets to 4,920 cells. The ten
painted poses per form are combined with facing changes, timing, effects and
camera movement. These are individual illustrations, so fine costume details
can vary by pose. The existing inline rig renders first and can remain visible
when an image is missing. Keep `MONKEY_TRAILS_ASSET_BASE` unset for the
painted renderer. That setting selects the older hosted SVG collection.

The character, scenery, story and lobby paintings were made for Monkey
Trails with the built-in image generation tool. The lobby uses three
`monkeytrails-orchard.webp` files under `lobby/assets`. The JSON and browser
manifests carry the same paths, dimensions and content hashes. The older
SVG archive is independent of these sheets.

## Portable Practice build

Install the optional build tools in a separate directory. Run the following
from the repository root in PowerShell. Node 22 or later is recommended.

```powershell
$tools = Join-Path $env:TEMP 'monkey-trails-build-tools'
npm install --prefix $tools --no-save --package-lock=false esbuild@0.25.12 fflate@0.8.2
$env:NODE_PATH = Join-Path $tools 'node_modules'
node game/monkey-trails/playtest/build.cjs ../monkey-trails-playtest
```

Open **Play Monkey Trails.html** alongside **Monkey Trails files**. The
eight example scenes use temporary Practice vaults. Personal Practice saves
use a different local save slot for each starter. The portable edition blocks
remote requests and does not use live sensors. The regular site keeps real
tracking, account controls and online play.

## Verification

```sh
npm run test:monkey-trails
npm run test:monkey-trails:orchard
npm run test:monkey-trails:treadmill
npm run test:monkey-trails:location
npm run test:monkey-trails:cloud
npm run test:monkey-trails:browser-cloud
npm run test:monkey-trails:social-rules
npm run test:monkey-trails:compat-rules
node --experimental-vm-modules --test lobby/tests/arcade-nexus.test.cjs
node lobby/tests/arcade-hub-browser.mjs
```

Run the emulator jobs one at a time. They use local demo projects. The
browser tests use Playwright and Chromium. For offline SDK loading, set
`MONKEY_TRAILS_SDK_DIR` to the folder containing the matching Firebase web
modules. Keep physical phone checks separate from the simulated GPS and
accelerometer runs. A release walk should cover motion permission, a
handoff in each direction, poor reception and screen locking.
