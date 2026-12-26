> The economy and warfare expansion is documented in [EXPANSION.md](./EXPANSION.md), including regional production, construction tiers, contracts, recruitment and battle reports.
> [LEAD_THE_BATTLE.md](./LEAD_THE_BATTLE.md) documents the separate 3D battle prototype. This campaign uses automatic combat.
> [STRATEGY.md](./STRATEGY.md) explains player orders, autonomous rival turns, economic planning, campaigns and the Rival Turns reports.
> [MULTIPLAYER.md](./MULTIPLAYER.md) covers online campaigns, deployment, synchronization, population growth and emulator tests.

# The Iron Throne Engine

A kingdom strategy game for Cat'N Mice with local single player and persistent
online campaigns for one to six human rulers. Open `/game/iron-throne/index.html`
for single player, which needs neither Firebase nor a build step. Choose
**Iron Thrones → Online Multiplayer** in the shared lobby for House selection
and synchronized rounds; unclaimed Houses use the same existing AI engine.

## Play now

Choose **Play East Bridge** to take command of House Ashen on a prepared coast.
East Bridge has a separate local save. You can return to the campaign menu and
continue your regular kingdom without replacing it. Large campaigns compress
on this device to leave room for both saves. **Export save** gives you portable
JSON. The game still reads earlier local and exported campaigns. If an older
save sent a ship through an impossible river mouth, the ship and cargo stay
in place and you can give them a fresh route.

1. Select the Ashen Guard and hover over a visible enemy army. On a touchscreen,
   select the target and review losses before confirming. The two estimates cover
   one clash. The general assigned to this army determines the width of both
   ranges. Moving forces and reinforcements can change the result.
2. Choose a destination on the road or send a fleet from Westmere. Choose
   **Cancel** or press Escape to leave targeting. Committed orders resolve at
   turn end. In a shipyard, the queue lists paid costs and turns to launch.
3. Open **Council** for a private audience. Counteroffers show changed terms and
   balances before you commit. Intercepted letters are dated reports. Following
   the courier risks the spy, and confronting a ruler opens a draft for review.
   Only a sent message can reveal a quote to its recipient.
4. Open the campaign menu for music and effects volume, mute and track controls.
   The playlist cycles through `assets/gameplay1.mp3` and `assets/gameplay2.mp3`
   during play. Selection, march and sailing cues use `assets/sounds/`. Sound
   preferences belong to this browser and stay out of shared game state.

### Other campaigns

- Single-player campaigns offer 6, 8, 10 or 12 Houses on progressively larger seeded maps. Multiplayer retains its original six Houses and 40 × 30 world. See [world sizes and fog](FOG_OF_WAR.md) and [shared strategic operations](STRATEGIC_OPERATIONS.md).
- Found your kingdom before Turn 1: choose a natural starting region, keep capitals at least 8 hexes apart, and let AI settle the remaining land. See [FOUNDING.md](FOUNDING.md).
- Food, wood, stone, iron, gold, population, happiness and three tax policies.
- Farms, lumber camps, quarries, iron mines, roads, forts, towns, city upgrades,
  walls, markets and workshops. Locations, costs and construction time matter.
- Levies, archers, cavalry and siege stacks. Recruit, split, combine, march,
  hold/garrison, attack or retreat by ordering a destination. Roads, terrain,
  rivers, border access, enemy zones of control, walls and casualties affect orders.
- Deterministic rival rulers build, expand, recruit, defend, wage war and
  conduct AI-to-AI diplomacy without making model requests.
- Alliances, peace, road trade, resource exchange, gifts, joint wars, defense,
  positioning, withdrawals, fort construction, frontier cessions, tribute,
  allegiance, future payments and treaty betrayal.
- Persistent, directional relationships: Opinion/Trust, respect, fear, wariness,
  grievance, trade dependence, reliability, generosity and perceived aggression.
  Each significant change records a cause; rulers remember deeds and public betrayals.
- Conversational promises need **Give My Word**. Conditional war guarantees,
  actual attacks, border withdrawals, defenses, fort construction, non-aggression
  and resource deliveries are verified against the board. Joint wars require new
  combat; defense requires two distinct turns on station.
- A dispatch strip opens compact chat over the map or the full council. Both use
  the same saved conversation, unread count, proposed terms and pledge ledger.
- Three outgoing dispatches per turn across Houses; Envoy Office raises this to
  four, Royal Chancery to five. An ambassador physically stationed at a foreign
  capital grants a separate ten-message allowance with that House.
- Civilian ambassadors travel faster than armies, can be recalled or reassigned,
  and are never combat casualties. Detention, expulsion and explicit execution
  have real diplomatic consequences. Execution requires a confirmation.
- Immediate/recurring resource exchanges, loans with repayment, military access,
  non-aggression and embargoes share the existing evaluator and ratification gate.
- Conquest: control at least 60% of current settlements. Crown Accord: maintain
  alliances/allegiance with a majority of surviving rival houses for three
  resolutions. Losing the player's last settlement ends the campaign.
- Local autosaves after actions and turns; export/import with version and data
  validation. Import and new-campaign replacement are explicit player actions.
- Desktop and touch controls, pinch zoom, keyboard map navigation, compact mobile
  panels, turn chronicle, treaty ledger and an introductory guide.

Start by building a farm or mustering troops at Emberkeep. Three construction or
recruitment orders are available each turn; workshops increase the limit. Armies
receive orders freely and march at turn end. Found towns on owned land or adjacent
neutral frontier tiles, at least four hexes from an existing settlement. Declare
war before invading; alliances grant passage. Armies stranded by peace or expired
access can still withdraw out of the former partner's territory.

## Gemini free-tier integration

**The static game is playable immediately. Live Gemini chat is disabled until a
site operator deploys the included Worker and configures it.** This repository
contains only public connection settings; private keys stay in Cloudflare.
When both connection settings are present, Gemini is enabled automatically on
new sessions, including resumed campaigns. Verification loads when a council
opens; starting a game never sends a model request.

This uses the **Gemini Developer API free tier from Google AI Studio**, not the
consumer Gemini chat website or a consumer chat subscription. A consumer chat
account is not an embeddable game API credential.

The design intentionally does not promise a universal free request allowance.
Google publishes project/model-specific active quotas in AI Studio. In particular,
the pricing page's search-grounding quota is not a general chat-generation quota.
Use a Free Tier project **without billing enabled** if zero paid usage is required.
Local caps cannot turn a paid-tier project into a free-tier project.

1. Create a Gemini API key in [Google AI Studio](https://aistudio.google.com/api-keys).
   Verify the project's tier, model availability and actual RPM/TPM/RPD limits at
   [AI Studio's rate-limit page](https://aistudio.google.com/rate-limit).
2. Create a Cloudflare **Turnstile** widget for `catnmice.com` and any other exact
   hostnames you use. The widget site key is public; its secret stays server-side.
3. Use a Cloudflare Workers account on its Free plan with SQLite Durable Objects.
   From `game/iron-throne/worker`, using a current Wrangler installation:

   ```sh
   npx wrangler secret put GEMINI_API_KEY
   npx wrangler secret put TURNSTILE_SECRET
   npx wrangler deploy
   ```

   Wrangler may require account login. Paste secrets into its interactive prompt,
   never into a source file, URL, commit, browser setting or shell command argument.
4. The deployment config and Worker fallback both use `gemini-3.6-flash`,
   the direct replacement for the retired 3.5 alias. Deploy the updated Worker
   to replace the old `gemini-2.5-flash-lite` runtime setting. The explicit
   `GEMINI_MODEL` in `worker/wrangler.toml` is the deployment source of truth;
   future model changes should update it and `DEFAULT_GEMINI_MODEL` together.
   `keep_vars = true` preserves unrelated dashboard variables.
   Set `ALLOWED_ORIGINS` to the exact production origins, with no paths or
   trailing slash. Keep `DAILY_LIMIT`, `REQUESTS_PER_MINUTE` and
   `CLIENT_PER_MINUTE` below your verified provider allowances. Supplied budgets
   of 20/day, 4/minute globally and 2/minute per IP are conservative application
   defaults, not Google quota claims. A zero daily limit disables upstream calls.
5. Update `game/iron-throne/config.json` with public configuration only:

   ```json
   {
     "diplomacyEndpoint": "https://YOUR-WORKER.YOUR-SUBDOMAIN.workers.dev/diplomacy",
     "turnstileSiteKey": "YOUR-PUBLIC-TURNSTILE-SITE-KEY"
   }
   ```

6. Publish that configuration through the site's normal GitHub workflow. Enter a
   ruler's council chamber, leave **Gemini conversation** enabled, complete Turnstile once to establish a diplomacy session,
   and send an envoy. Verify that the reply is marked Gemini, inspect the proposed
   terms, and ratify one. Check the pledge ledger and next turn's movement.

No private keys are accepted or stored by the browser. Disabling the Gemini checkbox
leaves that answer undelivered, with an explicit Gemini retry. The treaty desk remains available in every mode.

### Diagnose a failed conversation

If an attempted Gemini message cannot be delivered, a **Diagnostics** button
appears beside **Send envoy** in both the compact chat and full council. It opens
the captured failure, including its stage, HTTP status, safe error code, suggested
next step, and separate results for `GEMINI_API_KEY`, `TURNSTILE_SECRET`, and
`BUDGET`. **Copy report** copies that information for troubleshooting; if clipboard
access is blocked, the report stays selectable for manual copying.

Deploy **both the game files and the Worker** for the full breakdown. In particular,
a `/session` 503 with `CONFIG_MISSING` lists each missing runtime setting. Add the
two secrets to the Worker’s runtime Variables and Secrets, and bind `BUDGET` to
`DiplomacyBudget` using the included Wrangler configuration. A successful build
alone does not prove these runtime settings are installed. Session establishment
does not call Gemini, so a failure there cannot establish a Google billing issue.
After a successful session, the report distinguishes Google-reported billing,
key/permission, model and quota failures from the game’s own request allowances.

“Present” means configured, not validated or funded. With an older Worker, blocked
connection or unreadable CORS response, unobservable settings are **Unknown**;
the report does not guess which secret or binding is missing. Reopen the council
to retry verification after fixing configuration. A successful Gemini reply hides
the button. Opening/copying a report never sends a verification/model request or
consumes a dispatch. Reports live only in page memory, contain no secret values,
tokens, IP addresses, message text, campaign data or raw provider error bodies,
and are not included in saves or exports.

### Cost and failure behavior

- Player messages and submitted structured offers may call Gemini. After a turn,
  current Alliance Council openings are queued for background voicing, along with
  at most one optional private dispatch per turn, once verification is ready. Its local text appears immediately;
  failures never block the map. Strategy, combat and rival-to-rival negotiations
  remain deterministic and make no model requests.
- Prompts contain the current message (600 characters), up to twelve recent
  messages, five retrieved memories, a bounded summary, priorities, legal offer
  reasons and a ruler-specific board snapshot. Foreign treasury balances and
  private conversations are excluded. Payloads remain below 22 KB before auth.
  Generated memory candidates and summaries are labelled unverified interpretations;
  they cannot replace board facts or grant resources, trust or completed oaths.
- Replies have a 2,048-token output ceiling and a validated JSON intent schema.
- A single SQLite Durable Object reserves attempts transactionally before each
  upstream call. Concurrent visitors cannot race a KV counter past the global cap.
- Server-derived, hashed IP identity controls short-term per-client limits.
  Turnstile is verified once at `/session`, against the expected hostname and
  action. The Worker issues an HMAC-SHA256 signed, origin/client-bound session.
  It expires after 30 minutes of inactivity and at most eight hours from issuance;
  active requests renew it. A consumed Turnstile token is never reused. Sessions
  live only in page memory, avoiding blocked third-party cookies and keeping
  credentials out of saves, exports and localStorage. Raw IPs are not persisted.
  Session issuance has its own transactional rate limit; obtaining another
  session cannot reset the IP-based model budget.
- Successful exact-context replies are cached for 30 minutes (at most 40 entries).
  Different state, history, memory, model or origin creates a different cache key.
- Failed provider attempts consume budget. Council requests wait through local
  per-minute limits. Provider failures are not retried automatically. No paid
  upgrade, grounding, other provider or model download is performed.
- Actual rate limits activate a shared cooldown. Format, invalid-reply and network
  errors do not impose a browser cooldown on other chats. Waiting Council requests
  remain queued through verification and actual rate limits. Failed requests record missing Gemini replies
  and diagnostics without preventing turns or deals.
- Free-tier chat content may be used to improve Google's products. The council UI
  discloses this while Gemini is enabled. Messages and fictional state go to the
  configured Worker and Gemini for messages, structured offers, current Council openings and at most one private incoming dispatch per turn in that mode. There is no game telemetry.

The proxy limits spending attempts and validates the output shape; the **game
rules are authoritative**. This is a local singleplayer campaign, not a secure
competitive server. Editing one's own save or developer-tools state can cheat
one's own game. A multiplayer/leaderboard version would need server authority.

Official references, checked during implementation:

- [Gemini pricing](https://ai.google.dev/gemini-api/docs/pricing)
- [Gemini rate limits](https://ai.google.dev/gemini-api/docs/rate-limits)
- [Generating content](https://ai.google.dev/api/generate-content)
- [Structured output](https://ai.google.dev/gemini-api/docs/structured-output)
- [SQLite Durable Object storage](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)
- [Durable Objects on the free plan](https://developers.cloudflare.com/durable-objects/platform/pricing/)

## Code and checks

Run the gameplay checks from `game/iron-throne`. The browser checks use a local
server, Playwright and a Chromium installation. The optional long playtest takes
the first scenario index, number of scenarios and turn limit. It stops on victory.

```sh
node --test --test-concurrency=2 tests/*.test.mjs
node tests/gameplay-audio-browser.mjs
node tests/naval-browser.mjs
node tests/court-campaigns.mjs 0 8 100
```

For a multiplayer release, review and deploy the matching root `firestore.rules`
before serving the updated client. The command allowlist adds courier pursuit and
marriage invitation declines. Test the rules and room flow using the demo
emulators in [MULTIPLAYER.md](./MULTIPLAYER.md). Verify the existing Gemini
connection, a private reply and an alliance reply on an allowed hosted origin.
Local provider fixtures exercise response handling without a live API call.

The existing site serves source files directly. Native ES modules and a Canvas 2D
hex renderer fit that setup without a new Phaser/Vite bundle or external CDN.
The simulation, diplomacy, renderer and network adapter are separate modules.

```sh
# Repository root; no dependency installation required for rules/proxy tests.
npm run test:iron-throne
node --experimental-vm-modules --test lobby/tests/lobby-library.test.cjs

# Optional functional browser checks, with Playwright and Chromium installed.
npm run test:iron-throne:browser
```

The browser test accepts `IRON_THRONE_CHROMIUM` for an existing browser binary and
`CODEX_PRIMARY_RUNTIME_NODE_MODULES` for the provided runtime dependencies. It
serves the real source on localhost and exercises desktop, mobile portrait and
mobile landscape. It creates no HTML preview or screenshot artifact.

For local play, serve the repository with any static HTTP server and open
`/game/iron-throne/index.html`. ES modules require HTTP(S), not `file://`.

The included GitHub workflow runs rule/proxy tests and the existing lobby tests.
Provider behavior is tested with mocked HTTP responses, including quota failure,
malformed output, concurrent reservations, caching and privacy boundaries. A live
Gemini/Turnstile/Cloudflare smoke test remains a post-configuration check.

## Boundaries of this playable release

The brief's core turn-based game, strategy AI, menu diplomacy and Gemini adapter
are implemented. Optional fog of war, long-distance supply attrition, WebLLM,
Groq/OpenRouter failovers, telemetry and external art/audio packs are omitted.
Visuals are original procedural canvas/CSS, with no external asset licensing or
runtime downloads. Verified ruler memory compresses locally. Optional model interpretations are collected from the same conversation response, without extra summary calls. Each exchange offers one resource in each direction; recurring shipments and loans have their own obligations. Road-trade revenue still requires connected roads. Territorial deals are
limited to adjacent, unoccupied noncapital settlements/forts; capitals and last
settlements cannot be purchased. General roleplay threats have no hidden power:
only reviewed, ratified supported intents enact resource, treaty or military obligations. Threats and insults can worsen relations, while courteous speech has a small lifetime influence ceiling.

## Map presentation

Terrain and buildings use native canvas artwork cached in a bounded sprite cache.
Six terrain types have deterministic surface textures; production sites, towns,
forts and cities have distinct artwork. Walls, markets, workshops and construction
progress reflect real tile state. Roads, bridges, coastlines and house frontiers
are layered beneath structures. Army formations use cached troop silhouettes, shields, bows, horses, siege engines and House banners while badges retain readable troop counts. Ambassadors have distinct map markers.

Only visible tiles and armies render. Detail reduces at world zoom, display scale
is capped at 2×, and selection pulses stop after 650 ms. Battle events drive two-second clash,
projectile, casualty, retreat and siege effects with at most six active encounters
and 72 particles. A brief result lists actual before/after counts and retreats;
input stays available. Reduced-effects mode and system reduced-motion settings
skip motion. Effects stop when tabs are hidden. There is no continuous idle
animation or external art download. The welcome citadel is a bundled SVG, and existing campaigns migrate automatically.

## Deploying the living diplomacy update

Deploy the updated Worker **and** the static files. The new browser expects the
`/session` endpoint; an older Worker will leave AI replies unavailable until
redeployed. From `game/iron-throne/worker`, run `npx wrangler deploy` through the
existing Cloudflare account. Existing `GEMINI_API_KEY`, `TURNSTILE_SECRET`, origin
allowlist and Durable Object binding remain in use. No Durable Object migration
or Firebase change is needed.

A dedicated signing key can optionally be installed with
`npx wrangler secret put SESSION_SECRET`. Without it, the existing server-only
Turnstile secret signs purpose-separated session credentials. Rotating either
signing source invalidates existing sessions. Never put secrets in config.json.
The public config continues to use the existing `/diplomacy` URL. A Worker root
URL is also normalized automatically by the client.

Gameplay message allowances do not raise the operator's Gemini budget. The
conservative 20/day, 4/minute global and 2/minute per-client defaults remain;
AI replies remain unavailable when those budgets are exhausted; no scripted answer is inserted.

Campaign format is version 3. Version 1/2 imports and the existing browser save key
migrate automatically, retaining the board, existing resources and conversations while defaulting new expansion fields.
New relations, causal history, trade, civilian units, confirmed oaths, proposals,
unread messages and model interpretations survive export/import. Authentication
credentials and transient battle particles are deliberately outside saves.

Session protocol references:
- [Turnstile tokens: single use and server validation](https://developers.cloudflare.com/turnstile/get-started/server-side-validation/)
- [Cloudflare Workers Web Crypto](https://developers.cloudflare.com/workers/runtime-apis/web-crypto/)


## Cloudflare PNG artwork

`asset-manifest.mjs` defines the R2 base URL and all 171 active relative PNG keys (including 41 directional geography overlays). Opening
Iron Thrones loads and decodes the entire manifest before enabling Begin/Resume,
with a progress meter, six concurrent requests, ten seconds per request, and a
45-second startup budget. The lumber camp is attempted first. Missing or stalled
images do not block the campaign: catalog items use bundled SVGs and terrain and
overlays use procedural drawing. Failed remote keys are retried on the next page
opening, so uploading a listed PNG needs no code change.

The page shares decoded images across canvas renderers and retains them for the
session; panning does not start new downloads. Terrain variants are coordinate
stable. Sprites preserve aspect ratio and alpha. Resource and catalog images are
decorative and do not capture input. Titles without supplied PNG keys remain SVG.
Set `globalThis.IRON_THRONES_ART_DEBUG = true` before loading to log successful
requests; failed requests always log their full URL. Change only
`IRON_THRONES_ASSET_BASE` to move the bucket to a custom domain.

Checks: `node --test game/iron-throne/tests/art.test.mjs` and, with Playwright and
Chromium installed, `node game/iron-throne/tests/art-browser.mjs`. The browser
check mocks PNG availability, including a missing file, on desktop and mobile.


### Repeated `GEMINI_MODEL` / Google 404 after a deployment

A Google 404 on `/diplomacy` means Google could not serve the selected model.
The game reaching this step already reached the Worker and its budget binding.
The old Wrangler file explicitly pinned `gemini-2.5-flash-lite`; redeploying that
file could overwrite a working dashboard model selection. The current config
and code fallback both use `gemini-3.6-flash`.
The diagnostics now report the
normalized model ID and whether it came from the runtime setting or the default.
The last expansion changed the diplomacy prompt/schema, not the selected model;
that does not prove which model the live Worker was using during an old failure.

Deploy the updated Worker to apply `GEMINI_MODEL=gemini-3.6-flash`. For an
immediate dashboard correction, set that same value under the Worker's runtime
Variables and Secrets and choose Deploy. If availability still fails, set
`GEMINI_API_KEY` in a local environment
using the same project key as the Worker and run from the repository root:

```sh
node game/iron-throne/worker/check-models.mjs
```

This calls Google's paginated model-list endpoint, filters for `generateContent`,
and prints IDs only. It never calls generation, changes the Worker, or prints
keys/provider error bodies. Select a compatible text model with an available
free tier in your project, update runtime `GEMINI_MODEL`, and deploy the Worker.
Do not paste API keys into chat or commit them. One normal in-game message after
the cooldown confirms actual generation; metadata alone does not verify quota,
billing, or response-schema compatibility. Model names with surrounding spaces
or Google's `models/` prefix are normalized. Invalid IDs fail before an upstream
request. There is no automatic retry or switch to another model/provider.


### Map artwork visibility

Ready terrain PNGs replace procedural ground; troop sprites replace procedural
formations, and construction-stage sprites replace procedural scaffolding.
Fallbacks run only when the corresponding image is unavailable. Road sprites
also replace their procedural road strokes. Army badges, ownership boundaries,
selection indicators and construction progress meters remain gameplay UI.

Constructed buildings, settlement improvements, roads, bridges, construction
stages and troops have an alpha-shaped faction-color contour with a thin dark
outer edge. The original artwork is drawn once over the contour. This follows
transparent PNG silhouettes instead of outlining their rectangular bounds.
Opaque-background assets must have transparent backgrounds for that effect.
Contours use canvas compositing without pixel readback, so remote R2 sprites
need no additional CORS headers. Small display-sized outline surfaces are cached
with a 192-entry limit; faction changes invalidate the color variant, and zoom
and display-density buckets keep the edge readable without rebuilding each frame.

### Gemini 3.6 reply speed and invalid replies

Gemini 3.6 Flash requests use `thinkingConfig.thinkingLevel = MINIMAL` and a
2,048-token output cap (previously 700). Google counts thinking tokens toward
that cap. The cap is a maximum, not a requested reply length. Sampling overrides
are omitted as recommended for Gemini 3.6. The 1,600-character visible-reply
limit and strict intent validation remain enforced.

An HTTP 200 from Google followed by `GEMINI_RESPONSE_INVALID` is a reply validation
failure, not proof of rate limiting. Diagnostics distinguish an output-limit stop,
other incomplete generation, empty reply, malformed JSON, invalid reply text, invalid intent terms, and invalid conversation metadata. Categories are fixed; diagnostics never include generated text or terms.
Truncated responses get `GEMINI_RESPONSE_TRUNCATED`. Neither partial replies nor
invalid intents are accepted. These reply failures use a five-second manual retry
wait; there is no automatic extra request. Per-minute local limits now return the
actual seconds until their next window instead of an extra fixed minute. Genuine
Google quota errors retain their existing cooldown, and request allowances remain
2/client/minute, 4 globally/minute and 20/day unless explicitly configured otherwise.

Deploy both the Worker and game files for the shorter retry wait: older game code
imposes a minimum 30-second wait even when the Worker asks for less. Live Gemini
latency depends on Google; mocked regression tests do not measure production speed.

## Connected rivers and coastlines

The map now derives six-bit edge masks in clockwise E, SE, SW, W, NW, NE order.
`geography.mjs` derives reciprocal river links and coast masks from actual neighboring
terrain. Missing board neighbors count as the surrounding ocean. All land types
receive shores when they face water, even if they are not labeled `coast`.
Coast terrain uses adjacent mainland textures, with mountain neighbors mapped to
foothills. Terrain underfill removes the transparent gaps around photographic hexes.

`geography-art.mjs` draws transparent overlays at exact shared edge coordinates.
Straight channels, both bend angles, all fork/junction masks, springs, and flared
mouths share the same port width. Coast curves include single shores, corners,
disjoint inlets, peninsulas and islands, with beach and rocky cliff treatments.
Shared endpoints and endpoint tangents keep shore curves continuous across tiles.
The bounded 256-sprite cache draws before roads, bridges, buildings and units.
Topology is cached and invalidates on actual geography changes, including imports.

The graphics are delivered separately in `Iron_Thrones_Cloudflare_Geography.zip`:
41 transparent 1024×1024 PNG overlays. Extract the ZIP and upload the `geography`
folder at the root of the existing R2 bucket, preserving filenames. For example:
`https://pub-47f679f65f034fbda4c4b2ee31b3818a.r2.dev/geography/coast_beach_01.png`.
Do not upload the ZIP itself as an image. Reload the game after uploading.

`geography-assets.mjs` is the shared catalog for the ZIP paths and image selection.
The map loads Cloudflare images, rotates canonical masks in 60-degree steps and
composites shore, river and mouth layers. If any required layer is unavailable,
the entire tile overlay uses its connection-preserving native fallback. Uploaded
PNGs are preferred as soon as the full set is decoded; no mixed partial rivers.
Images are deliberately not committed to the PR. The code includes the original
vector drawing definitions and an SVG export script for reproducible PNG packaging:


```sh
node game/iron-throne/assets/generate-geography.mjs /absolute/output-directory
node --test game/iron-throne/tests/geography.test.mjs
```

Hexadecimal filenames encode canonical six-bit masks; `canonicalMask()` supplies
the clockwise rotation needed to reproduce any of the 64 configurations. The mouth
overlay opens toward E and rotates to any sea edge; it composes with ordinary
river assets so junctions also support sea mouths. The retired coast PNGs
and three river PNGs are no longer selected or included in the startup preload.

Existing saves are not rewritten. Their river booleans define the original graph.
One outlet per connected component prefers adjacent sea; a bounded search can
extend through at most two unoccupied coastal land tiles to repair the old
one-tile gap. The remaining endpoints are explicit springs/pools. Legacy data
contains no elevation: equal-length outlet routes use a stable southern preference.
This is a visual topology system, not a drainage/elevation simulation; river
crossing costs, resources and terrain remain unchanged.


## Alliance councils and current diplomacy

Active allies can meet in a shared Alliance Council. Its bounded transcript has
an immutable audience; changing the coalition starts a separate conversation.
Rulers use directional relationships, shared observations and their own coarse
concerns to disagree, ask for assurances, or suggest existing Treaty Desk terms.
One council message consumes one shared dispatch. The game client sends one
Gemini request per AI leader, in sequence, with earlier replies in the next
leader's history. Human participants receive no generated voice. This uses more
provider requests than the previous combined response; existing budgets still apply.
Local responses use the same rules when Gemini is
unavailable. Human rulers are never voiced by the model.

An explicit request for a proposal can grant one continuation for that ruler,
conversation, subject, target and turn. Reviewing those terms requires no extra
envoy; it does not replenish itself or ratify anything. Private conversations use
the same rule. AI council openings have a per-turn ceiling and topic cooldowns.
Particularly successful expired alliances may invite renewal through normal terms.

Every dialogue entry sent to Gemini includes its turn. The current turn and the
previous two turns are active conversation; older speech is historical memory.
AI-initiated dispatches include a current reason and a `NEW DISPATCH · TURN N`
divider. Border events identify both the army owner and territory owner.
Relationship changes remain separate system notices. Old undated messages are
historical, never assumed to have just been spoken.

Wars keep a small opening baseline of settlements, army strength and capital.
Desperation is derived from material losses, observed enemy pressure, capital
condition, defeats and available allied relief. It affects survival priorities,
peace proposals and qualitative dialogue without exposing a numerical meter.
Wartime vassalage requires catastrophic material collapse and decisive military
superiority, then a separate willingness check. Fear or persuasive language alone
cannot bypass this gate. Ratifying eligible capitulation ends the war and creates
vassalage together. Legacy wars infer only losses supported by recorded history.

Council commands follow the existing authenticated multiplayer path. Council
transcripts and facts are projected only to their participants; private chats,
spy reports, hidden force totals and private pledges are excluded from group
model context. Existing schema-3 saves remain supported.

Deploy the updated game files, Gemini Worker, and Firestore rules together.
No additional endpoint, model session, artwork or conversation backend is needed.
Focused checks:

```sh
node --test game/iron-throne/tests/alliance-council.test.mjs game/iron-throne/tests/conversation-context.test.mjs game/iron-throne/tests/war-desperation.test.mjs
node game/iron-throne/tests/alliance-council-browser.mjs
```

The browser check requires Playwright with Chromium; `IRON_THRONE_CHROMIUM` can
select an existing binary. It exercises desktop and mobile without producing
previews or screenshots.

## Living commands and online House turns

Campaign creation now includes Easy, Medium, Hard and Insane AI difficulty.
Portraits preload and decode with the shared artwork cache and stable fallbacks.
Ruler follow-ups retain unresolved terms, state useful objections and report
verified campaign progress.

Rare city generals can lead approved campaigns, retain detachments and converse
through the existing Gemini session without spending envoys. Your Vassals shows
persistent commands and event-based Fealty. Online campaigns now use one active
House at a time, with economy effects once per complete round.

See [COMMANDS.md](COMMANDS.md) for rules, costs, privacy and verification,
[STRATEGY.md](STRATEGY.md) for difficulty, and [MULTIPLAYER.md](MULTIPLAYER.md) for
activation authority and migration.

## Naval and river expansion

See [NAVAL.md](NAVAL.md) for Shipyards, three vessel classes, transport capacity,
river navigation, amphibious landings, Fishing Docks, naval AI, new maps and
multiplayer/save integration.

### Alliance Council response sequences and diagnostics

The progressive Council update changes the static game and multiplayer command
allowlist only. Deploy the updated game files and `firestore.rules` for online
campaigns. **No Cloudflare Worker redeploy, configuration change, contract change,
or timeout adjustment is needed for this update.**

Previously, `sendCouncil()` requested rulers sequentially but returned one combined
set. The game appended that set only after the last ruler finished, leaving earlier
answers invisible while later requests were running. Formal voices were kept on
proposal rows instead of entering the shared transcript.

Now `DiplomacyClient.sendCouncilSpeaker()` owns one ruler and one independent
`/diplomacy` request. Game-side `runCouncilSequence()` marks the next House as
considering, requests its reply, commits it to authoritative council history,
saves and renders it, then pauses `COUNCIL_RESPONSE_GAP_MS` (750 ms) before the
next House. Reduced-effects mode removes the pause; there is none after the final
answer. The next request is rebuilt from current bounded council history and
marks only that ruler as eligible to speak. There is no conversation-wide timer.
Existing per-request transport deadlines remain unchanged.

A stable player-message anchor replaces the old transcript-sequence equality
check. Per-House completion records make replayed commits idempotent. Online
campaigns use `councilBegin`, `councilConsider`, `councilCommit`, and
`councilFinalize`, waiting for each authoritative state version before the next
step. Campaign/turn/coalition/anchor changes cancel remaining speakers while
preserving committed replies. Restoring a local save closes interrupted normal
sequences instead of replaying paid requests. Closing the Council panel does not
cancel a running conversation. The same Council cannot start a conflicting chat
or formal request while its current sequence is pending.

Formal requests use the same pacing. `formalConsider` publishes the current House,
then deterministic game logic resolves and applies its decision **before** Gemini
voices it. Accepted commitments never depend on model prose. One latest live card
in the transcript shows Waiting, Considering, Accepted (✓), Declined (✕),
Counteroffer or Alternative Support (◐), and invalid/circumstances changed (⚠),
with text labels. Each completed voice is appended once to council history with
its `formalProposalId`, so later rulers hear earlier answers. Contradictory voice
text is withheld; it never becomes a scripted ruler answer. Private conversations remain independent
of the Council queue.

All AI dialogue is Gemini-only: councils, formal proposals, private rulers, and
generals. A Gemini timeout, invalid reply, or failed verification records an
undelivered answer and its safe diagnostic, then the Council proceeds to the next
House. It does not generate or insert local speech. Existing scripted event facts
can inform a model request but remain hidden as AI dialogue until Gemini voices
them. Successful private/general replies retain their provider source.

Failed paid generations are never automatically retried. **Retry Gemini** reopens
only failed Council speakers at their original anchor, preserving delivered
answers and spending no additional envoy. Formal voice retries preserve the
already-authoritative decision; private message retries preserve the original
paid player message. Saved formal decisions with interrupted voices are marked
undelivered rather than silently requesting Gemini again. Later successes do not
erase earlier diagnostics. Initial verification and actual `Retry-After` allowance
resets still wait; a fresh verification can restore Gemini after an explicit
verification failure. Provider outages, billing, quota, and upstream timeouts can
still prevent delivery, and are shown honestly instead of replaced with fiction.

Automatic Council dispatches are also voiced and committed one entry at a time.
They keep their original event/message anchors, spend no player dispatches, and
execute no commitments. Failed automatic voices remain undelivered and are not silently retried.
Private ruler chats, formal offers, dispatches, and generals use independent request paths.

Validation: `npm run test:iron-throne` covers state, client, formal decisions,
multiplayer replay, cancellation, and unchanged Worker contracts. Run
`npm run test:iron-throne:council-browser` for delayed-response, timeout-isolation,
private-chat independence, explicit Gemini retries, and live formal tracker checks on desktop and mobile.
The existing `alliance-council-browser.mjs`, `formal-proposal-browser.mjs`, and
`council-diagnostics-browser.mjs` cover the related flows. Browser tests are
functional checks with mocked provider calls; they create no previews or images.

The October 1 recovery restores the private-chat provider schema from commit
`66ff3a2` (the main branch immediately before PR #1653). The regression test checks
its exact JSON fingerprint. Council and general schemas also drop the later text
constraints; current speaker filtering and existing game validation remain.
The Worker does not queue leaders. Model selection, thinking configuration,
2,048-token output limit, secrets, Turnstile, bindings and budget settings are
unchanged. Current gameplay and deterministic treaty validation remain intact.
The restored provider schema describes single-resource proposals, as it did
before the regression; the game's multi-item Offer / Request controls and
validation still support resource packages.

The actual historical changes were:

- PR #1653 (September 30): a shared client queue for private, general and Council
  requests, plus Worker Council prompting and allowance changes.
- PR #1655: a new structured-reply contract; PR #1657 changed Council schema
  handling, and PR #1658 replaced that with `openapi-flat-v1`.
- The 5-second invalid-reply and 60-second request/network waits already existed
  before #1653. Sharing the client spread those waits across conversation types.

Google HTTP 400 is a rejected request. Google 200 with
`GEMINI_RESPONSE_INVALID` means generation returned but validation failed.
Neither failure demonstrates excessive concurrent calls, and waiting cannot
repair its format. Raw provider error text is never exposed.

Release the game files and deploy the checked-in Worker restoration using the
existing Cloudflare account and secrets (`npx wrangler deploy` from
`game/iron-throne/worker`). A game-only release cannot restore the already-deployed
provider schema. Failure reports identify this version as
`Worker request format: pre-council-queue-v1`. Do not change the model or increase
budgets as part of this recovery. Merging the PR does not deploy Cloudflare.
A live authenticated private reply and multi-leader Council exchange must still
be checked after release; controlled-response tests cannot prove Google accepts
a request for the production project.

`CLIENT_PER_MINUTE` now supports values through 60, matching the existing shared
per-minute ceiling, so the configured value of 50 is honored. Lower configured
limits remain enforced. These are local safety budgets, not Google quota grants.
Check the actual project's Google allowance when choosing deployment values.

Targeted checks:

```sh
node --test game/iron-throne/tests/diplomacy-queue.test.mjs game/iron-throne/tests/alliance-council.test.mjs game/iron-throne/tests/network.test.mjs game/iron-throne/tests/diagnostics.test.mjs game/iron-throne/tests/session.test.mjs
node game/iron-throne/tests/council-diagnostics-browser.mjs
```

Food, regional scarcity, desert assets and multi-resource trade rules are documented in [ECONOMY_TRADE.md](ECONOMY_TRADE.md).


### Conquest reactions and sworn vassals

Border movement compares observed army positions against the same current border.
Capturing a settlement and moving its frontier cannot by itself count as a retreat.
A defeated ruler receives a military-loss dispatch naming the captured settlement
and capital status. Lost sightings produce an uncertain border report; a confirmed
movement away still produces a withdrawal. Saved position observations remain
private to the observing court, and older saves without them are supported.

Permitted armies fighting or holding a recent captured settlement in a shared war
are treated as cooperating. An ally's capture from a common enemy does not itself
raise border alarm. Other threatening armies and unrelated conquests remain relevant.

Directed vassalage immediately changes the AI ruler's posture to Sworn Vassal.
The liege's permitted forces do not trigger ordinary border demands. Dialogue owes
respectful service despite unresolved feelings. AI vassals provide an accurate full
muster to their own liege, including unseen armies, without revealing locations or
orders. Other courts and human vassals' private forces are excluded. Existing commands
continue to require actual orders, lawful access, readiness and truthful progress;
the existing grave-mistreatment warning and rebellion rules still apply.

### Gemini reply contract alignment

The Worker supplies separate intent branches for ordinary agreements, package trades,
marriages, and player promises. Only the matching fields are offered, trade item lists
must contain at least one item, and text fields carry the engine's length bounds.
At the model boundary, null optional fields and empty irrelevant item lists mean no
term and are omitted before strict validation. Meaningful invalid fields, empty trade
packages, invalid amounts and incompatible terms remain rejected. Player/menu intent
validation stays strict, and no failure triggers a second paid request automatically.

Alliance Council schemas list only the current eligible AI speakers. Their optional
terms use the same normalization and strict validation; valid Gemini replies retain
that source in offline and online council history. Provider, session and quota failures
withhold the AI answer and show the actual Diagnostics reason.

Deploy the updated game files and redeploy the Cloudflare Worker to activate these
changes. A GitHub merge alone does not update the Worker. Mocked regressions cover
provider HTTP 200 replies; they do not call Google or validate a production key.

### Recurring Google 503s and unanswered counteroffers

`GEMINI_UNAVAILABLE` with Google HTTP 503 identifies an upstream failure; the
report alone cannot establish why Google rejected that generation. The client
now reports conversation type, game-context/world/history byte counts, history
entry count, elapsed request time, and the Worker's retry time. These are bounded
measurements only, with no message contents or credentials. Byte counts describe
the game-to-Worker JSON, excluding the Worker's system instructions and response
schema; they are not token counts.

The client honors `Retry-After` (or the existing JSON `retryAfter`) for that exact
failed message. It does not put later council speakers or unrelated conversations
behind a new global cooldown, and it does not automatically retry paid generation.
Opening Diagnostics still sends no AI request. **Test Gemini connection** sends
one explicitly requested, minimal request through the existing Worker and session,
using the same conversation mode without campaign history or world state. Its
result is appended to the copyable diagnostic report; generated test dialogue is
never returned to game chat, saved, or used to apply actions. A 503 on this test
reproduces the failure without large campaign context. A successful test does not
prove the original context caused the earlier failure. Real provider availability
must still be checked in the deployed browser; automated tests mock Gemini.

Counteroffers and alternative support show their exact terms with **Accept**,
**Decline**, and **Modify / New Offer**. Reopening a saved council refreshes these
controls immediately. Older unanswered offers remain accessible below the latest
live tracker. Modify preserves every resource row on both sides, sends a new
proposal to the offering House, and closes the original terms only after successful
submission. Cancelling or failing submission leaves the original offer open;
acceptance still revalidates resources and applies once through the existing
multiplayer command path. Active unanswered offers are protected from history
pruning until answered or expired.

No Worker files, request schema, model settings, or timeout constants change for
this update. Publish the static game update; no Worker redeploy is required.

```sh
npm run test:iron-throne:counteroffers-browser
npm run test:iron-throne:connection-browser
```

### Ask another faction to make peace

Both private ruler chats and Alliance Councils now include **Offer / Request →
Make peace with a faction**. Select the faction to make peace with, the rulers
being asked, and a 2–20 turn peace treaty duration. The target cannot also be a
requested ruler. Accepted requests end only that ruler's war with the target and
create a peace treaty between them; the mediator's wars stay unchanged. These
requests transfer no resources.

You can also type, for example, “Wintermere, please make peace with House Sunspire
for eight turns.” This creates an interpreted draft with **Ratify & Send**,
**Modify**, and **Dismiss**. Council requests naming a recipient before the peace
request address that recipient; an unaddressed request addresses the other council
members except the target. Conditional or negated statements and promises to make
peace yourself do not create a mediated peace draft. **Promise not to attack** and
ordinary bilateral **Peace treaty** remain separate actions.

Both warring AI courts evaluate the exact peace terms under the existing peace
rules. Either can decline; a payment counter is never accepted implicitly.
Existing offensive pledges or coordinated operations can prevent peace. Already
peaceful or fallen targets are revalidated when the request resolves. A requested
human ruler must explicitly accept using the existing multiplayer proposal flow;
a human-controlled third-party target requires direct negotiation, so another
player cannot consent for them.

Gemini voices the recorded outcome through the existing formal-decision context.
Failure to generate speech produces no scripted/local AI reply. The game-side
peace request uses the existing `PEACE` intent and `targetId`. That request
uses the existing Worker and provider configuration. See [Code and checks](#code-and-checks)
for the rules update needed by the other court actions.

Validation: `node --test game/iron-throne/tests/faction-peace.test.mjs` covers
private/council acceptance, refusal by either faction, draft ratification, target
validation, active commitments, save/reload, Gemini context compatibility, and
human consent. `npm run test:iron-throne:peace-browser` checks both chat entry
paths, target/recipient selection, and persistence on desktop and mobile without
screenshots or previews.

### Roomier council conversations

Private Council Chambers and Alliance Councils keep their extra tools inside one
**Offer / Request** menu beside Send. The menu includes formal proposals, treaty
and promise controls, conversation shortcuts, individual council terms, map
attachments, Gemini settings, retries, diagnostics, and connection/privacy details
where applicable. Existing proposal accept/decline/modify controls remain attached
to the messages they answer. Opening a menu never submits a proposal or a message.

The message composer is one line when unfocused. Clicking or tabbing into it
expands it; leaving it collapses it while keeping the entire draft. Opening an
Alliance Council focuses its history, so it does not immediately open a mobile
keyboard. Escape collapses a focused composer or closes the options menu before
closing the conversation. Treaty drawers return keyboard focus to the visible
Offer / Request trigger.

Smaller headers and participant strips leave more room for history. A short
Gemini status line replaces persistent setup/privacy paragraphs. Cloudflare's
[interaction-only widget appearance](https://developers.cloudflare.com/turnstile/get-started/client-side-rendering/widget-configurations/)
keeps routine verification unobtrusive while displaying a challenge when human
interaction is required. The existing shared widget, session, verification
callbacks, and Gemini-only dialogue flow are retained. No Worker redeploy or
request/response schema changes are needed.

`npm run test:iron-throne:chat-workspace-browser` checks desktop, phone, and short
viewport layouts, visible verification, menu actions, draft preservation, focus,
scroll position, and real send handlers using a mocked provider. Existing browser
suites open the menu before exercising moved controls. No HTML previews or
screenshots are generated.
