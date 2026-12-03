# Flag Capture: Riftbound

Riftbound is a real-time tactics game at `/game/Flag.html`. Choose a faction, draft an army and fight on a floating chessboard above the forest. Play against the AI, share one screen with a friend or explore five solo campaign missions. Both sides act after the opening countdown. Pause to inspect the board.

## Gameplay previews

Battles start on a flat overhead board with square tiles. An optional angled view is available in the battle menu. Both views use the same legal moves and targeting.

![Choir gifts crossing the floating board](previews/Choir-Links.webp)

The arrows show which way a gift travels. Solid coral adds attack damage, dashed mint shortens recovery, and dotted blue renews wards. Follow a chain through another singer or a beacon to extend its reach.

| Faction | Gameplay capture | Animation |
| --- | --- | --- |
| Lumen Brood | [Spore Hatchery](previews/Brood-Hatchery.webp) | [Watch a Glowgrub hatch](previews/Brood-Hatchery-motion.webp) |
| Crooked Carnival | [Time Bomb](previews/Carnival-Bomb.webp) | [Watch the fuse and blast](previews/Carnival-Bomb-motion.webp) |
| Aureate Choir | [Choir Beacon](previews/Choir-Beacon.webp) | [Watch the relay and Concordance](previews/Choir-Beacon-motion.webp) |

[View the mobile layout](previews/Mobile.webp). These clips use frames captured in the game, with pauses and shortened gaps for readability. See the [paired balance study](BALANCE.md) for results by matchup, mode and roster.

## Factions

| Faction | Identity | Army passive |
| --- | --- | --- |
| Lumen Brood (`bloom`) | Bioluminescent aliens with living armor and strange symbiotic powers. | Recover 1 HP in a grove every six seconds and 2 HP on capture. Hits from a grove bypass one point of ward protection. Brace keeps its full strength. |
| Crooked Carnival (`chaos`) | Surreal Chaos beasts that bend bodies and battlefield positions. | Basic attacks gain 1 damage when the attacker is injured and another 1 against summoned creatures. Both bonuses can apply to the same hit. |
| Aureate Choir (`choir`) | Angelic beings of ivory, gold, wings, and celestial geometry. | Connected singers share attack, recovery and protection according to role. A straight three-troop formation also refreshes a 2-point ward. |

Each faction has seven main troop choices and fourteen spells. In single-player battles, the command dock stays directly below the board, with every special visible as a drawn icon alongside its name and cooldown. Buy your starting warband, choose Arrange troops, then position it on the actual seeded battlefield before starting the countdown. This flow applies to every mode and campaign mission.

The battle view keeps the board, command bars, and a menu button visible. The selected creature's health bar appears beside its name, so its condition stays visible during commands. Open the menu when you want creature details, the battle journal, settings, or help. Reinforcement Clash also offers recruitment there. Creature details explain health, movement identity, attack range, faction doctrine, and ability rules; they are optional during play.

Pieces travel in straight lines within their movement allowance. Commanders, guardians and shapers can use all eight directions. Brutes, rangers and summoned pieces follow ranks and files. Mystics slide diagonally or take a single orthogonal step. Scouts can jump in an L or make a shorter straight move. Attacks remain separate commands, and the selected objective determines victory.

Each army also moves differently.

| Army | Movement identity |
| --- | --- |
| Lumen Brood | Starting a move in a grove grants one extra tile of movement. Groves become both healing stations and launch points. |
| Crooked Carnival | Blinkmutt scouts and Rift Jackal rangers phase through enemy-occupied cells, but finish on empty ground. Friendly Rift Ink lets other troops phase through foes and grants +1 movement when starting there. |
| Aureate Choir | Commanders, scouts, mystics, rangers, and shapers fly over obstacles and troops. They may land on water, but never on rocks or occupied cells. Brutes and guardians remain grounded. |

## How each faction combines spells

### Lumen Brood · Living Garden

Connect allies, groves and friendly mycelium edge to edge. A connected group needs at least one fertile tile to become a garden. Enemy occupation cuts a path. After a cast, every other non-summoned ally in the caster's garden recovers 1 HP, including allies connected by that cast. Glowgrubs can carry the connection and receive direct healing, but skip this extra point. Bloomcall and Rootguard can reach across the entire garden.

Try planting Seedgrove between separated troops, then cast Bloomcall from safety. Sporeburst reaches farther when its target stands on fertile ground. Glowgrubs grow groves both on arrival and when defeated.

### Crooked Carnival · Chain Reaction

A curse adds 1 damage to the next hit and disappears. Against a warded target or a summoned creature, the bonus is 2 instead. A hit that breaks a curse also strips 1 ward before absorption unless the hit is a chain spark. When a Carnival hit breaks a curse, a spark jumps to the nearest other foe within two tiles. The spark deals 1 damage. If that foe was already cursed, the spark breaks its curse and jumps again. Otherwise it curses the survivor and stops. A chain can jump three times and never revisits a victim. Equal distances resolve by row, then column.

Try marking a cluster with Laughing Hex, then trigger it with Sideways Bite. A bite against a cursed target returns the scout to its starting tile. Curtain Collapse consumes a whole edge-connected patch of friendly ink and cinders, striking each enemy on or beside it once before any chain damage. Pocket Maws burst on death.

### Aureate Choir · Chorus

Connect singers and beacons along clear rows and columns, up to three tiles per link. Rocks and intervening water break a line. A chain can turn at any singer or beacon. Each source shares its gift with every other piece in the connected group. Different gifts combine. Multiple sources of the same gift count once.

| Source | Gift to connected allies |
| --- | --- |
| Mystic or ranger | +1 basic attack damage, even without a ward |
| Commander, scout or shaper | 15% shorter piece recovery, rounded to the nearest tenth when acting. Spell recharge stays unchanged. |
| Brute, guardian, Bell Mote or Choir Beacon | Refresh a 1-point ward every six seconds |

Judgment Ray and Sunlance gain 1 damage per distinct incoming gift, up to 3, without consuming wards. Sanctuary and Concordance can reach connected allies beyond their usual radius. A straight procession of three still provides extra defense. Cut a key link to deny the next attack or place a beacon to bridge two groups.

## Deployable pieces

Each brute can place one kind of device on ground within three tiles. Only one device fits per tile. Devices remain active after their creator falls. Hatcheries and Choir Beacons need an empty square and disappear when an enemy occupies it. They pulse immediately, then every four seconds before expiry. Ranks II and III each add another pulse.

- **Spore Hatchery** produces a Glowgrub on the nest or an adjacent open tile. A crowded nest skips that pulse. Brood summons can raise the living army to 12.
- **Choir Beacon** clears curses and refreshes a two-point ward within two tiles. It relays links and supplies the ward gift. In Zone Control it adds 1 influence to every objective within two tiles, even without a nearby allied troop. Destroy it by occupying its square. In other modes a deployed Choir Beacon cannot claim a flag.
- **Time Bomb** can be planted beneath a foe. Move out of its marked cross before the three-second fuse ends. The explosion damages enemies and curses survivors. Walking onto the bomb does not defuse it.

## Troops and spells

The first timer gives the base recovery of that piece after casting, before any Choir recovery bonus. The second timer applies only to that spell. A piece advances to rank II after two casts and rank III after four. Its live command descriptions show the current values.

| Faction | Troop | Role | Rank I abilities |
| --- | --- | --- | --- |
| Lumen Brood | Prism Matriarch | leader | **Bloomcall** (6s recovery, 10s recharge) Restore 3 HP to yourself and allies within 2 tiles. Also reaches every ally in your Living Garden. **Seedgrove** (3s recovery, 8s recharge) Plant a living grove on an empty ground tile within 3. Also plant the four neighboring ground tiles to bridge gardens. **Broodlings** (10s recovery, 12s recharge) Summon up to 2 tiny Glowgrubs on empty ground within 2 and an adjacent tile. Army limit 12. Glowgrubs plant groves when summoned and when they fall. Each summon has 3 HP. |
| Lumen Brood | Skitterglow | scout | **Sporehop** (3s recovery, 8s recharge) Blink to an empty tile within 4; leave a healing grove behind. The landing also becomes a grove. |
| Lumen Brood | Reefback Grazer | brute | **Gravity Belch** (5s recovery, 10s recharge) Deal 2 damage, pull a foe one tile closer, and root it for 2.5 seconds. Plant a grove beneath the pulled enemy on land. **Spore Hatchery** (8s recovery, 12s recharge) Plant an empty nest within 3 for 12 seconds. Hatch a 3 HP Glowgrub immediately and every 4s on or beside it. Enemy occupation destroys it. Army limit 12. |
| Lumen Brood | Lantern Polyp | mystic | **Sporeburst** (6s recovery, 10s recharge) Deal 3 damage to enemies within 1 tile of the target. On a garden target, the burst reaches two tiles instead of one. **Nectar Mote** (3s recovery, 8s recharge) Restore 2 HP to an ally within 3 tiles. Also cleanse roots and plant a grove beneath the recipient. |
| Lumen Brood | Mossplate Bulwark | guardian | **Rootguard** (5s recovery, 10s recharge) Refresh a 2-point ward on yourself and adjacent allies. Plant a grove beneath yourself and extend the ward to your entire garden. **Briar Circle** (5s recovery, 10s recharge) Grow a thornfield within 2 for 12 seconds. Ground enemies take 1 damage every 3 seconds. Immediately root grounded enemies in the patch for 2s. |
| Lumen Brood | Thornskate | ranger | **Pinning Quill** (4s recovery, 8s recharge) Hit a foe within 3 for 2 damage and root it for 2.5 seconds. On a garden target, also root its adjacent allies for 2.5s. **Pollen Skate** (5s recovery, 10s recharge) Hop to empty ground within 3, leaving 12-second mycelium at both ends. Both sites can carry Living Garden healing. |
| Lumen Brood | Mycelium Weaver | shaper | **Living Carpet** (5s recovery, 10s recharge) Grow mycelium within 3 for 12 seconds. Allies heal 1 every 3 seconds; enemy ground steps cost 2 movement. Each cell connects your Living Garden. **Germinate** (4s recovery, 10s recharge) Heal an ally within 3 for 3 HP. On friendly mycelium, also refresh another ally’s troop recovery. An ally in a grove also gains a 2-point ward. |
| Crooked Carnival | Mawring Maestro | leader | **Wrong Note** (7s recovery, 10s recharge) Deal 2 damage and root every enemy within 2 tiles for 2.5 seconds. Curse every survivor. **Laughing Hex** (3s recovery, 8s recharge) Curse a foe within 3 tiles. The next hit breaks the curse. Also curse enemies adjacent to the target. |
| Crooked Carnival | Blinkmutt | scout | **Sideways Bite** (4s recovery, 8s recharge) Warp beside a foe within 3 tiles and bite for 3 damage. Biting a cursed foe snaps you back to your starting tile. |
| Crooked Carnival | Mobius Ram | brute | **Foldhorn** (6s recovery, 10s recharge) Mark a foe’s square up to 3 tiles along a row or column. After 3 seconds, strike for 4 and push one tile. A blocked push deals +1. Brace to resist the push, dodge, or root or displace the Ram. The impact curses enemies adjacent to the marked square. **Time Bomb** (5s recovery, 10s recharge) Plant on ground within 3, even under a foe. After 3 seconds deal 4 damage on and beside it. Curse surviving enemies. Allies are safe. |
| Crooked Carnival | Teacup Oracle | mystic | **Bad Omen** (4s recovery, 8s recharge) Deal 2 damage to a foe within 3. The next hit breaks the curse. A broken curse can jump before the new curse lands. **Crooked Swap** (5s recovery, 10s recharge) Swap places with a foe within 3 tiles. Both landing tiles must suit their movement. Curse the displaced foe after landing. **Pocket Maws** (10s recovery, 12s recharge) Summon up to 2 tiny Pocket Maws on empty ground within 2 and an adjacent tile. Army limit 8. On death a Maw deals 1 to adjacent foes and curses survivors. Each summon has 3 HP. |
| Crooked Carnival | Grinlock Bastion | guardian | **Snare Parade** (5s recovery, 10s recharge) Curse adjacent foes and root them for 1 second. Already cursed foes take 2 damage first, triggering a chain. **Cinder Confetti** (5s recovery, 10s recharge) Scatter cinders within 2 for 10 seconds. Enemies take 1 damage on arrival and every 3 seconds. Each burn can trigger Chain Reaction. |
| Crooked Carnival | Rift Jackal | ranger | **Crosscut** (5s recovery, 10s recharge) Strike a foe within 2 for 3 damage; deal +1 if an ally stands directly opposite you across that foe. A flanked survivor is cursed again. **Riftstep** (5s recovery, 10s recharge) Hop to empty ground within 3, leaving 12-second rifts at both ends. Enemies stepping onto either end become cursed. |
| Crooked Carnival | Inkmaw Jester | shaper | **Rift Ink** (5s recovery, 10s recharge) Paint a rift within 3 for 12 seconds. Allies starting there phase through foes and move +1; enemies are cursed on arrival and every 3 seconds. Set up chains by painting under clustered enemies. **Curtain Collapse** (7s recovery, 10s recharge) Burn the whole connected patch of friendly rifts and cinders. Deal 2 damage on the patch and its adjacent tiles, once per enemy. |
| Aureate Choir | Halo Architect | leader | **Concordance** (8s recovery, 10s recharge) Refresh the troop recovery of other allies within 2 and grant a 1-point ward. Also reaches your entire Chorus. **Starstep** (5s recovery, 10s recharge) Teleport to an empty tile within 3 and refresh a 2-point ward. May land on water, never rocks. The Chorus forms at your destination. |
| Aureate Choir | Cherub Comet | scout | **Mercy Arc** (3s recovery, 8s recharge) Restore 4 HP to an ally within 3 and cleanse roots and curses. Also cleanse roots and curses throughout your Chorus. |
| Aureate Choir | Belltower Seraph | brute | **Sanctuary** (6s recovery, 10s recharge) Refresh a 4-point ward on yourself and allies within 1 tile. Also shields your entire Chorus. **Choir Beacon** (6s recovery, 12s recharge) Build on empty ground within 3 for 12 seconds. Immediately and every 4s, cleanse curses and refresh a 2-point ward on allies within 2. Relay Chorus gifts and add 1 influence to each Zone Control flag within 2. Enemy occupation destroys it. |
| Aureate Choir | Ophanim Lens | mystic | **Judgment Ray** (8s recovery, 10s recharge) Deal 3 damage to every enemy in a straight line up to 5 tiles. Each incoming Chorus boost type adds 1 damage to every hit, up to 3. **Ward Ray** (3s recovery, 8s recharge) Refresh a 3-point ward on an ally within 3 tiles. Also restores the same ward to the first aligned ally beyond the target within three clear tiles. **Bell Motes** (10s recovery, 12s recharge) Summon up to 2 tiny flying Bell Motes on empty ground within 2 and an adjacent tile. Army limit 8. Motes arrive with 1 ward. On death they give adjacent allies a 2-point ward. Each summon has 3 HP. |
| Aureate Choir | Aegis Cantor | guardian | **Aegis Link** (4s recovery, 10s recharge) Refresh a 3-point ward on an ally within 3 and cleanse its roots and curse. Also give the caster the same ward. **Quiet Sanctuary** (5s recovery, 10s recharge) Consecrate a sanctuary within 2 for 12 seconds. Allies refresh a 1-point ward and cleanse roots/curses every 3 seconds. Hold the sanctuary to keep your links intact. |
| Aureate Choir | Sunlance Kite | ranger | **Sunlance** (6s recovery, 10s recharge) Strike a foe in your row or column within 4 for 3 ranged damage, piercing 1 point of ward or Brace. Each incoming Chorus boost type adds 1 damage, up to 3. **Prism Lattice** (5s recovery, 10s recharge) Lay a lattice within 3 for 12 seconds. Allies standing there gain +1 ranged basic damage; enemy ground steps cost 2 movement. Immediately grant allies in the patch a 1-point ward. |
| Aureate Choir | Halo Scribe | shaper | **Dawn Seal** (8s recovery, 12s recharge) Erase hostile ground effects within 1 of a tile, then consecrate the area for 12 seconds. Immediately cleanse allies in the patch. **Procession** (5s recovery, 10s recharge) Exchange places with an ally within 3 when both landings are legal. Both refresh a 2-point ward. The Chorus forms after the exchange. |

## Formations and lasting ground

Positioning grants different rewards for each faction. Brood want a connected living network; Carnival want enemies caught between separated hunters; Choir want a straight, consecutive procession. Formation rules are computed from living troops after every move, so breaking a shape immediately removes its benefit.

| Formation | Condition | Benefit |
| --- | --- | --- |
| Living Constellation · Brood | At least three friendly troops connected edge-to-edge. | Every connected troop gains +1 movement and heals 1 HP each six-second pulse. |
| Impossible Pincer · Carnival | You and an ally stand directly opposite one another across an adjacent enemy. | Basic attacks against that flanked enemy gain +1 damage. |
| Choir Procession · Choir | At least three friendly troops occupy consecutive squares in one row or column. | They take 1 less ranged damage, minimum 1, and resonance refreshes a 2-point ward. |

Painted effects remain on individual ground cells, with their ownership and remaining duration visible. They do not replace the map's underlying terrain. Area casts paint the center and its four orthogonal neighbors where those cells are ground; rocks and water remain unpaintable. Periodic effects trigger every three seconds. One side has at most one effect on a cell: repainting replaces its old mark, while opposing marks may coexist. Repainting never produces stacked damage or extra healing ticks.

| Ground effect | Rank I duration | Tactical use and counterplay |
| --- | --- | --- |
| Living Mycelium | 12s | Allies heal 1 HP per tick; enemy ground steps cost 2 movement. Germinate refreshes standard commands on friendly mycelium. |
| Briar Field | 12s | Enemy ground troops take 1 damage per tick. Fliers ignore it; stepping off the marked ground avoids later ticks. |
| Rift Ink | 12s | Allies starting there phase through foes and move +1. Enemy arrivals and ticks apply a curse. Consume it with Curtain Collapse to trade mobility for damage. |
| Cinder Confetti | 10s | Enemies take 1 damage on arrival and each tick, including fliers. Avoid the mark, leave it, or erase it with Dawn Seal. |
| Quiet Sanctuary | 12s | Allies refresh a 1-point ward and cleanse roots and curses each tick. It rewards holding a position, rather than chasing every target. |
| Prism Lattice | 12s | Friendly ranged basic attacks gain +1 damage while standing there. Enemy ground steps cost 2 movement. Fliers cross it freely. |

The army shop offers six purchasable alternatives per faction, and native expandable **Skills & tactics** cards make their exact effects readable on touchscreens before spending coins. Remove a creature with × to refund its starting price and try another role. The selected-creature inspector also explains its movement and faction formation during deployment.

## Battle rules

- Any ready piece can act immediately. Moving takes 2�3.5 seconds of recovery, attacking adds half a second, and bracing takes 2 seconds. Casting occupies that piece for 3�10 seconds. Its individual spell also needs 8�12 seconds to recharge. Switch to another piece while it recovers.
- Each piece starts at spell rank I. Its third successful cast uses rank II and its fifth uses rank III. Depending on the spell, each rank adds damage, healing, ward strength, summon health, reach or three seconds of field duration. Hatcheries and Choir Beacons gain four seconds per rank, allowing one extra pulse. Progress lasts for the battle and survives a saved-game reload.
- Reachable cells and valid targets are highlighted. Rocks and water block ground movement, with faction movement exceptions described above. Groves reduce ranged attack damage by one. The engine validates every command, including AI commands.
- Objectives depend on the selected battle mode. Scoring and faction passives use a common six-second pulse for both armies; Reinforcement Clash also awards supplies on that pulse.
- Eliminate the entire opposing army to win immediately in any mode. Otherwise, each mode's score goal or time-limit tiebreak decides the battle.
- Standard battles use the armies chosen before deployment. Mid-battle purchases are available only in Reinforcement Clash: unspent starting coins become your supply wallet, and each pulse adds 2 supplies plus your held-beacon count. Recruit scouts for 4 supplies, brutes or guardians for 6, mystics or rangers for 5, or shapers for 6 at your home edge. Recruitment stops at eight living troops, including summons. Brood summoning can go beyond that limit. Recruits wait a full movement cooldown before using standard commands and a full special cooldown before using an ability.
- Summoning abilities work in every mode and recharge in 12 seconds. Choose an empty ground tile within two cells of the caster to summon up to two little allies there and on an adjacent cell, subject to open space and the living army cap of 12 for Brood summons or 8 for other factions. At rank I each tiny ally has 3 HP, 1 attack damage, 2 movement range, no specials, and a one-second arrival delay. Glowgrubs plant gardens, Pocket Maws burst on death, and flying Bell Motes supply wards. Both sides obey the same army and summoning rules.
- Brace covers up to 2 damage from the next hit for three seconds. Moving or attacking ends it. A braced defender holds position against Foldhorn. Wards refresh to the stronger value and the strongest protection applies per hit.
- Pause freezes the battle clock, scoring, cooldowns, and AI commands.

Choose factions, an opponent type, map, and battle settings before a new match. AI battles also offer a difficulty choice. Select a troop, choose its command using the large command buttons or hotkeys, then select a highlighted destination or target. Cooldown indicators tell you when each piece can act again. You can also drag pieces to valid destinations on the board.

## Modes and custom battles

| Mode | Objective | Default victory |
| --- | --- | --- |
| Beacon Rush (`beacons`) | Enter a beacon's cell to claim it. Ownership persists until an opponent enters. Each held beacon gives one light every six seconds. | First to 30 light, or higher light at three minutes; HP from non-summoned troops breaks a score tie. |
| Zone Control (`control`) | A troop on the flag contributes 2 influence. Each troop directly above, below, left or right contributes 1. Each active Choir Beacon within two tiles contributes 1. Higher influence controls the flag. A positive tie contests it. Zero on both sides leaves it neutral. | First to 20 light, or higher light at three minutes; HP from non-summoned troops breaks a score tie. |
| Last Army Standing (`elimination`) | Defeat the opposing army. After 30 seconds, each heal restores one less HP and each hit bypasses one point of protection. Neither amount can fall below zero. | Wipe out the enemy, or have more non-summoned HP at three minutes; controlled beacons break an HP tie. |
| Reinforcement Clash (`reinforcements`) | Capture flags while spending pulse supplies on new troops. This is the mode with mid-battle recruitment. | First to 30 light, eliminate the opposing army, or have higher light at three minutes; HP from non-summoned troops breaks a score tie. |

Summons can claim flags, contribute full zone influence and keep an army alive. Their HP never counts toward a time-limit decision or score tiebreak. If both comparisons tie, the match ends in a draw. Zone ownership updates as pieces move and devices appear or expire. Only the six-second scoring pulse awards light.

For example, a Glowgrub on a flag ties two opposing troops beside it, 2 to 2. A nearby Choir Beacon on the opposing side changes that to 2 to 3. If the beacon expires before the pulse, the tie returns and neither army scores that flag.

Custom battles offer Pocket (7 × 5), Classic (9 × 7), and Expanse (11 × 9) boards; sparse, balanced, or wild terrain; and five AI challenges: **Story**, **Relaxed**, **Balanced**, **Tactician**, and **Riftlord**. Story gives new commanders the gentlest introduction; choose a higher setting as you learn your army's tricks. Choose Prism Glade, The Great Fracture, or Bellglass Sanctuary as the battlefield theme. The same faction rules apply to human and AI players.

Before every battle, use the warband builder to buy or sell starting troops and arrange their positions. A warband has 1–8 main creatures and exactly one commander, the leader role. Starting prices are leader 6, scout 3, brute 5, mystic 4, guardian 5, ranger 4, and shaper 5. The default starting-money budget is 24; custom battles can set it from 12 to 40, while campaign missions use 24. Repeat any non-leader role while staying within the budget and troop limit.

Place your purchased troops on distinct cells within your own two deployment rows before beginning the countdown. In same-screen play, both players buy and arrange their own warbands. Against AI, the opposing army uses an affordable starting formation. The campaign supplies a suggested warband that you may edit before beginning each mission. Mid-battle purchases remain exclusive to Reinforcement Clash.

Choose **2 players · same screen** for a local battle. In portrait, Player 1 uses the lower dock and Player 2 uses the upper dock. In short landscape windows, the docks sit beside the board. Each player keeps an independent troop selection and command mode. Both armies use their cooldowns simultaneously, and a touchscreen supports separate fingers dragging pieces for both players. The shared pause control freezes the whole match. Local play stays on one device and does not use online rooms or matchmaking.

## Short campaign

The five missions tour all three factions and introduce capture, battlefield control, healing, support, and summoning before a larger final fight. Campaign missions specify factions, goals, time limits, and a suggested warband; you can buy, sell, and arrange your starting creatures with 24 money before each mission. They do not offer mid-battle recruitment.

| Mission | Your faction | Mode | Difficulty | Battlefield |
| --- | --- | --- | --- | --- |
| First Light | Lumen Brood | Zone Control · Heartlight | Story | 7 × 5, sparse |
| Crooked Ground | Crooked Carnival | Zone Control | Relaxed | 9 × 5, sparse |
| Choir Practice | Aureate Choir | Beacon Rush | Balanced | 9 × 7, balanced |
| Wild Frontier | Lumen Brood | Zone Control | Balanced | 11 × 7, wild |
| The Last Rift | Crooked Carnival | Last Army Standing | Tactician | 11 × 9, wild |

A victory unlocks the next mission. Completed missions remain replayable, and replaying an earlier mission never removes progress. Campaign progress is stored locally by the interface. The campaign module sanitizes saved values, ignores unknown or locked mission completions, and provides reproducible battle options.

## Controls

| Single-player / Player 1 | Player 2 in local play | Action |
| --- | --- | --- |
| `1` | `Q` | Move |
| `2` | `W` | Attack |
| `3` | `E` | First special ability |
| `4` | `R` | Second special ability, when the creature has one |
| `5` | `F` | Third special ability, when the creature has one |
| `G` | `T` | Brace |
| `Space` | Shared | Pause or resume |
| `Escape` | Shared | Cancel the current command |

In portrait, the single-player command bar sits below the board. In local play, Player 2's bar sits above the board and Player 1's below it. Short landscape windows place the controls alongside the board. All specials belonging to the selected creature stay visible together; there is no ability-page switch. Tiny summoned creatures have no special buttons. Click or tap a troop, select its command icon, then choose a colored target. Drag a ready piece onto a valid board destination for direct movement. In same-screen play, each dock retains its own selection while the other player acts. Player 1 uses `1`, `2`, `3`, `4`, `5`, and `G`; Player 2 uses `Q`, `W`, `E`, `R`, `F`, and `T`.

## Files

- `../Flag.html`: retained entry route.
- `engine.mjs`: deterministic rules, faction definitions, legal actions, scoring, recruitment, and AI.
- `campaign.mjs`: five mission briefs, fixed battle options, and sanitized progression helpers.
- `draft-ui.mjs` / `draft-ui.css`: starting-money purchases, refunds, and two-row deployment controls.
- `assets/`: original faction illustrations and their generation provenance.
- `engine.test.mjs`: gameplay rule tests.
- `campaign.test.mjs`: mission configuration, saved-progress recovery, unlock, and replay tests.
- `draft-ui.test.mjs`: affordable warbands, purchases, refunds, limits, deployment swaps, resizing, and engine integration.
- `../../lobby/tests/flag-capture-catalog.test.cjs`: catalog and solo-launch regression tests.

The game retains the `flag` registry key, standalone Play action, favorites/history identity, and route. Its registry mode remains `single`: both AI play and local shared-screen play launch the same self-contained page, with no online lobby action. Its lobby category is Strategy; the existing editorial placement is preserved explicitly in the showcase configuration.

## Validation

Run from the repository root:

```text
node --test game/flag-capture/engine.test.mjs
node --test game/flag-capture/campaign.test.mjs
node --test game/flag-capture/draft-ui.test.mjs
node --test lobby/tests/flag-capture-catalog.test.cjs
```

The focused catalog tests verify the actual loader output, the stable route/key/mode, the existing user-initiated Play handler, no online lobby action, and preserved editorial placement.

## Responsive controls and deployment

Battle updates retain the board, buttons, creature tokens, focus, and running effects. A troop slides with its health, cooldown and shield indicators along an animated arc; unrelated commands do not restart that movement. Dragging shows a fingertip preview and valid drop feedback. Each gesture remembers its original troop, owner, command, and special slot. Local players can issue independent commands.

Legal geometry stays visible during recharge. An order entered at most 0.55 seconds early is buffered once per troop; the latest valid order replaces it. An hourglass marks its destination, and its command timer reads Queued. The engine revalidates it before execution. Death, movement, changed ownership, new obstacles, pause, countdown, and victory cancel stale orders. Simulation checks queued commands every 50ms. Arrow keys navigate board focus.

Deployment uses the same seed, terrain and purchased formation as the battle. Moving a troop never rerolls terrain. Auto arrange places scouts and brutes forward and commander/support behind; all placements can be changed manually. Local players can arrange either army or drag their own troops concurrently.

- `input.mjs`: legal target previews, bounded command buffering, gesture snapshots.
- `battle-renderer.mjs`: persistent battlefield and control updates.
- `battle-integration.test.mjs` / `deployment-integration.test.mjs`: actual application handlers exercised with real rules and draft state.
- `PLAYTEST.md` / `playtest.mjs`: reproducible strategic diagnostics and measured browser results.
