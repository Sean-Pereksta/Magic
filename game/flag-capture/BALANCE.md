# Riftbound balance playtest

## Results

The final run used 1,296 games on fresh seeds. Each win counts as one point and each draw as half. Faction percentages use only games involving that faction. The first row records the earlier deployment build before tuning.

| Setting | Games | Brood | Carnival | Choir |
|---|---:|---:|---:|---:|
| Initial deployment build | 432 | 54.9% | 66.0% | 29.2% |
| Final build | 1296 | 48.3% | 51.0% | 50.7% |
| Flag Capture | 324 | 48.6% | 56.5% | 44.9% |
| Zone Control | 324 | 49.5% | 56.0% | 44.4% |
| Last Army Standing | 324 | 51.4% | 40.3% | 58.3% |
| Reinforcement Clash | 324 | 43.5% | 51.4% | 55.1% |
| Lumen Brood vs Crooked Carnival | 432 | 46.5% | 53.5% | — |
| Lumen Brood vs Aureate Choir | 432 | 50.0% | — | 50.0% |
| Crooked Carnival vs Aureate Choir | 432 | — | 48.6% | 51.4% |

## What changed

The early bots struggled to use Choir formations. Singers now pass attack, recovery and ward bonuses through connected allies and beacons. The bots also consider device placement and contest flags before scoring pulses. Zone Control gives the center tile double weight. Last Army Standing reduces healing and blocking by one after 30 seconds to help break stalemates. The initial and final samples use different seeds, so their difference combines rule, bot and scenario changes.

Each faction played 864 final games. All three overall head-to-head scores fell within 3.5 points of even. The largest remaining gap was Choir against Carnival in Last Army Standing (65.7% for Choir). Zone Control also favored Carnival against Brood and Brood against Choir. Those matchups and the north seat advantage (54.4%) deserve human playtesting.

[Download the individual game results](balance-results.csv). The player column is the south seat and ai is north. Both seats were automated.

## Matchups by mode

| Setting | Games | Brood | Carnival | Choir |
|---|---:|---:|---:|---:|
| Flag Capture / Brood vs Carnival | 108 | 48.1% | 51.9% | — |
| Flag Capture / Brood vs Choir | 108 | 49.1% | — | 50.9% |
| Flag Capture / Carnival vs Choir | 108 | — | 61.1% | 38.9% |
| Zone Control / Brood vs Carnival | 108 | 37.0% | 63.0% | — |
| Zone Control / Brood vs Choir | 108 | 62.0% | — | 38.0% |
| Zone Control / Carnival vs Choir | 108 | — | 49.1% | 50.9% |
| Last Army Standing / Brood vs Carnival | 108 | 53.7% | 46.3% | — |
| Last Army Standing / Brood vs Choir | 108 | 49.1% | — | 50.9% |
| Last Army Standing / Carnival vs Choir | 108 | — | 34.3% | 65.7% |
| Reinforcement Clash / Brood vs Carnival | 108 | 47.2% | 52.8% | — |
| Reinforcement Clash / Brood vs Choir | 108 | 39.8% | — | 60.2% |
| Reinforcement Clash / Carnival vs Choir | 108 | — | 50.0% | 50.0% |

## Army composition

| Setting | Games | Brood | Carnival | Choir |
|---|---:|---:|---:|---:|
| standard | 324 | 45.4% | 46.3% | 58.3% |
| specialists | 324 | 45.8% | 60.6% | 43.5% |
| rush | 324 | 41.2% | 48.6% | 60.2% |
| full | 324 | 60.6% | 48.6% | 40.7% |

## How to reproduce

Run `node game/flag-capture/balance.mjs 54 217 8` from the repository root. The JSON includes individual games, command counts and grouped results. Changing worker count changes runtime only.

Each seed covers all four modes and all three matchups in both seats. Both armies use the same roster of roles and the same decision interval. The harness rotates the board for the south bot, alternates who acts first, and advances the real game clock in 50 ms steps. Across the run it varies board size, terrain, map, roster and AI difficulty. The four roster presets include the default army, specialists, a scout-heavy army and all seven roles.

The south seat won 591 games. There were 0 draws and 74 games reached the time limit. The bots issued 173,762 legal commands, used 42 different spells, placed 3549 hatcheries, planted 2090 bombs and raised 1994 Choir beacons.

These are paired bot games. Games sharing a seed are related. The numbers describe these scenarios and this AI. Human reactions, custom mixed drafts, campaign missions and touch ergonomics can change the outcome. A near-even overall score can hide a difficult matchup in one mode.
