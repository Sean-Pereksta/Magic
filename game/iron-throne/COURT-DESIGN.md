# Iron Thrones | Rotating courts

## Current board

A House owns its lands and orders. Its ruler speaks for it. The board now keeps the pair's trust, opinion, alliance and war status at the time of a recorded political event. The Houses panel compares past and current trust. Private replies and unsolicited dispatches draw from the same viewer-specific history, including the event that triggered a dispatch. Historical dialogue stays separate from current negotiations.

## Proposed next campaign option

Offer Classic, Changing Courts and a named cast when creating a game. Show a portrait, one public preference and the ruler's motto beside each seat before the host starts play. Preserve Classic for old saves. A human occupant uses their player identity and never acquires an AI personality through a reconnect.

Choose the full cast once on the authoritative host from a dedicated seeded stream. Save the cast version and a stable character ID per House, independent of gameplay randomness. Publish this assignment with the lobby's initial game state. Rejoins and spectators read that assignment. A client with a missing portrait can render the House crest. Do not reroll characters on load, turn changes or reassignment of the host.

### Example roster for Wintermere

| Ruler | What they value | What they do after Ashen delivers food during a siege | What could change their mind |
| --- | --- | --- | --- |
| Queen Ysella | Kept promises | Offers to renew a defensive pact before it expires | A public breach requires restitution |
| Steward Oren | A stable winter supply | Asks for a priced, recurring grain shipment and offers timber if available | A blocked road makes reopening the pass his priority |
| Marshal Ilyra | Reliable reinforcements | Asks Ashen to defend a specific threatened crossing | A relief army already on site can satisfy the need |

Give the three rulers different weights in the existing legal action scorer. Each needs a motive, a preferred concession, a deal breaker and a distinctive speaking style. Use the same profile in the worker's private and council prompts, the portrait and the action scorer. Verify the character belongs to the House on both ends. Keep the same resource costs, maximum orders and treaty rules for every cast.

## Remember consequential details

For each observed event, store the participants, turn, settlement or region, amount delivered or lost, due date, actual completion turn, and the observed result when applicable. Reuse event IDs to deduplicate repeated notifications. Keep an outstanding promise separate from a fulfilled one. Attach a source to each fact so a ruler can distinguish direct experience from reports and player claims. Disclose only events visible to the recipient. Keep the existing bounded memory budget and retain unresolved promises through the pledge ledger.

A message about a threatened pass should lead with the new development. Retrieve one relevant past action and one live obligation. A ruler can explain why a previous favor matters, name the pass, and suggest a legal response. Give the player buttons to inspect the location, review exact terms or defer. A player can read the event record without sending a message or spending an envoy.

## Keep the game moving

Resolve each House's game actions in the existing turn order. Queue optional model narration after committing the position. Coalesce duplicate requests about the same event. Suppress stale replies after a treaty changes or the campaign is replaced. When the model is offline, show the factual event and keep terms available. Avoid charging a player envoy for an unsolicited update.

## Checks before enabling a rotating cast

- Replay the same seed and cast twice. Compare House IDs, action histories, balances, deadlines and winning turn.
- Replay the same map with different rulers. Check that at least two choose different legal responses to the same crisis and explain the difference using facts visible to the player.
- In a six-seat lobby, reconnect a participant, transfer host and resume from a save. Confirm the cast stays fixed and a different seat cannot read another court's correspondence.
- Measure median and slowest turn times for six and twelve Houses with the dialogue service disabled, delayed and available. Compare median campaign length and victory types before changing victory thresholds.
