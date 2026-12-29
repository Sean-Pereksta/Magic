# Insane Chess

This is the source for the Cat’N Mice game at `/game/insane-chess/`. The lobby entry is in `lobby/lobby.html`.

Run `npm ci`, then `npm run dev` for local play. Build with `npm run build` and copy the contents of `dist/` to `game/insane-chess/` at the repository root. Keep old hashed assets until cached clients refresh. The online code loads only when someone enters a private game.

## Testing

Run `npm test` for classic rules, bot tactics, three-board simulation, formations and scoring. The online integration test runs when the Auth and Firestore demo emulators are listening at the loopback endpoints specified in `test/classic-online.test.js`.

## Operation

Black moves first in Conquest. Each five-second turn activates only the current army, with one move per squad. Players can queue White orders during either turn. The engine rechecks orders after Black moves, and bots cover any squads without a legal order. Forges produce queens after four turns of the holding army. Capitals are protected for two enemy turns after a breach. On the 300×300 board each army starts in 20 rows of 80 pieces, with 10 squads across and 10 deep. The third breach of a capital ends a match. The scoreboard tracks points separately from victory.

Classic rooms use the site's existing default Firebase project. The room rules restrict joins, moves and resignations to the corresponding authenticated seats and prevent listing the collection. Both clients replay move history using chess.js. The game is for casual play and has no authoritative server for ranked play. The top-level Firestore rules include the room match. Do not deploy the standalone chess.rules fragment as the whole project. The live project uses a size-reduced version of the combined rules to fit the compiled service limit.

Open `?gallery=1` to preview 60 combinations of six pieces and ten attack styles. Append `&attack=9` for the chokehold or `&attack=10` for a two-handed rip. Full animations play only for nearby captures. Use `?squads=1` to browse all 200 flags, or tap the flag in Conquest to find a squad on the board. Link to `?online=1` for the invitation menu.
