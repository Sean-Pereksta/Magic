# Insane Chess

This is the source for the Cat’N Mice game at `/game/insane-chess/`. The lobby entry is in `lobby/lobby.html`.

Run `npm ci`, then `npm run dev` for local play. Build with `npm run build` and copy the contents of `dist/` to `game/insane-chess/` at the repository root. Keep old hashed assets until cached clients refresh. The online code loads only when someone enters a private game.

## Testing

Run `npm test` for classic rules, bot tactics, three-board simulation, formations and scoring. The online integration test runs when the Auth and Firestore demo emulators are listening at the loopback endpoints specified in `test/classic-online.test.js`.

## Operation

Each five-second wave allows one order per squad. Player orders take priority over AI choices. Capturing a forge starts its four-wave queen cycle. The third breach of a capital ends a match. The scoreboard tracks points separately from victory.

Classic rooms use the site's existing default Firebase project. The room rules restrict joins, moves and resignations to the corresponding authenticated seats and prevent listing the collection. Both clients replay move history using chess.js. The game is for casual play and has no authoritative server for ranked play. The top-level Firestore rules include the room match. Do not deploy the standalone chess.rules fragment as the whole project. The live project uses a size-reduced version of the combined rules to fit the compiled service limit.

Open `?gallery=1` to preview the 18 attack combinations. Link to `?online=1` for the invitation menu.
