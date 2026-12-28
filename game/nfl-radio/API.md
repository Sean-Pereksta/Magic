# NFL Radio JavaScript API

Unzip the files together. Use Node 22+ or a modern browser with ES modules and Fetch.
The JavaScript client reads ESPN game data directly. It needs no server,
account, key or audio stream. Feed delivery, availability and schema can change.

```js
import {createRadio} from './radio-api.mjs';
const radio=createRadio(); // or {league:'college'}
const games=await radio.games();
const live=games.filter(game=>game.status?.type?.state==='in');
if(live.length){
  const stop=radio.subscribe({
    gameIds:live.map(game=>game.id),
    onPlay:call=>console.log(call.gameId,call.text),
    onError:error=>console.warn(error.message)
  });
  setTimeout(stop,60000);
}
```

Pass `lists: [[idA, idB], [idB, idC]]` to subscribe for just the union of
ESPN athlete IDs. Omit lists for every play. An empty array means silence.
For descriptions without participant IDs, provide roster entries in `players`
with id, displayName and optional shortName. The client also uses the game box score.
The first snapshot is silent. Call stop() to cancel the subscription. Default and
minimum interval is five seconds between polls. Request a single game with
`await radio.summary(gameId)`. Call objects include gameId, key, text, kind, raw
and playerIds. Neither app storage nor saved lists are sent to a separate service.

## Find players

Use the team ID from a game's competition to get an array of players with
`id`, `name`, `position`, `team` and `aliases`. Use their IDs in `lists` and
pass the roster in `players` to match abbreviated play descriptions.

```js
const team = games[0]?.competitions?.[0]?.competitors?.[0]?.team;
if (team) console.table(await radio.roster(team.id));
```

## Local HTTP API

With Node 22 or later, run `node api/local.mjs` from the extracted folder.
No installation or key is required. The optional server binds only to
127.0.0.1 on port 8787. Visit [the schedule](http://127.0.0.1:8787/v1/nfl/games)
or request these JSON endpoints. Replace `nfl` with `college` for college games.

| GET path | Response |
| --- | --- |
| /v1/nfl/games | Current scoreboard event array |
| /v1/nfl/summary/{gameId} | Game summary with available drives and statistics |
| /v1/nfl/roster/{teamId} | Normalized roster for a team |

Use numeric IDs from the schedule. Errors return JSON with an `error` field.
An unavailable feed returns 502, and an upstream timeout returns 504. Stop the
server with Ctrl+C. Use the JavaScript subscription above for continuous calls.
Neither interface provides station audio or access to the phone's saved data.
