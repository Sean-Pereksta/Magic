# NFL Radio JavaScript API

Unzip the files together. Use Node 22+ or a modern browser with ES modules and Fetch.
This client reads the public ESPN scoreboard and summaries directly. It has no server,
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
