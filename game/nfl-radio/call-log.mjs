// One record per game + ESPN play. The list, live call and replay all use
// the same text. Full history is bounded by the tracker for each game.
export function createCallLog(){
  const games=new Map();
  let sequence=0;
  function update(gameId,history,arrivals,format,scoreboard={}){
    const previous=games.get(gameId);
    const next=new Map();
    const fresh=new Set(arrivals.map(entry=>entry.key));
    for(const [index,entry] of history.entries()){
      let row=previous?.get(entry.key);
      if(!row){
        const live=fresh.has(entry.key);
        row={
          key:'play-by-play:'+gameId+':'+entry.key,gameId,
          sequence:live?++sequence:0,status:live?'quiet':'history',
          format:live?format(entry):play=>play.text
        };
      }
      if(row.entry!==entry){
        row.entry=entry;
        row.label=entry.label;
        row.matchup=entry.matchup.filter(Boolean).join(' vs ');
        // The scoreboard can be one play ahead of the drive. Keep its
        // first observed game clock until ESPN supplies the precise time.
        const latest=entry.key===scoreboard.lastKey;
        row.period=entry.period||row.period||(latest?scoreboard.period:null);
        row.clock=entry.clock||row.clock||(latest&&scoreboard.clock?'≈'+scoreboard.clock:'');
        row.important=entry.important;
        row.timestamp=Date.parse(entry.raw?.wallclock||entry.raw?.wallClock)||0;
        row.text=row.format(entry).replace(/\s+/g,' ').trim();
      }
      row.position=index-history.length;
      next.set(entry.key,row);
    }
    games.set(gameId,next);
    return arrivals.map(entry=>next.get(entry.key)).filter(Boolean);
  }
  function rows(ids,include=()=>true){
    const result=[];
    for(const id of ids){
      const game=games.get(id);
      if(game)for(const row of game.values())if(include(row.entry))result.push(row);
    }
    // Newly received plays follow the audio queue. For older snapshots use
    // ESPN wall time, never compare quarter clocks across different games.
    result.sort((a,b)=>b.sequence-a.sequence||b.timestamp-a.timestamp||b.position-a.position);
    return result;
  }
  function retain(ids){
    const keep=new Set(ids);
    for(const id of games.keys())if(!keep.has(id))games.delete(id);
  }
  return {update,rows,retain};
}
