// Portable ES module for callers without a DOM or speech engine.
import {createPlayTracker,playsFromSummary,playIdentity} from './play-tracker.mjs';
import {summaryPlayers,mergePlayers,rosterPlayers} from './play-formatter.mjs';
export {formatPlay,shouldAnnouncePlay,rosterPlayers} from './play-formatter.mjs';

export function createRadio({league='nfl',fetcher=globalThis.fetch}={}){
  if(!['nfl','college'].includes(league))throw new RangeError('Use nfl or college');
  const college=league==='college';
  const base='https://site.api.espn.com/apis/site/v2/sports/football/'+(college?'college-football':'nfl');
  async function read(path,signal){
    const deadline=AbortSignal.timeout(12000);
    const response=await fetcher(base+path,{
      signal:signal?AbortSignal.any([signal,deadline]):deadline,cache:'no-store'
    });
    if(!response.ok)throw new Error('ESPN HTTP '+response.status);
    return response.json();
  }
  async function games(signal){
    const board=await read('/scoreboard'+(college?'?groups=80&limit=1000':''),signal);
    if(!Array.isArray(board.events))throw new Error('Missing schedule');
    return board.events;
  }
  function summary(id,signal){return read('/summary?event='+encodeURIComponent(id),signal);}
  async function roster(teamId,signal){
    const data=await read('/teams/'+encodeURIComponent(teamId)+'/roster',signal);
    if(!Array.isArray(data?.athletes))throw new Error('Missing roster');
    return rosterPlayers(data);
  }
  function subscribe({gameIds,lists,players=[],onPlay,onError=console.warn,interval=5000}){
    if(typeof onPlay!=='function')throw new TypeError('onPlay is required');
    if(!Array.isArray(gameIds)||!gameIds.length)throw new TypeError('Provide at least one game ID');
    if(lists!==undefined&&(!Array.isArray(lists)||!lists.every(Array.isArray)))throw new TypeError('Provide an array of player lists');
    const ids=new Set(gameIds.map(String)),tracker=createPlayTracker(),cache=new Map();
    const live=new Set();
    const settings=lists?{mode:'players',selectedPlayerIds:[...new Set(lists.flat().map(String))]}:{mode:'every'};
    let stopped=false,timer;
    const abort=new AbortController();
    async function poll(){
      const signal=abort.signal;
      try{
        const board=await games(signal);
        if(stopped)return;
        await Promise.all(board.filter(e=>ids.has(String(e.id))).map(async event=>{
          const game=event.competitions?.[0],id=String(event.id);
          const state=game?.status?.type?.state||event.status?.type?.state;
          const last=game?.situation?.lastPlay,key=last&&playIdentity(last);
          const previous=cache.get(id);
          if(state==='pre'){tracker.ingest(event,[],{complete:true});return;}
          if(state==='in')live.add(id);
          else if(state!=='post'||!live.has(id))return;
          let data=previous?.data;
          // A missing scoreboard play is not evidence that the drive is unchanged.
          if(!key||!previous||previous.key!==key||Date.now()-previous.at>=30000||state==='post'){
            try{
              const next=await summary(id,signal);
              if(!next||typeof next!=='object'||Array.isArray(next))throw new Error('Invalid summary');
              data=next;
              if(data.drives||Array.isArray(data.plays)){
                cache.set(id,{key,data,at:Date.now()});
                if(state==='post')live.delete(id);
              }else cache.delete(id);
            }catch(error){
              cache.delete(id);
              if(!stopped)onError(error);
            }
          }
          if(stopped)return;
          const plays=playsFromSummary(data,last);
          const complete=!!data?.drives||Array.isArray(data?.plays);
          // Prime an empty opening snapshot so kickoff is not swallowed.
          if(!plays.length&&!complete)return;
          const roster=mergePlayers(players,summaryPlayers(data,event));
          const result=tracker.ingest(event,plays,{settings,players:roster,complete});
          for(const call of result.announcements)if(!stopped)onPlay(call);
        }));
      }catch(error){if(!stopped)onError(error);}
      if(!stopped)timer=setTimeout(poll,Math.max(5000,Number(interval)||5000));
    }
    void poll();
    return ()=>{stopped=true;clearTimeout(timer);abort.abort();};
  }
  return {games,summary,roster,subscribe};
}
