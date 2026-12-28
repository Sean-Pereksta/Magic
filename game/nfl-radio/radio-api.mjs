// Portable ES module for callers without a DOM or speech engine.
import {createPlayTracker,playsFromSummary,playIdentity} from './play-tracker.mjs';
import {summaryPlayers,mergePlayers} from './play-formatter.mjs';
export {formatPlay,shouldAnnouncePlay,rosterPlayers} from './play-formatter.mjs';

export function createRadio({league='nfl',fetcher=globalThis.fetch}={}){
  if(!['nfl','college'].includes(league))throw new RangeError('Use nfl or college');
  const college=league==='college';
  const base='https://site.api.espn.com/apis/site/v2/sports/football/'+(college?'college-football':'nfl');
  async function read(path,signal){
    const response=await fetcher(base+path,{signal,cache:'no-store'});
    if(!response.ok)throw new Error('ESPN HTTP '+response.status);
    return response.json();
  }
  async function games(signal){
    const board=await read('/scoreboard'+(college?'?groups=80&limit=1000':''),signal);
    if(!Array.isArray(board.events))throw new Error('Missing schedule');
    return board.events;
  }
  function summary(id,signal){return read('/summary?event='+encodeURIComponent(id),signal);}
  function subscribe({gameIds,lists,players=[],onPlay,onError=console.warn,interval=5000}){
    if(typeof onPlay!=='function')throw new TypeError('onPlay is required');
    const ids=new Set(gameIds.map(String)),tracker=createPlayTracker(),cache=new Map();
    const settings=lists?{mode:'players',selectedPlayerIds:[...new Set(lists.flat().map(String))]}:{mode:'every'};
    let stopped=false,timer;
    const abort=new AbortController();
    async function poll(){
      const signal=AbortSignal.any([abort.signal,AbortSignal.timeout(12000)]);
      try{
        const board=await games(signal);
        await Promise.all(board.filter(e=>ids.has(String(e.id))).map(async event=>{
          const game=event.competitions?.[0],id=String(event.id);
          const state=game?.status?.type?.state||event.status?.type?.state;
          const last=game?.situation?.lastPlay,key=last&&playIdentity(last);
          const previous=cache.get(id);
          if(state==='pre'){tracker.ingest(event,[],{complete:true});return;}
          if(state!=='in'&&!(state==='post'&&previous?.live))return;
          let data=previous?.data;
          if(!previous||previous.key!==key||Date.now()-previous.at>=30000||state==='post'){
            try{
              data=await summary(id,signal);
              cache.set(id,{key,data,at:Date.now(),live:state==='in'});
            }catch(error){if(!stopped)onError(error);}
          }
          if(stopped)return;
          const plays=playsFromSummary(data,last);
          if(!plays.length)return;
          const roster=mergePlayers(players,summaryPlayers(data,event));
          const result=tracker.ingest(event,plays,{settings,players:roster,complete:!!data?.drives||Array.isArray(data?.plays)});
          for(const call of result.announcements)if(!stopped)onPlay(call);
        }));
      }catch(error){if(!stopped)onError(error);}
      if(!stopped)timer=setTimeout(poll,Math.max(5000,Number(interval)||5000));
    }
    void poll();
    return ()=>{stopped=true;clearTimeout(timer);abort.abort();};
  }
  return {games,summary,subscribe};
}
