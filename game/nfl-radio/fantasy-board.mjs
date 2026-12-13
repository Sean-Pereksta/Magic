// Score each cached box score independently. Never infer a player's production
// from highlights or count a corrected snapshot as a second play.
import {fantasyBreakdown,statLeaders,stat} from './player-stats.mjs';

export function scoreRows({statsByGame,events=[],history,summaries,dataFailed=false},scoring){
 const rows=[],games=new Map(events.map(event=>[String(event.id),event]));
 for(const [gameId,players] of statsByGame){
  const event=games.get(gameId),game=event?.competitions?.[0],status=game?.status||event?.status;
  const last=new Map(),teams=game?.competitors?.map(c=>c.team)||[];
  for(const play of history?.(gameId)||[])for(const id of play.playerIds||[])last.set(String(id),play.text);
  const stale=!!(dataFailed||summaries?.get(gameId)?.failed);
  for(const player of players){
   const team=teams.find(t=>t&&(String(t.id)===player.teamId||t.abbreviation===player.team));
   const score=player.hasStats?fantasyBreakdown(player,scoring):null;
   rows.push({...player,id:String(player.id),gameId,state:status?.type?.state||'unknown',stale,
    status:status?.type?.shortDetail,teamName:team?.displayName||team?.name||'',
    logo:team?.logo||team?.logos?.[0]?.href,latest:last.get(String(player.id)),
    points:score?.total??null,parts:score?.parts});
  }
 }
 return rows;
}
export function groupTotals(rows){
 const count=state=>rows.filter(p=>p.state===state).length;
 const reported=rows.filter(p=>p.points!=null);
 const total=reported.length?Math.round(reported.reduce((sum,p)=>sum+p.points,0)*100)/100:null;
 return {total,reported:reported.length,live:count('in'),remaining:count('pre'),done:count('post'),stale:rows.some(p=>p.stale)};
}
export function playerLeaders(rows){
 return ['passing','rushing','receiving'].flatMap(category=>statLeaders(rows,category).map(p=>({
  ...p,category,yards:stat(p,category,'YDS')
 })));
}
export function createFantasyTracker(){
 let previous=new Map(),timeline=[],lead=null;
 function track(rows,at=Date.now()){
  const next=new Map();
  for(const p of rows){
   if(p.points==null)continue;
   const key=p.gameId+':'+p.id,before=previous.get(key);
   if(before!==undefined&&p.points!==before){
    timeline.unshift({at,id:p.id,gameId:p.gameId,name:p.name,points:p.points,change:Math.round((p.points-before)*100)/100});
   }
   next.set(key,p.points);
  }
  previous=next;
  timeline=timeline.filter(change=>next.has(change.gameId+':'+change.id)).slice(0,100);
  return timeline;
 }
 function leadChange(a,b){
  if(!a.reported||!b.reported||a.stale||b.stale){lead=null;return 0;}
  const margin=Math.round((a.total-b.total)*100)/100;
  const changed=lead!==null&&Math.sign(lead)!==Math.sign(margin);
  lead=margin;
  return changed?margin:0;
 }
 return {track,leadChange,resetLead(){lead=null;}};
}
