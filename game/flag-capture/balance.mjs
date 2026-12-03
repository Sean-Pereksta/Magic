// node balance.mjs [seeds per matchup and mode] [first seed] [workers]
// Each seed plays all faction pairs in both seats across all four modes.
// Only the engine chooses and resolves actions. Local mode suppresses its
// automatic opponent so both bots receive the same decision interval.
import {Worker,isMainThread,parentPort,workerData} from 'node:worker_threads';
import {availableParallelism} from 'node:os';
import {createGame,chooseAIAction,applyAction,advance,skillDef,DEFAULT_ARMY,DRAFT_ROLES,armyCost,MAPS,MODES,BOARD_SIZES,DIFFICULTIES} from './engine.mjs';

import {northView} from './bot-view.mjs';
const add=(o,k,v=1)=>{o[k]=(o[k]||0)+v};
const armies={
  standard:DEFAULT_ARMY,
  specialists:['leader','guardian','shaper','ranger','mystic'],
  rush:['leader','scout','scout','ranger','brute','scout'],
  full:DRAFT_ROLES
};
const pairs=[['bloom','chaos'],['bloom','choir'],['chaos','choir']];
const modes=Object.keys(MODES),maps=Object.keys(MAPS);
const sideOrder=['player','ai'];

function choose(s,side,recruitAt){
  const south=side==='player',v=south?northView(s):{...s};
  v.opponentMode='ai';v.aiRecruitAt=recruitAt[side];
  const a=chooseAIAction(v);
  recruitAt[side]=v.aiRecruitAt;s.rng=v.rng;
  if(!south||!a)return a;
  return a.type==='recruit'?{...a,side}:{...a,x:s.width-1-a.x,y:s.height-1-a.y};
}
function play({seed,mode,player,ai,roster,map,terrain,width,height,difficulty,priority}){
  const army=armies[roster],startingMoney=Math.max(24,armyCost(army));
  const s=createGame({seed,mode,playerFaction:player,aiFaction:ai,playerArmy:army,aiArmy:army,startingMoney,map,terrain,width,height,difficulty,opponentMode:'local'});
  const casts={},recruitAt={player:0,ai:0};
  let round=priority,commands=0;
  while(!s.winner){
    for(const seat of [round%2,1-round%2]){
      if(s.winner)break;
      const side=sideOrder[seat],action=choose(s,side,recruitAt);
      if(!action)continue;
      if(action.type==='ability'){
        const u=s.units.find(v=>v.id===action.unitId);
        add(casts,skillDef(u,action.skillIndex||0).kind);
      }
      const result=applyAction(s,action);
      if(!result.ok)throw Error(JSON.stringify({seed,mode,player,ai,side,time:s.time,action,error:result.error}));
      commands++;
    }
    round++;
    // Keep the same 50 ms simulation step as interactive play.
    for(let i=0,n=Math.round(DIFFICULTIES[difficulty].interval*20);i<n&&!s.winner;i++)advance(s,.05);
  }
  return {winner:s.factions[s.winner]||'draw',seat:s.winner,seconds:s.time,commands,casts};
}
function schedule(count,first){
  const jobs=[];
  for(let seed=first;seed<first+count;seed++)for(const [m,mode] of modes.entries()){
    // Four rosters and independent ternary contrasts. A block of 108
    // consecutive seeds balances every pair of these scenario factors.
    const n=seed-1,a=n%3,b=Math.floor(n/3)%3,c=Math.floor(n/9)%3;
    const roster=Object.keys(armies)[(n+m)%4],map=maps[(a+m)%3];
    const terrain=['balanced','sparse','wild'][(a+b+m)%3];
    const {width,height}=BOARD_SIZES[(a+c+m+1)%3];
    const difficulty=['normal','hard','expert'][(a+2*b+c+m)%3];
    const priority=(Math.floor(n/4)+m)%2;
    for(const [a,b] of pairs)for(const [player,ai] of [[a,b],[b,a]]){
      jobs.push({seed,mode,player,ai,roster,map,terrain,width,height,difficulty,priority});
    }
  }
  return jobs;
}
function summarize(rows){
  const groups={},casts={};let commands=0,seconds=0,timeouts=0;
  for(const r of rows){
    commands+=r.commands;seconds+=r.seconds;if(r.seconds>=180)timeouts++;
    for(const [k,v] of Object.entries(r.casts))add(casts,k,v);
    const matchup=[r.player,r.ai].sort().join('/');
    for(const key of ['all',r.mode,r.roster,r.difficulty,r.map,r.terrain,r.width+'x'+r.height,matchup,r.mode+' '+matchup]){
      const group=groups[key]??={games:0,playerWins:0,draws:0};
      group.games++;if(r.seat==='player')group.playerWins++;if(r.seat==='draw')group.draws++;
      for(const f of [r.player,r.ai]){
        const p=group[f]??={games:0,wins:0,draws:0};
        p.games++;if(r.winner===f)p.wins++;if(r.seat==='draw')p.draws++;
        p.scorePct=+(100*(p.wins+.5*p.draws)/p.games).toFixed(2);
      }
    }
  }
  return {games:rows.length,commands,meanSeconds:+(seconds/rows.length).toFixed(2),timeouts,groups,casts};
}
if(!isMainThread)parentPort.postMessage(workerData.map(job=>({...job,...play(job)})));
else {
  const [count=4,first=1,workers=Math.min(8,availableParallelism())]=process.argv.slice(2).map(Number);
  if(![count,first,workers].every(n=>Number.isSafeInteger(n)&&n>0))throw Error('Expected positive integers: seed count, first seed, workers');
  const start=performance.now(),jobs=schedule(count,first),batches=Array.from({length:Math.min(workers,jobs.length)},()=>[]);
  jobs.forEach((job,i)=>batches[i%batches.length].push(job));
  const rows=(await Promise.all(batches.map(workerData=>new Promise((resolve,reject)=>{
    const worker=new Worker(new URL(import.meta.url),{workerData});
    worker.once('message',resolve);worker.once('error',reject);
  })))).flat().sort((a,b)=>a.seed-b.seed||a.mode.localeCompare(b.mode)||a.player.localeCompare(b.player)||a.ai.localeCompare(b.ai));
  console.log(JSON.stringify({first,count,workers,elapsedSeconds:+((performance.now()-start)/1000).toFixed(2),...summarize(rows),rows}));
}
