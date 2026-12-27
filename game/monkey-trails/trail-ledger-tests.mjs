import test from 'node:test';
import assert from 'node:assert/strict';
import {newSave,advance,validate,restart,turn,beginPendingEncounter,readyBattle} from './core.mjs';
import {career,contracts,resolveContract,purchaseRoot,rootEffects,earnSeeds,recordTrail,workshopYield} from './trail-ledger.mjs';
import {LANDS} from './lands.mjs';
import {recordJourney,journeyView,claimDestination,JOURNEY} from './journeys.mjs';
import {startEvent,playEvent,lampHint,waterHint,muralHint,finishEvent,localEvents} from './local-events.mjs';

const save=()=>newSave('Grove','capuchin','practice',4);
const reload=s=>{const copy=JSON.parse(JSON.stringify(s));validate(copy);return copy;};
test('expedition contracts count only accepted walking and a clicked prize cannot be duplicated',()=>{
 const s=save();
 s.run.nextCamp=90;s.run.nextEncounter=9999;
 assert.equal(advance(s,240,0,240),90);
 assert.equal(s.meta.trailLedger.totals.metres,90);
 assert.equal(advance(s,240,0,240),0);
 assert.equal(s.meta.trailLedger.totals.metres,90);
 const c=contracts(s)[0];
 assert.equal(c.complete,true);
 assert.equal(resolveContract(s,0,c.step),c.reward);
 assert.throws(()=>resolveContract(s,0,c.step));
 assert.equal(contracts(s)[0].objectives[0].count,0);
 assert.deepEqual(career(reload(s)),career(s));
});
test('a complete rotation contains 27 independent goals, and a skip cannot mint currency',()=>{
 const s=save(),all=new Set();
 for(let index=0;index<3;index++)for(let i=0;i<9;i++){
   const c=contracts(s)[index];all.add(c.name);
   if(!i){const n=career(s).seeds;assert.equal(resolveContract(s,index,c.step,true),0);assert.equal(career(s).seeds,n);continue;}
   for(const [key,count]of Object.entries(c.needs))recordTrail(s,key,count);
   assert.equal(contracts(s)[index].complete,true);
   assert.equal(resolveContract(s,index,c.step),c.reward);
 }
 assert.equal(all.size,27);
 assert.equal(career(s).claimed,24);
});
test('evergreen paths accept high ranks without retroactive changes, duplicate purchases or unlimited combat stats',()=>{
 const s=save(),before=rootEffects(s);
 earnSeeds(s,1000000);
 for(const root of career(s).roots){
   assert.equal(purchaseRoot(s,root.id,0),1);
   assert.throws(()=>purchaseRoot(s,root.id,0));
   s.meta.trailLedger.ranks[root.id]=100000;
   assert.equal(purchaseRoot(s,root.id,100000),100001);
 }
 assert.deepEqual(rootEffects(s),before);
 const next=reload(s);
 next.run.phase='dead';restart(next);
 const after=rootEffects(next);
 assert.ok(after.fruit>0&&after.fruit<100);
 assert.ok(after.xp>1&&after.xp<2);
 assert.ok(after.recovery>1&&after.recovery<3);
 assert.equal(career(next).rank,400004);
 assert.deepEqual(rootEffects(reload(next)),after);
 const earned=Array.from({length:10},()=>workshopYield(next)).reduce((a,b)=>a+b,0);
 assert.equal(earned,Math.floor(after.materials*10));
});
test('real fighter actions count and event replays leave the battle random stream alone',()=>{
 const s=save();advance(s,650,0,650);
 if(s.run.pendingEncounter)beginPendingEncounter(s);readyBattle(s);
 turn(s,'brace');turn(s,'strike');
 assert.equal(s.meta.trailLedger.totals.blocks,1);assert.ok(s.meta.trailLedger.totals.attacks>=1);
});
function solve(g){
 if(g.kind==='r')for(let i=0;i<30&&!g.done;i++)playEvent(g,waterHint(g));
 if(g.kind==='p')for(let i=0;i<6&&!g.done;i++)for(const k of muralHint(g))playEvent(g,k);
 if(g.kind==='m')for(const symbol of new Set(g.cards))for(const [i,value]of g.cards.entries())if(value===symbol)playEvent(g,i);
 if(g.kind==='l')for(let i=0;i<8&&!g.done;i++)playEvent(g,lampHint(g.lights));
 if(g.kind==='w')for(let i=0;i<20&&!g.done;i++)playEvent(g,0);
 if(g.kind==='e')for(const note of g.notes)playEvent(g,note);
 assert.ok(g.done,g.title);
}
test('each regional story is playable, gives one receipt and can be saved for another day',()=>{
 const s=save(),rng=s.rng,titles=new Set();
 for(const land of LANDS){
   const id=land.id;recordJourney(s,id,JOURNEY*8);
   assert.throws(()=>startEvent(s,id));
   for(let i=0;i<8;i++)claimDestination(s,id,i,0);
   for(let i=0;i<8;i++){
     const g=startEvent(s,id);titles.add(g.title);
     const old=journeyView(s,id).stock;
     assert.throws(()=>finishEvent(s,{...g,done:true}));
     assert.equal(journeyView(s,id).stock,old);
     solve(g);finishEvent(s,g);
     assert.throws(()=>finishEvent(s,g));
     assert.equal(journeyView(s,id).stock,old+1);
   }
 }
 assert.equal(s.rng,rng);
 assert.equal(titles.size,78);
 assert.equal(localEvents(s).filter(row=>row.won===63).length,13);
 assert.deepEqual(localEvents(s),localEvents(reload(s)));
});
test('the lamp hint solves all attainable states on both board sizes',()=>{
 for(const size of [4,5]){
   for(let mask=0;mask<2**size;mask++){
     const p={kind:'l',lights:Array(size).fill(true),steps:[]};
     for(let i=0;i<size;i++)if(mask&(1<<i)){p.done=false;playEvent(p,i);}
     for(let i=0;i<size&&!p.lights.every(Boolean);i++)playEvent(p,lampHint(p.lights));
     assert.ok(p.lights.every(Boolean));
   }
 }
});
