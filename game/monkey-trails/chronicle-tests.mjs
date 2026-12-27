import {test} from 'node:test';
import assert from 'node:assert/strict';
import {existsSync} from 'node:fs';
import * as C from './core.mjs';
import * as Region from './regional-adventures.mjs';
import {LANDS} from './lands.mjs';
import * as Board from './quest-board.mjs';
import * as Book from './chronicle.mjs';
import * as UI from './chronicle-ui.mjs';

function make(){
 const s=C.newSave('Paw','langur','practice',481);
 s.world.totalDistance=310000;
 s.run.distance=12000;
 C.landProgress(s);
 return s;
}
function completed(){
 const s=make(),a=Region.normalizeAdventures(s);
 for(const region of Region.REGION_ADVENTURES){
   a.regions[region.id].claimed=region.steps.map(t=>t.id);
   a.regions[region.id].stepId=null;
 }
 return C.validate(s);
}

test('all 91 pages follow the actual quest and claims, with no separate unlock counter',()=>{
 const s=make(),names=new Set();
 for(const [i,land] of LANDS.entries()){
   C.selectLand(s,land.id);
   const species=Object.keys(C.SPECIES).filter(id=>Region.speciesHomes(id).includes(land.id)&&C.SPECIES[id].types.some(t=>land.types.includes(t)));
   const story=Region.adventureView(s,land.id);
   assert.equal(story.title,Book.chapters[i].title);
   for(const [n,step] of story.steps.entries()){
     const key=i*7+n;
     assert.throws(()=>Book.scene(s,key));
     if(['distance','objects'].includes(step.kind))Region.advanceAdventures(s,step.goal);
     else if(step.kind==='seen'){
       assert.ok(species.length>=step.goal,land.name+' has enough local companions');
       Region.recordAdventureEvent(s,'seen',1,land.id,{species:species.slice(0,step.goal)});
     }else{
       if(step.kind==='guardian')assert.equal(Region.guardianChallenge(s).landId,land.id);
       Region.recordAdventureEvent(s,step.kind,step.goal,land.id);
     }
     const b=Board.questBoard(s,land.id);
     const offer=b.ready.find(r=>r.kind==='chapter');
     assert.ok(offer,land.name+' '+n+' '+step.kind);
     const [r]=Board.collectBoard(s,land.id,[offer.key]);
     assert.equal(Book.chapterForReceipt(r.key),key);
     assert.throws(()=>Board.collectBoard(s,land.id,[offer.key]));
     const page=Book.scene(s,key);
     assert.equal(page.n,n);
     assert.equal(page.sheet,i+1);
     assert.ok(page.alt.length>20);
     names.add(page.title);
     assert.doesNotMatch(UI.reader(s,key),/undefined|NaN/);
     Book.markRead(s,key);
   }
 }
 assert.equal(names.size,91);
 assert.equal(Book.journal(s).total,91);
 assert.equal(Book.journal(s).complete,13);
 assert.equal(Book.journal(s).made,0);
 assert.equal(Book.journal(s).unlocked,false);
 assert.equal(Book.journal(s).unread,0);
 for(let i=0;i<=14;i++)assert.ok(existsSync(new URL('./paint/'+Book.sheetName(i)+'.webp',import.meta.url)));
});

test('choices return in later districts, persist across restart, and replay never grants anything',()=>{
 for(let option=0;option<2;option++){
   const s=completed(),before=structuredClone(s);
   Book.markRead(s,Book.INTRO);
   Book.setQuiet(s,true);
   for(const [i,story] of Book.chapters.entries()){
     const key=Book.pageKey(i,3);
     const response=Book.decide(s,key,option);
     assert.equal(response.reply,story.decision[option][1]);
     assert.throws(()=>Book.decide(s,key,1-option));
     assert.equal(Book.scene(s,key+3).echo,story.decision[option][2]);
     if(story.echo)assert.equal(Book.scene(s,key-1).echo,story.echo[1+option]);
     Book.markRead(s,key);
     assert.match(UI.reader(s,key),/Your decision/);
   }
   assert.deepEqual({...s,meta:{...s.meta,chronicle:undefined}},{...before,meta:{...before.meta,chronicle:undefined}});
   const saved=JSON.stringify(s.meta.chronicle);
   s.run.phase='dead';C.restart(s);
   const reloaded=C.validate(JSON.parse(JSON.stringify(s)));
   assert.equal(JSON.stringify(reloaded.meta.chronicle),saved);
   assert.equal(Book.journal(reloaded).quiet,true);
   assert.ok(Book.journal(reloaded).unlocked);
   assert.doesNotMatch(UI.library(reloaded),/undefined|NaN/);
 }
});

test('every ending requires decisions in every district and is stable after another load',()=>{
 const s=completed();
 for(let i=12;i>=0;i--){
   assert.throws(()=>Book.scene(s,Book.FINALE));
   assert.equal(Book.scene(s,i*7+2).echo,null,'other regions can be played first');
   Book.decide(s,i*7+3,i%2);
 }
 assert.ok(Book.journal(s).unlocked);
 for(const [option,ending] of Book.endings.entries()){
   const copy=structuredClone(s);
   const final=Book.decide(copy,Book.FINALE,option);
   assert.equal(final.title,ending.title);
   assert.ok(final.letters.length>=5);
   assert.throws(()=>Book.decide(copy,Book.FINALE,(option+1)%3));
   assert.deepEqual(Book.scene(C.validate(JSON.parse(JSON.stringify(copy))),Book.FINALE),final);
   assert.doesNotMatch(UI.reader(copy,Book.FINALE),/undefined|NaN/);
 }
});

test('quiet mode and invalid old saves cannot invent decisions, choices, receipts or endings',()=>{
 const s=make();
 const x=structuredClone(s);
 assert.throws(()=>Book.decide(s,Book.INTRO,1));
 for(const k of [undefined,NaN,91,93,-2,0,3,34,90]){
   assert.throws(()=>Book.markRead(s,k));assert.throws(()=>Book.decide(s,k,0));
 }
 assert.deepEqual(s,x);
 s.meta.chronicle={quiet:'yes',read:{'emerald-jungle':127},decisions:{'emerald-jungle':0},ending:1};
 C.validate(s);
 assert.deepEqual(s.meta.chronicle,{version:1,intro:false,quiet:false,read:{},decisions:{},ending:null});
 assert.equal(Book.journal(s).resume,Book.INTRO);
});
