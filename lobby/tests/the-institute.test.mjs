import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import vm from 'node:vm';
import {boards,boardFor,checkpoint,clearedCount,rank,retainBest} from '../institute-standings.mjs';

const root=new URL('../../',import.meta.url);
const cache=new Map();
function source(name) {
  if (!cache.has(name)) {
    const path='game/the-institute/'+name;
    const file=new URL(path,root);
    // The lobby workflow checks out only selected folders. Load these
    // files from that same commit when running in its sparse tree.
    cache.set(name,existsSync(file) ? readFileSync(file,'utf8') :
      execFileSync('git',['show','HEAD:'+path],{cwd:root,encoding:'utf8'}));
  }
  return cache.get(name);
}
const shared=readFileSync(new URL('../institute-standings.mjs',import.meta.url),'utf8');
const publicSite = 'https://sean-pereksta.github.io/The-Institute-Play/';
const origin = new URL(publicSite).origin;

// Load the real parent page modules. A local test double replaces only the Firebase client.
async function launch(path) {
  const node = () => ({add() {}, addEventListener() {}, contentWindow:{}});
  const elements = new Map();
  let frame, receive, ready;
  const connected = new Promise(resolve=>{ready=resolve;});
  const records=[];
  const context=vm.createContext({
    URL, URLSearchParams, Option:class {},
    location:new URL('/game/the-institute/'+path,'https://www.catnmice.com/'),
    sessionStorage:{getItem:()=>JSON.stringify({token:'ticket',uid:'private',name:'Player'})},
    document:{
      createElement(tag) {assert.equal(tag,'iframe');return node();},
      getElementById(id) {if (!elements.has(id)) elements.set(id,node());return elements.get(id);},
      body:{append(el){frame=el;}}
    },
    addEventListener(type,fn) {if (type==='message') receive=fn;}
  });
  const profile=new vm.SyntheticModule(['connect'],function(){
    this.setExport('connect',expected=>{
      ready(expected);
      return {record:r=>records.push(r)};
    });
  },{context});
  await profile.link(()=>assert.fail());
  await profile.evaluate();
  const parent=new vm.SourceTextModule(source('hall.mjs'),{
    context,
    importModuleDynamically:async spec=>{
      assert.match(spec,/^\.\/profiles\.mjs(?:\?|$)/);
      return profile;
    }
  });
  await parent.link(spec=>{
    if (spec.split('?')[0]==='../../lobby/institute-standings.mjs') {
      return new vm.SourceTextModule(shared,{context});
    }
    assert.match(spec,/^\.\/standings\.mjs(?:\?|$)/);
    return new vm.SourceTextModule(source('standings.mjs'),{context});
  });
  await parent.evaluate();
  assert.ok(frame);
  assert.equal(frame.referrerPolicy,'origin');
  assert.equal((await connected).uid,'private');
  return {frame, receive, records};
}

test('The Institute opens the expected game without disclosing the lobby ticket or profile',async()=>{
  assert.match(source('index.html'),/src="\.\/hall\.mjs/);
  for (const [params,expected] of [
    ['','?hub=1'],
    ['&play=1','?play=1&hub=1'],
    ['&online=1','lobbies/?hub=1'],
    ['&online=1#code=2468','lobbies/?hub=1#code=2468'],
    ['#code=2468','lobbies/?hub=1#code=2468']
  ]) {
    const {frame}=await launch('?run=ticket&uid=private&username=Player'+params);
    assert.equal(frame.src,publicSite+expected);
  }
});

test('Last Stand checks both the source window and origin before accepting a score',async()=>{
  const {frame,receive,records}=await launch('?run=ticket&play=1');
  const data={type:'institute-score',waves:1,defeated:9,skill:1,seats:1,ended:false};
  const event={data,origin,source:frame.contentWindow};
  receive({...event,origin:'https://example.org'});
  receive({...event,source:{}});
  receive({...event,data:{...data,defeated:11}});
  assert.equal(records.length,0);
  receive(event);
  assert.equal(records.length,1);
  assert.equal(records[0].waves,1);
  receive({...event,data:{...data,seats:5,defeated:21}});
  receive({...event,data:{...data,seats:6,defeated:24}});
  assert.equal(records.length,2);
  assert.equal(records[1].seats,5);
  assert.equal(records[1].defeated,21);
});

test('Last Stand allows endless runs on 25 boards and counts partial kills only at defeat',()=>{
  assert.equal(new Set(boards.map(b=>b.id)).size,25);
  for(const b of boards) {
    for (const waves of [0,1,4,5,9,10,15,100,10000]) {
      const defeated=clearedCount(b,waves);
      const clear={skill:b.skill,seats:b.seats,waves,defeated,ended:false};
      assert.equal(checkpoint(clear).b,b);
      const next=clearedCount(b,waves+1);
      assert.equal(checkpoint({...clear,defeated:next-1}),null);
      assert.ok(checkpoint({...clear,defeated:next-1,ended:true}));
      assert.equal(checkpoint({...clear,defeated:next,ended:true}),null);
      assert.ok(rank(waves+1,next)>rank(waves,next-1));
    }
  }
  assert.equal(clearedCount(boardFor('solo4'),100),3926);
});

test('Last Stand preserves better results and stops writes when the launching account changes',async()=>{
  const b=boardFor('coop1');
  const profile={username:'Player',chatAuthUid:'owned'};
  const binding={name:'Player',uid:'owned'};
  const path='gameStats.theInstitute.lastStand.coop1';
  const record={waves:10,defeated:clearedCount(b,10)+1,ended:true,skill:1,seats:2};
  let active=true,switchUser=false,updates=0;
  const db={};
  const api={
    doc(store,collection,id){assert.equal(store,db);assert.equal(collection,'users');assert.equal(id,binding.name);return profile;},
    serverTimestamp:()=>0,
    runTransaction(store,run){return run({
      async get(doc){if(switchUser)active=false;return {data:()=>doc};},
      update(doc,patch){
        assert.deepEqual(Object.keys(patch),[path]);
        doc.gameStats={theInstitute:{lastStand:{coop1:patch[path]}}};
        updates++;
      }
    });}
  };
  const save=r=>retainBest(api,db,binding,r,()=>active);
  assert.equal((await save(record)).waves,10);
  assert.equal((await save({...record,waves:1,defeated:12})).waves,10);
  assert.equal(updates,1);
  switchUser=true;
  await assert.rejects(save({...record,defeated:record.defeated+1}),/Profile changed/);
  assert.equal(await save(record),null);
  assert.equal(updates,1);
});
