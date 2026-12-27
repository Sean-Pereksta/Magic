import test from 'node:test';
import assert from 'node:assert/strict';
import {newSave,advance,validate} from './core.mjs';
import {LANDS} from './lands.mjs';
import {itinerary,journeyView,pathPoint,journeyBook,claimDestination,recordJourney,JOURNEY} from './journeys.mjs';

test('every region has 864 distinct ordered journeys and three reachable stories',()=>{
  for(const [index,land] of LANDS.entries()){
    const seen=new Set(),tasks=new Set();
    for(let i=0;i<864;i++){
      const {entrance,crossing,arrival,light,task}=itinerary(index,i);
      seen.add([entrance,crossing,arrival,light,task].join('-'));tasks.add(task);
    }
    assert.equal(seen.size,864,land.name);
    assert.equal(tasks.size,3,land.name);
  }
});

test('route selection survives reload and respects the encounter cap',()=>{
  const s=newSave('Legs','capuchin','practice',1);
  s.run.nextEncounter=9999;s.run.nextCamp=83;
  assert.equal(advance(s,128,128,0),83);
  const p=journeyView(s);
  assert.equal(p.distance,83);
  assert.equal(p.stage,1);
  assert.equal(p.waiting,0);
  const copy=validate(JSON.parse(JSON.stringify(s)));
  assert.deepEqual(journeyView(typeof copy==='object'?copy:s),p);
  assert.equal(advance(s,25,25,0),0);
  assert.equal(journeyView(s).distance,83);
});

test('walking along a painted path moves feet monotonically toward the doorway',()=>{
  const s=newSave('Walk','capuchin','gps',3);
  for(const land of LANDS){
    for(let i=0;i<10;i++){
      const v=journeyView(s,land.id),line=v.painting[2];
      let last=Infinity;
      for(let t=0;t<=100;t++){
        const pos=pathPoint(line,t/100,v.mirrored);
        assert.ok(pos.y<=last,land.name+' '+t);
        assert.ok(pos.x>=0&&pos.x<=100);
        last=pos.y;
      }
      assert.ok(Math.abs(last-line.at(-1)[1])<.001);
      recordJourney(s,land.id,76.21);
    }
  }
});

test('deferred visits survive across regions and cannot be claimed twice',()=>{
  const s=newSave('Visit','capuchin','practice',9);
  for(const land of LANDS){
    const id=land.id;
    recordJourney(s,id,JOURNEY*5);
    assert.equal(journeyView(s,id).waiting,5);
    const prior=s.run.fruit,ready=journeyView(s,id);
    assert.equal(ready.progress,1);
    assert.equal(ready.atGoal,true);
    assert.throws(()=>claimDestination(s,id,0,3));
    const first=claimDestination(s,id,0,0);
    assert.ok(first.first);
    assert.equal(s.run.fruit,prior+2);
    assert.throws(()=>claimDestination(s,id,0,0));
    for(let i=1;i<5;i++)claimDestination(s,id,i,i%3);
    assert.equal(journeyView(s,id).badges,7);
    assert.equal(journeyView(s,id).stock,13);
    assert.equal(journeyView(s,id).waiting,0);
  }
  assert.equal(journeyBook(s).length,13);
  validate(JSON.parse(JSON.stringify(s)));
});
