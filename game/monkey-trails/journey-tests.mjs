import test from 'node:test';
import assert from 'node:assert/strict';
import {newSave,advance,validate} from './core.mjs';
import {LANDS} from './lands.mjs';
import {itinerary,journeyView,pathPoint,journeyBook,claimDestination,recordJourney,JOURNEY} from './journeys.mjs';

test('every region has 864 distinct ordered journeys and six reachable destination stories',()=>{
  for(const [index,land] of LANDS.entries()){
    const seen=new Set(),tasks=new Set(),variants=new Set();
    for(let i=0;i<864;i++){
      const {entrance,crossing,arrival,light,task,stamp,variant}=itinerary(index,i);
      if(i%6===0)tasks.clear();
      variants.add(variant);tasks.add(stamp);
      assert.equal(tasks.size,i%6+1,land.name);
      seen.add([entrance,crossing,arrival,light,task].join('-'));
    }
    assert.equal(seen.size,864,land.name);
    assert.equal(tasks.size,6,land.name);
    assert.equal(variants.size,864);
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
    recordJourney(s,id,JOURNEY*7);
    assert.equal(journeyView(s,id).waiting,7);
    const prior=s.run.fruit,ready=journeyView(s,id);
    assert.equal(ready.progress,1);
    assert.equal(ready.atGoal,true);
    assert.throws(()=>claimDestination(s,id,0,3));
    const first=claimDestination(s,id,0,0);
    assert.ok(first.first);
    assert.equal(s.run.fruit,prior+2);
    assert.throws(()=>claimDestination(s,id,0,0));
    for(let i=1;i<7;i++)claimDestination(s,id,i,i%3);
    assert.equal(journeyView(s,id).badges,63);
    assert.equal(journeyView(s,id).stock,20);
    assert.equal(journeyView(s,id).waiting,0);
  }
  assert.equal(journeyBook(s).length,13);
  validate(JSON.parse(JSON.stringify(s)));
});

test('movement samples every bend and stays inside the Frostpeak parapets in either direction',async()=>{
 const {passageFrames}=await import('./paint-walk.mjs');
 const {PAINTINGS,passage}=await import('./path-art.mjs');
 const line=PAINTINGS[4][2];
 // Ground coordinates from the snow deck on the 600 by 900 layout.
 const checkPoints=[[194,382],[272,354],[309,346],[362,329],[390,317]];
 const points=passageFrames(line,0,1);
 const ground=points.map(frame=>[parseFloat(frame.ground.left)*6,parseFloat(frame.ground.top)*9]);
 for(const [x,y] of checkPoints){
  const error=Math.min(...ground.map(([u,v])=>Math.hypot(u-x,v-y)));
  assert.ok(error<9,'Footfall near '+x+','+y+' was off by '+error);
 }
 for(let region=0;region<13;region++)for(let part=0;part<9;part++){
  const route=passage(region,part)[2];
  const forward=passageFrames(route,.21,.62),back=passageFrames(route,.21,.62,true);
  assert.ok(forward.length>40);
  for(let i=0;i<forward.length;i++){
    const a=forward[i],b=back[i];
    assert.ok(Math.abs(parseFloat(a.ground.left)+parseFloat(b.ground.left)-100)<.01);
    assert.equal(a.ground.top,b.ground.top);
    assert.equal(a.ground.width,b.ground.width);
    if(i)assert.ok(parseFloat(forward[i-1].ground.top)>=parseFloat(a.ground.top));
  }
 }
});

test('older saved gates have the right task, actual gift and bonus preview without spending anything',async()=>{
  const {visitSheet,stampBook}=await import('./paint-walk.mjs');
  const {startRoots,earnSeeds,purchaseRoot,career}=await import('./trail-ledger.mjs');
  const s=newSave('Postbox','macaque','practice',7);
  earnSeeds(s,500);
  for(let i=0;i<14;i++)purchaseRoot(s,'artisans',i);
  startRoots(s);
  for(const land of LANDS){
    recordJourney(s,land.id,JOURNEY*9+20);
    let awarded=0;
    for(let round=0;round<9;round++){
      const v=journeyView(s,land.id),waiting=itinerary(v.index,round);
      assert.equal(v.pending.task,waiting.stamp);
      assert.equal(v.pending.goal,v.gates[waiting.gate]);
      if(round%2===0)assert.notEqual(v.pending.goal,v.goal);
      const before=structuredClone(s);
      const sheet=visitSheet(s,land.id),book=stampBook(s);
      assert.deepEqual(s,before);
      assert.ok(sheet.includes('<h2>'+v.pending.goal+'</h2>'));
      assert.ok(sheet.includes('<h3>'+v.pending.name+'</h3>'));
      assert.ok(book.includes(v.waiting+' ready · '+v.pending.goal));
      const previous=career(s).seeds;
      const received=claimDestination(s,land.id,round,round%3);
      assert.equal(career(s).seeds,previous+1);
      assert.equal(received.first,round<6);
      assert.equal(received.name,v.pending.name);
      assert.ok(sheet.includes('+'+received.stock+' '+v.material+' · +1 sun seed'));
      awarded+=received.stock;
    }
    assert.equal(journeyView(s,land.id).stock,awarded);
    assert.ok(awarded>24);
    assert.equal(journeyView(s,land.id).pending,null);
  }
});

test('the art preview predicts the exact following stage without advancing any game state',async()=>{
  const {nextPainting,STAGE}=await import('./journeys.mjs');
  const {trailUnderlay}=await import('./paint-walk.mjs');
  const s=newSave('View','howler','practice',55);
  for(const {id} of LANDS){
    recordJourney(s,id,STAGE*.75);
    for(let i=0;i<18;i++){
      const view=journeyView(s,id),before=JSON.stringify(s),next=nextPainting(view);
      assert.equal(JSON.stringify(s),before);
      const backup=trailUnderlay(view.painting[2]);
      assert.ok(backup.includes('pt-road-ink')&&!backup.includes('NaN'));
      recordJourney(s,id,STAGE);
      assert.deepEqual(next,journeyView(s,id).painting);
    }
  }
});

test('paint prefetch respects data saver and backs off broken images between walking fixes',async t=>{
  const {warmScenery}=await import('./paint.mjs');
  const oldImage=Object.getOwnPropertyDescriptor(globalThis,'Image');
  const oldNavigator=Object.getOwnPropertyDescriptor(globalThis,'navigator');
  t.after(()=>{
    if(oldImage)Object.defineProperty(globalThis,'Image',oldImage);
    else delete globalThis.Image;
    if(oldNavigator)Object.defineProperty(globalThis,'navigator',oldNavigator);
    else delete globalThis.navigator;
  });
  const device={onLine:false,connection:{saveData:false,effectiveType:'4g'}},requests=[];
  Object.defineProperty(globalThis,'navigator',{configurable:true,value:device});
  let now=100000;
  t.mock.method(Date,'now',()=>now);
  globalThis.Image=class{
    set src(url){
      requests.push([url.split('/').pop(),this.fetchPriority]);
      queueMicrotask(()=>requests.length===1?this.onerror():this.onload());
    }
  };
  const show=async()=>{warmScenery('test-journey');await new Promise(resolve=>setImmediate(resolve))};
  await show();
  device.onLine=true;device.connection.saveData=true;await show();
  device.connection.saveData=false;device.connection.effectiveType='2g';await show();
  assert.deepEqual(requests,[]);
  device.connection.effectiveType='4g';
  await show();now+=12000;await show();
  assert.deepEqual(requests,[['test-journey.webp','low']]);
  now+=19000;await show();now+=50000;await show();
  assert.equal(requests.length,2);
});
