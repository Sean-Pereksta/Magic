'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {loadEngine,setupScenario}=require('./performance-harness.cjs');

test('mature cities expand capacity once per milestone, including after mobilization and reload',()=>{
  const c=loadEngine(),g=setupScenario(c,{apes:500,economy:true,villages:5,humans:0});
  assert.equal(g.stats.peakCities,5);
  assert.equal(g.populationLimit,2000);
  const village=g.settlements[0];
  for(let i=0;i<1500;i++)assert.ok(g.makeApe(0,0,'follow'));
  assert.equal(g.makeApe(0,0,'follow'),null);
  g.syncIndexes();
  const searches=g.navigation.stats.searches;
  assert.equal(g.command('recallAll'),true);
  assert.equal(g.lastHordeCommand.count,2000);
  assert.equal(g.navigation.stats.searches,searches,'one call should not pathfind for each individual');
  g.refreshSettlements();
  assert.equal(village.population,0);
  assert.equal(g.populationLimit,2000);
  const saved=JSON.parse(JSON.stringify(g.serialize()));
  const loaded=c.ATSGame.fromJSON(saved);
  assert.equal(loaded.population,2000);
  assert.equal(loaded.populationLimit,2000);
  assert.equal(loaded.apesById.size,2000);
  assert.equal(loaded.makeApe(0,0),null);
  // Distant ranks conserve real time, and new orders bypass the stagger.
  const marcher=loaded.apes[500];
  Object.assign(marcher,{x:loaded.king.x+450,y:loaded.king.y});
  loaded.performance.crowdPressure=true;
  loaded.time+=1;
  let elapsed=0,updates=0;
  for(let i=0;i<30;i++){
    loaded.time+=1/30;
    const dt=loaded.simulateActor(marcher,1/30,'ape');
    elapsed+=dt;if(dt)updates++;
  }
  assert.equal(updates,6);
  marcher.armyOrder={};
  loaded.time+=1/30;
  elapsed+=loaded.simulateActor(marcher,1/30,'ape');
  assert.ok(Math.abs(elapsed-31/30)<1e-8);
  delete marcher.armyOrder;
  loaded.apes[0].hp=0;
  assert.ok(loaded.makeApe(0,0));
  assert.equal(loaded.population,2000);
  const invalid=JSON.parse(JSON.stringify(loaded.serialize()));
  invalid.stats.peakCities=10000;
  invalid.apes.push({...invalid.apes.at(-1),id:'over-cap'});
  assert.throws(()=>c.ATSGame.fromJSON(invalid),/population limit/);
});

test('old saves unlock from the actual resident census without double counting a transfer',()=>{
  const c=loadEngine(),g=setupScenario(c,{apes:198,economy:true,villages:2,humans:0});
  const [first,second]=g.settlements;
  const newcomer=g.makeApe(first.x,first.y,'settled',first.id);
  g.refreshSettlements();
  assert.equal(g.populationLimit,1000);
  newcomer.settlementId=second.id;
  g.refreshSettlements();
  assert.equal(g.populationLimit,1000,'two cities must coexist');
  g.makeApe(first.x,first.y,'settled',first.id);
  g.refreshSettlements();
  assert.equal(g.populationLimit,1250);
  const saved=JSON.parse(JSON.stringify(g.serialize()));
  delete saved.stats.peakCities;
  const loaded=c.ATSGame.fromJSON(saved);
  assert.equal(loaded.populationLimit,1250);
  for(let i=0;i<4;i++)loaded.refreshSettlements();
  assert.equal(loaded.populationLimit,1250);
  for(let i=0;i<1048;i++)loaded.makeApe(0,0,'follow');
  const cage={type:'cage',id:'partial',x:0,y:0,count:5,prisoners:5};
  loaded.releaseCaptives(cage);
  assert.equal(loaded.population,1250);
  assert.equal(cage.count,3);
});

test('overloaded peaceful settlements stagger real residents and restore every tick upon attack',()=>{
  const c=loadEngine(),g=setupScenario(c,{apes:500,economy:true,villages:5,humans:0});
  const village=g.settlements[0];
  const a=g.settlementMembers.get(village.id).find(a=>a.state==='settled'&&!a.towerId);
  Object.assign(g.king,{x:a.x,y:a.y});
  const tick=()=>{g.time+=1/30;return g.simulateActor(a,1/30,'ape')};
  assert.equal(tick(),1/30);
  g.performance.crowdPressure=true;
  let elapsed=0,skipped=0;
  for(let i=0;i<90;i++){
    const dt=tick();elapsed+=dt;if(!dt)skipped++;
  }
  assert.equal(skipped,60);
  village.attack=true;
  elapsed+=tick();
  assert.ok(Math.abs(elapsed-91/30)<1e-8);
  assert.equal(tick(),1/30);
  assert.equal(a._lodInterval,0);
  village.attack=false;
  a.armyOrder={};
  assert.equal(tick(),1/30);
});

test('a single-row river clearance certificate cannot hide a bank or a second row',()=>{
  const w=new (loadEngine().ATSWorld)('rivers-at-scale');
  let certified=0;
  for(let row=-2;row<=2;row++)for(let x=-6000;x<=6000;x+=47){
    const base=row*2304+1320,river=w._riverInfo(x,base);
    for(const y of [river.centerY-river.width,river.centerY+river.width]){
      assert.equal(w.waterFreeBounds(x-77,y-3,x+1,y+2),false);
      assert.equal(w.waterFreeBounds(x-1,y-2,x+45,y+2),false);
    }
    if(w.waterFreeBounds(x-8,base-180,x+8,base-120)){
      certified++;
      for(let dx=-8;dx<=8;dx++){
        const r=w._riverInfo(x+dx,base);
        assert.ok(r.centerY+r.width<base-180||r.centerY-r.width>base-120);
      }
    }
  }
  assert.ok(certified>0,'dry routes near rivers avoid repeated terrain sampling');
  assert.equal(w.waterFreeBounds(-10,1200,10,4000),false);
});

test('chunk readiness is bounded, collision-safe and invalidated by eviction',()=>{
  const w=new (loadEngine().ATSWorld)('at-scale');
  w._streaming=true;
  for(let x=-1;x<=0;x++)for(let y=-1;y<=0;y++)w.chunks.set(x+','+y,{});
  const ready=x=>w.boundsReady(x,0,x,0);
  assert.equal(ready(0),true);
  for(let i=1;i<=512;i++)assert.equal(ready(768*i),false);
  assert.ok(w.chunks.boundsCache.length<=128);
  assert.equal(ready(0),true);
  w.chunks.delete('0,0');
  assert.equal(ready(0),false);
});
