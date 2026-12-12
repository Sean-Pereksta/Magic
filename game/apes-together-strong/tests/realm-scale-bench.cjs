'use strict';
// Optional simulation-only comparison. Pass an older source directory as the
// first argument to run both revisions with the same 2,000 real actors.
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const assert=require('node:assert/strict');
const {loadEngine,setupScenario,percentile}=require('./performance-harness.cjs');

const sources=[['current',path.resolve(__dirname,'..')]];
if(process.argv[2])sources.unshift(['baseline',path.resolve(process.argv[2])]);

function measure(directory,march){
  const env=loadEngine(directory);
  env.ATSRenderer=class {};
  env.ATSKingdomUI={};
  const extensions=['habitats','lineage','cities','squads','metropolis','frontiers','frontier-actions',
    'frontier-land','human-cities','city-response','city-defenses','village-towers','capital','regalia',
    'realm','grand-battles','regions','regional-forces','frontier-governance','frontier-war','frontier-life',
    'human-fronts','districts','trade-routes','field-armies'];
  for(const name of extensions){
    const file=path.join(directory,name+'.js');
    if(fs.existsSync(file))vm.runInContext(fs.readFileSync(file,'utf8'),env,{filename:name+'.js'});
  }

  // Only the old revision needs a raised ceiling for the matched workload.
  if(!env.ABSOLUTE_APE_CAP)env.MAX_APE_POPULATION=2000;
  const g=setupScenario(env,{apes:500,economy:true,villages:5,humans:0});
  for(let i=0;i<1500;i++){
    const village=g.settlements[i%5];
    const x=(i%25-12)*14,y=(Math.floor(i/25)-30)*14;
    if(march)g.makeApe(x,y,'follow');
    else g.makeApe(village.x+x,village.y+y,'settled',village.id);
  }
  g.refreshSettlements();
  assert.equal(g.population,2000);
  if(march){
    assert.ok(g.command('recallAll'));
    assert.equal(g.lastHordeCommand.count,2000);
  }
  g.performance.crowdPressure=true;
  const times=[];
  for(let i=0;i<150;i++){
    const start=performance.now();
    g.update(1/30,{});
    if(i>=25)times.push(performance.now()-start);
    assert.ok(g.navigation.stats.frameExpanded<=192);
    assert.ok(g.navigation.stats.queueLength<=384);
  }
  assert.equal(g.population,2000);
  const ms=value=>Number(value.toFixed(2));
  return {meanMs:ms(times.reduce((a,b)=>a+b,0)/times.length),medianMs:ms(percentile(times,.5)),
    p95Ms:ms(percentile(times,.95)),jsonCharacters:JSON.stringify(g.serialize()).length};
}
for(const march of [false,true])for(const [version,directory] of sources){
  console.log(version,march?'full recall':'five cities',measure(directory,march));
}
