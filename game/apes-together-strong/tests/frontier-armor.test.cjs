'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const root=path.resolve(__dirname,'..');
const build=require('../frontier-armor-build.cjs');
async function game(){
  const manifest={characters:{atlases:[],frames:{}},march:{atlases:[]}},sources={};
  build(path.join(root,'assets/visual'),manifest,sources);
  const loads=[];
  class Image{
    set src(url){
      this.url=url;
      if(url.startsWith('data:')){
        this.naturalWidth=2448;this.naturalHeight=1680;queueMicrotask(()=>this.onload());
      }else loads.push(this);
    }
  }
  class Game{move(a,x,y,speed){return speed}hurt(a,n){return n}apeDamage(a,n){return n}}
  class Kingdom{tick(){}}
  class Renderer{draw(){}}
  const env={console,setTimeout,clearTimeout,Image,ATS_VISUAL_BUNDLE:{manifest,sources},ATSGame:Game,
    ATSKingdom:Kingdom,ATSRenderer:Renderer,ATSHabitats:{label:()=> 'Lantern Karst'}};
  env.window=env;vm.createContext(env);
  for(const file of ['visual-assets','character-art','outfit-art','regalia']){
    vm.runInContext(fs.readFileSync(path.join(root,file+'.js'),'utf8'),env,{filename:file+'.js'});
  }
  await env.ATSVisualAssets.ready;
  return {env,loads,manifest,g:new Game(),kingdom:new Kingdom()};
}
const species=['gorilla','chimpanzee','orangutan','gibbon','mandrill','capuchin'];
const armor=['reedrunner','basalt-warden','suncrest-marshal'];
function finishLoads(loads){
  for(const image of loads.splice(0)){image.naturalWidth=3264;image.naturalHeight=480;image.onload();}
}
test('all 18 full-body suits resolve in the playable renderer, including every heading and offline pose',async()=>{
  const {env,loads,manifest}=await game(),art=env.ATSCharacterArt,assets=env.ATSVisualAssets;
  assert.equal(manifest.frontierArmor.sheets.length,36);
  for(const kind of species)for(const set of armor){
    const a={id:'test',species:kind,regalia:set,hp:50,maxHp:50,state:'settled',dir:0};
    const base='march-armor-'+kind+'-'+set,extra='action-armor-'+kind+'-'+set;
    for(const [fields,clip] of [[{},'breathe'],[{_frontierSeated:true},'rest'],[{state:'charge',moving:true},'charge'],
      [{frontierGesture:{kind:'signal',from:1,until:2,angle:0}},'signal']]){
      const p=art.resolve({...a,...fields},1.5);
      assert.equal(p.atlas,extra+'-compact');assert.equal(p.frontierClip,clip);
      assert.equal(p.mirror,false);assert.ok(art.frameRect(p.atlas,p.row,p.column).hands.left);
    }
    const travel=art.resolve({...a,moving:true},1.5);assert.equal(travel.atlas,base+'-compact');
    const death=art.resolve({...a,hp:0,deathAge:2},1.5);assert.equal(death.column,33);
    assert.equal(death.atlas,base+'-compact');
    const rows=new Set();
    for(let d=0;d<360;d+=5){
      const p=art.resolve({...a,dir:d*Math.PI/180},1.5);
      rows.add(p.row);assert.equal(p.mirror,false);
    }
    assert.equal(rows.size,8);
  }
  assert.equal(loads.length,2,'At most two full images decode simultaneously');
  for(const img of loads.splice(0))img.onerror();
  assert.equal(assets.status,'ready');
  assert.equal(assets.cacheStats().frontierBytes,0);
});
test('charged and command courses retain whole characters under a pinned texture budget',async()=>{
  const {env,loads}=await game(),assets=env.ATSVisualAssets;
  const all=species.flatMap(kind=>armor.map(set=>'characters-march-armor-'+kind+'-'+set));
  for(const id of all){assets.get(id);finishLoads(loads)}
  const stats=assets.cacheStats();
  assert.ok(stats.frontierBytes<=stats.frontierLimit);
  // Pin a working set explicitly, then verify overflow serves the embedded suit.
  assets.beginFrame();
  for(const id of all){assets.get(id);finishLoads(loads)}
  for(const id of all){
    const name=id.slice('characters-'.length);
    assert.ok(assets.get(id)||assets.get('characters-'+assets.compactFor(name)));
  }
  finishLoads(loads);
  assert.ok(assets.cacheStats().frontierBytes<=stats.frontierLimit);
});
test('a named governor receives a chosen sidegrade from a staffed regional forge after a save',async()=>{
  const {env,g,kingdom,loads}=await game();
  const worker={id:'w',x:0,y:0,settlementId:'home',job:'workshop',state:'settled',hp:10};
  const governor={id:'g',species:'capuchin',x:0,y:0,settlementId:'home',state:'settled',hp:10,
    outfit:{body:'heavyArmor',weapon:'club'},regalia:'sovereign'};
  const s={id:'home',population:100,governorId:'g',x:0,y:0,wood:100,food:100,
    structures:[{kind:'workShelter',hp:20,stage:4,staffedBy:'w',x:0,y:0}]};
  g.apes=[worker,governor];g.apesById=new Map(g.apes.map(a=>[a.id,a]));g.population=200;
  g.time=0;g.world={};g.equipment={};g.kingdom=kingdom;kingdom.game=g;kingdom.event=()=>{};
  kingdom.tick(s);
  Object.assign(s.forge.stock,{iron:3,resin:1,crystal:2});
  s.forge.order={id:'suncrest-marshal',left:1,recipientId:'g'};
  for(g.time=1;g.time<=26;g.time++){
    if(g.time===12)s.forge=JSON.parse(JSON.stringify(s.forge));
    kingdom.tick(s);
  }
  assert.equal(governor.regalia,'suncrest-marshal');assert.equal(governor.outfit.weapon,'club');
  assert.equal(worker.regalia,undefined);assert.equal(s.wood,92);assert.equal(s.food,95);
  assert.equal(s.forge.order,null);assert.equal(env.ATSRegalia.survey({},0,0).material,'crystal');
  const cue=env.ATSCharacterArt.resolve({...worker,frontierGesture:{from:0,until:2,kind:'signal',angle:0}},1);
  assert.equal(cue.state,'command');assert.equal(cue.event,'frontierSignal');
  finishLoads(loads);
});
