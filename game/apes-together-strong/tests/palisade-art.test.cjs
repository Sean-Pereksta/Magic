'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
function scene(){
 const calls=[],noop=()=>{},gradient={addColorStop:noop};
 const context=()=>new Proxy({createLinearGradient:()=>gradient,createRadialGradient:()=>gradient},{get:(o,k)=>o[k]||((...args)=>calls.push([k,...args]))});
 const canvas=()=>({width:0,height:0,getContext:context,getBoundingClientRect:()=>({width:900,height:600})});
 const s={devicePixelRatio:1,document:{createElement:canvas},ATSNavigation:class{},ATSGame:class{},ATSUtil:{hash:()=>0}};
 s.window=s;vm.createContext(s);
 for(const name of ['render','render-details','palisade-traversal','palisade-render','character-art'])
   vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),s,{filename:name+'.js'});
 s.ATSVisualAssets={manifest:{march:true,characters:{atlases:[],frames:{}}},get:()=>null};
 s.ATSOutfitArt={marchBase:a=>'march-'+a.species,marchFor:a=>'march-'+a.species};
 const r=new s.ATSRenderer(canvas());r.time=12;r.quality='high';calls.length=0;
 return {s,r,calls,noop};
}
const crossing=()=>({wallId:'left',wallIds:['left','right'],fromX:-25,fromY:0,crestX:0,crestY:0,exitX:25,exitY:0,height:38,elapsed:0});
const actor=id=>({id,species:'gorilla',x:0,y:0,hp:100,maxHp:100,dir:Math.PI,moving:true,palisadeClimb:crossing()});

test('King and followers face the landing and use the same painted climb frame after a reload',()=>{
 const {s}=scene(),art=s.ATSCharacterArt;
 for(const id of ['king','follower']){
   const a=actor(id),frames=[];
   for(const t of [0,.12,.27,.42,.53,.63,.719]){
     a.palisadeClimb.elapsed=t;
     const p=art.resolve(a,3),reload=art.resolve(JSON.parse(JSON.stringify(a)),741);
     assert.equal(p.state,'climb');assert.equal(p.direction,art.direction(0).sector);
     assert.equal(p.column,reload.column);assert.equal(p.king,id==='king');frames.push(p.column);
     assert.equal(art.resolve(a,3,{reducedMotion:true}).column,15);
   }
   assert(new Set(frames).size>=5);assert.equal(frames.at(-1),0);
   a.palisadeClimb.exitX=-25;a.palisadeClimb.fromX=25;
   assert.equal(art.resolve(a,3).direction,art.direction(Math.PI).sector);
   delete a.palisadeClimb;assert.equal(art.resolve(a,3).state,'run');
 }
});

test('a seam crossing sorts above both panels and ignores stale distant movement interpolation',()=>{
 const {r,noop}=scene(),king=actor('king'),ape=actor('ape');
 const panels=[{id:'left',x:0,y:-38},{id:'right',x:0,y:38}];
 const world={objects:new Map(panels.map(o=>[o.id,o])),getObjects:()=>panels};
 Object.assign(ape,{_lodInterval:1,_lodAt:12,_previousX:-200,_previousY:90});
 for(const name of ['drawGround','drawObject','drawApe','drawCorpses','drawLights','drawThreats','drawEffects','drawAtmosphere','glow'])r[name]=noop;
 r.draw({time:12,king,apes:[ape],world},0);
 assert.deepEqual(Array.from(r.drawEntries.slice(0,2),e=>e.a.id),['left','right']);
 assert.deepEqual(r.renderPoint(ape),r.project(0,0));
 delete ape.palisadeClimb;ape._palisadeLandedAt=12;ape.x=25;
 assert.deepEqual(r.renderPoint(ape),r.project(25,0));
});

test('cached long panels retain the near end and preserve the uncached origin in both orientations',()=>{
 const {r,calls}=scene();r.actorSpriteBudget=2;r.drawBarrierGeometry=()=>{};
 for(const [w,h] of [[144,16],[16,144]]){
   calls.length=0;
   r.drawFieldBarrier(r.ctx,{team:'ape',kind:'barrier',w,h,hp:320,maxHp:320});
   const [,canvas,x,y]=calls.find(c=>c[0]==='drawImage');
   const [,ox,oy]=calls.find(c=>c[0]==='translate');
   assert.equal(x,-ox);assert.equal(y,-oy);assert(canvas.height-oy>=144*.21+3);
 }
});

test('construction and completed panels follow the same projected axis at multiple lengths',()=>{
 const {s,r,calls}=scene();
 for(const name of ['structure-art','living-art'])
   vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),s);
 const manifest=family=>JSON.parse(fs.readFileSync(path.join(__dirname,'../assets/visual',family,'manifest.json')));
 s.ATSVisualAssets={manifest:{settlements:manifest('settlements'),outfits:manifest('outfits')},get:()=>({})};
 for(const length of [62,132])for(const vertical of [false,true]){
   calls.length=0;
   r.drawConstruction(r.ctx,{kind:'barrier',stage:2,barrierWidth:length,barrierDir:vertical?Math.PI/2:0});
   const panelWidth=length*.8+8,unfinishedWidth=calls.find(c=>c[0]==='drawImage')[8];
   assert(Math.abs(unfinishedWidth*.86-panelWidth)<.001);
   assert.equal(calls.some(c=>c[0]==='scale'&&c[1]===-1),vertical);
   assert(Math.abs(calls.find(c=>c[0]==='transform')[2]+.4*53/unfinishedWidth-.525)<.001);
   calls.length=0;
   r.drawBarrierGeometry(r.ctx,{team:'ape',w:vertical?16:length,h:vertical?length:16},0);
   assert.equal(calls.find(c=>c[0]==='drawImage')[8],panelWidth);
   assert.equal(calls.some(c=>c[0]==='scale'&&c[1]===-1),!vertical);
   assert(Math.abs(calls.find(c=>c[0]==='transform')[2]-.3*52/panelWidth+.525)<.001);
 }
});

function upgradedScene(){
 const state=scene(),{s,r}=state;
 s.ATSKingdom=class{};s.ATSSettlements=class{};
 for(const name of ['structure-art','living-art','metropolis'])
   vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),s);
 const manifest=family=>JSON.parse(fs.readFileSync(path.join(__dirname,'../assets/visual',family,'manifest.json')));
 s.ATSVisualAssets={manifest:{settlements:manifest('settlements'),outfits:manifest('outfits')},get:id=>({id})};
 s.ATSWallArt={get:id=>({image:{id},x:2,y:3,w:120,h:176})};
 r.actorSpriteBudget=10;
 return state;
}

test('wall caches distinguish completed tiers, gates, destroyed sections and late artwork',()=>{
 const {s,r,calls}=upgradedScene(),wall={team:'ape',kind:'basic',hp:200,maxHp:200,w:96,h:16,wallTier:2};
 const draw=()=>{calls.length=0;r.drawFieldBarrier(r.ctx,wall);return calls.filter(c=>c[0]==='drawImage').map(c=>c[1].id)};
 const atlas=s.ATSWallArt;s.ATSWallArt=null;assert(draw().includes('outfits-tribal-structures'));
 s.ATSWallArt=atlas;assert(draw().includes('wall2'));
 assert(!draw().includes('wall2'),'same panel is now cached');
 wall.wallTier=3;assert(draw().includes('wall3'));
 wall.gate=true;assert(draw().includes('gate3'));
 wall.hp=55;assert(draw().includes('gate3'));
 wall.dead=true;assert(!draw().includes('gate3'));
 wall.dead=false;wall.team='human';assert(!draw().includes('gate3'));
});

test('tower art follows the actual tier in small and metropolitan villages and keeps distinct machinery',()=>{
 const {r,calls}=upgradedScene();
 r.cityOwners=new WeakMap();
 for(const kind of ['spearTower','spearBattery','spearBallista'])for(const towerTier of [1,2,3]){
   const o={kind,towerTier,stage:4,hp:200,maxHp:220};
   for(const population of [15,350]){
     r.cityOwners.set(o,{population});calls.length=0;r.drawSettlementProp(r.ctx,o);
     const draws=calls.filter(c=>c[0]==='drawImage');
     assert.equal(draws[0][1].id,'tower'+towerTier);
     assert.equal(draws.length,kind==='spearTower'?1:2);
   }
   o.hp=0;calls.length=0;r.drawSettlementProp(r.ctx,o);
   assert(!calls.some(c=>c[0]==='drawImage'&&c[1].id==='tower'+towerTier));
 }
});

test('upgrades and repairs retain a work meter without painting duplicate buildings or material piles',()=>{
 const {s,r,calls}=upgradedScene();
 s.ATSPainted={draw:()=>assert.fail('unexpected pile')};
 const meters=[];r.health=(_c,p)=>meters.push(p);
 for(const kind of ['upgradeBarrier','towerUpgrade','repairBarrier','repairFacility']){
   calls.length=0;r.drawConstruction(r.ctx,{kind,stage:2,progress:.58});
   assert(!calls.some(c=>c[0]==='drawImage'));
 }
 assert.deepEqual(meters,[.58,.58,.58,.58]);
});
