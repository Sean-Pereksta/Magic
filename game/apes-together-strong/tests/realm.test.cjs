const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');

function fixture(){
 const context=vm.createContext({ATSGame:class {},ATSSiege:class {},ATSApeTactics:class {}});
 context.window=context;
 for(const file of ['champions.js','realm.js']){
  vm.runInContext(fs.readFileSync(path.join(__dirname,'..',file),'utf8'),context);
 }
 const captain={id:'a',x:0,y:0,hp:100,maxHp:100,state:'follow',trainingLevel:2};
 const carriers=['b','c'].map((id,i)=>({id,x:100+i,y:20,hp:80,state:'settled',kingdomMission:{id:'trip'}}));
 const mission={id:'trip',members:['b','c'],targetId:'king',kind:'supply',status:'traveling'};
 const g=new context.ATSGame();
 g.apes=[captain,...carriers];g.apesById=new Map(g.apes.map(a=>[a.id,a]));
 g.humanGrid=g.vehicleGrid={nearest:()=>[]};
 g.king={x:500,y:600};
 g.settlements=[{name:'Woodhaven',kingdomMissions:[mission]}];
 g.champions.assign('vanguard','a',[]);
 return {g,carriers,mission,realm:context.ATSRealm};
}

test('a saved escort tracks surviving carriers on the return leg and holds after arrival',()=>{
 const {g,realm,carriers,mission}=fixture();
 assert.equal(realm.escort(g,'vanguard','trip'),true);
 const saved=JSON.parse(JSON.stringify(g.champions.serialize()));
 g.champions.restore(saved);
 carriers[0].hp=0;carriers[1].x=730;mission.returning=true;
 g.champions.plan();
 const d=g.champions.divisions.vanguard;
 assert.equal(d.destination.x,730);
 mission.status='complete';carriers[1].x=400;
 g.champions.plan();
 assert.equal(d.escort,undefined);
 assert.equal(d.stance,'hold');
 assert.equal(d.destination.x,730);
});

test('direct orders and standby take precedence over an escort',()=>{
 const {g,realm,carriers}=fixture();
 assert.equal(realm.escort(g,'vanguard','expired'),false);
 realm.escort(g,'vanguard','trip');
 const c=g.champions,d=c.divisions.vanguard;
 c.suspendAll();carriers[0].x=900;c.plan();
 assert.equal(d.destination.x,100);
 c.configure(d.id,{stance:'hold',destination:{x:55,y:66}});
 c.plan();
 assert.equal(d.escort,undefined);
 assert.equal(d.destination.x,55);
 assert.equal(c.serialize().divisions[0].escort,undefined);
});

test('survey and hold orders distinguish explored cells across negative coordinates',()=>{
 const {realm}=fixture();
 const world={revealCellSize:192,discovered:new Set(['-1,0'])};
 assert.equal(realm.explored(world,{x:-1,y:0}),true);
 assert.equal(realm.explored(world,{x:0,y:0}),false);
});
