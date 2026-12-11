'use strict';
const assert=require('node:assert/strict'),test=require('node:test'),vm=require('node:vm'),fs=require('node:fs');
const {loadEngine}=require('./performance-harness.cjs');

function scenario(){
  const c=loadEngine();
  vm.runInContext(fs.readFileSync(require.resolve('../city-defenses.js'),'utf8'),c);
  const g=new c.ATSGame('OUTER DISTRICT');
  g.world.ensure(310,310,850);
  // Build a test street in a real loaded chunk. Keep the native spatial grid,
  // elevation ray, object damage, projectile collision and save loader active.
  let lane;
  for(let y=70;y<680&&!lane;y+=35)for(let x=45;x<=440;x+=30){
    if(!g.world.waterBlocked(x,y,20)&&!g.world.actorBlocked(x,y,24,'ape')&&
      !g.world.actorBlocked(x+175,y,12,'ape')&&g.world.lineClear(x,y,x+182,y)){
      lane={x,y};break;
    }
  }
  assert.ok(lane);
  const {x,y}=lane,chunk=g.world.chunks.get('0,0'),id='test-city';
  const tower=g.world._object(chunk,{id:id+':turret',siteId:id,type:'cityTurret',x,y,w:50,h:44,
    r:27,height:55,hp:180,collision:'rect',faction:'human',cityDefense:true});
  const city={id,x,y,city:true,spawned:true,cleared:false,radius:480,objects:[tower.id],
    turretIds:[tower.id],guards:4,strength:20,entries:[],districts:[]};
  g.world.sites.set(id,city);chunk.sites.push(id);
  Object.assign(g.king,{x:x+175,y});
  g.apeGrid.rebuild([],g.king);
  const api=c.ATSCityDefenses;
  function tick(t){g.time=t;api.tick(g);}
  function integrate(){for(let i=0;i<45;i++)g.updateBullets(1/60);}
  return {c,g,city,tower,api,tick,integrate,chunk};
}

test('city turrets warn before firing, damage through ordinary projectiles, then reload',()=>{
  const {g,tower,api,tick,integrate}=scenario(),hp=g.king.hp;
  tick(1);const mark=api.aim(tower);assert.ok(mark);assert.equal(mark.x,g.king.x);
  tick(mark.fireAt-.1);assert.equal(g.bullets.length,0);
  tick(mark.fireAt);assert.equal(g.bullets.length,1);
  assert.equal(g.bullets[0].owner,tower.id);integrate();assert.ok(g.king.hp<hp);
  tick(mark.fireAt+1);assert.equal(api.aim(tower),null);
  tick(tower.turretReadyAt);assert.ok(api.aim(tower));
});

test('a marked shot remains at its original position and a moving target can evade it',()=>{
  const {g,tower,api,tick,integrate}=scenario(),hp=g.king.hp;
  tick(2);const mark=api.aim(tower);g.king.y+=75;g.apeGrid.rebuild([],g.king);
  tick(mark.fireAt);assert.equal(g.bullets.length,1);assert.equal(g.bullets[0].vy,0);
  integrate();assert.equal(g.king.hp,hp);
});

test('intact cover blocks a shot, destroyed towers and cleared cities stand down',()=>{
  const {g,tower,api,tick,chunk,city}=scenario();
  tick(1);const first=api.aim(tower);
  const wall=g.world._object(chunk,{id:'street-wall',type:'wall',x:tower.x+90,y:tower.y,
    w:20,h:88,height:120,collision:'rect',hp:240});
  tick(first.fireAt);assert.equal(g.bullets.length,0);
  tick(tower.turretReadyAt);assert.equal(api.aim(tower),null);
  g.damageObject(wall,500,g.king);
  tick(9);assert.ok(api.aim(tower));city.cleared=true;tick(9.1);assert.equal(api.aim(tower),null);
  city.cleared=false;tick(10);assert.ok(api.aim(tower));
  g.damageObject(tower,500,g.king);assert.equal(tower.hp,0);tick(12);
  assert.equal(api.aim(tower),null);assert.equal(g.bullets.length,0);
});

test('captive apes do not trigger fire, loaded saves keep the warning clock and destroyed state',()=>{
  const {c,g,city,tower,api,tick}=scenario();
  const a=g.makeApe(g.king.x,g.king.y,'hold');
  g.king.x+=1800;a.captive=true;g.apeGrid.rebuild([a],g.king);
  // The main army is just outside the tower's range but still streams the city.
  g.king.x-=1300;g.apeGrid.rebuild([a],g.king);tick(1);assert.equal(api.aim(tower),null);
  a.captive=false;tick(2);const mark=api.aim(tower);assert.ok(mark);
  const restored=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
  const loaded=restored.world.objects.get(tower.id);
  assert.equal(api.aim(loaded).fireAt,mark.fireAt);
  assert.ok(restored.world.sites.get(city.id).turretIds.includes(tower.id));
  g.damageObject(tower,500,g.king);
  const after=c.ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize())));
  assert.equal(after.world.objects.get(tower.id).dead,true);
});

test('a generated fortress gate turret arms during a normal world update',()=>{
  const c=loadEngine();
  for(const name of ['frontier-land','human-cities','city-response','city-defenses'])
    vm.runInContext(fs.readFileSync(require.resolve('../'+name+'.js'),'utf8'),c);
  const g=new c.ATSGame('CIVIC');
  Object.assign(g.king,{x:4992,y:384});
  g.world.ensure(g.king.x,g.king.y,1280);g.spawnSites();
  const city=g.world.sites.get('site:6,0');
  assert.ok(city?.turretIds?.length);
  const tower=g.world.objects.get(city.turretIds[0]);
  let street;
  for(let r=110;r<260&&!street;r+=38)for(let i=0;i<36&&!street;i++){
    const t=i*Math.PI/18,point={x:tower.x+r*Math.cos(t),y:tower.y+r*Math.sin(t)};
    if(!g.world.actorBlocked(point.x,point.y,12,'ape')&&
      g.siege.clearRay(tower,point,{za:tower.height+7,zb:18,projectile:true}))street=point;
  }
  assert.ok(street);Object.assign(g.king,street);g.apeGrid.rebuild(g.apes,g.king);
  g.update(1/30,{});
  assert.ok(c.ATSCityDefenses.aim(tower));
});
