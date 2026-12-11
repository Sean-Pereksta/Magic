'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const {loadGame,play,sourcePath} = require('./deep-sea-harness.cjs');

test('an explicit ocean seed reproduces geography while other seeds change it', () => {
  const points = [[0,0],[190,-108],[350,580],[765,810],[-710,945],[1392,-130],[1800,161],[-1100,-1660]];
  const sample = game => points.map(([x,z])=>game.floorHeight(x,z));
  const a = loadGame(19,sourcePath,'?seed=12345');
  const b = loadGame(78,sourcePath,'?seed=12345');
  const c = loadGame(19,sourcePath,'?seed=67890');
  const first = sample(a);
  assert.equal(a.state.worldSeed,12345);
  assert.deepEqual(sample(b),first);
  a.reset();
  assert.deepEqual(sample(a),first,'restart preserves an explicit seed');
  assert.ok(sample(c).some((y,i)=>Math.abs(y-first[i])>1),'different seeds vary the geography');
  for(const [x,z] of points){
    const floor = a.floorHeight(x,z);
    assert.ok(Number.isFinite(floor));
    assert.ok(a.waterColumnY(x,z,-2000,12)>=floor+12,'fish stay above the visible seabed');
  }
});

test('every mapped habitat has a reachable landmark in its own geographic region', () => {
  const game=loadGame();
  const ids=['reef','kelp','wreck','cathedral','vents','trench'];
  for(const seed of [0,8,555,0xffffffff]){
    for(const id of ids){
      const p=game.habitats.landmark(id,seed);
      assert.equal(game.habitats.biomeAt(p.x,p.z,seed).id,id,`seed ${seed} landmark ${id}`);
      assert.ok(Math.hypot(p.x,p.z)<=2350);
      assert.equal(p.y,game.habitats.floorHeight(p.x,p.z,seed),'landmark geometry meets the seafloor');
    }
  }
});

test('eating through the game advances the reef survey and creates a new feeding destination', () => {
  const game=loadGame(12);
  play(game);
  const state=game.state, run=state.survival, player=state.player;
  const before=run.hud(state);
  const template=state.fish[0];
  for(let i=0;i<3;i++){
    const fish={...template,type:game.fishTypes[0],pos:{...player.pos},size:.25,removed:false};
    state.fish=[fish];
    game.eatFish(0,fish);
  }
  const after=run.hud(state);
  assert.equal(after.surveyed,before.surveyed+1);
  assert.notEqual(after.objective,before.objective);
  assert.ok(player.size>1 && player.fishEaten===3);
  assert.ok(run.waypoint(state),'an explorable destination follows the nursery');
  game.reset();
  assert.equal(state.survival.hud(state).surveyed,before.surveyed);
});

test('food reserve pauses with the dive, replenishes on food, and starvation ends play', () => {
  const game=loadGame(91);
  play(game);
  const state=game.state, run=state.survival;
  const initial=run.hud(state).reserve;
  for(let i=0;i<300;i++)run.update(state,1/30);
  const hungry=run.hud(state).reserve;
  assert.ok(hungry<initial);
  game.togglePause();
  run.update(state,5);
  assert.equal(run.hud(state).reserve,hungry);
  game.togglePause();
  run.graze(state);
  assert.ok(run.hud(state).reserve>hungry);
  for(let i=0;i<7200 && state.mode==='play';i++)run.update(state,1/30);
  assert.equal(run.hud(state).reserve,0);
  assert.equal(state.mode,'dying');
});

test('regional cover and sprinting change predator detection in opposite directions', () => {
  const game=loadGame();
  play(game);
  const s=game.state, run=s.survival;
  for(const [id,sprinting,expected] of [['kelp',false,'less'],['kelp',true,'normal'],['trench',true,'more']]){
    const p=game.habitats.landmark(id,s.worldSeed);
    s.player.pos={x:p.x,y:game.floorHeight(p.x,p.z)+24,z:p.z};
    s.player.sprinting=sprinting;
    run.update(s,.25);
    const range=run.detectionScale();
    if(expected==='less')assert.ok(range<1);
    if(expected==='more')assert.ok(range>1);
    if(expected==='normal')assert.equal(range,1);
  }
});

test('all playable creature models have indexed, textured, animated geometry at both detail levels', () => {
  const g=loadGame();
  const creatures=[g.state.player,...g.fishTypes.concat(Object.values(g.giants.types)).map(type=>({type}))];
  for(const fish of creatures){
    const isPlayer=fish===g.state.player;
    for(const detail of [0,1]){
      const mesh=g.creatures.meshFor(fish,isPlayer,detail);
      const vertices=mesh.positions.length/3;
      assert.ok(vertices>20 && mesh.indices.length%3===0);
      assert.equal(mesh.normals.length,vertices*3);
      assert.equal(mesh.uvs.length,vertices*2);
      assert.ok(mesh.indices.every(i=>i<vertices),'all triangles reference existing vertices');
      for(const field of ['positions','normals','colors','uvs','articulation','weights','surface']){
        assert.ok(mesh[field].every(Number.isFinite),`${fish.type?.name || 'player'} contains invalid ${field}`);
      }
      assert.ok(mesh.weights.some(w=>Math.abs(w)>.01),'the model can animate');
      assert.equal(g.creatures.meshFor(fish,isPlayer,detail),mesh,'draws reuse the same geometry');
    }
  }
});

test('swimming, prey and terrain continue beyond the original ocean rim and depth', () => {
  const g=loadGame(75);
  play(g);
  const s=g.state,p=s.player;
  s.fish=[];s.obstacles=[];g.rebuild();
  p.pos={x:0,y:-800,z:2340};p.yaw=0;p.pitch=0;p.vel={x:0,y:0,z:25};
  for(let i=0;i<120;i++)g.updatePlayer(1/60);
  assert.ok(p.pos.z>2370,'forward swimming crosses the original rim');
  const bed=g.floorHeight(0,12000);
  p.pos={x:0,y:g.waterColumnY(0,12000,bed+80,22),z:12000};
  for(let i=0;i<20;i++)g.spawnFish(false);
  g.rebuild();g.updateFish(1/60);g.updatePlayer(1/60);
  assert.ok(p.pos.z>11500 && p.pos.y<-1580,'the player can remain in the deeper outer ocean');
  assert.ok(s.fish.length>0 && s.fish.every(f=>f.pos.z>11000),'offshore wildlife stays in the local ocean');
  assert.ok(s.fish.some(f=>f.size<p.size),'outer regions still have food for a small fish');
  for(let i=0;i<20;i++)g.updateObstacles(1/60);
  assert.ok(s.obstacles.some(o=>o.pos.z>11000),'obstacle spawning continues past the original rim');
  s.plants=[];g.updatePlants(1/60);g.updatePlants(1/60);
  assert.ok(s.plants.length>0 && s.plants.every(plant=>plant.pos.y<-1580),'offshore grazeable flora grows at local depth');
});

test('offshore sites are seeded, continue across distant tiers and expose distinct biomes', () => {
  const g=loadGame(22),h=g.habitats;
  const seed=77, regions=new Set();
  let previous=2350;
  for(const tier of [1,2,3,4,5,6,8,13,21,50,200,1000]){
    const site=h.offshoreSite(tier,seed,.9),repeat=h.offshoreSite(tier,seed,.9);
    assert.equal(site.x,repeat.x);
    assert.equal(site.z,repeat.z);
    const radius=Math.hypot(site.x,site.z);
    assert.ok(radius>previous);previous=radius;
    const region=h.frontier(site.x,site.z,seed);
    assert.equal(region.tier,tier);
    assert.equal(h.biomeAt(site.x,site.z,seed).id,site.biomeId);
    assert.ok(Number.isFinite(h.floorHeight(site.x,site.z,seed)));
    for(const bearing of [.9,1.9,3.9,5.9])regions.add(h.offshoreSite(tier,seed,bearing).biomeId);
  }
  assert.ok(regions.size>=3,'geographic progression generates multiple offshore environments');
  const a=h.offshoreSite(10,seed),b=h.offshoreSite(10,seed+1);
  assert.ok(a.x!==b.x || a.z!==b.z);
});

test('feeding and grazing continue to increase size after the former 28-unit maximum', () => {
  const g=loadGame(83);
  play(g);
  const s=g.state,p=s.player;
  p.size=29;p.mass=p.size*p.size;
  const prey={...s.fish[0],size:4,removed:false,pos:{...p.pos}};
  s.fish=[prey];g.eatFish(0,prey);
  const fed=p.size;assert.ok(fed>29);
  const f=g.forwardFromAngles(p.yaw,p.pitch),reach=4+p.size*2.3;
  const mouth={x:p.pos.x+f.x*reach,y:p.pos.y+f.y*reach,z:p.pos.z+f.z*reach};
  s.plants=[{base:{x:mouth.x,y:mouth.y-12,z:mouth.z},pos:{...mouth},height:12,size:1,phase:0}];
  g.updatePlants(1/60);
  assert.ok(p.size>fed);
});

test('completing coastal surveys leads into successive offshore feeding grounds', () => {
  const g=loadGame(48);
  play(g);
  const s=g.state,run=s.survival;
  const template=s.fish[0];
  for(let hunt=0;hunt<15;hunt++){
    const before=run.hud(s);
    assert.equal(before.completed,hunt);
    const goal=run.waypoint(s) || s.player.pos;
    s.player.pos={x:goal.x,y:goal.y,z:goal.z};
    s.fish=[];
    run.update(s,.25);
    for(let meal=0;meal<8 && run.hud(s).completed===hunt;meal++){
      const prey={...template,size:.25,pos:{...s.player.pos},removed:false};
      s.fish=[prey];g.eatFish(0,prey);
    }
    assert.equal(run.hud(s).completed,hunt+1);
    if(hunt>=5){
      const next=run.waypoint(s);
      assert.equal(run.hud(s).surveyed,6);
      assert.equal(g.habitats.frontier(next.x,next.z,s.worldSeed).tier,hunt-4);
      assert.ok(Math.hypot(next.x,next.z)>2350);
    }
  }
  assert.ok(run.hud(s).offshoreHunts>=9);
});

test('giant encounters are absent in the nursery and bounded throughout deep offshore exploration', () => {
  const g=loadGame(17);
  play(g);
  const s=g.state,p=s.player, kinds=new Set();
  const advance=()=>{s.t+=1/30;g.updateGiants(1/30);};
  for(let i=0;i<240;i++)advance();
  assert.equal(s.giants.length,0,'the nursery is safe from offshore giants');
  for(let tier=1;tier<=10;tier++){
    const site=g.habitats.offshoreSite(tier,s.worldSeed);
    p.pos={x:site.x,y:g.floorHeight(site.x,site.z)+100,z:site.z};
    for(let i=0;i<240;i++)advance();
    assert.ok(s.giants.length<=2,'only a few local giants should be active');
    for(const giant of s.giants){
      assert.ok(giant.size>10*p.size,'giant substantially dwarfs a new player');
      assert.ok(Object.values(giant.pos).every(Number.isFinite));
      kinds.add(giant.type.giant);
    }
  }
  assert.ok(kinds.size>1,'exploration encounters more than one giant body plan');
});

test('the Crown telegraphs a charge and commits to its lane while a sideways dodge stays safe', () => {
  const g=loadGame(177);
  play(g);
  const s=g.state,p=s.player;
  const site=g.habitats.offshoreSite(3,s.worldSeed);
  p.pos={x:site.x,y:g.floorHeight(site.x,site.z)+340,z:site.z};
  s.t=30;g.updateGiants(.02);
  const crown=s.giants.find(f=>f.type.giant==='crown');
  assert.ok(crown);
  crown.cooldown=0;
  p.pos={x:crown.pos.x+crown.dir.x*crown.size*5,y:crown.pos.y,z:crown.pos.z+crown.dir.z*crown.size*5};
  g.updateGiants(.02);
  assert.equal(s.giantEncounter.phase,'warning');
  assert.ok(s.giantEncounter.warning && Number.isFinite(s.giantEncounter.range));
  for(let i=0;i<66;i++)g.updateGiants(1/30);
  assert.equal(s.giantEncounter.phase,'warning','player has over two seconds to read the warning');
  for(let i=0;i<35 && crown.giantPhase==='warning';i++)g.updateGiants(1/30);
  assert.equal(crown.giantPhase,'surge');
  const heading={...crown.dir};
  p.pos.x+=heading.z*280;p.pos.z-=heading.x*280;
  for(let i=0;i<12;i++)g.updateGiants(1/30);
  assert.deepEqual({...crown.dir},heading,'the charge does not home on a dodging player');
  assert.equal(s.mode,'play');
  p.pos={x:crown.pos.x+heading.x*crown.size*6,y:crown.pos.y+heading.y*crown.size*6,z:crown.pos.z+heading.z*crown.size*6};
  g.updateGiants(.001);
  assert.equal(s.mode,'dying','contact with the unshielded head during a charge is lethal');
});

test('siphon filaments drain sprint and a larger evolved player can eat the same giant', () => {
  const g=loadGame(177);
  play(g);
  const s=g.state,p=s.player,site=g.habitats.offshoreSite(2,s.worldSeed);
  p.pos={x:site.x,y:g.floorHeight(site.x,site.z)+240,z:site.z};
  s.t=30;g.updateGiants(.02);
  const siphon=s.giants.find(f=>f.type.giant==='siphon');
  assert.ok(siphon);
  siphon.cooldown=0;p.pos={...siphon.pos,y:siphon.pos.y-siphon.size};
  const energy=p.sprintEnergy;
  for(let i=0;i<100;i++)g.updateGiants(1/30);
  assert.ok(p.sprintEnergy<energy && s.mode==='play');
  p.size=siphon.size*1.3;p.mass=p.size*p.size;p.pos={...siphon.pos};
  const previous=p.fishEaten, mass=p.mass;
  g.updateGiants(1/30);
  assert.ok(!s.giants.includes(siphon),'successful giant meal is removed from the encounter');
  assert.ok(p.mass>mass && p.fishEaten===previous+1);
});
