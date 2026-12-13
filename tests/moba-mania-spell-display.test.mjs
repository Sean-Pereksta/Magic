import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Scene} from '../game/moba-mania/three.mjs';
import {Game} from '../game/moba-mania/engine.mjs';
import {HEROES} from '../game/moba-mania/data.mjs';
import {SpellDisplay, spells} from '../game/moba-mania/spell-display.mjs';

// Exercise the actual Three instance buffers without a browser or GPU. Only
// active entries count; the remainder of each buffer is recycled between casts.
function fixture(){
  const scene=new Scene(), display=new SpellDisplay(scene);
  function inspect(label,limit,required){
    let total=0;
    const parts=[];
    for(const mesh of scene.children){
      if(!mesh.visible)continue;
      const n=mesh.count;
      total+=n;
      assert.ok(mesh.instanceMatrix.array.subarray(0,n*16).every(Number.isFinite),label+' transform');
      assert.ok(mesh.instanceColor.array.subarray(0,n*3).every(Number.isFinite),label+' colour');
      parts.push(mesh.geometry.id+':'+n);
    }
    assert.ok(total<=limit,label+' primitive budget');
    if(required)assert.ok(total>0,label+' missing artwork');
    return parts.sort().join(',');
  }
  function battle(game,age,low=false,reduce=false,visible=()=>true,shown=()=>true){
    display.batch.start();
    display.battle(game,game.time+age,visible,shown,reduce,low);
    display.batch.finish();
  }
  return {display,inspect,battle};
}
function cast(hero,slot){
  const game=new Game({hero,seed:321}),unit=game.player,a=HEROES[hero].abilities[slot];
  unit.x=1490;unit.y=1100;
  while(unit.level<a.unlock)game.gainXP(unit,unit.xpNext);
  assert.ok(game.cast(unit,slot,a.id==='time-ward'?unit:{x:1640,y:1100}),a.id);
  assert.ok(game.effects.some(e=>e.cast?.abilityId===a.id),a.id+' cast record');
  // Travelling shots have a separate budget from the cast itself.
  game.projectiles.length=0;
  return game;
}

test('all 76 casts have distinct hero loadouts, bounded live effects and finite Hall previews',()=>{
  const ids=Object.values(HEROES).flatMap(h=>h.abilities.map(a=>a.id));
  assert.equal(ids.length,76);
  assert.deepEqual(Object.keys(spells).sort(),ids.sort());
  const {display,inspect,battle}=fixture();
  for(const [hero,def] of Object.entries(HEROES)){
    const signatures=new Set();
    for(const [slot,a] of def.abilities.entries()){
      const game=cast(hero,slot),before=JSON.stringify(game.serialize());
      const gallery={id:1,kind:'hero',heroId:hero,team:0,x:0,y:0,angle:0,alive:true,status:{},talents:{}};
      const frames=[];
      for(const age of [0,.18,.39,.6,.89]){
        display.preview(gallery,a,age,.6);
        frames.push(inspect(a.id+' preview',56,age===.18));
        for(const [low,reduce,budget] of [[false,false,56],[true,false,24],[true,true,10]]){
          battle(game,age,low,reduce);
          inspect(a.id+' battle',budget,age===.18);
        }
      }
      signatures.add(frames.join(';'));
      assert.equal(JSON.stringify(game.serialize()),before,a.id+' changed simulation state');
    }
    assert.equal(signatures.size,def.abilities.length,hero+' repeated the same geometry for two abilities');
  }
});

test('expired, hidden, offscreen and out-of-vision enemy casts leave no visible instances',()=>{
  const {battle,inspect}=fixture(),game=cast('arc',0),yes=()=>true,no=()=>false;
  battle(game,.18);inspect('visible',56,true);
  for(const [time,visible,shown] of [[-.01,yes,yes],[.9,yes,yes],[.18,no,yes],[.18,yes,no]]){
    battle(game,time,false,false,visible,shown);
    inspect('culled',0);
  }
  const hero=game.player;
  game.player=game.units.find(u=>u.kind==='hero'&&u.team!==hero.team);
  const record=game.effects.find(e=>e.cast);
  record.visibleTo=[hero.team];
  game.pointVisible=yes;
  battle(game,.18);inspect('private',0);
  record.visibleTo=[0,1];
  game.pointVisible=(_,x)=>x===record.cast.fromX;
  battle(game,.18);inspect('hidden destination',0);
  game.pointVisible=yes;
  battle(game,.18);inspect('revealed',56,true);
});

test('persistent healing and damage fields keep different geometry after casting and expire with the zone',()=>{
  const {battle,inspect}=fixture(),geometry=new Set();
  for(const [id,slot] of [['druid',0],['mirelle',1]]){
    const g=cast(id,slot),tree=g.effects.find(e=>e.type==='tree');
    g.effects=[tree];
    g.player.x=tree.x;g.player.y=tree.y;
    battle(g,2);
    geometry.add(inspect(id,56,true));
    battle(g,tree.maxLife+.01);
    inspect('expired',0);
  }
  assert.equal(geometry.size,2);
});

test('moving shots and elemental hits have bounded geometry across all rendering modes',()=>{
  const {display,inspect}=fixture();
  for(const [low,reduce,limit] of [[false,false,20],[true,false,9],[true,true,5]]){
    for(const type of ['dragon','poison','arrow','longshot','lance','anchorline','screwshot','hourhand','rail-spike',
        'piercing-note','spore-dart','returning-quill','prism-shard','silver-bullet','sentry-bolt','bolt']){
      const shot={type,angle:.83,x:340,y:780};
      if(type==='spore-dart'||type==='returning-quill')Object.assign(shot,{type:'bolt',abilityId:type});
      display.batch.start();
      display.left=limit;display.projectile(shot,.3,low,reduce);
      display.batch.finish();
      inspect(type,limit,true);
    }
    if(reduce)continue;
    for(const theme of ['steel','copper','ivory','stone','holy','time','magnet','tide','nature','poison','fire','frost','violet','arcane','resonance']){
      display.batch.start();
      display.impact({theme,x:100,y:100,seed:7100},.55,low);
      display.batch.finish();
      inspect(theme,low?4:9,true);
    }
  }
});
