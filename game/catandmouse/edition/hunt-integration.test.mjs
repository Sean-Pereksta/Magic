import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createSimulation} from './simulation.mjs';
import {createSight} from './sight.mjs';
import {generateWorld} from './worlds.mjs';

test('shared fog remembers terrain, loses contacts and hides positions on the wire',()=>{
  const game=createSimulation({matchId:'clues',mapId:'grand-mill',players:[{id:'p'}]});
  const full=game.snapshot(), view=game.snapshot({filtered:true});
  const sight=createSight(generateWorld(full.mapId,full.seed));
  sight.show(view);
  assert.ok(full.enemies.some(e=>e.type==='cat'));
  assert.equal(view.enemies.length,0);
  assert.ok(view.catHp.hp>0);
  assert.ok(view.pickups.length<full.pickups.length);
  const p=view.players[0], origin=p.y*view.size+p.x;
  assert.equal(view.visible[origin],1);
  const cat=full.enemies[0];
  p.x=cat.x;p.y=cat.y;
  sight.show({...view,enemies:[cat]});
  assert.equal(sight.visible[origin],0);
  assert.equal(sight.explored[origin],1);
  const later=sight.show({...view,enemies:[],time:12000});
  assert.equal(later.lastCat,null);
});

test('road decks have sloped approaches and level landings',()=>{
  const map=generateWorld('pantry','slopes');
  let slopes=0,flat=0;
  for(let y=0;y<map.size;y++)for(let x=0;x<map.size;x++){
    const d=map.deck(x,y);
    if(!d)continue;
    if(d.dx||d.dy)slopes++;else flat++;
    for(const [dx,dy] of [[1,0],[0,1]]) {
      if(!map.deck(x+dx,y+dy))continue;
      const a=map.elevation(x+dx*.499,y+dy*.499), b=map.elevation(x+dx*.501,y+dy*.501);
      assert.ok(Math.abs(a-b)<.001);
    }
  }
  assert.ok(slopes&&flat);
});

test('survival can be won with a legal build and ends on the last mouse otherwise',()=>{
  const matchId='grand-mill-demo5',mapId='grand-mill',id='solo-mouse';
  const loadout=['wall','turret','generator','web','repair','laser','shield','barricade'];
  const run=()=>createSimulation({matchId,mapId,players:[{id,loadout}]});
  const {x,y}=generateWorld(mapId,matchId).playerSpawns[0];
  const plan=[[-2,-2],[-3,-2],[-2,-3],[-3,-3],[-3,-1],[-4,-2]].map(([u,v])=>[2,u,v]);
  for(let u=-3;u<=3;u++)plan.push([2,u,-3]);
  for(let r=1;r<6;r++)for(let u=-r;u<=r;u++)for(let v=-r;v<=r;v++){
    if(Math.max(Math.abs(u),Math.abs(v))!==r||u*u+v*v>=36)continue;
    const slot=(u+v)%6===1?6:(u+v)%5===3?4:(u+v)%7===4?3:1;
    plan.push([slot,u,v]);
  }
  // The old all-turret layout falls to the new Cat. Extra generation pays
  // for a second strategy with improved tower range, using normal commands.
  const industry = plan.slice();
  const generators = [];
  for(let v=-4;v<=4;v++)for(let u=-4;u<=4;u++){
    if(v===-4||u===-4||v===4)generators.push([2,u,v]);
  }
  industry.splice(13,0,...generators);
  industry.push(...industry.filter(([slot])=>slot===1).map(([,u,v])=>[-1,u,v]));
  const fort=run(),idle=run(),oldFort=run();
  assert.equal(fort.snapshot().catHp.hp,16500);
  function build(game,orders){
    if(!orders.length||game.status!=='active')return;
    const [slot,u,v]=orders[0];
    const action=slot<0?{type:'upgrade',branch:'marksman'}:{type:'build',slot};
    const result=game.command(id,{...action,x:x+u,y:y+v});
    if(result.ok||result.code!=='not-enough-cheese')orders.shift();
  }
  let swept=false;
  for(let i=0;i<6500;i++){
    if(i%10===0){
      build(fort,industry);build(oldFort,plan);
      // Events are a short rolling buffer on a busy battlefield.
      if(!swept && i>500) swept=oldFort.snapshot().events.some(e=>e.type==='damage'&&e.kind==='tail-sweep'&&e.entityId===id);
    }
    fort.step();idle.step();oldFort.step();
    if([idle,fort,oldFort].every(s=>s.status!=='active'))break;
  }
  assert.equal(oldFort.status,'lost');
  assert.ok(swept);
  assert.equal(fort.status,'won');
  assert.equal(fort.snapshot().catHp.hp,0);
  assert.equal(idle.status,'lost');
  assert.equal(idle.snapshot().players[0].hp,0);
});
