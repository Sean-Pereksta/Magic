import test from 'node:test';
import assert from 'node:assert/strict';
import { FACTIONS, MAPS, MODES, DIFFICULTIES, BOARD_SIZES, DRAFT_BUDGET,DEFAULT_ARMY,draftCost,armyCost,defaultArmyForBudget,createGame, unitDef, skillDef, skillReadyAt, movementRange, zoneInfluence, armyHP, choirLinks, factionStatus, spellRank, actionRecovery, at, legalActions, applyAction, advance, chooseAIAction, recruit } from './engine.mjs';

function arena(options={}) {
  const s=createGame(options);s.units=[];s.nextAiAt=Infinity;s.aiRecruitAt=Infinity;
  for(const t of s.tiles)t.terrain='grass';
  for(const f of s.flags){f.owner=null;f.contested=false;}
  return s;
}
function add(s,side,faction,role,x,y,extra={}) {
  const def=FACTIONS[faction].units[role];
  const u={id:`t${s.units.length}`,side,faction,role,x,y,hp:def.hp,maxHp:def.hp,readyAt:s.time,abilityReadyAt:s.time,abilityReadyAts:def.abilities.map(()=>s.time),shield:0,rootedUntil:0,cursed:0,...extra};
  s.units.push(u);return u;
}
const find=(s,u,type,target)=>legalActions(s,u.id).find(a=>a.type===type&&(!target||a.x===target.x&&a.y===target.y));
const play=(s,u,type,target)=>{const a=find(s,u,type,target);assert.ok(a,`${unitDef(u).name} has ${type}`);const r=applyAction(s,a);assert.equal(r.ok,true);return r;};
const cast=(s,u,index,target)=>{const a=legalActions(s,u.id).find(a=>a.type==='ability'&&a.skillIndex===index&&(!target||a.x===target.x&&a.y===target.y));assert.ok(a,`${unitDef(u).name} can use ${skillDef(u,index).name}`);const r=applyAction(s,a);assert.equal(r.ok,true);return r;};
function tick(s,seconds) {const events=[];while(seconds>0){const dt=Math.min(0.1,seconds);events.push(...advance(s,dt));seconds-=dt;}return events;}

test('factions have 42 unique skills; player pieces start ready and AI respects the opening grace',()=>{
  const names=new Set();
  for(const faction of Object.keys(FACTIONS))for(const map of Object.keys(MAPS)) {
    const s=createGame({playerFaction:faction,map});
    assert.equal(s.units.length,10);assert.equal(s.tiles.length,63);assert.equal(s.time,0);assert.equal(s.goal,30);
    assert.equal(s.units.filter(u=>u.side==='player'&&u.readyAt===0).length,5);
    assert.equal(s.units.filter(u=>u.side==='ai'&&u.readyAt===DIFFICULTIES.normal.grace).length,5);
    assert.ok(s.tiles.some(t=>t.terrain==='water'));assert.ok(s.tiles.some(t=>t.terrain==='rock'));
  }
  for(const f of Object.values(FACTIONS))for(const [role,d]of Object.entries(f.units)) {
    if(role==='minion'){assert.equal(d.ability,null);assert.equal(d.abilities.length,0);continue;}
    assert.equal(d.ability,d.abilities[0]);const summons=d.abilities.some(a=>['broodlings','pocketmaws','bellmotes'].includes(a.kind));assert.equal(d.abilities.length,['leader','mystic'].includes(role)?2+(summons?1:0):['brute','guardian','ranger','shaper'].includes(role)?2:1);
    for(const skill of d.abilities){names.add(skill.kind);assert.ok(skill.cooldown>=8);assert.ok(skill.cooldown<=12);}
  }
  assert.equal(names.size,42);
  assert.throws(()=>createGame({map:'missing'}));assert.throws(()=>createGame({playerFaction:'missing'}));
});

test('movement follows paths, shares attack cooldown, and rejects premature repeats',()=>{
  const s=arena(),u=add(s,'player','bloom','brute',4,4);add(s,'ai','chaos','leader',4,0);
  s.tiles[4*9+5].terrain='rock';assert.equal(find(s,u,'move',{x:6,y:4}),undefined);
  assert.equal(applyAction(s,{type:'move',unitId:u.id,x:8,y:6}).ok,false);
  const a=find(s,u,'move',{x:4,y:3});assert.equal(applyAction(s,a).ok,true);assert.equal(u.readyAt,3.5);
  assert.equal(find(s,u,'move'),undefined);assert.equal(find(s,u,'attack'),undefined);assert.equal(applyAction(s,a).ok,false);
  tick(s,3.4);assert.equal(find(s,u,'move'),undefined);tick(s,0.1);assert.ok(find(s,u,'move'));
});

test('both sides act independently with no turn switch; knights leap over allies but cannot share destinations',()=>{
  const s=arena(),u=add(s,'player','bloom','scout',0,0),v=add(s,'ai','chaos','scout',8,6);add(s,'player','bloom','brute',1,0);
  assert.equal(find(s,u,'move',{x:1,y:0}),undefined);assert.equal(find(s,u,'move',{x:2,y:0}),undefined);assert.ok(find(s,u,'move',{x:2,y:1}));
  play(s,u,'move',{x:2,y:1});play(s,v,'move',{x:6,y:6});assert.equal(u.readyAt,2);assert.equal(v.readyAt,2);
});

test('ready pieces act immediately, even with zero legacy orders',()=>{
  const s=arena(),u=add(s,'player','bloom','scout',2,5),ally=add(s,'player','bloom','brute',1,5);add(s,'ai','chaos','leader',8,0);
  s.orders.player=0;
  play(s,u,'move',{x:2,y:4});play(s,ally,'move',{x:1,y:4});
  assert.deepEqual(legalActions(s,u.id),[]);tick(s,2);
  play(s,u,'ability',{x:2,y:3});assert.equal(u.abilityReadyAt,10);assert.equal(u.readyAt,5);
  tick(s,3);assert.ok(find(s,u,'move'));assert.equal(find(s,u,'ability'),undefined);
  tick(s,5);assert.ok(find(s,u,'ability'));
});

test('beacon capture persists after leaving and scores exactly at the common 6-second pulse',()=>{
  const s=arena(),u=add(s,'player','bloom','scout',2,4,{hp:3});add(s,'ai','chaos','leader',8,0);
  const r=play(s,u,'move',{x:2,y:3});assert.ok(r.events.some(e=>e.type==='capture'));assert.equal(u.hp,5);
  tick(s,2.4);play(s,u,'move',{x:1,y:3});tick(s,3.5);assert.equal(s.scores.player,0);assert.equal(s.supplies.player,3);
  tick(s,0.1);assert.equal(s.scores.player,1);assert.equal(s.supplies.player,3);assert.equal(s.supplies.ai,3);assert.equal(s.flags[0].owner,'player');
});

test('attacks apply shields, grove cover, curses, and Chaos temper',()=>{
  const s=arena(),u=add(s,'player','chaos','mystic',2,3,{hp:6}),v=add(s,'ai','bloom','leader',4,3,{shield:1,cursed:1});
  s.tiles[3*9+4].terrain='grove';const hp=v.hp;play(s,u,'attack',v);
  assert.equal(v.hp,hp-4);assert.equal(v.shield,0);assert.equal(v.cursed,0);assert.equal(u.readyAt,3.3);
  assert.equal(applyAction(s,{type:'attack',unitId:u.id,x:v.x,y:v.y}).ok,false);
});

test('rocks and water block ranged sight; shield absorption never heals a target',()=>{
  const s=arena(),u=add(s,'player','choir','mystic',2,3),v=add(s,'ai','chaos','leader',4,3,{shield:5});
  s.tiles[3*9+3].terrain='water';assert.equal(find(s,u,'attack',v),undefined);
  s.tiles[3*9+3].terrain='grass';play(s,u,'attack',v);assert.equal(v.hp,v.maxHp);assert.equal(v.shield,3);
});

test('Brace blocks one hit for up to three seconds and never stacks with a ward',()=>{
  const s=arena(),u=add(s,'player','bloom','scout',4,4,{shield:1}),foe=add(s,'ai','chaos','leader',4,3);
  const result=play(s,u,'guard');assert.equal(result.events[0].type,'brace');assert.equal(u.braceUntil,3);assert.equal(u.shield,1);
  const hit=play(s,foe,'attack',u).events.find(e=>e.type==='damage');
  assert.deepEqual([hit.value,hit.braceAbsorbed,hit.wardAbsorbed,u.shield,u.braceUntil],[1,2,0,1,0]);
  tick(s,3.5);u.shield=3;play(s,u,'guard');const second=play(s,foe,'attack',u).events.find(e=>e.type==='damage');
  assert.deepEqual([second.value,second.wardAbsorbed,second.wardBroken,u.shield,u.braceUntil],[0,3,true,0,0]);
  tick(s,3);play(s,u,'guard');tick(s,2);assert.equal(find(s,u,'guard'),undefined);
  play(s,u,'move',{x:3,y:4});assert.equal(u.braceUntil,0);
  tick(s,3);play(s,u,'guard');tick(s,3.1);assert.ok(find(s,u,'guard'));
});

test('water shields the ground beyond it, while hovering troops remain targetable',()=>{
  const s=arena(),u=add(s,'player','chaos','mystic',2,3),v=add(s,'ai','choir','scout',4,3);
  s.tiles[3*9+4].terrain='water';assert.ok(find(s,u,'attack',v));play(s,u,'attack',v);assert.equal(v.hp,5);
  u.readyAt=0;const beyond=add(s,'ai','choir','leader',5,3);assert.equal(find(s,u,'attack',beyond),undefined);
  s.tiles[3*9+4].terrain='rock';assert.equal(find(s,u,'attack',v),undefined);
});

test('Judgment Ray hits a hovering water occupant and stops before troops beyond the water',()=>{
  const s=arena(),u=add(s,'player','choir','mystic',1,3),v=add(s,'ai','choir','scout',3,3),beyond=add(s,'ai','chaos','leader',4,3);
  s.tiles[3*9+3].terrain='water';cast(s,u,0,v);assert.equal(v.hp,v.maxHp-3);assert.equal(beyond.hp,beyond.maxHp);
  u.abilityReadyAt=0;v.hp=0;assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===0),false);
});

test('Bloomcall heals allies in radius, never enemies, and starts a ten-second special cooldown',()=>{
  const s=arena(),u=add(s,'player','bloom','leader',4,4,{hp:5}),ally=add(s,'player','bloom','scout',4,3,{hp:2}),foe=add(s,'ai','chaos','leader',5,4,{hp:5});
  play(s,u,'ability',u);assert.equal(u.hp,8);assert.equal(ally.hp,5);assert.equal(foe.hp,5);assert.equal(u.abilityReadyAt,10);assert.equal(u.readyAt,6);
});

test('Sporehop crosses obstacles and plants a grove; roots block movement and warp',()=>{
  const s=arena(),u=add(s,'player','bloom','scout',4,5);add(s,'ai','chaos','leader',8,0);s.tiles[4*9+4].terrain='rock';
  play(s,u,'ability',{x:4,y:3});assert.equal(u.y,3);assert.equal(s.tiles[5*9+4].terrain,'grove');
  u.readyAt=0;u.abilityReadyAt=0;u.rootedUntil=2.5;
  assert.equal(find(s,u,'ability'),undefined);assert.equal(find(s,u,'move'),undefined);
  tick(s,2.5);assert.ok(find(s,u,'move'));assert.ok(find(s,u,'ability'));
});

test('Gravity Belch pulls and roots exactly 2.5 seconds without blocking attacks',()=>{
  const s=arena(),u=add(s,'player','bloom','brute',4,5),foe=add(s,'ai','chaos','leader',4,2);
  play(s,u,'ability',foe);assert.equal(foe.hp,9);assert.equal(foe.y,3);assert.equal(foe.rootedUntil,2.5);
  const adjacent=add(s,'player','bloom','scout',3,3);assert.ok(find(s,foe,'attack',adjacent));
  tick(s,2.4);assert.equal(find(s,foe,'move'),undefined);tick(s,0.1);assert.ok(find(s,foe,'move'));
});

test('Sporeburst and Wrong Note affect enemy groups without friendly fire',()=>{
  for(const [faction,role,position] of [['bloom','mystic',{x:4,y:5}],['chaos','leader',{x:4,y:4}]]) {
    const s=arena(),u=add(s,'player',faction,role,position.x,position.y),friend=add(s,'player',faction,'scout',3,3),v=add(s,'ai','choir','leader',4,3),w=add(s,'ai','choir','scout',5,3);
    play(s,u,'ability',faction==='bloom'?v:u);assert.ok(v.hp<v.maxHp);assert.ok(w.hp<w.maxHp);assert.equal(friend.hp,friend.maxHp);
    if(faction==='chaos'){assert.equal(v.rootedUntil,2.5);assert.equal(w.rootedUntil,2.5);}
  }
});

test('Sideways Bite warps beside its target, deals damage, and claims a landing beacon',()=>{
  const s=arena(),u=add(s,'player','chaos','scout',2,5),v=add(s,'ai','bloom','leader',2,2);
  play(s,u,'ability',v);assert.equal(Math.abs(u.x-v.x)+Math.abs(u.y-v.y),1);assert.equal(v.hp,7);assert.equal(s.flags[0].owner,'player');
});

test('Foldhorn marks its square for three seconds before a push or blocked-push bonus',()=>{
  for(const obstacle of [false,true]) {
    const s=arena(),u=add(s,'player','chaos','brute',4,5),v=add(s,'ai','bloom','leader',4,3);if(obstacle)s.tiles[2*9+4].terrain='rock';
    play(s,u,'ability',v);assert.equal(s.telegraphs[0].resolvesAt,3);assert.equal(v.hp,10);
    tick(s,2.9);assert.equal(v.hp,10);tick(s,0.1);
    assert.equal(v.hp,obstacle?5:6);assert.equal(v.y,obstacle?3:2);assert.equal(s.telegraphs.length,0);
  }
});

test('Foldhorn can be dodged, braced or interrupted, and strikes a new foe on the marked square',()=>{
  for(const counter of ['dodge','brace','pull','root','kill','switch']) {
    const s=arena({opponentMode:'local'}),ram=add(s,'ai','chaos','brute',4,2);
    const v=add(s,'player','bloom','scout',4,4);
    const help=add(s,'player','bloom',counter==='root'?'ranger':counter==='kill'?'mystic':'brute',5,3);
    if(counter==='kill')ram.hp=2;
    if(counter==='switch')help.y=4;
    const diagonal=legalActions(s,ram.id).find(a=>a.type==='ability'&&a.targetId===help.id);
    assert.equal(diagonal,undefined);
    play(s,ram,'ability',v);
    if(counter==='brace')play(s,v,'guard',v);
    else if(counter==='dodge'||counter==='switch')play(s,v,'move',{x:3,y:4});
    else play(s,help,'ability',ram);
    if(['pull','root','kill'].includes(counter))assert.equal(s.telegraphs.length,0,counter);
    if(counter==='switch'){tick(s,2.4);play(s,help,'move',{x:4,y:4});}
    if(counter==='brace'){tick(s,2.9);advance(s,0.4);} // Cross impact and brace expiry in one step.
    else tick(s,3);
    assert.equal(s.telegraphs.length,0,counter);
    assert.equal(v.hp,counter==='brace'?v.maxHp-2:v.maxHp,counter);
    if(counter==='brace')assert.equal(v.y,4);
    if(counter==='switch'){assert.equal(help.hp,help.maxHp-4);assert.equal(help.y,5);}
  }
});

test('Bad Omen modifies one incoming hit and leaves an independent cooldown',()=>{
  const s=arena(),u=add(s,'player','chaos','mystic',4,5),ally=add(s,'player','chaos','leader',4,4),v=add(s,'ai','bloom','leader',4,3);
  s.orders.player=2;
  play(s,u,'ability',v);assert.equal(v.hp,8);assert.equal(v.cursed,1);assert.equal(u.abilityReadyAt,8);
  play(s,ally,'attack',v);assert.equal(v.hp,4);assert.equal(v.cursed,0);
});

test('Concordance refreshes other allies shared cooldown without refreshing itself or other specials',()=>{
  const s=arena(),u=add(s,'player','choir','leader',4,5),ally=add(s,'player','choir','scout',4,4,{readyAt:5,abilityReadyAt:8});add(s,'ai','chaos','leader',8,0);
  play(s,u,'ability',u);assert.equal(ally.readyAt,0);assert.equal(ally.abilityReadyAt,8);assert.equal(ally.shield,1);assert.equal(u.readyAt,6.8);assert.equal(u.shield,0);
});

test('Mercy Arc heals and cleanses while Sanctuary shields nearby allies',()=>{
  const s=arena(),u=add(s,'player','choir','scout',4,5),ally=add(s,'player','choir','brute',4,4,{hp:5,rootedUntil:2.5,cursed:1});add(s,'ai','chaos','leader',8,0);
  s.orders.player=2;
  play(s,u,'ability',ally);assert.equal(ally.hp,9);assert.equal(ally.rootedUntil,0);assert.equal(ally.cursed,0);
  play(s,ally,'ability',ally);assert.equal(u.shield,4);assert.equal(ally.shield,4);
});

test('Judgment Ray pierces multiple enemies but stops at obstacles',()=>{
  const s=arena(),u=add(s,'player','choir','mystic',4,6),a=add(s,'ai','chaos','leader',4,4),b=add(s,'ai','chaos','brute',4,3),c=add(s,'ai','chaos','mystic',4,1);
  s.tiles[2*9+4].terrain='rock';play(s,u,'ability',a);assert.equal(a.hp,8);assert.equal(b.hp,9);assert.equal(c.hp,7);
});

test('six-second common pulses heal Brood groves and shield Choir receiving a ward gift',()=>{
  const s=arena();add(s,'player','bloom','leader',8,6);const a=add(s,'ai','bloom','scout',2,2,{hp:2}),b=add(s,'ai','choir','leader',6,1),c=add(s,'ai','choir','guardian',6,2);
  s.tiles[2*9+2].terrain='grove';tick(s,5.9);assert.equal(a.hp,2);assert.equal(b.shield,0);
  tick(s,0.1);assert.equal(a.hp,3);assert.equal(b.shield,1);assert.equal(c.shield,0);
});

test('recruitment enforces costs, cap, side, deployment and independent startup cooldowns',()=>{
  const s=createGame({mode:'reinforcements',startingMoney:26});s.nextAiAt=Infinity;
  assert.equal(recruit(s,'leader').ok,false);assert.equal(recruit(s,'brute').ok,false);assert.equal(recruit(s,'scout','invalid').ok,false);
  assert.equal(recruit(s,'scout').ok,true);assert.equal(s.supplies.player,1);
  const fresh=s.units.at(-1);assert.equal(fresh.side,'player');assert.equal(fresh.readyAt,2);assert.equal(fresh.abilityReadyAt,8);assert.equal(legalActions(s,fresh.id).length,0);
  tick(s,2.4);assert.ok(find(s,fresh,'move'));assert.equal(find(s,fresh,'ability'),undefined);
  s.supplies.player=20;assert.equal(recruit(s,'scout').ok,true);assert.equal(s.supplies.player,16);assert.equal(recruit(s,'scout').ok,true);assert.equal(recruit(s,'scout').ok,false);
  assert.equal(recruit(s,'scout','ai').ok,true);assert.equal(s.units.at(-1).side,'ai');
});

test('advance clamps large deltas, ignores invalid deltas and never depends on wall time',()=>{
  const s=createGame();s.nextAiAt=Infinity;
  assert.deepEqual(advance(s,-1),[]);assert.deepEqual(advance(s,NaN),[]);assert.deepEqual(advance(s,Infinity),[]);assert.equal(s.time,0);
  advance(s,4000);assert.equal(s.time,1);advance(s,0.1);assert.equal(s.time,1.1);
});

test('score, elimination, and the 180-second tiebreak end play without further actions',()=>{
  const s=arena(),u=add(s,'player','chaos','leader',4,4);add(s,'ai','bloom','scout',4,3,{hp:1});
  play(s,u,'attack',{x:4,y:3});assert.equal(s.winner,'player');assert.deepEqual(advance(s,1),[]);assert.equal(recruit(s,'scout').ok,false);
  const score=arena();add(score,'player','bloom','leader',0,6);add(score,'ai','bloom','leader',8,0);score.scores.player=29;score.flags[0].owner='player';tick(score,6);assert.equal(score.winner,'player');
  const tie=arena();add(tie,'player','bloom','leader',0,6);add(tie,'ai','bloom','leader',8,0);tie.time=179;tie.nextPulseAt=180;advance(tie,1);assert.equal(tie.winner,'draw');
});

test('AI acts automatically after a grace period on every battlefield and difficulty',()=>{
  for(const map of Object.keys(MAPS))for(const difficulty of ['easy','normal','hard']) {
    const s=createGame({map,difficulty,seed:31});const positions=s.units.filter(u=>u.side==='ai').map(u=>[u.x,u.y]);
    tick(s,1.9);assert.deepEqual(s.units.filter(u=>u.side==='ai').map(u=>[u.x,u.y]),positions);
    const events=tick(s,6.1);assert.ok(events.some(e=>['move','recruit','ability','damage'].includes(e.type)));
    const occupied=new Set();for(const u of s.units.filter(v=>v.hp>0)){assert.ok(u.hp<=u.maxHp);assert.ok(Number.isFinite(u.readyAt));assert.ok(!occupied.has(`${u.x},${u.y}`));occupied.add(`${u.x},${u.y}`);assert.equal(at(s,u.x,u.y).id,u.id);}
  }
});

test('seeded realtime matches complete with legal AI actions and beacon control',()=>{
  for(const faction of Object.keys(FACTIONS)) {
    const s=createGame({playerFaction:faction,aiFaction:({bloom:'chaos',chaos:'choir',choir:'bloom'})[faction],seed:7});
    let aiCaptured=false,ticks=0;
    while(!s.winner&&ticks++<1801) {advance(s,0.1);if(s.flags.some(f=>f.owner==='ai'))aiCaptured=true;}
    assert.ok(aiCaptured);assert.ok(['player','ai','draw'].includes(s.winner));assert.ok(s.time<=180);
    assert.equal(chooseAIAction(s),null);
  }
});

test('custom boards have reproducible connected terrain, safe deployment, and symmetric opportunities',()=>{
  const walkable=t=>!['rock','water'].includes(t.terrain);
  for(const width of [7,9,11])for(const height of [5,7,9])for(const terrain of ['sparse','balanced','wild'])for(const seed of [1,5,31,84]) {
    const options={width,height,terrain,seed,map:seed===5?'fracture':seed===31?'sanctuary':'glade'};
    const s=createGame(options),clone=createGame(options),visited=new Set(),queue=[{x:0,y:0}];
    assert.equal(s.tiles.length,width*height);assert.deepEqual(s.tiles,clone.tiles);
    assert.equal(new Set(s.flags.map(f=>`${f.x},${f.y}`)).size,3);
    for(let i=0;i<queue.length;i++) {
      const p=queue[i],k=`${p.x},${p.y}`;
      if(visited.has(k)||p.x<0||p.y<0||p.x>=width||p.y>=height||!walkable(s.tiles[p.y*width+p.x]))continue;
      visited.add(k);for(const [dx,dy]of [[1,0],[-1,0],[0,1],[0,-1]])queue.push({x:p.x+dx,y:p.y+dy});
    }
    for(const t of s.tiles) {
      if(walkable(t))assert.ok(visited.has(`${t.x},${t.y}`),`${width}x${height} ${terrain} seed${seed} connected`);
      assert.equal(t.terrain,s.tiles[(height-1-t.y)*width+width-1-t.x].terrain,'mirrored terrain');
    }
    for(const p of [...s.flags,...s.units])assert.ok(visited.has(`${p.x},${p.y}`));
    assert.equal(new Set(s.units.map(u=>`${u.x},${u.y}`)).size,10);
  }
  assert.equal(BOARD_SIZES.length,3);assert.equal(Object.keys(MODES).length,4);
  assert.throws(()=>createGame({width:8}));assert.throws(()=>createGame({height:6}));assert.throws(()=>createGame({mode:'bad'}));assert.throws(()=>createGame({terrain:'bad'}));
  assert.throws(()=>createGame({goal:61}));assert.throws(()=>createGame({duration:301}));
  const campaign=createGame({mode:'control',width:11,height:7,terrain:'wild',goal:24,duration:210});assert.equal(campaign.goal,24);assert.equal(campaign.duration,210);
});

test('Zone Control compares influence, makes ties contested, and scores only pulses',()=>{
  const s=arena({mode:'control'}),flag=s.flags[1];
  add(s,'player','chaos','leader',4,4);add(s,'ai','chaos','leader',4,2);
  const diagonal=add(s,'player','chaos','scout',3,2);
  advance(s,0.1);assert.equal(flag.owner,null);assert.equal(flag.contested,true);
  tick(s,5.9);assert.equal(s.scores.player,0);assert.equal(s.scores.ai,0);
  diagonal.x=4;diagonal.y=3;const events=advance(s,0.1);
  assert.equal(flag.owner,'player');assert.equal(flag.contested,false);assert.ok(events.some(e=>e.type==='capture'&&e.x===4&&e.y===3));
  assert.equal(s.scores.player,0);tick(s,5.9);assert.equal(s.scores.player,1);assert.equal(s.goal,20);
  for(const u of s.units){u.x=u.side==='player'?0:8;u.y=u.id===diagonal.id?6:0;}
  advance(s,0.1);assert.equal(flag.owner,null);assert.equal(flag.contested,false);
});

test('Zone Control refreshes immediately when a troop moves or dies',()=>{
  const s=arena({mode:'control'}),u=add(s,'player','chaos','leader',4,5),foe=add(s,'ai','chaos','leader',4,2,{hp:1});
  add(s,'ai','chaos','scout',8,0);
  play(s,u,'move',{x:4,y:4});assert.equal(s.flags[1].owner,null);assert.equal(s.flags[1].contested,true);
  tick(s,3);play(s,u,'ability',u);assert.equal(foe.hp,0);assert.equal(s.flags[1].owner,'player');assert.equal(s.flags[1].contested,false);
});

test('Last Army Standing suppresses light scoring and resolves time by HP then held flags',()=>{
  const s=arena({mode:'elimination'});add(s,'player','bloom','leader',0,6,{hp:6});add(s,'ai','bloom','leader',8,0,{hp:7});
  for(const f of s.flags)f.owner='player';tick(s,6);assert.equal(s.goal,0);assert.equal(s.scores.player,0);assert.equal(s.scores.ai,0);assert.equal(s.winner,null);
  s.time=179;s.nextPulseAt=180;advance(s,1);assert.equal(s.winner,'ai');
  const tied=arena({mode:'elimination'});add(tied,'player','bloom','leader',0,6);add(tied,'ai','bloom','leader',8,0);tied.flags[0].owner='player';tied.time=179;tied.nextPulseAt=180;
  advance(tied,1);assert.equal(tied.winner,'player');
});

test('Brood root networks extend only grove-start movement and still respect ground blockers',()=>{
  const s=arena(),u=add(s,'player','bloom','leader',0,3);add(s,'ai','chaos','leader',8,0);
  assert.equal(movementRange(s,u),2);assert.equal(find(s,u,'move',{x:3,y:3}),undefined);
  s.tiles[3*9].terrain='grove';assert.equal(movementRange(s,u),3);assert.ok(find(s,u,'move',{x:3,y:3}));
  s.tiles[3*9+1].terrain='rock';assert.equal(find(s,u,'move',{x:3,y:3}),undefined);
  assert.equal(unitDef(u).groveMoveBonus,1);assert.match(unitDef(u).movementDescription,/grove/);
});

test('Chaos scouts phase through enemy troops, while ordinary ground troops cannot',()=>{
  for(const role of ['leader','scout']) {
    const s=arena(),u=add(s,'player','chaos',role,0,3),foe=add(s,'ai','bloom','leader',1,3);
    assert.equal(find(s,u,'move',foe),undefined);
    assert.equal(!!find(s,u,'move',{x:2,y:3}),role==='scout');
  }
});

test('Choir flight crosses blockers and troops, can land on water, and never lands on rocks or troops',()=>{
  for(const role of ['leader','scout','mystic','brute']) {
    const s=arena(),u=add(s,'player','choir',role,0,3);add(s,'ai','bloom','leader',8,0);
    for(let y=0;y<s.height;y++)s.tiles[y*9+1].terrain='rock';s.tiles[3*9+1].terrain='water';
    const flies=role!=='brute';assert.equal(!!find(s,u,'move',{x:1,y:3}),flies);assert.equal(!!find(s,u,'move',{x:2,y:role==='mystic'?1:3}),flies);assert.equal(find(s,u,'move',{x:1,y:2}),undefined);
    s.tiles[3*9+1].terrain='grass';const foe=add(s,'ai','chaos','scout',1,3);
    assert.equal(find(s,u,'move',foe),undefined);assert.equal(!!find(s,u,'move',{x:2,y:role==='mystic'?1:3}),flies);
    u.rootedUntil=2.5;assert.equal(find(s,u,'move'),undefined);
  }
});

test('AI actions stay legal and finish matches across custom boards and all modes',()=>{
  for(const [mode,width,height]of [['beacons',7,5],['control',11,7],['elimination',11,9],['reinforcements',9,7]]) {
    const s=createGame({mode,width,height,terrain:'wild',duration:60,seed:17,aiFaction:'choir',playerFaction:'chaos'});let ticks=0;
    while(!s.winner&&ticks++<601) {
      advance(s,0.1);
      const positions=new Set();
      for(const u of s.units.filter(v=>v.hp>0)) {
        assert.ok(u.x>=0&&u.y>=0&&u.x<width&&u.y<height);assert.ok(!positions.has(`${u.x},${u.y}`));positions.add(`${u.x},${u.y}`);
        assert.notEqual(s.tiles[u.y*width+u.x].terrain,'rock');
      }
    }
    assert.ok(s.winner);assert.ok(s.time<=60);
  }
});

test('local two-player starts both sides ready and advances without any automatic orders or recruitment',()=>{
  const s=createGame({opponentMode:'local',mode:'reinforcements',startingMoney:26,playerFaction:'chaos',aiFaction:'chaos'});
  assert.equal(s.opponentMode,'local');assert.ok(s.units.every(u=>u.readyAt===0&&u.abilityReadyAt===0));
  const before=s.units.map(u=>({id:u.id,x:u.x,y:u.y,hp:u.hp}));
  const events=tick(s,60);
  assert.equal(chooseAIAction(s),null);assert.equal(s.units.length,10);
  assert.deepEqual(s.units.map(u=>({id:u.id,x:u.x,y:u.y,hp:u.hp})),before);
  assert.equal(events.some(e=>['move','damage','ability','recruit'].includes(e.type)),false);
  assert.equal(s.supplies.player,25);assert.equal(s.supplies.ai,25);assert.equal(s.time,60);
  assert.throws(()=>createGame({opponentMode:'online'}));
});

test('local players share the same cooldown, supply, recruitment and simultaneous scoring rules',()=>{
  const s=arena({opponentMode:'local',mode:'reinforcements',startingMoney:26}),p=add(s,'player','bloom','scout',2,4),q=add(s,'ai','chaos','scout',6,2);
  play(s,p,'move',{x:2,y:3});play(s,q,'move',{x:6,y:3});
  assert.equal(p.readyAt,2);assert.equal(q.readyAt,2);assert.equal(find(s,p,'move'),undefined);assert.equal(find(s,q,'move'),undefined);
  tick(s,2.4);assert.ok(find(s,p,'move'));assert.ok(find(s,q,'move'));
  assert.equal(recruit(s,'scout','player').ok,true);assert.equal(recruit(s,'scout','ai').ok,true);
  assert.equal(s.supplies.player,1);assert.equal(s.supplies.ai,1);
  const recruits=s.units.slice(-2);assert.ok(recruits.every(u=>u.readyAt===4.4&&u.abilityReadyAt===10.4));
  tick(s,3.6);assert.deepEqual(s.scores,{player:1,ai:1});assert.deepEqual(s.supplies,{player:4,ai:4});
  assert.ok(recruits.every(u=>legalActions(s,u.id).some(a=>a.type==='move')));
});

test('local scoring resolves both armies on a common pulse, including fair tied goals',()=>{
  const s=arena({opponentMode:'local',goal:1});
  add(s,'player','bloom','leader',0,6);add(s,'ai','bloom','leader',8,0);
  s.flags[0].owner='player';s.flags[2].owner='ai';tick(s,6);
  assert.deepEqual(s.scores,{player:1,ai:1});assert.equal(s.winner,'draw');
  const win=arena({opponentMode:'local',goal:1});add(win,'player','bloom','leader',0,6);add(win,'ai','bloom','leader',8,0);win.flags[2].owner='ai';tick(win,6);assert.equal(win.winner,'ai');
});

test('separate skill timers still require the same troop to recover between casts',()=>{
  const s=arena(),u=add(s,'player','bloom','mystic',4,5),ally=add(s,'player','bloom','scout',5,5,{hp:1}),foe=add(s,'ai','chaos','leader',4,3);
  s.orders.player=2;
  cast(s,u,0,foe);assert.equal(u.abilityReadyAt,10);assert.deepEqual(u.abilityReadyAts,[10,0]);assert.deepEqual(legalActions(s,u.id),[]);
  tick(s,6);cast(s,u,1,ally);assert.deepEqual(u.abilityReadyAts,[10,14]);assert.equal(skillReadyAt(u,1),14);
  tick(s,4);assert.ok(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===0));
  assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===1),false);
  tick(s,4);assert.ok(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===1));
});

test('ability indexes enforce exact target rules and omitted indexes retain primary behavior',()=>{
  const s=arena(),u=add(s,'player','bloom','leader',4,5,{hp:5});add(s,'ai','chaos','leader',8,0);
  assert.equal(applyAction(s,{type:'ability',unitId:u.id,skillIndex:99,x:4,y:3}).ok,false);
  assert.equal(applyAction(s,{type:'ability',unitId:u.id,skillIndex:-1,x:4,y:3}).ok,false);
  assert.equal(applyAction(s,{type:'ability',unitId:u.id,skillIndex:0.5,x:4,y:3}).ok,false);
  assert.equal(applyAction(s,{type:'ability',unitId:u.id,x:4,y:3}).ok,false);
  assert.equal(applyAction(s,{type:'ability',unitId:u.id,skillIndex:1,x:u.x,y:u.y}).ok,false);
  delete u.abilityReadyAts;
  assert.equal(applyAction(s,{type:'ability',unitId:u.id,x:u.x,y:u.y}).ok,true);
  assert.equal(u.hp,8);assert.equal(u.abilityReadyAts.length,3);assert.equal(u.abilityReadyAts[0],u.abilityReadyAt);
  assert.equal(skillDef(u,9),undefined);
});

test('Seedgrove creates terrain only on empty legal ground and feeds the Brood root network',()=>{
  const s=arena(),u=add(s,'player','bloom','leader',4,5);add(s,'ai','chaos','leader',8,0);
  s.tiles[4*9+4].terrain='rock';s.tiles[4*9+5].terrain='water';
  const skills=legalActions(s,u.id).filter(a=>a.type==='ability'&&a.skillIndex===1);
  assert.equal(skills.some(a=>a.x===4&&a.y===4),false);assert.equal(skills.some(a=>a.x===5&&a.y===4),false);assert.equal(skills.some(a=>a.x===4&&a.y===5),false);
  cast(s,u,1,{x:5,y:5});assert.equal(s.tiles[5*9+5].terrain,'grove');assert.equal(u.abilityReadyAt,0);assert.equal(u.abilityReadyAts[1],8);
  tick(s,3);play(s,u,'move',{x:5,y:5});assert.equal(movementRange(s,u),3);
});

test('Nectar Mote plants a grove and heals a connected ally without helping enemies',()=>{
  const s=arena(),u=add(s,'player','bloom','mystic',4,5),ally=add(s,'player','bloom','scout',4,4,{hp:3}),foe=add(s,'ai','chaos','leader',4,3,{hp:5});
  assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===1&&a.targetId===foe.id),false);
  cast(s,u,1,ally);assert.equal(ally.hp,6);assert.equal(s.tiles[4*s.width+4].terrain,'grove');assert.equal(foe.hp,5);assert.equal(u.abilityReadyAt,0);
});

test('Laughing Hex deals no immediate damage and amplifies one subsequent hit',()=>{
  const s=arena(),u=add(s,'player','chaos','leader',4,5),ally=add(s,'player','chaos','brute',4,4),foe=add(s,'ai','bloom','leader',4,3);
  s.orders.player=2;
  cast(s,u,1,foe);assert.equal(foe.hp,10);assert.equal(foe.cursed,1);
  play(s,ally,'attack',foe);assert.equal(foe.hp,6);assert.equal(foe.cursed,0);
});

test('Crooked Swap moves both troops atomically and updates beacon claims',()=>{
  const s=arena(),u=add(s,'player','chaos','mystic',4,5),foe=add(s,'ai','bloom','leader',4,3);s.flags[1].owner='ai';
  const r=cast(s,u,1,foe);assert.deepEqual([u.x,u.y,foe.x,foe.y],[4,3,4,5]);assert.equal(s.flags[1].owner,'player');assert.equal(r.events.filter(e=>e.type==='move').length,2);assert.equal(at(s,4,3).id,u.id);assert.equal(at(s,4,5).id,foe.id);
  const illegal=arena(),a=add(illegal,'player','chaos','mystic',4,5),b=add(illegal,'ai','choir','leader',4,3);illegal.tiles[3*9+4].terrain='water';
  assert.equal(legalActions(illegal,a.id).some(x=>x.type==='ability'&&x.skillIndex===1&&x.targetId===b.id),false);
  illegal.tiles[3*9+4].terrain='grass';a.rootedUntil=2.5;assert.equal(legalActions(illegal,a.id).some(x=>x.type==='ability'&&x.skillIndex===1),false);
});

test('Starstep crosses barriers, lands on water, shields the caster and respects roots',()=>{
  const s=arena(),u=add(s,'player','choir','leader',4,5,{shield:4});add(s,'ai','chaos','leader',8,0);s.tiles[2*9+4].terrain='water';s.tiles[3*9+4].terrain='rock';
  assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===1&&a.x===4&&a.y===3),false);
  cast(s,u,1,{x:4,y:2});assert.equal(u.y,2);assert.equal(u.shield,4);assert.equal(u.abilityReadyAts[1],10);assert.equal(u.abilityReadyAt,0);
  tick(s,10);u.rootedUntil=s.time+2.5;assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===1),false);
});

test('Ward Ray refreshes a three-point ward without healing or affecting enemies',()=>{
  const s=arena(),u=add(s,'player','choir','mystic',4,5),ally=add(s,'player','choir','scout',4,4,{hp:3,shield:1}),foe=add(s,'ai','chaos','leader',4,3);
  assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===1&&a.targetId===foe.id),false);
  cast(s,u,1,ally);assert.equal(ally.shield,3);assert.equal(ally.hp,3);assert.equal(foe.shield,0);
});

test('AI can choose and legally use each of the six secondary specials',()=>{
  for(const [faction,role]of [['bloom','leader'],['bloom','mystic'],['chaos','leader'],['chaos','mystic'],['choir','leader'],['choir','mystic']]) {
    const s=arena(),u=add(s,'ai',faction,role,4,3,{hp:3,abilityReadyAt:1000});u.abilityReadyAts=unitDef(u).abilities.map((_,i)=>i===1?0:1000);
    const foe=add(s,'player','chaos','leader',4,faction==='chaos'?5:6);
    if(faction!=='choir'||role!=='leader')for(const flag of s.flags)flag.owner='ai';
    if(faction==='bloom'||faction==='choir'&&role==='mystic')u.rootedUntil=5;
    if(faction==='bloom'&&role==='mystic')foe.x=8;
    if(faction==='choir'&&role==='mystic')foe.x=6;
    if(faction==='chaos'&&role==='mystic'){
      foe.x=6;foe.y=3;foe.shield=3;s.flags[2].owner='player';
      add(s,'ai',faction,'scout',4,4,{readyAt:1000});
    }
    if(faction!=='chaos'&&role==='mystic')add(s,'ai',faction,'scout',5,3,{hp:2,readyAt:1000,abilityReadyAt:1000,abilityReadyAts:[1000]});
    const action=chooseAIAction(s);assert.ok(action,`${faction} ${role}`);assert.equal(action.type,'ability',`${faction} ${role} preferred ${action.label}`);assert.equal(action.skillIndex,1);assert.equal(action.unitId,u.id);assert.equal(applyAction(s,action).ok,true);
  }
});

test('five difficulty levels have distinct opening grace and global decision intervals',()=>{
  const expected=[['story','Story',8,4.8],['easy','Relaxed',6,3.2],['normal','Balanced',3,1.7],['hard','Tactician',2,1],['expert','Riftlord',1.5,0.6]];
  for(const [difficulty,name,grace,interval]of expected) {
    const d=DIFFICULTIES[difficulty];assert.equal(d.name,name);assert.equal(d.grace,grace);assert.equal(d.interval,interval);assert.ok(d.description);
    const s=createGame({difficulty,seed:19,mode:'reinforcements',aiArmy:['leader','scout','scout','scout','scout']});assert.equal(s.difficulty,difficulty);assert.equal(s.nextAiAt,grace);
    assert.ok(s.units.filter(u=>u.side==='ai').every(u=>u.readyAt===grace&&u.abilityReadyAt===grace&&u.abilityReadyAts.every(t=>t===grace)));
    const positions=s.units.map(u=>[u.x,u.y]);tick(s,grace-0.1);assert.equal(s.units.length,10);assert.deepEqual(s.units.map(u=>[u.x,u.y]),positions);
    advance(s,0.1);assert.equal(s.units.length,11);assert.ok(Math.abs(s.nextAiAt-(grace+interval))<1e-6);
    const afterRecruit=s.units.map(u=>[u.x,u.y]);tick(s,interval-0.1);assert.deepEqual(s.units.map(u=>[u.x,u.y]),afterRecruit);
    advance(s,0.1);assert.notDeepEqual(s.units.map(u=>[u.x,u.y]),afterRecruit);
    for(const u of s.units.filter(u=>u.side==='ai')) {
      assert.equal(u.maxHp,FACTIONS[u.faction].units[u.role].hp);
      if(u.readyAt>s.time&&u.readyAt!==grace)assert.ok(u.readyAt-s.time<=u.lastRecovery+1e-6);
    }
  }
});

test('Story and Relaxed claim an open flag instead of pre-bracing, and respond to adjacent foes',()=>{
  for(const difficulty of ['story','easy']) {
    const s=arena({difficulty,seed:11}),u=add(s,'ai','chaos','mystic',4,3),foe=add(s,'player','bloom','leader',4,5);u.abilityReadyAts[2]=1000;
    for(const f of s.flags)f.owner='ai';s.flags[0].owner=null;s.flags[0].y=1;
    const capture=chooseAIAction(s);assert.equal(capture.type,'move');assert.equal(capture.x,s.flags[0].x);s.flags[0].owner='ai';
    foe.y=4;const response=chooseAIAction(s);assert.ok(['attack','ability'].includes(response.type));assert.equal(response.targetId,foe.id);
  }
});

test('Relaxed opens substantially slower than Balanced in seeded idle-player benchmarks',()=>{
  const results={};
  for(const difficulty of ['story','easy','normal']) {
    const rows=[];
    for(let seed=1;seed<=8;seed++) {
      const s=createGame({difficulty,seed});let firstFlag=null,firstAttack=null;
      while(!s.winner&&s.time<120&&(firstFlag===null||firstAttack===null)) {
        const events=advance(s,0.1);
        if(firstFlag===null&&s.flags.some(f=>f.owner==='ai'))firstFlag=s.time;
        if(firstAttack===null&&events.some(e=>e.type==='damage'&&s.units.find(u=>u.id===e.unitId)?.side==='player'))firstAttack=s.time;
      }
      assert.ok(firstFlag!==null);rows.push({firstFlag,firstAttack:firstAttack??120});
    }
    results[difficulty]={firstFlag:rows.reduce((n,r)=>n+r.firstFlag,0)/rows.length,firstAttack:rows.reduce((n,r)=>n+r.firstAttack,0)/rows.length};
  }
  assert.ok(results.easy.firstFlag>results.normal.firstFlag*1.8);
  assert.ok(results.easy.firstAttack>results.normal.firstAttack*1.8);
  assert.ok(results.story.firstFlag>results.easy.firstFlag);
  assert.ok(results.story.firstAttack>results.easy.firstAttack);
});

test('gentle levels remain winnable with a simple opening capture plan and no combat automation',()=>{
  for(const difficulty of ['story','easy']) {
    let wins=0;
    for(let seed=1;seed<=8;seed++) {
      const s=createGame({difficulty,seed});
      const order=(id,x,y)=>{const a=legalActions(s,id).find(a=>a.type==='move'&&a.x===x&&a.y===y);assert.ok(a);assert.equal(applyAction(s,a).ok,true);};
      order('u2',2,3);order('u3',6,3);order('u1',4,4);
      tick(s,3);order('u1',4,3);tick(s,3);
      const summon=legalActions(s,'u1').find(a=>a.type==='ability'&&a.skillIndex===2&&a.x===4&&a.y===2);
      if(summon)assert.ok(applyAction(s,summon).ok);
      while(!s.winner&&s.time<180)advance(s,0.1);
      if(s.winner==='player')wins++;
    }
    assert.ok(wins>=3,`${difficulty} opening plan won ${wins} of 8 seeded battles`);
  }
});

test('all five local difficulty choices leave both human armies ready and disable AI orders',()=>{
  for(const difficulty of Object.keys(DIFFICULTIES)) {
    const s=createGame({difficulty,opponentMode:'local'}),positions=s.units.map(u=>[u.x,u.y]);
    assert.ok(s.units.every(u=>u.readyAt===0&&u.abilityReadyAts.every(t=>t===0)));
    tick(s,12);assert.equal(s.units.length,10);assert.deepEqual(s.units.map(u=>[u.x,u.y]),positions);assert.equal(chooseAIAction(s),null);
  }
});

test('drafting accepts variable affordable armies with one commander and carries unspent coins',()=>{
  assert.equal(DRAFT_BUDGET,24);assert.equal(armyCost(DEFAULT_ARMY),21);assert.deepEqual(['leader','scout','brute','mystic'].map(draftCost),[6,3,5,4]);assert.equal(draftCost('minion'),Infinity);assert.equal(armyCost(null),Infinity);
  const low=createGame({startingMoney:12});assert.deepEqual(low.armies.player,['leader','scout','scout']);assert.deepEqual(defaultArmyForBudget(12),low.armies.ai);assert.deepEqual(low.supplies,{player:0,ai:0});
  const custom=['leader','mystic','scout'],s=createGame({startingMoney:24,playerArmy:custom,aiArmy:['leader']});
  custom.push('brute');assert.deepEqual(s.armies.player,['leader','mystic','scout']);assert.equal(s.units.filter(u=>u.side==='player').length,3);assert.deepEqual(s.supplies,{player:11,ai:18});
  assert.deepEqual(s.units.filter(u=>u.side==='player').map(u=>u.role),s.armies.player);
  const full=['leader',...Array(7).fill('scout')],large=createGame({startingMoney:40,playerArmy:full,aiArmy:full,width:7,height:5});assert.equal(large.units.length,16);assert.equal(new Set(large.units.map(u=>`${u.x},${u.y}`)).size,16);
  for(const army of [[],null,['scout'],['leader','leader'],['leader','minion'],['leader','brute','brute','brute','brute'],['leader',...Array(8).fill('scout')]])assert.throws(()=>createGame({playerArmy:army}));
  for(const money of [11,41,24.5,'24',NaN])assert.throws(()=>createGame({startingMoney:money}));
});

test('custom deployment preserves ordering, validates home rows and guarantees passable deployment ground',()=>{
  const playerArmy=['leader','scout','mystic'],aiArmy=['leader','brute'];
  const playerDeployment=[{x:0,y:5},{x:8,y:6},{x:3,y:5}],aiDeployment=[{x:8,y:1},{x:0,y:0}];
  const s=createGame({playerArmy,aiArmy,playerDeployment,aiDeployment,terrain:'wild'});
  assert.deepEqual(s.units.filter(u=>u.side==='player').map(({x,y})=>({x,y})),playerDeployment);assert.deepEqual(s.deployments.ai,aiDeployment);
  playerDeployment[0].x=1;assert.equal(s.deployments.player[0].x,0);
  for(const t of s.tiles.filter(t=>t.y<=1||t.y>=s.height-2))assert.ok(!['rock','water'].includes(t.terrain));
  for(const bad of [null,[],[{x:0,y:6}],[{x:0,y:6},{x:0,y:6},{x:2,y:6}],[{x:0,y:4},{x:1,y:6},{x:2,y:6}],[{x:9,y:6},{x:1,y:6},{x:2,y:6}],[{x:0.5,y:6},{x:1,y:6},{x:2,y:6}]])assert.throws(()=>createGame({playerArmy,playerDeployment:bad}));
  assert.throws(()=>createGame({aiArmy,aiDeployment:[{x:0,y:6},{x:1,y:0}]}));
});

test('deployment previews retain identical seeded terrain and RNG when troops or their placements change',()=>{
  let groveStarts=0;
  for(const size of BOARD_SIZES)for(const map of Object.keys(MAPS))for(const terrain of ['sparse','balanced','wild']) {
    const options={...size,map,terrain,seed:391,playerFaction:'bloom'},preview=createGame(options);
    const playerArmy=['leader','scout','mystic'],aiArmy=['leader','brute'];
    const playerDeployment=[{x:0,y:size.height-1},{x:size.width-1,y:size.height-2},{x:1,y:size.height-1}],aiDeployment=[{x:0,y:0},{x:size.width-1,y:1}];
    const arranged=createGame({...options,playerArmy,aiArmy,playerDeployment,aiDeployment});
    assert.deepEqual(arranged.tiles,preview.tiles);assert.equal(arranged.rng,preview.rng);
    const grove=preview.tiles.find(t=>t.terrain==='grove'&&t.y>=size.height-2);
    if(grove) {
      groveStarts++;
      const rooted=createGame({...options,playerArmy:['leader'],playerDeployment:[grove]});
      assert.deepEqual(rooted.tiles,preview.tiles);assert.equal(rooted.rng,preview.rng);
      assert.equal(movementRange(rooted,rooted.units.find(u=>u.side==='player')),3,'Brood can deliberately deploy in a stable grove');
    }
  }
  assert.ok(groveStarts>0,'seeded battlefields offer deliberate grove deployment');
});

test('purchases and automatic buying are exclusive to Reinforcement Clash',()=>{
  for(const mode of ['beacons','control','elimination']) {
    const s=createGame({mode,startingMoney:40});s.supplies.ai=40;s.aiRecruitAt=0;
    assert.equal(recruit(s,'scout','player').ok,false);assert.equal(recruit(s,'scout','ai').ok,false);assert.equal(applyAction(s,{type:'recruit',role:'mystic',side:'ai'}).ok,false);
    const events=tick(s,20);assert.equal(events.some(e=>e.type==='recruit'),false);
  }
  const s=createGame({mode:'reinforcements',startingMoney:40,playerArmy:['leader'],aiArmy:['leader']});assert.deepEqual(s.supplies,{player:34,ai:34});
  assert.equal(recruit(s,'scout','player').ok,true);assert.equal(s.supplies.player,30);assert.equal(recruit(s,'minion','player').ok,false);
  s.time=s.aiRecruitAt;const ai=chooseAIAction(s);assert.equal(ai.type,'recruit');assert.equal(ai.side,'ai');assert.equal(applyAction(s,ai).ok,true);
  s.nextAiAt=Infinity;for(const f of s.flags)f.owner='player';tick(s,18);assert.equal(s.supplies.player,40);assert.equal(s.scores.player,9);assert.equal(s.goal,30);assert.equal(s.flags[0].owner,'player');
});

test('all three summoning skills create controllable tiny troops in every battle mode',()=>{
  for(const mode of Object.keys(MODES))for(const [faction,role,kind]of [['bloom','leader','broodlings'],['chaos','mystic','pocketmaws'],['choir','mystic','bellmotes']]) {
    const s=arena({mode}),u=add(s,'player',faction,role,4,4);add(s,'ai','chaos','leader',8,0);
    assert.equal(skillDef(u,2).kind,kind);assert.equal(skillDef(u,2).cooldown,12);
    const r=cast(s,u,2,{x:3,y:3}),tiny=s.units.filter(v=>v.role==='minion');assert.equal(tiny.length,2);assert.equal(r.events.filter(e=>e.type==='summon'&&e.sourceId===u.id).length,2);
    assert.equal(u.abilityReadyAts[2],12);assert.equal(u.abilityReadyAt,0);assert.equal(u.abilityReadyAts[1],0);
    for(const v of tiny) {const d=unitDef(v);assert.equal(v.hp,3);assert.equal(d.damage,1);assert.equal(d.move,2);assert.equal(d.range,1);assert.deepEqual(d.abilities,[]);assert.deepEqual(v.abilityReadyAts,[]);assert.equal(v.abilityReadyAt,0);assert.equal(v.readyAt,1);assert.deepEqual(legalActions(s,v.id),[]);}
    tick(s,2.4);assert.ok(tiny.every(v=>legalActions(s,v.id).some(a=>a.type==='move')));assert.ok(tiny.every(v=>legalActions(s,v.id).every(a=>a.type!=='ability')));
    assert.equal(unitDef(tiny[0]).movement==='Flight',faction==='choir');assert.equal(unitDef(tiny[0]).groveMoveBonus,faction==='bloom'?1:0);
  }
});

test('summons validate empty ground targets and respect the larger Brood cap without spending coins',()=>{
  const s=arena(),u=add(s,'player','bloom','leader',4,4);add(s,'ai','chaos','leader',8,0);
  for(let x=0;x<10;x++)add(s,'player','bloom','minion',x%9,x<9?6:5);
  s.tiles[3*9+3].terrain='water';s.tiles[3*9+4].terrain='rock';
  const targets=legalActions(s,u.id).filter(a=>a.type==='ability'&&a.skillIndex===2);assert.equal(targets.some(a=>a.x===3&&a.y===3),false);assert.equal(targets.some(a=>a.x===4&&a.y===3),false);assert.equal(targets.some(a=>a.x===4&&a.y===4),false);assert.equal(targets.some(a=>Math.abs(a.x-u.x)+Math.abs(a.y-u.y)>2),false);
  const coins=s.supplies.player;cast(s,u,2,{x:5,y:4});assert.equal(s.units.filter(v=>v.side==='player'&&v.hp>0).length,12);assert.equal(s.units.filter(v=>v.role==='minion').length,11);assert.equal(s.supplies.player,coins);
  tick(s,12);assert.equal(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===2),false);
  s.units.find(v=>v.role==='minion').hp=0;assert.ok(legalActions(s,u.id).some(a=>a.type==='ability'&&a.skillIndex===2));
});

test('summoning can produce one troop when adjacent ground is unavailable, and tiny troops can fight',()=>{
  const s=arena(),u=add(s,'player','chaos','mystic',2,3),foe=add(s,'ai','bloom','leader',4,3);
  for(const[x,y]of [[2,2],[1,1],[3,1],[2,0]])s.tiles[y*9+x].terrain='rock';
  cast(s,u,2,{x:2,y:1});const tiny=s.units.filter(v=>v.role==='minion');assert.equal(tiny.length,1);assert.deepEqual([tiny[0].x,tiny[0].y],[2,1]);
  s.tiles[1*9+3].terrain='grass';tick(s,2.4);play(s,tiny[0],'move',{x:3,y:1});tick(s,2.4);foe.x=3;foe.y=2;
  play(s,tiny[0],'attack',foe);assert.equal(foe.hp,9);assert.equal(tiny[0].readyAt,s.time+2.9);
});

test('AI can summon and then issue legal commands to the tiny troops without automatic recruitment',()=>{
  for(const [faction,role]of [['bloom','leader'],['chaos','mystic'],['choir','mystic']]) {
    const s=arena({aiFaction:faction}),u=add(s,'ai',faction,role,4,3,{rootedUntil:3,abilityReadyAt:1000,abilityReadyAts:[1000,1000,0]});add(s,'player','chaos','leader',8,6);
    const action=chooseAIAction(s);assert.equal(action.type,'ability');assert.equal(action.skillIndex,2);assert.equal(applyAction(s,action).ok,true);
    const minions=s.units.filter(v=>v.role==='minion');assert.equal(minions.length,2);
    const foe=s.units.find(v=>v.side==='player'),spot=s.tiles.find(t=>!at(s,t.x,t.y)&&Math.abs(t.x-minions[0].x)+Math.abs(t.y-minions[0].y)===1);
    Object.assign(foe,{x:spot.x,y:spot.y,hp:1});
    tick(s,2.4);const next=chooseAIAction(s);assert.ok(next);assert.equal(s.units.find(v=>v.id===next.unitId).role,'minion');assert.equal(applyAction(s,next).ok,true);
  }
});

test('elimination pursuit takes a route around terrain even when it first leads away from the enemy',()=>{
  const s=arena({mode:'elimination',difficulty:'hard'}),u=add(s,'ai','chaos','leader',0,1,{shield:5,abilityReadyAt:1000,abilityReadyAts:[1000,1000]}),foe=add(s,'player','bloom','leader',0,6);
  for(const[x,y]of [[0,2],[1,2],[0,3],[1,3]])s.tiles[y*9+x].terrain='rock';
  const action=chooseAIAction(s);assert.equal(action.type,'move');assert.equal(action.unitId,u.id);assert.ok(action.x>=1);assert.equal(applyAction(s,action).ok,true);
  assert.ok(Math.abs(u.x-foe.x)+Math.abs(u.y-foe.y)>=5,'the escape from the wall need not reduce straight-line distance');
});

test('ground AI approaches a shoreline to fight a flying enemy on water',()=>{
  const s=arena({mode:'elimination',difficulty:'expert'}),u=add(s,'ai','chaos','brute',4,6,{shield:5,abilityReadyAt:1000,abilityReadyAts:[1000]});
  add(s,'player','choir','scout',4,1);s.tiles[1*9+4].terrain='water';
  const action=chooseAIAction(s);assert.equal(action.type,'move');assert.equal(action.unitId,u.id);assert.ok(action.y<6);assert.equal(applyAction(s,action).ok,true);
});

test('Zone Control AI preserves sole defenders instead of leaving every held zone to chase a distant foe',()=>{
  const s=arena({mode:'control',difficulty:'expert'});add(s,'player','bloom','leader',8,6);
  for(const f of s.flags){add(s,'ai','chaos','scout',f.x,f.y,{shield:5,abilityReadyAt:1000,abilityReadyAts:[1000]});f.owner='ai';}
  const action=chooseAIAction(s);if(action)assert.equal(applyAction(s,action).ok,true);
  tick(s,.1);assert.equal(s.flags.filter(f=>f.owner==='ai').length,3);
});

test('Zone Control AI can win a contested zone from beside an occupied flag',()=>{
  const s=arena({mode:'control',difficulty:'expert'});s.flags=[{x:4,y:3,name:'Center',owner:null,contested:true}];
  add(s,'ai','chaos','leader',4,3,{shield:5,readyAt:1000,abilityReadyAt:1000,abilityReadyAts:[1000,1000]});add(s,'player','bloom','leader',4,2);add(s,'player','bloom','scout',3,3);
  assert.equal(zoneInfluence(s,s.flags[0],'player'),zoneInfluence(s,s.flags[0],'ai'));
  const u=add(s,'ai','chaos','scout',4,5,{shield:5,abilityReadyAt:1000,abilityReadyAts:[1000]});
  const action=chooseAIAction(s);assert.equal(action.type,'move');assert.equal(action.unitId,u.id);assert.equal(applyAction(s,action).ok,true);assert.equal(s.flags[0].owner,'ai');
});

test('chess lanes cannot bend, bishops change color one step, knights leap walls and queens slide',()=>{
  const s=arena(),u=add(s,'player','bloom','brute',4,3);
  add(s,'ai','chaos','leader',8,6);
  const can=(x,y)=>!!find(s,u,'move',{x,y});
  assert.ok(can(4,1));assert.ok(!can(3,2));
  u.role='mystic';assert.ok(can(2,1));assert.ok(can(4,2));assert.ok(!can(4,1));
  u.role='shaper';assert.ok(can(1,0));assert.ok(can(4,0));assert.ok(!can(2,2));
  s.tiles[2*s.width+4].terrain='rock';
  assert.ok(!can(4,1));
  u.role='scout';assert.ok(can(5,1));assert.ok(!can(4,1));
  s.tiles[s.width+5].terrain='water';assert.ok(!can(5,1));
});

test('two casts promote only their caster, improving actual healing and damage up to rank III',()=>{
  const s=arena(),u=add(s,'player','bloom','mystic',3,3),ally=add(s,'player','bloom','brute',2,3,{hp:1});
  const foe=add(s,'ai','chaos','brute',5,3);
  const first=cast(s,u,0,foe).events[0];
  assert.deepEqual([first.rank,first.fromX,first.fromY,foe.hp],[1,3,3,9]);
  tick(s,6);assert.ok(cast(s,u,1,ally).events.some(e=>e.type==='rank'&&e.rank===2));
  assert.equal(spellRank(ally),1);assert.equal(spellRank(u),2);
  tick(s,4);cast(s,u,0,foe);assert.equal(foe.hp,5);
  tick(s,6);const heals=cast(s,u,1,ally).events.filter(e=>e.type==='heal');assert.deepEqual(heals.map(e=>e.value),[3,1]);assert.equal(ally.hp,10);
  assert.equal(spellRank(u),3);assert.match(skillDef(u,0).description,/5 damage/);
  tick(s,4);cast(s,u,0,foe);assert.equal(foe.hp,0);
  u.casts=100;assert.equal(spellRank(u),3);
});

test('all 42 spells advertise a real rank upgrade with separate recovery and recharge',()=>{
  for(const [faction,f] of Object.entries(FACTIONS))for(const [role,d] of Object.entries(f.units)){
    const u={faction,role,casts:4};
    d.abilities.forEach((base,skillIndex)=>{
      const skill=skillDef(u,skillIndex);
      assert.notEqual(skill.description,skillDef({...u,casts:0},skillIndex).description,base.kind);
      assert.ok(skill.scaling);assert.equal(skill.bonus,2);
      assert.ok(skill.recovery>=3&&skill.recovery<=10&&skill.recovery<=skill.cooldown);
      assert.equal(actionRecovery(u,{type:'ability',skillIndex}),skill.recovery);
    });
  }
});

test('a rank III summon costs ten seconds of piece recovery, creates stronger troops and leaves allies ready',()=>{
  const s=arena(),u=add(s,'player','bloom','leader',4,4,{casts:4}),ally=add(s,'player','bloom','scout',1,4);
  add(s,'ai','chaos','brute',8,1);
  cast(s,u,2,{x:4,y:3});
  assert.equal(u.readyAt,10);assert.equal(u.abilityReadyAts[2],12);
  assert.deepEqual(s.units.filter(v=>v.role==='minion').map(v=>v.hp),[5,5]);
  assert.ok(find(s,ally,'move'));tick(s,9.9);assert.deepEqual(legalActions(s,u.id),[]);
  tick(s,.1);assert.ok(find(s,u,'move'));
  assert.ok(!legalActions(s,u.id).some(a=>a.skillIndex===2));
});

test('rank upgrades increase reach, ward strength and field duration, and delayed hits snapshot cast rank',()=>{
  const s=arena(),scout=add(s,'player','bloom','scout',0,0,{casts:4});
  const choir=add(s,'player','choir','brute',2,2,{casts:4});
  const gardener=add(s,'player','bloom','shaper',3,4,{casts:4});
  const ram=add(s,'ai','chaos','brute',5,4,{casts:3});
  assert.ok(find(s,scout,'ability',{x:6,y:0}));
  cast(s,choir,0,choir);assert.equal(choir.shield,6);
  cast(s,gardener,0,{x:3,y:6});assert.equal(s.groundEffects[0].expiresAt,18);
  cast(s,ram,0,gardener);assert.equal(spellRank(ram),3);
  tick(s,3);assert.equal(gardener.hp,gardener.maxHp-5);
});

test('Living Garden bridges distant troops and can be cut by enemy occupation',()=>{
  const s=arena(),leader=add(s,'player','bloom','leader',1,3),scout=add(s,'player','bloom','scout',6,3,{hp:1});
  const foe=add(s,'ai','chaos','brute',8,3);
  for(let x=2;x<=5;x++)s.tiles[3*s.width+x].terrain='grove';
  assert.ok(factionStatus(s,leader).unitIds.includes(scout.id));
  foe.x=4;assert.ok(!factionStatus(s,leader).unitIds.includes(scout.id));
  assert.ok(!legalActions(s,leader.id).some(a=>a.skillIndex===0));
  foe.x=8;const events=cast(s,leader,0,leader).events;
  assert.equal(scout.hp,5);
  assert.ok(events.some(e=>e.type==='synergy'&&e.kind==='growth'&&e.x===6));
});

test('Chain Reaction travels through cursed enemies, marks the first fresh foe and never revisits a victim',()=>{
  const s=arena(),u=add(s,'player','chaos','leader',0,3);
  const foes=[1,3,5,7].map((x,i)=>add(s,'ai','bloom','brute',x,3,{cursed:i<2?1:0}));
  const {events}=play(s,u,'attack',foes[0]);
  assert.deepEqual(foes.map(v=>v.hp),[8,10,11,12]);
  assert.deepEqual(foes.map(v=>v.cursed),[0,0,1,0]);
  assert.deepEqual(events.filter(e=>e.type==='synergy').map(e=>[e.fromX,e.x]),[[1,3],[3,5]]);
});

test('Chorus can turn a corner, is blocked by a rock and counts repeated ward gifts once per beam',()=>{
  const s=arena(),lens=add(s,'player','choir','mystic',0,3),singer=add(s,'player','choir','brute',0,0);
  const relay=add(s,'player','choir','guardian',3,0),a=add(s,'ai','chaos','brute',2,3),b=add(s,'ai','chaos','brute',4,3);
  s.tiles[1].terrain='rock';assert.ok(!factionStatus(s,lens).unitIds.includes(relay.id));
  s.tiles[1].terrain='grass';assert.ok(factionStatus(s,lens).unitIds.includes(relay.id));
  cast(s,singer,0,singer);assert.deepEqual([singer.shield,relay.shield,lens.shield],[4,4,4]);
  const {events}=cast(s,lens,0,a);
  assert.deepEqual([a.hp,b.hp],[8,8]);assert.deepEqual([singer.shield,relay.shield,lens.shield],[4,4,4]);
  assert.equal(events.filter(e=>e.type==='synergy'&&e.kind==='harmony').length,1);
});

test('Curtain Collapse follows a connected patch, hits each foe once and leaves isolated marks intact',()=>{
  const s=arena(),u=add(s,'player','chaos','shaper',1,4),foe=add(s,'ai','bloom','brute',5,3);
  s.groundEffects=[1,2,3,4,5,7].map(x=>({kind:x%2?'rift':'cinders',x,y:3,side:u.side,expiresAt:10}));
  cast(s,u,1,{x:1,y:3});assert.equal(foe.hp,10);
  assert.deepEqual(s.groundEffects.map(e=>e.x),[7]);
});

test('summoned creatures leave faction-specific effects when defeated',()=>{
  for(const faction of ['bloom','chaos','choir']){
    const s=arena(),tiny=add(s,'player',faction,'minion',3,3,{hp:1});
    const ally=add(s,'player',faction,'leader',3,4),foe=add(s,'ai','chaos','brute',3,2);
    play(s,foe,'attack',tiny);
    assert.equal(tiny.hp,0);
    assert.equal(s.tiles[3*s.width+3].terrain,faction==='bloom'?'grove':'grass');
    assert.equal(ally.shield,faction==='choir'?2:0);
    assert.equal(foe.hp,faction==='chaos'?11:12);assert.equal(foe.cursed,faction==='chaos'?1:0);
  }
});

test('Hatchery pulses at placement, four and eight seconds, then expires without an extra birth',()=>{
  const s=arena(),u=add(s,'player','bloom','brute',1,4);add(s,'ai','chaos','leader',8,0);
  cast(s,u,1,{x:3,y:4});
  const babies=()=>s.units.filter(v=>v.role==='minion').length;
  assert.equal(babies(),1);assert.equal(s.devices[0].expiresAt,12);
  tick(s,3.9);assert.equal(babies(),1);tick(s,.1);assert.equal(babies(),2);
  tick(s,8);assert.equal(babies(),3);assert.equal(s.devices.length,0);
});

test('Choir Beacon wards and cleanses on schedule until enemy occupation',()=>{
  const s=arena(),u=add(s,'player','choir','brute',1,3,{casts:4}),foe=add(s,'ai','chaos','brute',4,3);
  const ally=add(s,'player','choir','scout',3,1,{cursed:1});
  cast(s,u,1,{x:3,y:3});assert.equal(s.devices[0].expiresAt,20);
  assert.equal(ally.shield,2);assert.equal(ally.cursed,0);
  ally.shield=0;tick(s,4);assert.equal(ally.shield,2);
  const {events}=play(s,foe,'move',{x:3,y:3});assert.ok(events.some(e=>e.type==='disarm'));
  assert.equal(s.devices.length,0);ally.shield=0;tick(s,4);assert.equal(ally.shield,0);
});

test('Time Bomb warns for three seconds, permits escape, survives its caster and hits enemies only',()=>{
  const s=arena(),u=add(s,'player','chaos','brute',1,3,{casts:4}),ally=add(s,'player','chaos','leader',3,4);
  const foe=add(s,'ai','bloom','brute',3,3),runner=add(s,'ai','bloom','scout',4,3);
  cast(s,u,1,foe);u.hp=0;play(s,runner,'move',{x:5,y:3});
  tick(s,2.9);assert.equal(foe.hp,12);const events=tick(s,.1);
  assert.ok(events.some(e=>e.type==='detonate'&&e.rank===3));assert.equal(s.devices.length,0);
  assert.equal(foe.hp,6);assert.equal(foe.cursed,1);assert.equal(ally.hp,ally.maxHp);assert.equal(runner.hp,runner.maxHp);
});

test('Chorus publishes reciprocal role gifts and buffs an unshielded attack through a corner',()=>{
  const s=arena(),leader=add(s,'player','choir','leader',1,1),relay=add(s,'player','choir','guardian',1,3);
  const ranger=add(s,'player','choir','ranger',4,3),foe=add(s,'ai','chaos','brute',2,1);
  const links=choirLinks(s,'player');
  assert.equal(links.length,4);
  assert.ok(links.some(e=>e.from.id===leader.id&&e.to.id===relay.id&&e.type==='recovery'));
  assert.ok(links.some(e=>e.from.id===relay.id&&e.to.id===leader.id&&e.type==='ward'));
  assert.deepEqual(new Set(factionStatus(s,leader).boosts),new Set(['attack','ward']));
  assert.equal(actionRecovery(ranger,{type:'attack'},s),2.1);
  assert.equal(leader.shield,0);play(s,leader,'attack',foe);assert.equal(foe.hp,9);
  play(s,ranger,'move',{x:5,y:3});
  assert.equal(ranger.lastRecovery,1.7);
  assert.equal(actionRecovery(ranger,{type:'move'},s),2);
  assert.deepEqual(factionStatus(s,leader).boosts,['ward']);
});

test('a beacon bridges singers and loses its link instantly when occupied by an enemy',()=>{
  const s=arena(),brute=add(s,'player','choir','brute',0,3),lens=add(s,'player','choir','mystic',6,3);
  const foe=add(s,'ai','chaos','brute',3,4);
  assert.deepEqual(factionStatus(s,brute).boosts,[]);
  cast(s,brute,1,{x:3,y:3});assert.ok(factionStatus(s,brute).boosts.includes('attack'));
  assert.ok(choirLinks(s).some(e=>e.from.id===s.devices[0].id&&e.to.id===lens.id&&e.type==='ward'));
  play(s,foe,'move',{x:3,y:3});assert.deepEqual(choirLinks(s),[]);
});

test('three distinct Chorus gifts amplify a beam without wards and shorten only piece recovery',()=>{
  const s=arena(),lens=add(s,'player','choir','mystic',1,3),foe=add(s,'ai','chaos','brute',3,3);
  add(s,'player','choir','ranger',1,1);add(s,'player','choir','guardian',4,1);add(s,'player','choir','scout',6,1);
  assert.equal(factionStatus(s,lens).boosts.length,3);
  cast(s,lens,0,foe);assert.equal(foe.hp,6);assert.equal(lens.readyAt,6.8);assert.equal(lens.abilityReadyAt,10);
});

test('a troop on the flag counts twice and an active Choir Beacon breaks a tie within two tiles',()=>{
  const s=arena({mode:'control'}),flag=s.flags[1];
  s.flags=[flag];
  add(s,'player','bloom','minion',4,3);
  add(s,'ai','choir','scout',3,3);add(s,'ai','choir','scout',5,3);
  const brute=add(s,'ai','choir','brute',4,0);
  advance(s,.1);
  assert.equal(zoneInfluence(s,flag,'player'),2);assert.equal(zoneInfluence(s,flag,'ai'),2);
  assert.equal(flag.contested,true);
  cast(s,brute,1,{x:4,y:1});
  assert.equal(zoneInfluence(s,flag,'ai'),3);assert.equal(flag.owner,'ai');
  assert.equal(zoneInfluence(s,{x:4,y:4},'ai'),0,'a beacon three tiles away gives no influence');
  tick(s,6);assert.equal(s.scores.ai,1);
  tick(s,6.1);assert.equal(s.devices.length,0);assert.equal(flag.owner,null);assert.equal(flag.contested,true);
});

test('a Choir Beacon can hold an empty control zone until an enemy destroys it',()=>{
  const s=arena({mode:'control'}),flag=s.flags[1];s.flags=[flag];
  const brute=add(s,'player','choir','brute',4,6),foe=add(s,'ai','chaos','brute',5,5);
  cast(s,brute,1,{x:4,y:5});assert.equal(flag.owner,'player');
  play(s,foe,'move',{x:4,y:5});assert.equal(s.devices.length,0);
  assert.equal(flag.owner,null);assert.equal(flag.contested,false);
});

test('summons keep an army alive but contribute no HP to any mode tiebreak',()=>{
  for(const mode of Object.keys(MODES)){
    const s=arena({mode,duration:60});
    const leader=add(s,'player','bloom','leader',0,6,{hp:5});
    add(s,'player','bloom','minion',8,6,{hp:5,maxHp:5});
    add(s,'ai','choir','leader',8,0,{hp:6});
    assert.equal(armyHP(s,'player'),5);
    leader.hp=0;advance(s,.1);assert.equal(s.winner,null);assert.equal(armyHP(s,'player'),0);
    leader.hp=5;s.time=59;s.nextPulseAt=60;advance(s,1);
    assert.equal(s.winner,'ai',mode);
  }
});

test('a warded curse adds two and strips one ward, while a chain spark leaves the ward intact until absorption',()=>{
  const s=arena(),scout=add(s,'player','chaos','scout',1,3);
  const first=add(s,'ai','bloom','brute',2,3,{shield:2,cursed:1});
  const next=add(s,'ai','bloom','brute',4,3,{shield:2,cursed:1});
  const hits=play(s,scout,'attack',first).events.filter(e=>e.type==='damage');
  assert.deepEqual(hits.map(e=>[e.value,e.wardAbsorbed]),[[3,1],[1,2]]);
  assert.deepEqual([first.cursed,next.cursed,first.shield,next.shield],[0,0,0,0]);
});

test('Glowgrubs connect a garden without taking its extra cast heal, and still benefit from direct healing',()=>{
  const s=arena(),leader=add(s,'player','bloom','leader',1,3);
  const tiny=add(s,'player','bloom','minion',2,3,{hp:1}),ally=add(s,'player','bloom','brute',3,3,{hp:4});
  add(s,'ai','chaos','leader',8,0);s.tiles[3*s.width+1].terrain='grove';
  cast(s,leader,1,{x:1,y:1});assert.equal(ally.hp,5);assert.equal(tiny.hp,1);
  tick(s,3);cast(s,leader,0,leader);assert.equal(tiny.hp,3);
});

test('a Brood hit from a grove bypasses one ward point without weakening Brace',()=>{
  for(const [grove,brace,loss,ward] of [[false,false,0,0],[true,false,1,1],[true,true,0,2]]){
    const s=arena(),scout=add(s,'player','bloom','scout',1,3);
    const foe=add(s,'ai','choir','brute',2,3,{shield:2,braceUntil:brace?3:0});
    if(grove)s.tiles[3*s.width+1].terrain='grove';
    play(s,scout,'attack',foe);assert.equal(foe.hp,foe.maxHp-loss);assert.equal(foe.shield,ward);
  }
});

test('Carnival basic damage against summons stacks with injury and the stronger summon curse',()=>{
  for(const [injured,cursed,loss] of [[false,false,3],[true,false,4],[false,true,5]]){
    const s=arena(),scout=add(s,'player','chaos','scout',1,3,{hp:injured?5:6});
    const tiny=add(s,'ai','bloom','minion',2,3,{hp:5,maxHp:5,cursed:Number(cursed)});
    play(s,scout,'attack',tiny);assert.equal(tiny.hp,5-loss);assert.equal(tiny.cursed,0);
  }
});
test('Last Army Standing reduces each heal and block by one starting at 30 seconds',()=>{
  for(const [mode,time,reduced] of [['elimination',29.95,0],['elimination',30,1],['beacons',60,0]]){
    const s=arena({mode});s.time=time;
    const healer=add(s,'player','choir','scout',3,4);
    const ally=add(s,'player','choir','brute',4,4,{hp:5,shield:2});
    const enemy=add(s,'ai','chaos','leader',4,3);
    cast(s,healer,0,ally);
    assert.equal(ally.hp,9-reduced);
    play(s,enemy,'attack',ally);
    assert.equal(ally.hp,8-2*reduced);
    assert.equal(ally.shield,reduced);
  }
});
