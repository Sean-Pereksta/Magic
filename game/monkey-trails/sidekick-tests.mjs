import {test} from 'node:test';
import assert from 'node:assert/strict';
import * as C from './core.mjs';
import * as D from './deep-journal.mjs';
import * as P from './sidekicks.mjs';
import * as UI from './sidekick-ui.mjs';
import {hosts} from './deep-roster.mjs';
import {pairDefense} from './deep-combat.mjs';
import {lastRound} from './round-trace.mjs';
import {turnSummary} from './paint-battle.mjs';

function makeCrew(){
  const s=C.newSave('Ridges','capuchin','practice',765);
  for(const species of [...hosts,'macaque','langur','vitreus','mandrill','howler','spider']){
    const unit=structuredClone(s.run.monkey);
    Object.assign(unit,{id:species,species,types:C.SPECIES[species].types,loadout:['strike',...(C.SPECIES[species].signature?[C.SPECIES[species].signature]:[]),'brace','breathe']});
    unit.hp=C.stats(unit).hp;unit.energy=C.stats(unit).maxEnergy;
    s.collection[unit.id]=unit;
  }
  C.setParty(s,['nacreon','bridgeback','orrakai']);
  return s;
}
test('all stages and species can be previewed in the sidekick room without touching the save',()=>{
  const s=C.newSave('Ridges','langur','practice',1234),before=JSON.stringify(s);
  let v=P.initialPair(s);
  assert.equal(v.demo,true);assert.equal(v.selected,'langur');
  assert.equal(P.candidates(s,v).total,Object.keys(C.SPECIES).length);
  for(const stage of [0,1,2,3]){
    v=P.changePair(s,v,'stage',stage);
    for(const host of hosts){
      v=P.changePair(s,v,'host',host);
      for(const id of P.speciesIds){
        const data=P.pairData(s,P.changePair(s,v,'rider',id));
        assert.equal(data.h.stage,stage);
        assert.equal(data.selected.species,id);
        assert.equal(data.selected.stage,stage);
        assert.equal(data.health.max,data.health.now);
        assert.equal(data.canSave,false);
      }
    }
  }
  assert.throws(()=>P.applyPair(s,v),/preview/);
  const clone=P.previewMonkey('mandrill',2);clone.nickname='Changed';clone.types.length=0;
  assert.ok(P.previewMonkey('mandrill',2).types.length>0);
  assert.equal(JSON.stringify(s),before);
});
test('sidekick lists offer conscious reserves, find nicknames, handle filters and safely escape labels',()=>{
  const s=makeCrew();
  s.collection.langur.hp=0;
  s.collection.macaque.nickname='Flare <red>';s.collection.macaque.types=['fire'];
  let v=P.initialPair(s,'bridgeback');
  assert.equal(v.host,'bridgeback');
  assert.equal(P.candidates(s,v).total,Object.keys(s.collection).length-4);
  v=P.changePair(s,v,'query','FLARE');
  assert.deepEqual(P.candidates(s,v).rows.map(p=>p.id),['macaque']);
  assert.doesNotMatch(UI.grid(s,v),/<red>/);
  v=P.changePair(s,v,'filter',s.collection.macaque.types[0]);
  assert.equal(P.candidates(s,v).total,1);
  v=P.changePair(s,v,'filter','all');v=P.changePair(s,v,'query','');
  v=P.changePair(s,v,'sort','hp');
  const list=P.candidates(s,v).rows.map(r=>r.hp);
  assert.deepEqual(list,list.slice().sort((a,b)=>b-a));
  assert.throws(()=>P.changePair(s,v,'rider','langur'));
  assert.throws(()=>P.changePair(s,v,'rider','bridgeback'));
  assert.throws(()=>P.changePair(s,v,'host','macaque'));
  assert.throws(()=>P.changePair(s,v,'stage','3'));
});
test('a sidekick can transfer once and only after previewing the correct source and replacement',()=>{
  const s=makeCrew();
  D.attach(s,'bridgeback','langur');D.attach(s,'orrakai','macaque');
  const preview=P.changePair(s,P.initialPair(s,'orrakai'),'rider','langur');
  const d=P.pairData(s,preview);
  assert.equal(d.from,'bridgeback');assert.equal(d.old,'macaque');
  assert.equal(d.health.max,C.stats(s.collection.orrakai).hp+C.stats(s.collection.langur).hp);
  assert.throws(()=>P.applyPair(s,preview,{old:'macaque'}),/changed/);
  assert.throws(()=>P.applyPair(s,preview,{from:'bridgeback'}),/changed/);
  assert.throws(()=>D.attach(s,'orrakai','langur'),/unassigned/);
  assert.equal(D.rider(s,s.collection.bridgeback),s.collection.langur);
  assert.equal(P.applyPair(s,preview,d),s.collection.langur);
  assert.throws(()=>P.applyPair(s,preview,d),/changed/);
  assert.equal(D.rider(s,s.collection.bridgeback),null);
  assert.equal(D.rider(s,s.collection.orrakai),s.collection.langur);
  s.run.distance=1;
  assert.throws(()=>P.applyPair(s,preview,{old:'langur',remove:true}),/camp/);
  s.run.phase='camp';
  P.applyPair(s,preview,{old:'langur',remove:true});
  assert.deepEqual(s.meta.deep.pairs,{});
});
test('validation removes orphaned and duplicate references but preserves a resting or downed partner',()=>{
  const s=makeCrew();
  D.journal(s).pairs={nacreon:'macaque',bridgeback:'macaque',orrakai:'nacreon',missing:'langur'};
  s.collection.macaque.hp=0;
  C.validate(s);
  assert.deepEqual(s.meta.deep.pairs,{nacreon:'macaque'});
  assert.equal(D.rider(s,s.collection.nacreon),null);
  s.collection.macaque.hp=1;
  assert.equal(D.rider(s,s.collection.nacreon),s.collection.macaque);
  C.setParty(s,['macaque','nacreon']);
  assert.deepEqual(s.meta.deep.pairs,{});
});
test('combo highlights follow the actual defensive effect and signature element',()=>{
  for(const m of Object.values(C.MOVES)){
    const h={};pairDefense(h,C.MOVES.FrostCable,m,100);
    assert.equal(!!P.bonus(C.MOVES.FrostCable,m),h.shield===25);
  }
  assert.equal(P.bonus(C.MOVES.KingTide,C.MOVES.GlassSun),'Echo hit');
  assert.equal(P.bonus(C.MOVES.KingTide,C.MOVES.brace),'');
  assert.equal(P.bonus(C.MOVES.Crownfall,C.MOVES.Crownfall),'');
  assert.equal(P.bonus(C.MOVES.Crownfall,C.MOVES.GlassSun),'Pair shield');
});

test('a real paired turn records separate animations with a single shared bar and charges the right monkey',()=>{
  const s=makeCrew();
  D.attach(s,'nacreon','vitreus');
  C.advance(s,650,0,650);
  if(s.run.pendingEncounter)C.beginPendingEncounter(s);
  C.readyBattle(s);
  const b=s.run.battle,h=s.run.monkey,r=D.rider(s,h);
  b.enemyAction={type:'move',id:'brace'};
  const before=r.energy;
  assert.match(UI.turn(s,'KingTide','','GlassSun'),/value="GlassSun"/);
  assert.throws(()=>C.turn(s,'KingTide',false,{riderId:'invalid'}),/sidekick/);
  r.cooldowns.GlassSun=b.round+1;
  assert.doesNotMatch(UI.turn(s,'KingTide','','GlassSun'),/value="GlassSun"/);
  delete r.cooldowns.GlassSun;
  C.turn(s,'KingTide',false,{riderId:'GlassSun'});
  const trace=lastRound(s);
  assert.equal(trace.before[0].shared,true);
  assert.equal(trace.before[0].rider.species,'vitreus');
  assert.equal(trace.before[0].maxHP,C.stats(h).hp+C.stats(r).hp);
  assert.deepEqual(trace.actions.filter(a=>a.side==='player').map(a=>a.actor.id),[h.id,r.id]);
  assert.match(turnSummary(trace),/Vitreus · Glass Sun/);
  assert.ok(r.energy<before);
  assert.equal(h.pooledMaximum,undefined);
  assert.equal(lastRound(JSON.parse(JSON.stringify(s))),null);
});
