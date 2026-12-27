import {test} from 'node:test';
import assert from 'node:assert/strict';
import * as Core from './core.mjs';
import * as Hall from './training-hall.mjs';
import {trainingHall,trainingPair} from './training-hall-ui.mjs';
import {renderSocialView} from './social-ui.mjs';
import {socialImpact} from './paint-battle.mjs';
import {availableMoves,RAID_TURNS,DUEL_TURN_LIMIT} from './social-combat.mjs';

const make=()=>Core.newSave('The bell','langur','practice',475);
const attack=(step,extra={})=>({type:'move',id:'strike',riderId:'strike',expectedSequence:step,...extra});

test('all 25 guardians use isolated guest pairs and a ten-action damage record',()=>{
  const s=make(),before=structuredClone(s),h=Hall.hall();
  assert.equal(Hall.bossCount,25);
  assert.match(trainingHall(s,h),/training bell/i);
  for(let pair=0;pair<4;pair++){
    h.crew=pair;
    const guardians=new Set();
    for(let id=0;id<Hall.bossCount;id++){
      h.boss=id;
      const model=Hall.start(h,s,'raid'),r=model.raid;
      assert.equal(r.boss.species,Hall.guardian(h).id);
      guardians.add(r.boss.species);
      assert.equal(!!r.guardianPattern,(id+1)%3===0);
      assert.equal(!!r.team[0].rider,!!pair);
      assert.equal(model.best,0);
      for(let n=0;n<RAID_TURNS;n++){
        const action=attack(n);
        assert.equal(Hall.move(h,'raid',action),false);
        if(pair&&n===0)assert.equal(socialImpact(model)?.rider,true);
        assert.throws(()=>Hall.move(h,'raid',action),/changed|finished/);
      }
      assert.ok(r.totalDamage>0);
      assert.equal(r.turns,10);
      assert.equal(r.status,'finished');
      assert.equal(h.records[Hall.recordKey(h)],r.totalDamage);
      assert.equal(Hall.start(h,s,'raid').best,r.totalDamage);
      const ui=renderSocialView(model);
      assert.match(ui,/practice damage/);
      assert.doesNotMatch(ui,/submit-raid|tribe pouch|undefined|NaN/);
    }
    assert.equal(guardians.size,25);
  }
  assert.equal(Object.keys(h.records).length,100);
  assert.deepEqual(s,before);
  assert.throws(()=>Hall.start(h,{...s,mode:'gps'},'duel'),/Practice/);
});

test('the three carrier signatures preview their combos, with both moves still reversible',()=>{
  const h=Hall.hall(),s=make();
  for(const [i,name] of ['Echo hit','Pair shield','Pair shield'].entries()){
    h.crew=i+1;
    const m=Hall.start(h,s,'duel'),p=m.duel.teams[0][0],before=structuredClone(m);
    const ui=trainingPair(m,p.loadout[1]);
    assert.match(ui,new RegExp(name));
    assert.ok(ui.includes('Confirm both abilities'));
    assert.deepEqual(m,before);
    assert.throws(()=>Hall.move(h,'duel',attack(0,{riderId:'bad'})),/sidekick/);
    assert.deepEqual(m,before);
    assert.ok(Hall.move(h,'duel',attack(0,{id:p.loadout[1],riderId:i===1?'brace':'strike'})));
    assert.throws(()=>Hall.move(h,'duel',attack(0)),/turn/);
    Hall.opponent(h);
    assert.equal(m.duel.sequence,2);
    Hall.opponent(h);
    assert.equal(m.duel.sequence,2);
  }
});

test('the clockwork mirror can finish against every starter or pair, protecting health, supplies and expedition randomness',()=>{
  for(const species of Core.STARTERS){
    const s=Core.newSave('Clock',species,'practice',573);
    s.run.monkey.hp=1;
    const copy=structuredClone(s),h=Hall.hall();
    for(let crew=0;crew<=3;crew++){
      h.crew=crew;
      const m=Hall.start(h,s,'duel'),d=m.duel;
      assert.notEqual(d.teams[0][0].id,d.teams[1][0].id);
      assert.equal(d.teams[0][0].hp,d.teams[1][0].hp);
      assert.ok(d.teams[0][0].hp>1);
      while(d.status==='active'){
        assert.ok(d.sequence<DUEL_TURN_LIMIT);
        const team=d.teams[0],actor=team[d.active[0]];
        const choose=p=>availableMoves(p,d.turnCounts[0],team,d).filter(t=>t.available)
          .sort((a,b)=>(Core.MOVES[b.id].power||0)-(Core.MOVES[a.id].power||0))[0].id;
        const again=Hall.move(h,'duel',attack(d.sequence,{id:choose(actor),riderId:actor.rider?choose(actor.rider):undefined}));
        if(again)Hall.opponent(h);
      }
      assert.equal(h.attempts,crew+1);
      assert.doesNotMatch(renderSocialView(m),/Both players gain|fruit stake|undefined|NaN/);
    }
    assert.deepEqual(s,copy);
  }
});
