import {test} from 'node:test';
import assert from 'node:assert/strict';
import {Game} from '../game/moba-mania/engine.mjs';
import {HEROES} from '../game/moba-mania/data.mjs';
import {getTalentPlan,setTalentPlan} from '../game/moba-mania/icons.mjs';
import {talentDelta} from '../game/moba-mania/paths.mjs';

test('all tier comparisons are read-only, including when replacing a previous pick',()=>{
  let inspected=0;
  for(const definition of Object.values(HEROES)){
    const game=new Game({hero:definition.id,seed:808}),hero=game.player;
    game.gainXP(hero,999999);
    assert.equal(hero.heroId,definition.id);
    for(const tier of definition.talents){
      const before=structuredClone(hero);
      for(const choice of tier.choices){
        const delta=talentDelta(game,hero,tier.level,choice);
        assert.doesNotMatch(delta,/NaN|undefined|Infinity/,choice.name);
        inspected++;
      }
      assert.deepEqual(hero,before);
      assert.equal(game.chooseTalent(hero,tier.level,tier.choices[0].id),true);
      const after=structuredClone(hero);
      for(const other of tier.choices)talentDelta(game,hero,tier.level,other);
      assert.deepEqual(hero,after);
    }
  }
  assert.equal(inspected,456);
});

test('preview uses the current level and the selected talents on other tiers',()=>{
  const game=new Game({hero:'grubnak',seed:213}),hero=game.player;
  game.gainXP(hero,999999);
  const power=HEROES.grubnak.talents[0].choices[2];
  const previous=Number(hero.damage.toFixed(1));
  const delta=talentDelta(game,hero,3,power);
  assert.equal(game.chooseTalent(hero,3,power.id),true);
  assert.equal(delta,'Attack '+previous+' → '+Number(hero.damage.toFixed(1)));
  assert.equal(talentDelta(game,hero,3,power),delta);
});

test('saved plans survive a reload, stay separate per hero and never select match talents',async()=>{
  const entries=new Map();
  globalThis.localStorage={getItem:key=>entries.get(key),setItem:(key,value)=>entries.set(key,value)};
  try{
    const [first,second]=HEROES.arc.talents[0].choices;
    setTalentPlan('arc',3,first.id);
    setTalentPlan('grubnak',3,'grubnak-crowd');
    setTalentPlan('arc',3,second.id);
    const fresh=await import('../game/moba-mania/icons.mjs?fresh');
    assert.equal(fresh.getTalentPlan('arc')[3],second.id);
    const copy=getTalentPlan('arc');delete copy[3];
    assert.equal(getTalentPlan('arc')[3],second.id);
    assert.deepEqual(new Game({hero:'arc',seed:22}).player.talents,{});
    setTalentPlan('arc',3,null);
    assert.deepEqual(getTalentPlan('arc'),{});
    assert.equal(getTalentPlan('grubnak')[3],'grubnak-crowd');
  }finally{delete globalThis.localStorage;}
});
