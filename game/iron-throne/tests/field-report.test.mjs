import test from 'node:test';
import assert from 'node:assert/strict';
import { createGame } from './fixtures/legacy-game.mjs';
import { declareWar, projectedBattleLosses, sizeOf } from '../core.mjs';
import { GENERAL_QUALITIES,initializeCommanders } from '../command-state.mjs';
import { emptyUnits } from '../economy.mjs';
import { firstClash,lossCard } from '../field-report.mjs';
import { knowledgeView } from '../fog.mjs';
import { routePreview } from '../table.mjs';
import { configureOfflineBattles } from '../offline-encounters.mjs';

function encounter(offline=false) {
  const s=createGame(420),a=s.armies[0],d=s.armies[1];
  declareWar(s,a.owner,d.owner);
  s.armies=[a,d];
  for(let q=6;q<=16;q++)for(let r=7;r<=14;r++)Object.assign(s.tiles[q+','+r],
    {terrain:'plains',owner:null,building:null,walls:0,fortIntegrity:0,road:false,river:false,levels:{}});
  Object.assign(a,{name:'The <Guard>',tile:'10,10',units:{...emptyUnits(),levy:95,archer:38,cavalry:17}});
  Object.assign(d,{tile:'11,10',units:{...emptyUnits(),levy:125,archer:25}});
  s.tiles[d.tile].owner=d.owner;
  initializeCommanders(s);
  if(offline)configureOfflineBattles(s,{enabled:true,preference:'auto'});
  const view=knowledgeView(s,a.owner);
  return {s:view,a:view.armies.find(x=>x.id===a.id),d:view.armies.find(x=>x.id===d.id)};
}
for(const offline of [false,true]){
  test('the commanding general narrows both ranges without rerolling the battle · '+(offline?'solo':'standard'),()=>{
    const {s,a,d}=encounter(offline);
    const forecast=()=>projectedBattleLosses(s,a.id,d.tile);
    let last=forecast();
    assert.equal(last.command.quality,-1);
    assert.match(lossCard(s,last),/No general/);
    assert.equal(last.kind,'battle');
    a.commandId='command-test';
    const g={name:'<Rose>',commandId:a.commandId,owner:a.owner};
    s.commanders.roster=[g];
    for(const [grade,spec] of GENERAL_QUALITIES.entries()){
      // Isolate judgement from the separate combat-effectiveness bonus.
      g.quality=grade;
      const before=structuredClone(s),report=forecast();
      assert.deepEqual(report,forecast());
      assert.deepEqual(s,before);
      assert.equal(report.command.grade,spec.name);
      assert.ok(last.command.margin>report.command.margin);
      for(const [side,army] of [['yours',a],['theirs',d]]){
        const {low,high}=report[side];
        assert.ok(Number.isInteger(low)&&Number.isInteger(high));
        assert.ok(low>=0&&low<=high&&high<=sizeOf(army));
        assert.ok(last[side].low<=low&&last[side].high>=high);
        assert.ok(last[side].high-last[side].low>high-low);
      }
      const html=lossCard(s,report);
      assert.match(html,/&lt;Rose&gt;/);
      assert.doesNotMatch(html,/<Guard>|<Rose>/);
      assert.match(html,/Yours · 150 troops/);
      assert.match(html,/Enemy · 150 troops/);
      last=report;
    }
    const route=routePreview(s,a.owner,a.id,d.tile,'attack');
    assert.equal(route.clash,d.tile);
    assert.deepEqual(projectedBattleLosses(s,route.id,route.clash),last);
    g.owner=d.owner;assert.equal(forecast().command.quality,-1);
    g.owner=a.owner;g.quality=17;assert.equal(forecast().command.quality,-1);
    g.quality=4;delete a.commandId;a.commandBonus=.25;
    assert.equal(forecast().command.quality,-1,'an unassigned general cannot advise a different army');
  });
}
test('the first visible hostile line is the only one previewed',()=>{
  const {s,a,d}=encounter();
  const path=[a.tile,d.tile,'12,10'];
  assert.equal(firstClash(s,a.owner,path),d.tile);
  assert.equal(projectedBattleLosses(s,d.id,a.tile),null);
  for(const fog of ['remembered','unknown']){
    s.tiles[d.tile].fog=fog;
    assert.equal(projectedBattleLosses(s,a.id,d.tile),null);
    assert.equal(firstClash(s,a.owner,path),undefined);
  }
  s.tiles[d.tile].fog='visible';
  d.remembered=true;
  assert.equal(projectedBattleLosses(s,a.id,d.tile),null);
  assert.equal(firstClash(s,a.owner,path),undefined);
  d.remembered=false;
  s.wars=[];
  assert.equal(firstClash(s,a.owner,path),undefined);
  assert.equal(projectedBattleLosses(s,a.id,d.tile),null);
  assert.equal(lossCard(s,null),'');
});
test('nearby support changes the solo estimate only while eligible and observed',()=>{
  const {s,a,d}=encounter(true);
  const run=()=>projectedBattleLosses(s,a.id,d.tile);
  const first=run();
  const reserve={...structuredClone(d),id:'reserve',tile:'12,10'};
  s.tiles[reserve.tile].fog='visible';s.armies.push(reserve);
  const backed=run();
  assert.equal(backed.support,1);
  assert.notDeepEqual(backed.yours,first.yours);
  assert.match(lossCard(s,backed),/1 other visible army/);
  reserve.resolvedTurn=s.turn;assert.deepEqual(run(),first);
  reserve.resolvedTurn=0;s.tiles[reserve.tile].fog='unknown';assert.deepEqual(run(),first);
  s.tiles[reserve.tile].fog='visible';reserve.remembered=true;assert.deepEqual(run(),first);
  reserve.remembered=false;reserve.tile=d.tile;
  const stacked=run();assert.equal(stacked.multipleDefenders,true);
  assert.equal(stacked.defenderId,d.id);
  assert.ok(stacked.theirs.high<=sizeOf(d));
});
