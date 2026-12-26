import { createGame } from './legacy-game.mjs';
import { refreshKnowledge } from '../../fog.mjs';
import { declareWar, kingdom, relation } from '../../core.mjs';
import { validateIntent, verifyPledges } from '../../diplomacy.mjs';
import { createPlayerPromise } from '../../promises.mjs';
import { advancePactPolitics } from '../../pact-politics.mjs';
import { planningView } from '../../ai-knowledge.mjs';
export const ruler='vesper',debtor='ashen',supplier='thornwall';
export function shortage({partner=true,honor=.25,food=2,pledges=[50,45],seed=834}={}){
  const s=createGame(seed);
  const k=kingdom(s,ruler);
  Object.assign(k,{honor,ambition:.95,population:172});
  k.resources.food=food;
  const a=s.armies.find(a=>a.owner===ruler);
  a.units.spearman=24;
  for(const t of Object.values(s.tiles))if(t.owner===ruler&&t.building==='farm')t.building=null;
  for(const [id,building] of [['21,24','town'],['21,25','farm'],['22,24','farm']]){
    Object.assign(s.tiles[id],{terrain:'plains',owner:debtor,building,capital:null,resource:'food',road:true,
      name:building==='town'?'Westmere':'',levels:{road:1,[building]:1},river:false});
  }
  s.turn=9;
  s.treaties.push({id:'treaty-'+s.nextId++,type:'alliance',parties:[debtor,ruler],expires:29});
  if(partner){
    declareWar(s,supplier,debtor);
    const r=kingdom(s,supplier);
    r.resources.food=420;
    relation(s,ruler,supplier).trust=17;
    relation(s,supplier,ruler).trust=25;
  }
  for(const amount of pledges){
    createPlayerPromise(s,ruler,validateIntent({type:'PROMISE',giveResource:'food',giveAmount:amount,duration:2}),debtor);
    s.turn+=2;verifyPledges(s);
  }
  Object.assign(relation(s,ruler,debtor),{opinion:-42,trust:-12,grievance:70,dependency:1});
  refreshKnowledge(s);
  return s;
}
export function activate(s,id=ruler){
  return advancePactPolitics(s,id,{view:planningView(s,id)});
}
