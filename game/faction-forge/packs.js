import {CARD_RARITY,RARITIES} from './rarity.js';
import {factionForTroop} from './decks.js';

const pack=(id,name,faction,dust,draws)=>Object.freeze({
  id,name,faction,dust,draws,cardsPerDraw:5,totalCards:draws*5,random:true,cards:Object.freeze([])
});
export const FORGE_PACKS=Object.freeze([
  pack('vanir','Vanir Reinforcements','Vanir',50,3),
  pack('aesir','Aesir Reinforcements','Aesir',50,3),
  pack('helions','Helion Reinforcements','Helions',50,3),
  pack('war-chest','War Chest',null,90,6),
  pack('random-reinforcements','Random Reinforcements',null,25,3),
  pack('epic','Epic Reinforcements',null,100,16)
]);
export const ROUND_WIN_CARDS=3;
export const ROUND_WIN_DAILY_CAP=70;
export const WIN_REWARDS=Object.freeze({campaign:Object.freeze({cards:6,dust:20,cap:30}),boss:Object.freeze({cards:12,dust:40,cap:30}),replay:Object.freeze({cards:2,dust:5,cap:5}),bot:Object.freeze({cards:4,dust:10,cap:10}),endless:Object.freeze({cards:4,dust:10,cap:10}),pvp:Object.freeze({cards:8,dust:20,cap:10})});
export const getForgePack=id=>FORGE_PACKS.find(item=>item.id===id)||null;
export const randomPackPool=(profile,item)=>Object.keys(CARD_RARITY).filter(key=>
  profile?.troops?.[key]?.unlocked && (!item?.faction || factionForTroop(key)===item.faction)
).sort();

export function packTiers(profile,item){
  const pool=randomPackPool(profile,item);
  return Object.entries(RARITIES).map(([tier,spec])=>({
    tier,...spec,keys:pool.filter(key=>CARD_RARITY[key]===tier)
  })).filter(row=>row.keys.length);
}
export function forgePackCards(profile,packId,requestId){
  const item=getForgePack(packId);if(!item)return [];
  const tiers=packTiers(profile,item),epic=tiers.find(t=>t.tier==='epic');
  if((packId==='epic'&&!epic)||!tiers.length||typeof requestId!=='string'||!/^[A-Za-z0-9_-]{1,128}$/.test(requestId))return [];
  let seed=2166136261;
  for(const char of `${profile.username}|${item.id}|${requestId}`)seed=Math.imul(seed^char.charCodeAt(0),16777619)>>>0;
  // Roll tier first, then a unit uniformly within it. Auth UID changes and transaction retries do not reroll.
  const next=()=>{seed=(seed+0x6D2B79F5)>>>0;let t=seed;t=Math.imul(t^(t>>>15),t|1);t^=t+Math.imul(t^(t>>>7),t|61);return ((t^(t>>>14))>>>0)/4294967296;};
  const total=tiers.reduce((sum,t)=>sum+t.weight,0);
  const guaranteed=packId==='epic'?Math.floor(next()*item.draws):-1;
  return Array.from({length:item.draws},(_,index)=>{
    let roll=next()*total;
    const group=index===guaranteed?epic:tiers.find(t=>(roll-=t.weight)<0);
    return {troopKey:group.keys[Math.floor(next()*group.keys.length)],quantity:item.cardsPerDraw};
  });
}
export function packEligibility(profile,packId,{active=false}={}){
  const item=getForgePack(packId);
  if(!item)return {available:false,reason:'Choose a card pack.'};
  if(active||profile?.activeSessionId)return {available:false,reason:'Finish your current match before buying packs.',pack:item};
  if(!profile?.uid)return {available:false,reason:'Sign in to buy card packs.',pack:item};
  const tiers=packTiers(profile,item);
  if(!tiers.length)return {available:false,reason:'Unlock a troop from this pool first.',pack:item};
  if(packId==='epic'&&!tiers.some(t=>t.tier==='epic'))return {available:false,reason:'Unlock an Epic troop first.',pack:item};
  if(!Number.isSafeInteger(profile.forgeDust)||profile.forgeDust<item.dust)return {available:false,reason:`Requires ${item.dust} Forge Dust.`,pack:item};
  return {available:true,reason:'Ready to buy',pack:item};
}
