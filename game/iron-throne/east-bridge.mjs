import { createGame, parseSave, rebuildTerritory, commandLimit, declareWar, log } from './core.mjs';
import {foundCity,foundAIKingdoms} from './founding.mjs';
import {refreshKnowledge} from './fog.mjs';
import {emptyUnits} from './economy.mjs';
import {refreshGeneralCandidates} from './generals.mjs';
import {SHIPS} from './naval-state.mjs';

// A single authored opening using the ordinary six-House simulation. No
// special combat, diplomacy, victory conditions or save format are required.
export function createEastBridge(width=1536,height=864){
  const s=createGame(1847);
  if(!foundCity(s,'ashen','12,12').ok||!foundAIKingdoms(s).ok)throw Error('founding');
  const at=(q,r)=>s.tiles[q+','+r];
  const hills=['10,12','14,9','15,9','14,15','13,16','11,15','10,14','19,12','19,13','18,14','16,10','20,10','13,10','18,15'];
  const forest=['10,11','11,11','12,10','12,11','13,9','17,9','16,11','15,11','16,13','19,11','18,11','18,13','19,14','11,13','10,13','11,14','12,15','12,16','10,16','11,17','13,8','20,11','15,8','21,11','21,12','14,11','18,9','20,15'];
  const peaks=['11,15','10,15','9,15','9,16','10,17','19,9','20,9','18,8','20,8','19,8','20,10','21,10','19,14','20,14','19,15','20,13','12,9','11,10'];
  const river=['18,7','18,8','17,9','17,10','17,11','16,12','15,13','15,14'];
  for(const t of Object.values(s.tiles)){
    const x=t.q+t.r/2,r=t.r;
    if(t.premiumRegion||t.capital||t.owner&&t.owner!=='ashen'&&t.building||x<14.5||x>27||r<7||r>18)continue;
    const sea=(r===15&&x>=21.5&&x<=24.5)||(r===16&&x>=21&&x<=25)||(r===17&&x>=20.5&&x<=26)||(r>=18&&x>=19&&x<=26);
    const terrain=sea?'water':river.includes(t.id)?'plains':peaks.includes(t.id)?'mountain':forest.includes(t.id)?'forest':hills.includes(t.id)?'hills':'plains';
    Object.assign(t,{terrain,owner:null,resource:terrain==='forest'?'wood':terrain==='hills'?'stone':null,building:null,river:!sea&&river.includes(t.id),road:false,levels:{}});
  }
  function build(q,r,type,level=1,attrs={}){
   const t=at(q,r);Object.assign(t,{owner:'ashen',building:type,...attrs});t.levels[type]=level;return t;
  }
  // Leave a continuous sea lane from Westmere's sheltered basin to the west.
  for(const [q,r] of [[5,17],[6,17],[5,18],[6,18],[7,18],[8,18],[9,18],[8,19],[9,19],[10,19],[12,19],[13,19],[14,19],[15,19]]){
   const t=at(q,r);
   if(t.building||t.premiumRegion||t.capital)continue;
   Object.assign(t,{terrain:'water',resource:null,road:false,river:false,owner:null,levels:{}});
  }
  build(12,12,'city',3,{terrain:'plains',resource:null,river:false});
  const town=build(16,14,'city',2,{terrain:'coast',name:'Westmere',shipyard:true,harbor:true});
  Object.assign(town.levels,{harbor:1,shipyard:1});
  for(const [q,r]of [[13,13],[13,14],[14,14],[15,10],[12,13]])build(q,r,'farm',q===14?3:1,{terrain:'plains',resource:'food'});
  build(10,13,'lumber');build(13,10,'mine',1,{resource:'iron'});build(10,14,'quarry');
  build(15,9,'watchtower',2);build(12,16,'watchtower');build(18,15,'watchtower',2);
  for(const [q,r]of [[9,12],[10,12],[11,12],[12,12],[13,12],[14,12],[15,12],[16,12],[17,12],[18,12],[19,12],[20,12],[12,13],[11,14],[17,13],[16,14],[13,11],[14,10],[13,10],[15,10]]){
   const t=at(q,r);t.road=true;t.levels.road=r===12?2:1;
  }
  at(16,12).name='East Bridge';
  rebuildTerritory(s);
  for(const t of Object.values(s.tiles)){
   if(t.q+t.r/2>=23&&t.q+t.r/2<26&&t.r>=10&&t.r<=13&&t.terrain!=='mountain'&&!t.building)t.owner='redharbor';
  }
  Object.assign(s.armies.find(a=>a.owner==='ashen'),{tile:'14,12',units:{...emptyUnits(),cavalry:18,levy:8,archer:4},name:'Ashen Guard'});
  Object.assign(s.armies.find(a=>a.owner==='redharbor'),{tile:'17,12',units:{...emptyUnits(),levy:18,archer:6},name:'Red Guard'});
  s.fleets.push({id:'fleet-'+s.nextId++,owner:'ashen',tile:'15,16',node:'sea:15,16',ships:[{id:'ship-'+s.nextId++,type:'transport',hp:SHIPS.transport.hull,crew:SHIPS.transport.crew,cargo:[]}],cargo:[],morale:1,path:[],target:null,order:'hold',landing:null,movementTurn:s.turn,movementSpent:0,resolvedTurn:0});
  s.kingdoms[0].commands=commandLimit(s,'ashen');
  declareWar(s,'redharbor','ashen');
  // Give the player a recruitable officer without spending their gold or
  // assigning a general on their behalf.
  s.commanders.nextOffer.ashen=s.turn;
  refreshGeneralCandidates(s);
  const candidate=s.commanders.candidates.find(g=>g.owner==='ashen');
  if(candidate){candidate.city='12,12';candidate.quality=2;}
  log(s,'Redharbor holds the east road. Guard East Bridge and keep Westmere open to the sea.','council',{public:true});
  s.fog={version:1,houses:{}};refreshKnowledge(s);
  const small=width<740;
  const q=small?15:14.7, r=small?12.72:12.55;
  const zoom=small?Math.min(3,width/186):Math.min(3.85,width/444,Math.max(1.9,height/206));
  s.presentation={reducedEffects:false,board:{selected:'12,12',selectedArmy:null,tab:'land',
   x:25*Math.sqrt(3)*(q+r/2),y:37.5*r,zoom}};
  return parseSave(JSON.stringify(s));
}
