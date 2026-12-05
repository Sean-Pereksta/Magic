/* Living settlements: persistent development, shared work and tactical defenses. */
(function(){
'use strict';
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v)),distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const hash=value=>{let n=0;for(const c of String(value))n=(Math.imul(n,31)+c.charCodeAt(0))>>>0;return n};
const LABELS={governmentHall:'Government Hall',hut:'Shelters',garden:'Gardens',cooking:'Cooking fire',storage:'Food stores',workShelter:'Work shelter',lodge:'Great lodge',barrier:'Palisade',lookout:'Lookout platform',spearTower:'Spear tower',training:'Training ground',repairHut:'Repair huts',rebuildHut:'Rebuild hut',upgradeBarrier:'Upgrade palisade',repairBarrier:'Repair defenses',repairFacility:'Repair facilities',lumber:'Clear woodland'};
const WORK={hut:18,garden:22,cooking:24,storage:35,workShelter:28,lodge:35,barrier:35,lookout:40,repairHut:16,rebuildHut:24,repairBarrier:18,repairFacility:20,lumber:6};
const TIMBER={hut:6,garden:6,cooking:6,storage:6,workShelter:8,lodge:10,barrier:8,lookout:12,repairHut:4,rebuildHut:6,repairBarrier:4,repairFacility:4,lumber:0};
const WALL_UPGRADES={2:{timber:10,work:40,hp:180},3:{timber:18,work:65,hp:260}};
const wallTier=b=>clamp(Math.floor(Number(b?.wallTier)||1),1,3);
const HOUSING={hut:{capacity:10,hp:100},longhouse:{capacity:24,hp:220},canopyHut:{capacity:40,hp:340}};
const DEFENSES={spearTower:{range:900,damage:18,speed:360,reload:2.4,hp:220,height:90},spearBattery:{range:1000,damage:22,speed:410,reload:1.2,hp:360,height:70},spearBallista:{range:1150,damage:62,speed:480,reload:3.4,hp:520,height:45}};
const FACILITIES=new Set([...Object.keys(DEFENSES),'training','nursery','rallyGrove','orchard','governmentHall']);
const COMMISSIONS={
 spearTower:{kind:'spearTower',label:'Spear tower',description:'A staffed watchtower launches visible spears up to 900 units, beyond enemy gun range.',wood:26,food:12,work:54,population:24},
 training:{kind:'training',label:'Training ground',description:'Adults practice in small groups, earning up to three permanent strength levels.',wood:24,food:20,work:48,population:30},
 defense:{kind:'barrier',label:'Palisade section',description:'Build a physical defensive section while leaving village entrances open.',wood:12,food:0,work:35,population:6},
 hut:{kind:'hut',label:'Family hut',description:'A completed shelter houses ten residents.',wood:8,food:0,work:18,population:1},
 garden:{kind:'garden',label:'Garden',description:'Grow dependable food even on poor soil. Gardeners, fertile ground and nearby water improve the harvest.',wood:10,food:0,work:22,population:6},
 store:{kind:'storage',label:'Food store',description:'Increase the village food and timber storage capacity.',wood:16,food:6,work:35,population:12},
 workshop:{kind:'workShelter',label:'Workshop',description:'A resident woodworker slowly produces renewable timber. Equip apes and visit to buy armor for your king.',wood:20,food:8,work:28,population:18},
 royalExpansion:{kind:'royalExpansion',label:'Royal lodge expansion',description:'Reinforce the main lodge and lay out a wider district with a second palisade ring.',wood:160,food:120,work:110,population:12,tier:1,expansion:1},
 longhouse:{kind:'longhouse',label:'Royal longhouse',description:'A broad, reinforced family home for 24 residents.',wood:30,food:16,work:46,population:12,tier:1,requiresExpansion:1},
 nursery:{kind:'nursery',label:'Nursery grove',description:'A sheltered family grove improves supported growth by 35%, then 20% and 12% for the next two groves. Completed homes set the population limit.',wood:42,food:35,work:55,population:18,tier:1},
 spearBattery:{kind:'spearBattery',label:'Spear battery',description:'A reinforced twin-rack defense launches visible spears up to 1,000 units. Requires an adult defender.',wood:64,food:30,work:78,population:18,tier:1},
 warlordExpansion:{kind:'warlordExpansion',label:'Warlord citadel expansion',description:'Raise a great war lodge and lay out a vast outer district with three palisade rings.',wood:360,food:280,work:175,population:24,tier:2,expansion:2,requiresExpansion:1},
 canopyHut:{kind:'canopyHut',label:'Canopy hall',description:'A large multi-roof home for 40 residents.',wood:55,food:30,work:70,population:24,tier:2,requiresExpansion:2},
 rallyGrove:{kind:'rallyGrove',label:'Rally grove',description:'Create another family gathering district with 25% faster births while completed homes have room.',wood:85,food:75,work:85,population:24,tier:2},
 orchard:{kind:'orchard',label:'Royal orchard',description:'An expanded food-growing area feeds large settlements and helps their families grow faster.',wood:65,food:45,work:65,population:18,tier:2},
 governmentHall:{kind:'governmentHall',label:'Government Hall',description:'Seat of regional government. Complete this hall to promote a governor to Arch Governor and coordinate allied villages.',wood:300,food:220,work:180,population:100,hp:650},
 spearBallista:{kind:'spearBallista',label:'Great spear ballista',description:'A heavy wooden launcher hurls powerful spears up to 1,150 units at infantry and armor.',wood:120,food:70,work:105,population:24,tier:2}
};
class Settlements {
 constructor(game){this.game=game;this.initialized=new WeakMap();this.boards=new WeakMap();this.counters={boardBuilds:0,plotChecks:0,projectsWorked:0}}
 tier(){const tier=this.game.progression?.tier;if(tier!==undefined)return clamp(tier,0,2);const p=this.game.population||0;return p>=200?2:p>=100?1:0}
 expansion(s){return clamp(Math.floor(s.expansionLevel||0),0,2)}
 evaluate(x,y){const w=this.game.world,t=w.terrain(x,y),objects=w.getObjects(x,y,390),trees=objects.filter(o=>o.type==='tree'&&!o.dead).length,berries=objects.filter(o=>o.type==='berry').length,region=w.districtAt(x,y);let water=false;for(let i=0;i<8;i++){const a=i*Math.PI/4;if(w.terrain(x+Math.cos(a)*210,y+Math.sin(a)*210).water)water=true}const risk=w.getSites(x,y,700).filter(s=>!s.cleared&&s.guards>0).length;return {fertility:region.fertility,wood:trees,berries,water,cover:clamp(trees/16,.1,1),capacity:Math.round(12+berries*5+(water?12:0)+region.fertility*10),risk,biome:t.biome,region:region.name}}
 baseTowerStats(kind){return DEFENSES[kind]}
 init(s){
  if(this.initialized.get(s)===this.game.world&&s.structuresVersion===1&&s.livingVersion===1&&s.economyVersion===2&&s._initializedCommissions===s.commissions&&s._initializedHutCount===s.huts?.length)return;
  const legacyProduction=s.livingVersion!==1?{garden:s.gardens||0,cooking:s.cooking||0,storage:s.stores||0}:null;
  if(s.economyVersion!==2){s.economyVersion=2;s.policy=s.policy||'balanced';s.wood=s.wood??8;s.housing=s.livingFounding?6:Math.max(6,Math.ceil((s.population||5)/6)*6);s.gardens=s.gardens||0;s.defense=s.defense||0;s.maxDefense=s.maxDefense||0;s.buildProgress=0;s.safety=s.safety??1;s.suitability=this.evaluate(s.x,s.y);s.foodDelta=0;s.project='Shelters';s.status='Establishing camp';s.supplyTimer=0;s.investedLevel=s.level||1}
  // Migrate actual housing once. Damaged homes and lost housing never return
  // merely because the population index or save is refreshed.
  if(s.structuresVersion!==1){s.structuresVersion=1;s.huts=[];let remaining=Math.max(0,(s.housing||6)-6);while(remaining>0){const capacity=Math.min(12,remaining);this.addHut(s,capacity,true);remaining-=capacity}}
  s.huts=s.huts||[];for(const h of s.huts){h.stage=h.stage??4;h.progress=h.progress??1;h.maxHp=h.maxHp||100;h.variant=h.variant??((h.slot||0)%4)}
  if(s.livingVersion!==1){s.livingVersion=1;s.developedRadius=Math.max(100,s.developedRadius||0,s.radius||100,this.builtExtent(s));s.projects=s.projects||[];s.structures=s.structures||[];s.barriers=s.barriers||[];s.lookouts=s.lookouts||[];s.paths=s.paths||[];s.zones=s.zones||[];s.cohorts=s.cohorts||[];s.projectSerial=s.projectSerial||0;s.hutSerial=s.huts.length;s.cooking=s.cooking||0;s.stores=s.stores||0;s.clearedTrees=s.clearedTrees||0}
  s.projects=s.projects||[];s.structures=s.structures||[];s.barriers=s.barriers||[];s.lookouts=s.lookouts||[];s.paths=s.paths||[];s.zones=s.zones||[];s.cohorts=s.cohorts||[];
  s.facilities=Array.isArray(s.facilities)?s.facilities:[];s.commissions=Array.isArray(s.commissions)?s.commissions:[];s.spears=Array.isArray(s.spears)?s.spears.slice(-32):[];
  // Before living structures, completed gardens and stores were saved as
  // counts. Materialize only that old schema once; modern counters never
  // resurrect damaged buildings or create unearned renewable production.
  if(legacyProduction)for(const [kind,count]of Object.entries(legacyProduction)){const existing=s.structures.filter(o=>o.kind===kind).length;for(let i=existing;i<Math.max(0,Math.floor(count));i++){const slot=s.structures.length,point=this.plot(s,kind,slot,true)||{x:s.x+Math.cos(slot*2.399)*Math.max(155,155+Math.floor(slot/8)*100),y:s.y+Math.sin(slot*2.399)*Math.max(155,155+Math.floor(slot/8)*100)};s.structures.push({id:s.id+'-legacy-'+kind+'-'+i,kind,x:point.x,y:point.y,hp:100,maxHp:100,stage:4,progress:1})}}
  // Early drafts stored facilities with ordinary props. Preserve their IDs,
  // wounds and occupied plots when moving them to the durable collection.
  for(const f of s.structures.filter(o=>FACILITIES.has(o.kind)))if(!s.facilities.some(o=>o.id===f.id))s.facilities.push(f);
  s.structures=s.structures.filter(o=>!FACILITIES.has(o.kind));s.commissionVersion=1;s.expansionLevel=this.expansion(s);
  for(const p of s.projects.filter(p=>p.commissioned&&!p.done))if(!s.commissions.some(c=>c.projectId===p.id))s.commissions.push({id:p.id,projectId:p.id,kind:p.commissionKind||p.kind,status:'queued',createdAt:p.createdAt,cost:{...(p.paidCost||{})}});
  for(const c of s.commissions)if(c.status==='queued'&&!s.projects.some(p=>p.id===c.projectId&&!p.done)){const built=s.huts.concat(s.structures,s.facilities,s.barriers).find(o=>o.id===c.structureId||o.id===c.projectId+'-built'||o.id===c.projectId+'-barrier');c.status=built?'complete':'unavailable';if(built)c.structureId=built.id}this.trimCommissions(s);
  s.age=s.age||0;s.food=s.food||0;s.wood=s.wood||0;s.level=s.level||1;s.safety=s.safety??1;s.starveTimer=s.starveTimer||0;s.birthTimer=s.birthTimer||0;s.nextWarn=s.nextWarn||0;s.lastRaid=s.lastRaid??-120;
  s.lodge={id:s.id+'-lodge',kind:'lodge',x:s.x,y:s.y,stage:4,hp:400,maxHp:400,...s.lodge,level:s.level};
  this.updateHousing(s);if(!s.zones.length)this.layout(s);
  // Saved settlements and world objects are separate JSON records. Rebind
  // defenses so breaches persist and repair works on the collision object.
  if(s._barriersBound!==this.game.world){s.barriers=s.barriers.map(b=>this.game.world.objects?.get(b.worldId||b.id)||b);s._barriersBound=this.game.world}
  this.game.world.syncSettlementBuildings?.(s,this.game);
  this.initialized.set(s,this.game.world);s._initializedCommissions=s.commissions;s._initializedHutCount=s.huts.length;this.invalidate(s);
 }
 lodgeAt(king=this.game.king){if(!king||king.hp<=0)return null;return this.game.settlements.filter(s=>s.population>0&&s.lodge?.hp!==0&&distance(king,s)<=90).sort((a,b)=>distance(king,a)-distance(king,b))[0]||null}
 commissioningSlots(s){return{active:(s.projects||[]).filter(p=>p.commissioned&&!p.done).length,limit:Infinity}}
 governmentHallPopulation(){return COMMISSIONS.governmentHall.population}
 governmentHall(s){return s?.facilities?.find(f=>f.kind==='governmentHall'&&f.hp>0&&!f.dead&&(f.stage??4)===4)||null}
 facilityLimit(s,kind){return kind==='governmentHall'||/Expansion$/.test(kind)?1:Infinity}
 catalog(s){if(typeof s==='string')s=this.game.settlement(s);if(!s)return[];this.init(s);const near=this.lodgeAt()===s;
  const catalog=Object.entries(COMMISSIONS).map(([kind,c])=>{const collection=HOUSING[c.kind]?s.huts:c.kind==='barrier'?s.barriers:FACILITIES.has(c.kind)?s.facilities:s.structures,built=c.expansion?(this.expansion(s)>=c.expansion?1:0):collection.filter(o=>(c.kind==='barrier'||(o.kind||'hut')===c.kind)&&o.hp>0&&(o.stage??4)===4).length,queued=s.projects.filter(p=>p.kind===c.kind&&!p.done).length,limit=this.facilityLimit(s,c.kind);
   const hall=kind==='governmentHall',unlocked=!hall||s.population>=c.population;
   const hallReason=!hall?'':built?'Government Hall complete.':queued?'Government Hall already queued.':
    s.facilities.some(f=>f.kind===kind)?'Builders will repair the damaged Government Hall.':
    !unlocked?'Requires '+c.population+' residents in this village ('+(s.population||0)+' now).':'';
   const reason=hallReason||(!near?'Visit the great lodge to commission construction.':c.expansion&&built?'This lodge upgrade is complete.':c.expansion&&queued?'This lodge upgrade is already queued.':s.wood<c.wood?'Not enough village timber.':s.food<c.food?'Not enough village food.':'');
   return{kind,label:c.label,description:c.description,cost:{wood:c.wood,food:c.food},totalWork:c.work,limit,built,queued,unlocked,available:!reason,reason};
  });
  const p=s.perimeter,coverage=this.perimeterCoverage(s),pending=p&&coverage.complete<coverage.total&&p.stage!=='blocked';
  const estimate=pending?p:this.perimeterPlan(s);
  catalog.push({kind:'perimeter',label:'Complete Palisade Perimeter',description:'Build joined walls and four friendly gates. The King and apes can climb solid sections. Workers spend 8 timber per wall and 12 per gate as they finish. '+this.perimeterStatus(s),cost:{wood:estimate.totalWood,food:0},totalWork:0,built:coverage.complete,queued:pending?coverage.total-coverage.complete:0,limit:Infinity,available:near&&!pending,reason:!near?'Visit the great lodge to plan defenses.':pending?this.perimeterStatus(s):'',blueprint:true});
  return catalog;
 }
 commission(id,kind){const s=this.game.settlement(id);if(!s)return{ok:false,reason:'This village no longer exists.'};if(kind==='perimeter'){this.init(s);return this.completePerimeter(s)}const entry=this.catalog(s).find(c=>c.kind===kind);if(!entry)return{ok:false,reason:'Unknown construction commission.'};if(!entry.available)return{ok:false,reason:entry.reason};const spec=COMMISSIONS[kind],p=this.queue(s,spec.kind,null,{commissioned:true});if(!p)return{ok:false,reason:'The project could not be queued.'};
  s.wood-=spec.wood;s.food-=spec.food;p.commissioned=true;p.commissionKind=kind;p.paidCost={wood:spec.wood,food:spec.food};p.timber=0;p.totalWork=spec.work;p.waiting=true;s.commissions.push({id:p.id,projectId:p.id,kind,status:'queued',createdAt:this.game.time,cost:{...p.paidCost}});this.trimCommissions(s);s._jobsAt=0;s._staffAt=0;return{ok:true,reason:'Commission added to the builders’ work queue.',projectId:p.id};
 }
 trimCommissions(s){const active=s.commissions.filter(c=>c.status==='queued'),history=s.commissions.filter(c=>c.status!=='queued').slice(-24);s.commissions=history.concat(active);s._initializedCommissions=s.commissions}
 development(s){
  const thresholds=[1,16,40,80,150],names=['Outpost','Hamlet','Village','Township','Stronghold'];
  let wanted=1;for(let i=1;i<5;i++)if(s.population>=thresholds[i])wanted=i+1;
  let tier=s.developmentTier||wanted;
  if(wanted>=tier){tier=wanted;delete s.tierDropAt}
  else if(s.population<thresholds[tier-1]*.85){s.tierDropAt??=this.game.time;if(this.game.time-s.tierDropAt>=30){tier=wanted;delete s.tierDropAt}}
  else delete s.tierDropAt;
  s.developmentTier=tier;
  const signature=[s.huts?.length,s.structures?.length,s.facilities?.length,s.barriers?.length].join(':');
  if(this.game.time>=(s._attentionAt||0)||s._attentionSignature!==signature){s._attentionAt=this.game.time+8;s._attentionSignature=signature;s._developmentAttention=Math.min(1,(s.structures||[]).concat(s.facilities||[],s.barriers||[]).filter(o=>o.hp>0&&!o.activityZone&&(o.stage??4)===4).length*.025)}
  return{tier,name:names[tier-1],roman:['I','II','III','IV','V'][tier-1],attention:tier+(s._developmentAttention||0)};
 }
 intel(s){
  if(!s.humanIntel)s.humanIntel={version:1,state:s.known?'Discovered':'Undetected',reportedAt:s.known?this.game.time:null,position:s.known?{x:s.x,y:s.y}:null,readyAt:0,recoveryUntil:0,nextScoutAt:this.game.time+90};
  return s.humanIntel;
 }
 settlementSummary(s){
  const d=this.development(s),intel=this.intel(s),bonus=Math.round(this.growthFacilities(s).nurseryBonus*100),p=s.perimeter;
  const walls=p?this.perimeterCoverage(s):null;
  return 'Tier '+d.roman+' '+d.name+' · '+s.population+' residents · Nursery +'+bonus+'% · '+intel.state+(walls?' · Palisade '+walls.complete+'/'+walls.total+(p.stage==='surveying'?' (surveying)':p.stage==='blocked'?' (terrain blocked)':''):'');
 }
 clearWallOccupants(s,wall){
  const g=this.game,w=g.world,reach=Math.max(wall.w||0,wall.h||0)/2+32;
  const actors=(g.apeGrid?.near(wall.x,wall.y,reach)||[]).concat(g.humanGrid?.near(wall.x,wall.y,reach)||[],g.king||[]);
  for(const a of new Set(actors)){
   const profile=a.id?.startsWith('human')?'human':'ape',radius=a.id==='king'?12:10;if(a.hp<=0||w.fortificationPassable(wall,profile)||!w._touches(wall,a.x,a.y,radius))continue;
   const vertical=(wall.w||0)<(wall.h||0),half=(vertical?wall.w:wall.h)/2,offset=vertical?a.x-wall.x:a.y-wall.y,preferred=Math.sign(offset)||Math.sign(vertical?s.x-wall.x:s.y-wall.y)||1;
   if(a.palisadeClimb)continue; // The climb controller validates moving landings.
   // At a corner both straight exits can be inside the neighboring wall.
   release:for(const sign of [preferred,-preferred])for(const along of [0,12,-12,24,-24,36,-36,48,-48]){
    const point={x:vertical?wall.x+sign*(half+radius+3):a.x+along,y:vertical?a.y+along:wall.y+sign*(half+radius+3)};
    if(w.actorBlocked(point.x,point.y,radius,profile))continue;
    a.x=point.x;a.y=point.y;a._nav=null;break release;
   }
  }
 }
 raidEntrance(s,a,target){
  const p=s.perimeter;if(!p||p.stage==='surveying'||p.stage==='blocked')return null;
  const [east,south,west,north]=p.sides||Array(4).fill(p.radius);
  const outside=q=>q.x-s.x>east-24||q.y-s.y>south-24||s.x-q.x>west-24||s.y-q.y>north-24;if(!outside(a)||outside(target))return null;
  if(!s._raidEntries||this.game.time>=(s._raidEntriesAt||0)||s._raidRevision!==this.game.world.navRevision){s._raidEntriesAt=this.game.time+3;s._raidRevision=this.game.world.navRevision;const walls=new Map(s.barriers.map(b=>[b.id,b]));s._raidEntries=p.plots.map(o=>({plot:o,wall:walls.get(o.existingId||o.projectId+'-barrier')})).filter(e=>e.plot.gate||!e.wall||e.wall.hp<=0)}
  const entry=s._raidEntries.slice().sort((a1,b1)=>Number(!!a1.wall&&a1.wall.hp>0)-Number(!!b1.wall&&b1.wall.hp>0)||distance(a,a1.plot)-distance(a,b1.plot))[0];if(!entry)return null;
  const point=entry.plot,vertical=Math.abs(Math.cos(point.barrierDir))<.5,sign=vertical?Math.sign(point.x-s.x):Math.sign(point.y-s.y),inside=distance(a,point)<60||!entry.wall||entry.wall.hp<=0;
  return{x:point.x+(vertical?sign*(inside?-40:38):0),y:point.y+(vertical?0:sign*(inside?-40:38))};
 }
 defenseExtent(s){
  let extent=100;for(const list of[s.huts,s.structures,s.facilities,s.projects,s.barriers])for(const o of list||[])if(!o.activityZone&&!o.awaitingPlot&&o.kind!=='lumber')extent=Math.max(extent,Math.abs(o.x-s.x)+Math.max(40,(o.w||0)/2),Math.abs(o.y-s.y)+Math.max(40,(o.h||0)/2));
  return Math.max(extent,s.perimeter?.radius||0);
 }
 warn(s,key,text,color='red'){
  s.threatNotices=s.threatNotices||{};if(this.game.time<(s.threatNotices[key]||0))return;
  s.threatNotices[key]=this.game.time+45;this.game.notify(s.name+' — '+text,color,'villageAttack');
 }
 reportVillage(s,position){
  if(!s)return;const intel=this.intel(s),fresh=!s.known;s.known=true;intel.reportedAt=this.game.time;intel.position={x:position.x,y:position.y};
  if(!['Targeted','Recovering'].includes(intel.state)){intel.state='Discovered';if(fresh)intel.readyAt=this.game.time+45}
  if(fresh)this.warn(s,'discovery','discovered by enemy forces');
 }
 observeVillage(s,h){
  if(!h||h.hp<=0||h.villageReport||h.villageReported?.id===s.id&&this.game.time-h.villageReported.at<60)return false;
  // Use physical structures in the local collision index, the observer's
  // flashlight cone and budgeted line of sight. Region search is not discovery.
  const range=Math.min(360,this.game.forces.range(h)),candidates=[];
  this.game.world._queryCollision(h.x-range,h.y-range,h.x+range,h.y+range,o=>{
   if(o.settlementId===s.id&&o.hp>0&&!o.dead&&(o.type==='apeBuilding'||o.fortification))candidates.push(o);
  });
  if(s.lodge?.hp>0)candidates.push(s.lodge);
  candidates.sort((a,b)=>distance(h,a)-distance(h,b));
  for(const o of candidates.slice(0,4)){
   if(distance(h,o)>range||Math.cos(Math.atan2(o.y-h.y,o.x-h.x)-(h.dir||0))<Math.cos(.65))continue;
   const d=distance(h,o)||1,half=Math.max(o.w||0,o.h||0)/2+4,target={x:o.x+(h.x-o.x)/d*Math.min(half,d/2),y:o.y+(h.y-o.y)/d*Math.min(half,d/2)};
   if(this.game.lineVisible(h,target)!==true)continue;
   h.villageReport={id:s.id,x:o.x,y:o.y,seenAt:this.game.time,progress:0};const intel=this.intel(s);intel.suspectedAt=this.game.time;if(!s.known)intel.state='Suspected';
   this.warn(s,'scouts','human scouts spotted near village');return true;
  }
  return false;
 }
 communicateVillage(h,kind){
  const report=h.villageReport;if(!report||h.hp<=0)return false;const s=this.game.settlement(report.id),site=this.game.world.sites.get(h.siteId);
  if(!s||kind==='radio'&&(!h.hasRadio||site?.radioDown))return false;
  this.reportVillage(s,report);h.villageReported={id:s.id,at:this.game.time};delete h.villageReport;return true;
 }
 scoutHuman(h,dt){
  if(h.hp<=0)return false;const g=this.game,mission=h.scoutMission,report=h.villageReport;if(!mission&&!report)return false;
  const home=g.world.sites.get(h.siteId);
  if(report){
   if(g.time-report.seenAt>180){delete h.villageReport;if(mission)mission.returning=true;return false}
   const relay=h.hasRadio&&!home?.radioDown?h:g.humanGrid.nearest(h.x,h.y,100,4,p=>p!==h&&p.hp>0&&p.hasRadio&&!g.world.sites.get(p.siteId)?.radioDown)[0];
   if(relay){report.progress=h.hitTimer>0?0:report.progress+dt;h.moving=false;h.animation={kind:'radio',start:g.time,duration:.4};if(report.progress>=4){this.reportVillage(g.settlement(report.id),report);h.villageReported={id:report.id,at:g.time};delete h.villageReport;if(mission)mission.returning=true}return true}
   if(home&&!home.cleared&&distance(h,home)<120){this.communicateVillage(h,'courier');if(mission)mission.returning=true;return true}
   // A messenger physically reaches a patrol or surviving installation.
   const destination=home&&!home.cleared?home:[...g.world.sites.values()].filter(p=>!p.cleared&&p.strength>0).sort((a,b)=>distance(h,a)-distance(h,b))[0];
   if(destination){g.move(h,destination.x-h.x,destination.y-h.y,90,dt);return true}return false;
  }
  if(mission.returning||g.time>mission.expiresAt){
   if(!home||home.cleared||distance(h,home)<100){delete h.scoutMission;h.state='patrol';return false}
   g.move(h,home.x-h.x,home.y-h.y,85,dt);return true;
  }
  if(g.time>=(h._scoutPlanAt||0)){
   h._scoutPlanAt=g.time+1;
   if(g.apeGrid.nearest(h.x,h.y,160,9,a=>a.hp>0).length>=8){mission.returning=true;return true}
   const offsets=[[0,0],[-300,-300],[0,-300],[300,-300],[300,0],[300,300],[0,300],[-300,300],[-300,0]];
   const offset=offsets[mission.waypoint%offsets.length],point={x:mission.regionX+offset[0],y:mission.regionY+offset[1]};
   if(distance(h,point)<70||g.time>(mission.legUntil||0)){mission.waypoint++;mission.legUntil=g.time+24}
   if(h.state!=='combat'){h.state='search';h.lastX=point.x;h.lastY=point.y;h.searchTime=30}
  }
  return false; // The ordinary flashlight, perception, weapons and navigation run.
 }
 canRaid(s,operationId){
  const intel=this.intel(s),g=this.game;if(!s.known||!s.population||intel.reportedAt===null||g.time-intel.reportedAt>900||g.time<intel.readyAt||g.time<intel.recoveryUntil)return false;
  if(intel.state==='Targeted'&&intel.operationId!==operationId)return false;
  return !g.activeOperations('regional').some(o=>o.target.id===s.id&&o.id!==operationId);
 }
 dispatchScouts(s){
  const g=this.game,d=this.development(s),intel=this.intel(s),activeScouts=g.humans.filter(h=>h.hp>0&&h.scoutMission).length;
  if(g.time<intel.nextScoutAt||activeScouts>=12)return false;
  intel.nextScoutAt=g.time+[600,300,210,150,110][d.tier-1]/(1+(d.attention-d.tier)*.35);
  if(d.tier===1&&Math.random()>.2)return false;
  const base=[...g.world.sites.values()].filter(b=>!b.cleared&&b.strength>=3&&distance(b,s)<4000&&g.settlements.every(v=>Math.max(Math.abs(b.x-v.x),Math.abs(b.y-v.y))>this.defenseExtent(v)+180)).sort((a,b)=>distance(a,s)-distance(b,s))[0];
  const count=Math.min(4,d.tier+1,Math.floor(base?.strength||0),12-activeScouts);if(!base||count<2||g.humans.length+count>g.activeHumanCapacity()||g.forceWeight()+count*2>g.responseBudget)return false;
  // Only the coarse activity region is assigned. Scouts search nine points;
  // their eyes and a surviving report must supply a village coordinate.
  const regionX=Math.floor(s.x/900)*900+450,regionY=Math.floor(s.y/900)*900+450;
  for(let i=0;i<count;i++){const point=g.findOpen(base.x+i*24,base.y,10),h=g.makeHuman(point.x,point.y,base);g.forces.assign(h,base,'tracker');h.hasRadio=i===0&&d.tier>=3;h.state='search';h.searchTime=240;h.lastX=regionX;h.lastY=regionY;h.scoutMission={regionX,regionY,waypoint:i,legUntil:g.time+24,expiresAt:g.time+240};h.responseAllocated=true}
  base.strength=Math.max(0,base.strength-count);return true;
 }
 threatTick(s){
  const g=this.game,intel=this.intel(s);this.development(s);
  const humans=g.humanGrid.nearest(s.x,s.y,Math.min(3000,(s.radius||100)+380),8,h=>h.hp>0);
  for(const h of humans)this.observeVillage(s,h);
  if(intel.state==='Suspected'&&g.time-(intel.suspectedAt||0)>180&&!g.humans.some(h=>h.hp>0&&h.villageReport?.id===s.id))intel.state='Undetected';
  if(intel.state==='Targeted'){
   const op=g.militaryOperations.find(o=>o.id===intel.operationId),living=g.humans.some(h=>h.hp>0&&h.raidTarget===s.id)||g.vehicles.some(v=>v.hp>0&&v.settlementTarget===s.id);
   if(!living||g.time-intel.attackStarted>360){if(op){op.status='ended';op.endedAt=g.time}for(const h of g.humans)if(h.raidTarget===s.id){h.raidTarget=null;h.state='search';const base=g.world.sites.get(h.siteId);h.lastX=base?.x??h.homeX;h.lastY=base?.y??h.homeY;h.searchTime=60}for(const v of g.vehicles)if(v.settlementTarget===s.id){v.settlementTarget=null;v.assaultPhase=null;v.state='idle'}intel.state='Recovering';intel.recoveryUntil=g.time+(s.developmentTier>=4?240:150);this.warn(s,'defended','village successfully defended','green')}
  }else if(intel.state==='Recovering'&&g.time>=intel.recoveryUntil)intel.state=s.known?'Discovered':'Undetected';
  if(intel.reportedAt!==null&&g.time-intel.reportedAt>900&&!['Targeted','Recovering'].includes(intel.state)){s.known=false;intel.state='Suspected';intel.suspectedAt=g.time;intel.position=null;intel.reportedAt=null}
  const breaches=(s.barriers||[]).filter(b=>b.hp<=0).length;if(breaches>(s._breaches??breaches))this.warn(s,'breach','palisade breached');s._breaches=breaches;
  if(g.time<(this._regionalAt||0))return;this._regionalAt=g.time+8;
  const villages=g.settlements.filter(v=>v.population>0);if(!villages.length)return;this._regionCursor=(this._regionCursor||0)%villages.length;const home=villages[this._regionCursor++];
  this.dispatchScouts(home);
  if(!this.canRaid(home)||g.time-(home.lastRaid??-120)<180||g.activeOperations('regional').length>=2)return;
  if(Math.random()>[.025,.10,.22,.35,.5][this.development(home).tier-1])return;
  const source=[...g.world.sites.values()].filter(b=>!b.cleared&&b.strength>0&&distance(b,home)<4000).sort((a,b)=>distance(a,home)-distance(b,home))[0];
  if(source)g.spawnRaid(source,home,true);
 }
 perimeterCoverage(s){
  const p=s.perimeter;if(!p)return{complete:0,total:0};const completed=new Set((s.barriers||[]).filter(b=>b.hp>0).map(b=>b.id));
  return{complete:p.plots.filter(o=>completed.has(o.projectId+'-barrier')||o.existingId&&completed.has(o.existingId)).length,total:p.total||p.plots.length};
 }
 wallPolicy(s){
  return s.wallPolicy??={mode:'manual',repairs:true,reserve:0,tier:1};
 }
 setWallPolicy(s,patch={}){
  if(!s)return {ok:false,reason:'Village unavailable.'};
  const next={...this.wallPolicy(s),...patch};
  if(!['manual','maintain','ring','expand'].includes(next.mode)||![1,2,3].includes(Number(next.tier))||
     !Number.isFinite(Number(next.reserve))||Number(next.reserve)<0)return {ok:false,reason:'Choose a wall policy, tier and nonnegative timber reserve.'};
  s.wallPolicy={mode:next.mode,repairs:!!next.repairs,reserve:Math.floor(Number(next.reserve)),tier:Number(next.tier)};
  s.wallOrdersConfigured=true;s._wallCouncilAt=0;this.invalidate(s);this.scheduleWalls(s);
  return {ok:true,reason:this.wallStatus(s)};
 }
 wallTimberNeed(s){
  let cost=0;
  for(const p of s.projects)if(!p.done&&!p.paidCost&&['repairBarrier','upgradeBarrier','barrier'].includes(p.kind)&&
   (!p.pausedForWallPolicy||p.pausedForWallPolicy==='timber'))cost=Math.max(cost,p.timber||0);
  return cost?this.wallPolicy(s).reserve+cost:0;
 }
 wallStatus(s){
  const policy=this.wallPolicy(s),notes=[];
  if(policy.mode!=='manual'&&s.governorId==null)notes.push('Appoint a governor to run this wall policy.');
  if(!policy.repairs)notes.push('Automatic wall repairs are off.');
  const jobs=s.projects.filter(p=>!p.done&&p.kind==='upgradeBarrier');
  if(jobs.length)notes.push(jobs.length+' upgrade '+(jobs.length===1?'project':'projects')+' queued.');
  const held=s.projects.find(p=>p.pausedForWallPolicy==='timber');
  if(held&&policy.reserve+held.timber>this.woodCapacity(s))notes.push('Lower the reserve or increase timber storage to fund this work.');
  else if(held)notes.push('Waiting for '+Math.ceil(Math.max(0,policy.reserve+held.timber-s.wood))+' more timber to protect the reserve.');
  if(s.barriers.some(b=>b.hp<=0)&&!policy.repairs)notes.push('Enable repairs to restore breaches before upgrading them.');
  return notes.join(' ')||({manual:'Existing village construction rules apply.',maintain:'Maintain existing defenses without starting a new ring.',ring:'Build and maintain one perimeter.',expand:'Add an outer ring when completed buildings extend beyond the current walls.'})[policy.mode];
 }
 upgradeWalls(s,tier){
  tier=Number(tier);
  if(!s||this.lodgeAt()!==s)return {ok:false,reason:'Visit the great lodge to order upgrades.'};
  if(!WALL_UPGRADES[tier])return {ok:false,reason:'Choose tier 2 or 3.'};
  let count=0,wood=0;
  for(const b of s.barriers){
   const from=Math.max(wallTier(b),b.orderedWallTier||1);
   if(from>=tier)continue;
   b.orderedWallTier=tier;count++;
   for(let t=from+1;t<=tier;t++)wood+=WALL_UPGRADES[t].timber;
  }
  if(!count)return {ok:false,reason:'No existing walls or gates need that order.'};
  s._wallCouncilAt=0;this.scheduleWalls(s);this.invalidate(s);
  return {ok:true,reason:'Ordered upgrades for '+count+' sections. Builders use up to '+wood+' timber as work finishes.'};
 }
 outgrewWalls(s){
  const p=s.perimeter;if(!p||p.stage!=='complete')return false;
  const [east,south,west,north]=p.sides||Array(4).fill(p.radius);
  // A wall, upgrade, proposed plot or expanding simulation radius must never
  // itself trigger another enclosure. Only actual completed buildings count.
  return [s.huts,s.structures,s.facilities].some(list=>list?.some(o=>{
   if(o.activityZone||o.fortification||o.dead||o.hp<=0||(o.stage??4)<4)return false;
   const dx=o.x-s.x,dy=o.y-s.y,w=Math.max(20,(o.w||0)/2),h=Math.max(20,(o.h||0)/2);
   return dx+w>east||w-dx>west||dy+h>south||h-dy>north;
  }));
 }
 scheduleWalls(s){
  const policy=this.wallPolicy(s),governed=policy.mode!=='manual'&&s.governorId!=null;
  const target=b=>Math.max(b.orderedWallTier||1,governed?policy.tier:1);
  const now=this.game.time;
  if(now>=(s._wallCouncilAt||0)){
   s._wallCouncilAt=now+5;
   const p=s.perimeter;
   if(governed&&!s.attack&&s.population>0&&['ring','expand'].includes(policy.mode)&&
      (!p||p.stage==='blocked'&&now>=(p.retryAfter||0)||policy.mode==='expand'&&this.outgrewWalls(s))){
    this.beginPerimeter(s,true);
   }
   // Keep only a few upgrade sites on the job board. The durable order lives
   // on each selected wall so newly constructed walls are not added to a
   // one-time order, and tier 3 always requires finishing tier 2 first.
   const queued=new Set(s.projects.filter(o=>!o.done&&o.kind==='upgradeBarrier').map(o=>o.structureId));
   for(const b of s.barriers){
    if(queued.size>=3)break;
    const tier=wallTier(b)+1;
    if(b.hp<=0||b.dead||tier>target(b)||queued.has(b.id))continue;
    const spec=WALL_UPGRADES[tier],job=this.queue(s,'upgradeBarrier',b);
    if(!job)continue;
    Object.assign(job,{targetTier:tier,timber:spec.timber,totalWork:spec.work,gate:!!b.gate,
     barrierWidth:Math.max(b.w||0,b.h||0)||b.width||64,barrierDir:b.w<b.h?Math.PI/2:0});
    if(b.pausedWallUpgrade?.tier===tier){
     job.work=clamp(b.pausedWallUpgrade.work||0,0,spec.work);job.progress=job.work/spec.work;
     job.stage=Math.min(3,Math.floor(job.progress*3)+1);delete b.pausedWallUpgrade;
    }
    queued.add(b.id);
   }
  }
  if(policy.repairs&&(s.perimeter||governed||s.wallOrdersConfigured||s.barriers.some(b=>b.orderedWallTier))&&!s.projects.some(p=>p.kind==='repairBarrier')){
   const damaged=s.barriers.find(b=>b.hp<=0)||s.barriers.find(b=>b.hp<b.maxHp);
   if(damaged)this.queue(s,'repairBarrier',damaged);
  }
  let changed=false;
  for(const p of s.projects){
   if(!['barrier','repairBarrier','upgradeBarrier'].includes(p.kind)||p.done||p.paidCost)continue;
   const b=p.structureId&&s.barriers.find(o=>o.id===p.structureId);
   let pause='';
   if(p.kind==='repairBarrier'&&!policy.repairs)pause='repairs';
   if(p.kind==='upgradeBarrier'){
    if(!b||wallTier(b)>=p.targetTier){p.done=true;changed=true;continue}
    if(target(b)<p.targetTier){
     // A revoked governor order must not monopolize the three active sites.
     if(p.work>0)b.pausedWallUpgrade={tier:p.targetTier,work:p.work};
     p.done=true;changed=true;continue;
    }
    else if(b.hp<=0||b.dead)pause='breach';
   }
   if(!pause&&(policy.reserve>0||p.kind==='upgradeBarrier')&&s.wood<policy.reserve+p.timber&&!p.treeIds?.length)pause='timber';
   if((p.pausedForWallPolicy||'')!==pause){p.pausedForWallPolicy=pause;changed=true}
  }
  if(changed){s.projects=s.projects.filter(p=>!p.done);s._wallCouncilAt=0;this.invalidate(s)}
 }
 perimeterStatus(s){
  const p=s.perimeter;if(!p)return 'Timber is estimated until the survey finishes.';
  if(p.stage==='blocked')return 'No clear route found. Retry the survey when the ground is clear.';
  if(p.stage==='surveying')return 'Surveying '+p.cursor+' of '+p.total+' sites. No timber spent.';
  const {complete,total}=this.perimeterCoverage(s),count=complete+' of '+total+' sections standing. ';
  if(complete===total)return count+'A new order adds an outer wall.';
  if(s.attack)return count+'Construction pauses during raids. Repairs continue.';
  if(!s.builders)return count+'Waiting for builders.';
  const next=s.projects.find(o=>o.perimeter&&!o.done&&!o.waiting);
  if(next?.treeIds?.length)return count+'Clearing the approaches.';
  if(next&&s.wood<next.timber)return count+'Need '+Math.ceil(next.timber-s.wood)+' more timber for the next section.';
  return count+(p.stage==='complete'?'Repairing breaches.':'Construction underway.');
 }
 perimeterPlan(s){
  // Size each face independently. A distant orchard to the east should
  // not push all four walls into rivers or neighboring settlements.
  const extents=s.perimeter?.stage==='complete'?[...(s.perimeter.sides||Array(4).fill(s.perimeter.radius))]:[100,100,100,100];
  for(const list of [s.huts,s.structures,s.facilities,s.projects,s.barriers])for(const o of list||[]){
   if(o.activityZone||o.awaitingPlot||o.kind==='lumber'||!Number.isFinite(o.x)||!Number.isFinite(o.y))continue;
   const dx=o.x-s.x,dy=o.y-s.y,w=Math.max(40,(o.w||0)/2),h=Math.max(40,(o.h||0)/2);
   [dx+w,dy+h,w-dx,h-dy].forEach((v,i)=>extents[i]=Math.max(extents[i],v));
  }
  // Keep compact villages square so their gates line up across rings.
  if(Math.max(...extents)<=Math.min(...extents)*2)extents.fill(Math.max(...extents));
  const p={version:2,serial:(s.perimeterSerial||0)+1,sides:extents.map(v=>Math.ceil((v+70)/30)*30),attempts:0,createdAt:this.game.time};
  this.resetSurvey(p);return p;
 }
 resetSurvey(p){
  const [e,s,w,n]=p.sides;
  p.radius=Math.max(...p.sides);p.counts=[s+n,e+w,s+n,e+w].map(span=>Math.ceil(span/64));
  p.slots=Math.max(...p.counts);p.total=p.counts.reduce((a,b)=>a+b,0);p.totalWood=p.total*8+16;
  p.plots=[];p.cursor=0;p.stage='surveying';
 }
 completePerimeter(s){
  if(this.lodgeAt()!==s)return{ok:false,reason:'Visit the main hut to plan defenses.'};
  return this.beginPerimeter(s,false);
 }
 beginPerimeter(s,governor){
  const coverage=this.perimeterCoverage(s);
  if(s.perimeter&&coverage.complete<coverage.total&&s.perimeter.stage!=='blocked')return{ok:false,reason:'The perimeter blueprint is already in progress.'};
  const p=s.perimeter=this.perimeterPlan(s);p.governor=governor;s.perimeterSerial=p.serial;s._jobsAt=0;this._plotIndex=null;
  this.advancePerimeter(s);return{ok:true,reason:'Perimeter planned. '+this.perimeterStatus(s)};
 }
 perimeterPoint(s,p){
  // Preserve unfinished square surveys and their original slot IDs on load.
  const counts=p.counts||Array(4).fill(p.slots),[e,so,w,n]=p.sides||Array(4).fill(p.radius);
  let side=0,i=p.cursor;while(i>=counts[side])i-=counts[side++];
  const vertical=side%2===0,step=(vertical?so+n:e+w)/counts[side];
  const reverse=p.version===2&&(side===1||side===2);
  const along=(reverse?counts[side]-i-.5:i+.5)*step-(vertical?n:w);
  return {x:s.x+(side===0?e:side===2?-w:along),y:s.y+(side===1?so:side===3?-n:along),
   side,gate:i===Math.floor(counts[side]/2),barrierDir:vertical?Math.PI/2:0,barrierWidth:step+6};
 }
 surveyWall(s,point){
  const w=this.game.world,vertical=Math.abs(Math.cos(point.barrierDir))<.5,trees=new Set();
  const probes=[],width=point.barrierWidth,steps=Math.ceil(width/16);
  for(let i=0;i<=steps;i++)probes.push([width*(i/steps-.5),0,14]);
  // Reserve a clear approach and landing on each side of the wall. In
  // particular a completed friendly gate must never open straight into a tree.
  for(const sign of [-1,1])for(const across of point.gate?[20,40]:[24])probes.push([0,sign*across,14]);
  for(const [along,across,r] of probes){
   const x=point.x+(vertical?across:along),y=point.y+(vertical?along:across);
   const info=w.settlementPlot?.(x,y,r,{settlementId:s.id,requestId:s.id+'-perimeter',clearTerrain:true});
   if(info?.pending)return {pending:true};
   if(info?.water||info?.valid===false&&!info.blocked?.length||w.terrain(x,y).water)return {blocked:true};
   for(const o of (info?.blocked||w.getObjects(x,y,28)).concat(info?.trees||[],info?.rocks||[])){
    if(!o.solid||o.dead||o.hp===0||o.type==='apeBarricade'&&o.settlementId===s.id)continue;
    if(o.type==='tree'||o.type==='rock')trees.add(o.id);
    else return {blocked:true};
   }
  }
  return {treeIds:[...trees]};
 }
 advancePerimeter(s){
  const p=s.perimeter;if(!p||p.stage==='blocked'||p.stage==='complete')return;
  if(p.stage==='surveying'){
   // Bound terrain queries per economy tick even on a very large map.
   let budget=8;
   while(p.cursor<p.total&&budget-->0){
    const point=this.perimeterPoint(s,p),survey=this.surveyWall(s,point);
    if(survey.pending)return;
    if(survey.blocked){
     p.attempts=(p.attempts||0)+1;
     if(p.attempts>=16){p.stage='blocked';p.retryAfter=this.game.time+120;p.plots=[];this._plotIndex=null;this.warn(s,'perimeter','perimeter survey needs open ground. No timber spent.');return}
     p.sides??=Array(4).fill(p.radius);p.sides[point.side]+=30;p.version=2;this.resetSurvey(p);this._plotIndex=null;return;
    }
    const existing=(s.barriers||[]).find(b=>Math.abs(b.x-point.x)<2&&Math.abs(b.y-point.y)<2&&
     (b.w<b.h)===(point.side%2===0)&&Math.max(b.w,b.h)>=point.barrierWidth-2&&!!b.gate===point.gate);
    p.plots.push({...point,ringLayout:'enclosure-v1',ringId:'perimeter-'+p.serial,ringSlot:p.cursor,ringRadius:p.radius,
      treeIds:survey.treeIds,projectId:s.id+'-perimeter-'+p.serial+'-'+p.cursor,existingId:existing?.id});p.cursor++;
   }
   if(p.cursor>=p.total){p.stage='building';p.totalWood=p.plots.reduce((n,o)=>n+(o.existingId?0:o.gate?12:8),0);p.cursor=0;this.warn(s,'blueprint','perimeter surveyed. '+p.totalWood+' timber including four gates.','green')}
  }
  if(p.stage==='building'){
   const jobs=new Set(s.projects.filter(o=>o.perimeter&&!o.done).map(o=>o.id));if(jobs.size>=6)return;
   const built=new Set(s.barriers.map(o=>o.id));let added=false;
   // Reconcile the blueprint with actual walls and jobs. An interrupted or
   // missing project can be requeued without duplicating or charging for a wall.
   for(let n=0;n<p.plots.length&&jobs.size<6;n++){
    const plot=p.plots[p.cursor%p.plots.length];p.cursor=(p.cursor%p.plots.length)+1;
    if(built.has(plot.existingId)||built.has(plot.projectId+'-barrier')||jobs.has(plot.projectId))continue;
    delete plot.existingId;
    const project={...plot,treeIds:[...(plot.treeIds||[])],id:plot.projectId,kind:'barrier',perimeter:true,stage:0,progress:0,work:0,totalWork:plot.gate?45:35,timber:plot.gate?12:8,clearProgress:0,createdAt:this.game.time};
    s.projects.push(project);jobs.add(project.id);added=true;
   }
   if(added)this.invalidate(s);
   if(!jobs.size&&this.perimeterCoverage(s).complete===p.total){p.stage='complete';p.cursor=p.total;this.warn(s,'wallsFinished','the village perimeter and four gates are complete.','green')}
  }
 }

 trainingBonus(a){const level=clamp(Math.floor(a.trainingLevel||0),0,3);return{maxHp:level*12,damageMultiplier:1+level*.08}}
 builtExtent(s,limit=Infinity){let r=100;for(const h of (s.huts||[]).concat(s.facilities||[],s.structures||[],s.barriers||[]).filter(o=>!o.activityZone))r=Math.max(r,Math.hypot(h.x-s.x,h.y-s.y)+Math.max(38,(h.w||h.width||0)*.5,(h.h||0)*.5));return Math.min(limit,r)}
 targetFootprint(s){const points=[[0,100],[10,100],[50,180],[100,250],[200,340],[400,450],[600,550],[1000,650]],p=Math.max(0,s.population||0),e=this.expansion(s);let r=650;for(let i=1;i<points.length;i++)if(p<=points[i][0]){const [a,ra]=points[i-1],[b,rb]=points[i];r=ra+(rb-ra)*(p-a)/(b-a);break}return clamp(Math.max(r+[0,220,600][e],[100,420,900][e])+Math.max(0,(s.level||1)-1)*3+Math.min(16,(s.structures?.length||0)*.8),100,650+e*300)}
 footprint(s){this.init(s);return Math.max(s.developedRadius||100,this.builtExtent(s))}
 expand(s){s.targetRadius=Math.max(this.targetFootprint(s),this.builtExtent(s),s.developedRadius);const before=s.developedRadius;s.developedRadius=Math.min(s.targetRadius,s.developedRadius+.35+Math.min(2.45,Math.sqrt(s.builders||0)*.12));s.radius=this.footprint(s);if(Math.abs(s.radius-(s._layoutRadius||0))>=8||!s.entrances?.length)this.layout(s);s.expansionRing={inner:Math.max(65,before-18),outer:s.developedRadius};}
 palisadePlan(s){
  const count=Math.max(this.expansion(s)+1,s.palisadeRadii?.length||0),width=clamp(62+Math.floor((s.population||0)/100)*7,62,132),r=Math.max(110,s.developedRadius||s.radius||100);s.palisadeRadii=s.palisadeRadii||[];s.palisadeWidths=s.palisadeWidths||[];
  // Ring radii stay fixed once surveyed. Later district growth adds an outer
  // ring instead of teleporting the existing walls or destroying old saves.
  if(!s.palisadeRadii.length)s.palisadeRadii.push(Math.max(105,Math.round(r*.9)));
  while(s.palisadeRadii.length<count){const last=s.palisadeRadii.at(-1);s.palisadeRadii.push(Math.round(Math.max(last+180,this.targetFootprint(s)*(s.palisadeRadii.length===1?.69:.93))))}
  for(let ring=0;ring<count;ring++)if(!s.palisadeWidths[ring]||!(s.barriers||[]).concat(s.projects||[]).some(p=>p.ringId===ring+1&&p.ringLayout==='square-v1'))s.palisadeWidths[ring]=width;
  const key='square-v1:'+s.palisadeRadii.slice(0,count).join(':')+':'+s.palisadeWidths.slice(0,count).join(':');if(s._palisadePlanKey===key)return s._palisadePlan;
  // Fortifications have cardinal rectangular collision. Use touching cardinal
  // perimeters so diagonal arcs cannot accidentally create human-sized gaps.
  const plots=[];s.palisadeGates=[];for(let ring=0;ring<count;ring++){const radius=s.palisadeRadii[ring],width=s.palisadeWidths[ring],slots=Math.max(4,Math.ceil(2*radius/(width*.9))),step=2*radius/slots,gates=[0,Math.PI*.68,Math.PI*1.37].map(angle=>{const scale=radius/Math.max(Math.abs(Math.cos(angle)),Math.abs(Math.sin(angle)));return{x:s.x+Math.cos(angle)*scale,y:s.y+Math.sin(angle)*scale,angle,ringId:ring+1}});s.palisadeGates.push(...gates);
   for(let side=0;side<4;side++)for(let i=0;i<slots;i++){const along=-radius+(i+.5)*step,x=s.x+(side===0?radius:side===1?along:side===2?-radius:along),y=s.y+(side===0?along:side===1?radius:side===2?along:-radius),angle=Math.atan2(y-s.y,x-s.x);if(gates.some(g=>Math.abs(Math.atan2(Math.sin(angle-g.angle),Math.cos(angle-g.angle)))<.2||Math.hypot(x-g.x,y-g.y)<width*.65+14))continue;plots.push({x,y,ringId:ring+1,ringRadius:radius,ringSlot:side*slots+i,ringLayout:'square-v1',barrierDir:side%2?0:Math.PI/2,barrierWidth:width})}}
  s._palisadePlanKey=key;s._palisadePlan=plots;return plots;
 }
 barrierPlot(s){const w=this.game.world,occupied=(s.barriers||[]).concat((s.projects||[]).filter(p=>p.kind==='barrier'));for(const p of this.palisadePlan(s)){if(occupied.some(o=>o.ringId===p.ringId&&o.ringLayout===p.ringLayout&&o.ringSlot===p.ringSlot||o.ringLayout!==p.ringLayout&&distance(o,p)<p.barrierWidth*.45))continue;if(w.terrain(p.x,p.y).water)continue;const info=w.settlementPlot?.(p.x,p.y,18,{settlementId:s.id});if(info&&!info.valid&&(info.pending||info.water||!Array.isArray(info.blocked)||info.blocked.some(o=>o.type!=='apeBarricade'||o.settlementId!==s.id)))continue;const objects=info?.trees||w.getObjects(p.x,p.y,26);if(!info&&objects.some(o=>o.solid&&o.type!=='tree'&&!(o.type==='apeBarricade'&&o.settlementId===s.id)&&!o.dead&&o.hp!==0))continue;return{...p,treeIds:objects.filter(o=>o.type==='tree'&&!o.dead).map(t=>t.id)}}return null}
 surveyPlot(s,kind,search={ring:0,slot:0}){
  const w=this.game.world,size=k=>k==='governmentHall'?58:k==='training'||k==='longhouse'||k==='canopyHut'?40:DEFENSES[k]?34:k==='hut'?27:k==='barrier'?18:21,plotRadius=size(kind);
  const homes=this.game.settlements?.includes(s)?this.game.settlements:[s],signature=homes.map(h=>h.id+':'+[h.huts,h.structures,h.facilities,h.projects,h.barriers,h.perimeter?.plots].map(a=>a?.length||0).join(',')).join('|');let index=this._plotIndex;
  if(!index||index.signature!==signature){index={signature,cells:new Map()};const add=o=>{if(o.awaitingPlot||o.activityZone||o.kind==='lumber')return;const key=Math.floor(o.x/160)+','+Math.floor(o.y/160),cell=index.cells.get(key)||[];cell.push(o);index.cells.set(key,cell)};for(const h of homes){add(h);for(const list of [h.huts,h.structures,h.facilities,h.projects,h.barriers])for(const o of list||[])add(o);for(const o of h.perimeter?.plots||[])add({...o,kind:'barrier'})}this._plotIndex=index}
  // Search is resumable and bounded per call, not limited to a settlement size.
  // Complete each ring around the lodge before looking farther outward.
  for(let attempt=0;attempt<96;attempt++){
   let point;
   if(kind==='barrier'){
    let plan=this.palisadePlan(s);
    if(search.slot>=plan.length){s.palisadeRadii.push((s.palisadeRadii.at(-1)||110)+180);plan=this.palisadePlan(s)}
    point=plan[search.slot];if(!point){search.slot++;continue}
   }else{
    const radius=102+search.ring*126,slots=Math.max(5,Math.floor(Math.PI*2*radius/126));
    if(search.slot>=slots){search.ring++;search.slot=0;continue}
    const seed=hash(s.id+':ring:'+search.ring);
    const angle=window.ATSCapital?.plotAngle(s,kind,search,slots,seed)??(seed%997)/997*Math.PI*2+search.slot*Math.PI*2/slots;
    point={x:s.x+Math.cos(angle)*radius,y:s.y+Math.sin(angle)*radius,layoutRing:search.ring,layoutSlot:search.slot};
    if([0,Math.PI*.68,Math.PI*1.37].some(a=>Math.cos(angle-a)>0&&Math.abs(Math.sin(angle-a))*radius<30)){search.slot++;continue}
   }
   this.counters.plotChecks++;let occupied=false;const cx=Math.floor(point.x/160),cy=Math.floor(point.y/160);for(let x=cx-1;x<=cx+1&&!occupied;x++)for(let y=cy-1;y<=cy+1&&!occupied;y++)for(const o of index.cells.get(x+','+y)||[]){if(kind==='barrier'&&(o.fortification||o.kind==='barrier')?distance(o,point)<(point.barrierWidth||62)*.45:distance(o,point)<plotRadius+size(o.kind||'hut')+34){occupied=true;break}}if(occupied){search.slot++;continue}
   if(kind==='barrier'){
    const check=this.surveyWall(s,point);
    if(check.pending)return null;
    search.slot++;
    if(!check.blocked)return {...point,treeIds:check.treeIds};
    // Keep a paid order resumable without scanning a whole forest in one tick.
    if(attempt>=7)return null;
    continue;
   }
   const info=w.settlementPlot?.(point.x,point.y,plotRadius,{settlementId:s.id,requestId:search.id||s.id,clearTerrain:true});
   if(info?.pending)return null; // Retry this same location once streaming finishes.
   search.slot++;
   if(info){
    const blocking=(info.blocked||[]).filter(o=>!(kind==='barrier'&&o.type==='apeBarricade'&&o.settlementId===s.id));
    if(info.water||blocking.length||!info.valid&&!(kind==='barrier'&&info.blocked?.length))continue;
    return {...point,treeIds:(info.trees||[]).concat(info.rocks||[]).filter(o=>!o.dead).map(o=>o.id)};
   }
   if(w.terrain(point.x,point.y).water)continue;
   const objects=w.getObjects(point.x,point.y,plotRadius+60).filter(o=>o.solid&&!o.dead&&o.hp!==0);
   if(objects.some(o=>!['tree','rock'].includes(o.type)))continue;
   return {...point,treeIds:objects.map(o=>o.id)};
  }
  return null;
 }
 reservePlot(s,p){
  if(HOUSING[p.kind]&&!p.structureId){const slot=s.hutSerial??s.huts.length,spec=HOUSING[p.kind];const h={id:s.id+'-hut-'+slot,kind:p.kind,slot,x:p.x,y:p.y,hp:0,maxHp:spec.hp,capacity:spec.capacity,stage:0,progress:0,variant:slot%4};s.hutSerial=slot+1;s.huts.push(h);p.structureId=h.id}
  s._initializedHutCount=s.huts.length;
  this.connect(s,p);
  if(p.layoutRing!==undefined||p.ringId){s.developedRadius=Math.max(s.developedRadius||100,distance(p,s)+60);s.radius=Math.max(s.radius||100,s.developedRadius);this.layout(s)}
 }
 locateCommissions(s){
  const waiting=this.board(s).waiting;if(!waiting.length)return;
  // One survey per village tick; paid jobs retain their cursor through saves.
  const p=waiting[(s.surveyCursor||0)%waiting.length];s.surveyCursor=(s.surveyCursor||0)+1;
  p.survey=p.survey||{ring:0,slot:0};p.survey.id=p.id;const plot=this.surveyPlot(s,p.kind,p.survey);if(!plot)return;
  Object.assign(p,plot);delete p.awaitingPlot;delete p.survey;this.reservePlot(s,p);this.invalidate(s);
 }
 plot(s,kind,slot=0,legacy=false){
  if(!legacy&&kind!=='barrier'){s.plotSearches=s.plotSearches||{};const search=s.plotSearches[kind]||(s.plotSearches[kind]={ring:0,slot:0}),p=this.surveyPlot(s,kind,search);if(p)delete s.plotSearches[kind];return p}
  if(kind==='barrier')return this.barrierPlot(s);
  const w=this.game.world,structures=(s.huts||[]).concat(s.structures||[],s.facilities||[],s.projects||[],s.barriers||[]),radius=s.developedRadius||s.radius||100;
  let housingRing=0,remaining=slot,ringSlots=8;while(remaining>=ringSlots){remaining-=ringSlots;housingRing++;ringSlots=8+housingRing*4}
  const plotSize=k=>k==='governmentHall'?58:k==='training'||k==='longhouse'||k==='canopyHut'?40:DEFENSES[k]?34:k==='hut'?27:21;
  const housing=!!HOUSING[kind],plotRadius=plotSize(kind),outer=kind==='lookout'||!!DEFENSES[kind],baseAngle=slot*2.399963+.2+(hash(s.id)%71)/71,minimum=legacy?155:housing?Math.min(120,radius*.6)+housingRing*110:kind==='garden'||kind==='orchard'?radius*.7:outer?radius*.9:70+slot%8*42;
  // Stable irregular angles and symmetric gaps leave walking lanes between
  // buildings of different sizes without moving already built homes.
  for(let i=0;i<96;i++){const seed=hash(s.id+':'+kind+':'+slot+':'+i),angle=baseAngle+i*2.399963+(seed%23-11)*.009,r=legacy?minimum+Math.floor((slot+i/12)/8)*90:minimum+Math.floor(i/12)*32+Math.min(seed%13,Math.max(0,radius-Math.max(38,plotRadius)-minimum-Math.floor(i/12)*32)),x=s.x+Math.cos(angle)*r,y=s.y+Math.sin(angle)*r;
   if(!legacy&&r>radius-Math.max(38,plotRadius)&&!outer)continue;
   if(outer&&(s.entrances||[]).some(e=>Math.abs(Math.atan2(Math.sin(angle-e.angle),Math.cos(angle-e.angle)))<.2))continue;
   if(kind==='barrier'&&(s.paths||[]).some(path=>{const end=path.points.at(-1);return end&&distance(end,{x,y})<38}))continue;
   if(w.terrain(x,y).water||Math.hypot(x-s.x,y-s.y)<60||structures.some(h=>h.kind!=='lumber'&&!h.activityZone&&Math.hypot(h.x-x,h.y-y)<plotRadius+plotSize(h.kind||'hut')+50))continue;
   const info=w.settlementPlot?.(x,y,plotRadius,{settlementId:s.id});
   if(info){if(!info.valid||!info.trees.length&&w.blocked?.(x,y,plotRadius))continue;return {x,y,treeIds:info.trees.filter(t=>!t.dead).map(t=>t.id)}}
   const objects=w.getObjects(x,y,plotRadius+10),trees=objects.filter(o=>o.type==='tree'&&!o.dead);
   if(objects.some(o=>o.type!=='tree'&&o.solid&&!o.dead&&o.hp!==0))continue;
   if(!trees.length&&w.blocked?.(x,y,24))continue;return {x,y,treeIds:trees.map(t=>t.id)};
  }return null;
 }
 addHut(s,capacity=10,preserveHousing=false){
  s.huts=s.huts||[];const slot=s.hutSerial??s.huts.length,plot=this.plot(s,'hut',slot,true);if(!plot&&!preserveHousing)return null;
  const angle=slot*2.399963+.2,p=plot||{x:s.x+Math.cos(angle)*(140+Math.floor(slot/8)*70),y:s.y+Math.sin(angle)*(140+Math.floor(slot/8)*70)};
  const hut={id:s.id+'-hut-'+slot,slot,x:p.x,y:p.y,maxHp:100,hp:100,capacity,stage:4,progress:1,variant:slot%4};s.hutSerial=slot+1;s.huts.push(hut);this.updateHousing(s);if(s.paths)this.connect(s,hut);return hut;
 }
 updateHousing(s){s.housing=6+(s.huts||[]).reduce((sum,h)=>sum+(h.hp>0&&(h.stage??4)===4?h.capacity||10:0),0)}
 layout(s){const r=s.radius||s.developedRadius||100;s._layoutRadius=r;s.rings={core:r*.2,residential:r*.55,work:r*.76,outer:r};
  const zone=(kind,angle,ratio)=>({id:s.id+'-zone-'+kind,kind,x:s.x+Math.cos(angle)*r*ratio,y:s.y+Math.sin(angle)*r*ratio});
  s.zones=[zone('communal',0,.18),zone('wood',2.5,.27),zone('food',.65,.28),zone('garden',1.15,.67),zone('residential',3.9,.48),zone('guard',Math.PI/2,.88),zone('cook',-.6,.25),zone('work',-2.2,.38)];
  for(const kind of ['wood','communal']){const z=s.zones.find(o=>o.kind===kind),id=s.id+'-activity-'+kind;let prop=s.structures.find(o=>o.id===id);if(!prop){prop={id,kind,stage:4,hp:100,maxHp:100,variant:0,activityZone:true};s.structures.push(prop)}prop.x=z.x;prop.y=z.y;this.connect(s,prop)}
  for(const o of s.structures)if(['garden','cooking','storage','workShelter'].includes(o.kind))s.zones.push({id:o.id+'-zone',kind:{cooking:'cook',storage:'food',workShelter:'work'}[o.kind]||o.kind,x:o.x,y:o.y});
  s.entrances=[0,Math.PI*.68,Math.PI*1.37].map(angle=>({angle,x:s.x+Math.cos(angle)*r*.94,y:s.y+Math.sin(angle)*r*.94}));
 }
 connect(s,object){s.paths=s.paths||[];const id=s.id+'-path-'+object.id,existing=s.paths.find(p=>p.id===id||distance(p.points.at(-1),object)<1),dx=object.x-s.x,dy=object.y-s.y,points=[{x:s.x,y:s.y},{x:s.x+dx*.45-dy*.06,y:s.y+dy*.45+dx*.06},{x:object.x,y:object.y}];if(existing){existing.id=id;existing.points=points;return}s.paths.push({id,width:object.kind==='barrier'?9:7,points})}
 members(s){const g=this.game;return (g.settlementMembers?.get(s.id)||g.apes||[]).filter(a=>a.hp>0&&a.settlementId===s.id)}
 invalidate(s){this.boards.delete(s);s._jobsAt=0;s._planAt=0;this._plotIndex=null}
 structure(s,id){let index=s._structureIndex;if(!index||index.structures!==s.structures||index.facilities!==s.facilities||index.size!==s.structures.length+s.facilities.length){index={structures:s.structures,facilities:s.facilities,size:s.structures.length+s.facilities.length,byId:new Map()};for(const list of [s.structures,s.facilities])for(const o of list)index.byId.set(o.id,o);s._structureIndex=index}return index.byId.get(id)}
 board(s){
  let b=this.boards.get(s);const concurrency=clamp(Math.ceil((s.builders||0)/12),1,6);
  if(b&&b.projects===s.projects&&b.length===s.projects.length&&b.concurrency===concurrency)return b;
  b={projects:s.projects,length:s.projects.length,concurrency,byId:new Map(),ordered:[],lumber:[],waiting:[],clearing:[],repairReserve:0};
  for(const p of s.projects){if(p.done)continue;b.byId.set(p.id,p);if(p.pausedForWallPolicy){p.waiting=true;continue}if(p.awaitingPlot)b.waiting.push(p);else if(p.kind==='lumber')b.lumber.push(p);else b.ordered.push(p);if(!p.paidCost&&['repairHut','rebuildHut','repairBarrier'].includes(p.kind))b.repairReserve+=p.timber||0}
  const priority=p=>['repairHut','rebuildHut','repairBarrier','repairFacility'].includes(p.kind)?4:p.materialTripStarted||p.work>0?3:p.commissioned?2:0;
  b.ordered.sort((a,b)=>priority(b)-priority(a)||a.createdAt-b.createdAt);b.active=b.ordered.slice(0,concurrency);
  for(let i=0;i<b.ordered.length;i++){const p=b.ordered[i];p.waiting=i>=concurrency;if(!p.waiting&&p.treeIds?.length)b.clearing.push(p)}
  b.clearing.push(...b.lumber);this.boards.set(s,b);this.counters.boardBuilds++;return b;
 }
 buildings(s){
  const view={gardens:[],workshops:[],cooking:[],stores:[],orchards:[]};
  for(const o of s.structures)if(o.hp>0&&!o.dead&&(o.stage??4)===4){const key={garden:'gardens',workShelter:'workshops',cooking:'cooking',storage:'stores'}[o.kind];if(key)view[key].push(o)}
  for(const o of s.facilities)if(o.kind==='orchard'&&o.hp>0&&!o.dead&&(o.stage??4)===4)view.orchards.push(o);
  return view;
 }
 foodCapacity(s){return Math.max(s.housing,s.population)*10+80+(s.stores||0)*120+this.expansion(s)*800}
 woodCapacity(s){return 200+s.level*25+(s.stores||0)*80+this.expansion(s)*500}
 production(s,buildings=this.buildings(s)){
  const g=this.game,workers=s._adults||[],gardenHands=new Map(),workHands=new Map();
  for(const a of workers){if(a.hp<=0||a.kingdomMission||a.expeditionCargo||a.towerId||a.trainingFacilityId||g.blastActive?.(a))continue;if(a.job==='gardener'&&a.gardenId)gardenHands.set(a.gardenId,a);if(a.job==='workshop'&&a.workshopId)workHands.set(a.workshopId,a)}
  const fertility=clamp(Number(s.suitability.fertility)||0,0,2),modifiers=g.kingdom?.modifiers(s)||{},water=s.suitability.water?.12:0;let food=0,wood=0;
  for(const garden of buildings.gardens){const worker=gardenHands.get(garden.id),tended=worker&&distance(worker,garden)<85&&!s.attack;food+=(.7+fertility*.25+water+(tended?.2:0))*(modifiers.food||1)}
  for(const orchard of buildings.orchards)food+=(3.8+fertility*.6+water*3)*(modifiers.food||1);
  for(let i=0;i<buildings.workshops.length;i++){const workshop=buildings.workshops[i],worker=workHands.get(workshop.id),staffed=worker&&distance(worker,workshop)<85&&!s.attack;workshop.staffedBy=worker?.id||null;if(staffed){wood+=.2/(1+i*.08)*(s.specialization==='workshop'?1.2:1);worker.activity='sawing'}}
  wood*=g.tribe?.id==='emberwood'?1.15:1;return{food,wood,consumption:s.population*.06*(buildings.cooking.length?.94:1)};
 }
 assignJobs(s,members){const adults=members.filter(a=>a.state!=='young'&&a.state!=='scout'&&!a.kingdomMission),n=adults.length,buildings=this.buildings(s),board=this.board(s),income=this.production(s,buildings),shortFood=s.food<Math.max(30,s.population*3)||income.food<income.consumption,shortWood=s.wood<Math.min(this.woodCapacity(s),Math.max(40+board.ordered.length*8,this.wallTimberNeed(s))),berries=(s._berries||[]).some(b=>(b.food??b.count??0)>.5),trees=(s._trees||[]).some(t=>!t.dead&&t.hp!==0),wanted={},groups=new Map();let left=n;
  const want=(job,count)=>{const take=Math.min(left,Math.max(0,Math.ceil(count)));wanted[job]=take;left-=take};
  const guardFloor=[.25,.4].includes(s.realmGuard)?s.realmGuard:0;
  const guardShare=s.attack?.45:s.specialization==='warcamp'?.25:.12;
  want('guardian',n>=8?Math.max(2,n*Math.max(guardFloor,guardShare)):0);
  want('gardener',s.attack?0:Math.min(buildings.gardens.length,Math.ceil(n*.2)));
  want('workshop',s.attack?0:Math.min(buildings.workshops.length,Math.ceil(n*.18)));
  if(shortFood&&!s.attack)want('forager',berries?Math.max(1,n*(s.policy==='forage'?.5:.32)):0);
  const anticipates=board.ordered.length||board.waiting.length||s.housing<s.population+Math.max(8,s.population*.15)||income.food<income.consumption;
  want('builder',anticipates?Math.max(1,Math.min(n*.5,Math.max(2,board.ordered.length*4,n*.25))):0);
  if(!s.attack){
   // A small crew can otherwise assign every adult to building while its
   // unpaid wall waits forever for the next log. Keep one timber gatherer.
   if(!left&&trees&&wanted.builder>1&&s.wood<this.wallTimberNeed(s)){wanted.builder--;left++}
   want('lumber',trees&&shortWood?Math.max(1,n*.18):0);
  }
  if(wanted.forager===undefined)want('forager',berries&&s.food<this.foodCapacity(s)*.9?Math.max(1,n*.12):0);
  want('cook',!s.attack&&buildings.cooking.length?Math.min(buildings.cooking.length,Math.ceil(n*.03)):0);
  want('caretaker',members.some(a=>a.state==='young')?Math.max(1,n*.03):0);
  wanted.guardian=(wanted.guardian||0)+left;
  // Keep useful assignments and committed material trips. Only surplus or
  // obsolete roles enter the replacement pool, so distant builders retain work.
  const retained=new Set(),keep=(a,job)=>{a.job=job;wanted[job]--;const list=groups.get(job)||[];list.push(a);groups.set(job,list);retained.add(a)};
  for(const a of adults)if(a.job==='builder'&&wanted.builder>0&&board.byId.has(a.materialProjectId||a.workTargetId)&&!s.attack)keep(a,'builder');
  for(const a of adults)if(!retained.has(a)&&wanted[a.job]>0)keep(a,a.job);
  const jobs=Object.keys(wanted);for(const a of adults)if(!retained.has(a)){const job=jobs.find(j=>wanted[j]>0)||'guardian';if(a.job!==job){delete a.workTargetId;delete a.materialProjectId;delete a._activityAt;delete a._activityTarget}keep(a,job)}
  for(const [job,collection,field]of [['gardener',buildings.gardens,'gardenId'],['workshop',buildings.workshops,'workshopId']]){const assigned=groups.get(job)||[],used=new Set();for(const a of assigned)if(collection.some(o=>o.id===a[field])&&!used.has(a[field]))used.add(a[field]);else delete a[field];for(const a of assigned)if(!a[field]){const target=collection.find(o=>!used.has(o.id));if(target){a[field]=target.id;used.add(target.id)}}}
  for(const a of members)if(a.state==='scout')a.job='scout';else if(a.state==='young')a.job='young';
  s.cohorts=[];for(const [job,list]of groups)for(let i=0;i<list.length;i+=20){const cohort={id:s.id+'-'+job+'-'+Math.floor(i/20),job,count:Math.min(20,list.length-i),members:list.slice(i,i+20).map(a=>a.id)};s.cohorts.push(cohort);for(let j=i;j<Math.min(i+20,list.length);j++)list[j].workCohort=cohort.id}
  s.foragers=groups.get('forager')?.length||0;s.builders=groups.get('builder')?.length||0;s.lumberWorkers=groups.get('lumber')?.length||0;s.workshopWorkers=groups.get('workshop')?.length||0;s.guards=groups.get('guardian')?.length||0;s.gardeners=groups.get('gardener')?.length||0;s.cooks=groups.get('cook')?.length||0;s.haulers=0;s._adults=adults;s._members=members;s._jobsAt=this.game.time+8;
 }
 zone(s,kind){return s.zones.find(z=>z.kind===kind)||s.zones[0]||s}
 resources(s){const g=this.game;if(g.time<(s._resourcesAt||0))return;s._resourcesAt=g.time+(s.simLOD===2?30:s.simLOD===1?12:6);
  const objects=g.world.getObjects(s.x,s.y,Math.min(1500,Math.max(520,s.radius*2.4)));s._berries=objects.filter(o=>o.type==='berry');s._trees=objects.filter(o=>o.type==='tree'&&!o.dead&&distance(o,s)<Math.max(430,Math.min(900,s.radius*1.4)));s._foragePoint=s._berries.find(b=>!b.dead&&(b.food??b.count??1)>.5)||this.zone(s,'garden');
 }
 queue(s,kind,target,options={}){if(s.projects.some(p=>p.kind===kind&&(!target||p.structureId===target.id))&&!['hut','garden','barrier'].includes(kind)&&!options.commissioned)return null;
  const survey={ring:0,slot:0};let plot;if(target)plot={x:target.x,y:target.y,treeIds:[]};else if(kind==='lumber'){const reserved=new Set(s.projects.flatMap(p=>p.treeIds||[]));const tree=(s._trees||[]).find(t=>!t.dead&&!reserved.has(t.id)&&!this.game.kingdom?.resourceReserved?.(t.id,t)&&hash(t.id)%5!==0);if(!tree)return null;plot={x:tree.x,y:tree.y,treeIds:[tree.id]}}else if(kind==='lodge'||/Expansion$/.test(kind))plot={x:s.x,y:s.y,treeIds:[]};else plot=options.commissioned?this.surveyPlot(s,kind,survey):this.plot(s,kind,HOUSING[kind]?s.huts.length:(s.projectSerial||0));
  if(!plot&&!options.commissioned){s.constructionBlocked=true;return null}const awaitingPlot=!plot;if(!plot)plot={x:s.x,y:s.y,treeIds:[],awaitingPlot:true,survey};const serial=s.projectSerial=(s.projectSerial||0)+1,p={id:s.id+'-project-'+serial,kind,...plot,stage:0,progress:0,work:0,totalWork:WORK[kind]||30,timber:TIMBER[kind]||0,clearProgress:0,createdAt:this.game.time,structureId:target?.id};
  if(!awaitingPlot)this.reservePlot(s,p);
  s.projects.push(p);s.constructionBlocked=false;this.invalidate(s);return p;
 }
 plan(s){if(this.game.time<(s._planAt||0))return;s._planAt=this.game.time+4;const kinds=new Set(),targets=new Set();let pending=0;for(const p of s.projects){kinds.add(p.kind);if(p.structureId)targets.add(p.structureId);pending+=HOUSING[p.kind]?.capacity||0}const queued=kind=>kinds.has(kind),housingReserve=s.population<150?Math.max(8,Math.ceil(s.population*.25)):Math.max(10,Math.ceil(s.population*.08)),limit=clamp(Math.ceil(s.builders/15),1,6),ruined=s.huts.find(h=>h.hp<=0&&(h.stage??4)===4&&!targets.has(h.id)),wounded=s.huts.find(h=>h.hp>0&&h.hp<h.maxHp&&!targets.has(h.id)),buildings=this.buildings(s),income=this.production(s,buildings),needsFood=income.food<s.population*.066,needsWood=!buildings.workshops.length&&s.population>=12;
  // Reserve the next food / renewable timber investment before optional works.
  s.essentialWoodReserve=(needsFood&&!queued('garden')?TIMBER.garden:0)+(needsWood&&!queued('workShelter')?TIMBER.workShelter:0);
  if(s.projects.filter(p=>p.kind!=='lumber').length<limit){
   const damagedFacility=s.facilities.find(o=>o.kind==='governmentHall'&&o.hp<o.maxHp&&!targets.has(o.id))||
    s.structures.find(o=>!o.activityZone&&['garden','workShelter','cooking','storage'].includes(o.kind)&&(o.stage??4)===4&&o.hp<(o.maxHp||100)&&!targets.has(o.id));
   if(damagedFacility&&!queued('repairFacility')){
    const repair=this.queue(s,'repairFacility',damagedFacility);
    if(repair&&damagedFacility.kind==='governmentHall'){
     const damage=1-damagedFacility.hp/damagedFacility.maxHp;
     repair.timber=Math.max(4,Math.ceil(100*damage));
     repair.totalWork=Math.max(20,Math.ceil(90*damage));
    }
   }
   else if(needsFood&&!queued('garden')&&(s.housing>s.population||s.food<s.population*2))this.queue(s,'garden');
   else if(ruined)this.queue(s,'rebuildHut',ruined);
   else if(needsWood&&s.wood<TIMBER.hut+TIMBER.workShelter&&!queued('workShelter'))this.queue(s,'workShelter');
   else if(s.housing+pending<s.population+housingReserve)this.queue(s,'hut');
   else if(wounded)this.queue(s,'repairHut',wounded);
   else if(needsFood&&!queued('garden'))this.queue(s,'garden');
   else if(needsWood&&!queued('workShelter'))this.queue(s,'workShelter');
   else if(s.wood>s.essentialWoodReserve+TIMBER.lodge&&s.level<Math.min(10,1+Math.floor(s.population/12)))this.queue(s,'lodge');
   else if(s.population>=24&&!s.cooking&&!queued('cooking'))this.queue(s,'cooking');
   else if(s.population>=50&&s.stores<Math.ceil(s.population/80)&&!queued('storage'))this.queue(s,'storage');
   else if(s.population>=40&&s.structures.filter(o=>o.kind==='workShelter'&&o.hp>0).length<Math.ceil(s.population/160)&&!queued('workShelter'))this.queue(s,'workShelter');
  }
  // A second cohort supplies communal facilities even while housing expands.
  if(!needsFood&&s.population>=24&&s.builders>=5&&s.projects.length<limit+1&&!s.cooking&&!queued('cooking')&&s.wood>s.essentialWoodReserve+TIMBER.cooking)this.queue(s,'cooking');
  if(needsFood&&s.builders>=3&&s.projects.length<limit+1&&!s.projects.some(p=>p.kind==='garden'))this.queue(s,'garden');
  if((s.wood<Math.max([60,320,650][this.tier()],this.wallTimberNeed(s))||s.targetRadius>s.developedRadius+4)&&s.lumberWorkers&&!queued('lumber'))this.queue(s,'lumber');
  if(s.wood>s.essentialWoodReserve+16&&((s.level>=6&&s.population>=100)||(s.policy==='fortify'&&s.population>=18))){if(this.wallPolicy(s).mode==='manual'){const target=s.level>=6?this.palisadePlan(s).length:3;
   const damaged=s.barriers.find(b=>b.hp<b.maxHp&&!queued('repairBarrier'));
   if(this.wallPolicy(s).repairs&&damaged&&s.projects.length<limit+2)this.queue(s,'repairBarrier',damaged);
   else if((!s.perimeter||s.perimeter.stage==='blocked')&&s.barriers.length+s.projects.filter(p=>p.kind==='barrier').length<target&&!queued('barrier')&&s.projects.length<limit+2)this.queue(s,'barrier');
   }
   if(s.level>=6&&!s.lookouts.length&&!queued('lookout')&&s.projects.length<limit+2)this.queue(s,'lookout');
  }
  const next=s.projects.find(p=>p.kind!=='lumber');s.project=COMMISSIONS[next?.commissionKind||next?.kind]?.label||LABELS[next?.kind]||'Food stores';s.buildProject=s.project;s._planAt=this.game.time+4;
 }
 clearWork(s,p,workers){const w=this.game.world,tree=w.objects?.get(p.treeIds?.[0])||(s._trees||[]).find(t=>t.id===p.treeIds?.[0]);if(!tree||tree.dead||tree.hp===0){p.treeIds.shift();p.clearProgress=0;return}
  p.xClear=tree.x;p.yClear=tree.y;const near=(s._members||[]).filter(a=>a.hp>0&&!a.kingdomMission&&!a.expeditionCargo&&['lumber','builder'].includes(a.job)&&!this.game.blastActive?.(a)&&distance(a,tree)<Math.max(tree.moveRadius||tree.r||20,(tree.w||0)*.5,(tree.h||0)*.5)+52),hands=near.reduce((n,a)=>n+(this.game.outfitModifiers?.(a)?.lumber||1),0);if(hands>0&&s.simLOD===0)tree.chopAt=this.game.time;for(const a of near){a.activity=tree.type==='rock'?'clearing rocks':'chopping';a.workTargetId=tree.id;a.workFacing=Math.atan2(tree.y-a.y,tree.x-a.x);if(s.simLOD===0)a.workAnimationAt=this.game.time}
  if(!hands)return;p.clearProgress+=Math.min(4,hands)*.8;if(p.clearProgress<5)return;
  const wood=(tree.type==='rock'?w.clearSettlementObstacle?.(tree,{settlementId:s.id,time:this.game.time}):w.clearTree?.(tree,{settlementId:s.id,time:this.game.time}))??0;if(wood>0){s.wood+=wood;s.clearedTrees++;this.game.effect?.('treeFall',tree.x,tree.y,{life:1.2});}
  if(tree.dead||tree.hp===0){p.treeIds.shift();p.clearProgress=0}else p.clearProgress=5;
 }
 complete(s,p){if(p.done||p.completedAt!==undefined)return;const g=this.game,target=s.huts.find(h=>h.id===p.structureId);
  if(HOUSING[p.kind]){target.stage=4;target.progress=1;target.hp=target.maxHp;this.updateHousing(s);this.connect(s,target)}
  else if(p.kind==='rebuildHut'){target.hp=target.maxHp;target.stage=4;delete target.destroyedAt;this.updateHousing(s)}
  else if(p.kind==='repairHut')target.hp=Math.min(target.maxHp,target.hp+45);
  else if(p.kind==='repairFacility'){const f=this.structure(s,p.structureId);if(f){f.hp=f.maxHp||100;f.stage=4;delete f.dead;delete f.destroyedAt;s._staffAt=0}}
  else if(p.kind==='upgradeBarrier'){
   const b=s.barriers.find(o=>o.id===p.structureId),spec=WALL_UPGRADES[p.targetTier];
   if(!b||b.dead||b.hp<=0||!spec||wallTier(b)+1!==p.targetTier)return;
   // Upgrade the indexed object in place. Preserve its gate, footprint,
   // existing damage and any active crossings, including across save/load.
   b.wallTier=p.targetTier;b.maxHp+=spec.hp;b.hp+=spec.hp;b.weak=false;
   b.damageStage=b.hp/b.maxHp>.65?'healthy':b.hp/b.maxHp>.3?'damaged':'critical';
   if(b.orderedWallTier<=b.wallTier)delete b.orderedWallTier;
   s._wallCouncilAt=0;
  }
  else if(p.kind==='repairBarrier'){const barrier=s.barriers.find(b=>b.id===p.structureId);if(barrier){if(g.world.repairFortification)g.world.repairFortification(barrier,90,g.time);else {barrier.hp=Math.min(barrier.maxHp,barrier.hp+90);barrier.dead=false;barrier.solid=true}barrier.damageStage=barrier.hp/barrier.maxHp>.65?'healthy':barrier.hp/barrier.maxHp>.3?'damaged':'critical';this.clearWallOccupants(s,barrier)}}
  else if(/Expansion$/.test(p.kind)){const level=p.kind==='warlordExpansion'?2:1;s.expansionLevel=Math.max(this.expansion(s),level);s.lodge.expansionLevel=s.expansionLevel;s.lodge.maxHp=400+s.expansionLevel*300;s.lodge.hp=Math.min(s.lodge.maxHp,s.lodge.hp+300);s.developedRadius=Math.max(s.developedRadius,[100,420,900][level]);s.radius=this.footprint(s);this.layout(s);this.palisadePlan(s);g.notify?.(s.name+' completes its '+(level===2?'Warlord citadel':'Royal lodge')+' — lodge reinforced and district expanded.','green')}
  else if(p.kind==='lodge'){s.level=Math.min(10,s.level+1);s.lodge.level=s.level;g.notify?.(s.name+' finishes lodge level '+s.level+'.','green')}
  else if(p.kind==='barrier'){
   const angle=Math.atan2(p.y-s.y,p.x-s.x),weak=s.barriers.length%5===3,width=p.barrierWidth||clamp(62+Math.floor((s.population||0)/100)*7,62,132),hp=(weak?180:320)+this.expansion(s)*70,o=g.world.addFortification?.({id:p.id+'-barrier',type:'apeBarricade',owner:'ape',team:'ape',settlementId:s.id,x:p.x,y:p.y,width,height:16,dir:p.barrierDir??angle+Math.PI/2,hp,maxHp:hp,weak,ringId:p.ringId||1,ringRadius:p.ringRadius,ringSlot:p.ringSlot,ringLayout:p.ringLayout,settlementWall:true,wallTier:1,gate:!!p.gate,kind:p.gate?'gate':'basic'});
   if(o){o.worldId=o.id;s.barriers.push(o);this.clearWallOccupants(s,o);s.maxDefense+=35;s.defense=Math.min(s.maxDefense,s.defense+35)}
  }else if(p.kind==='lookout'){const o={id:p.id+'-lookout',kind:'lookout',x:p.x,y:p.y,stage:4,hp:150,maxHp:150,warningRadius:500};s.lookouts.push(o);s.structures.push(o);this.connect(s,o)}
  else if(FACILITIES.has(p.kind)){const spec=DEFENSES[p.kind],hp=spec?.hp||COMMISSIONS[p.kind]?.hp||180,o={id:p.id+'-built',kind:p.kind,x:p.x,y:p.y,stage:4,progress:1,hp,maxHp:hp,variant:s.facilities.length%3};if(spec){o.range=spec.range;o.shotAt=g.time+1;o.station={x:o.x-42,y:o.y+24}}else if(p.kind==='training'){o.trainingResidents=[];o.trained=0}s.facilities.push(o);this.connect(s,o);s._staffAt=0;this._defenseRosterAt=0}
  else if(p.kind!=='lumber'){const o={id:p.id+'-built',kind:p.kind,x:p.x,y:p.y,stage:4,hp:100,maxHp:100,variant:s.structures.length%3};s.structures.push(o);if(p.kind==='garden')s.gardens++;else if(p.kind==='cooking')s.cooking++;else if(p.kind==='storage'){s.stores++;s.food+=16}this.connect(s,o);this.layout(s)}
  if(p.commissioned){const entry=s.commissions.find(c=>c.projectId===p.id);if(entry){entry.status='complete';entry.completedAt=g.time;entry.structureId=HOUSING[p.kind]?p.structureId:/Expansion$/.test(p.kind)?s.lodge.id:p.id+(p.kind==='barrier'?'-barrier':'-built')}this.trimCommissions(s)}
  p.done=true;p.completedAt=g.time;this.invalidate(s);g.world.syncSettlementBuildings?.(s,g);
 }
 work(s){this.scheduleWalls(s);this.advancePerimeter(s);this.locateCommissions(s);const g=this.game,builders=s.builders||0,board=this.board(s),sites=board.byId,nearHands=new Map();this.counters.projectsWorked=0;
  // One shared arrival pass per economy tick, rather than one planner for
  // every builder. Carrying is a visual resource trip, without inventories.
  for(const a of s._members||[]){if(a.hp<=0||a.job!=='builder'||a.kingdomMission||a.expeditionCargo||a.towerId||a.trainingFacilityId||g.blastActive?.(a))continue;const p=sites.get(a.workTargetId);if(!p||p.treeIds.length||distance(a,p)>48)continue;nearHands.set(p.id,(nearHands.get(p.id)||0)+(g.outfitModifiers?.(a)?.build||1));if(a.carrying==='wood'){p.deliveries=(p.deliveries||0)+1;p.lastDeliveryAt=g.time;a.workDeliveryAt=g.time;a.carrying=false}a.activity='building';a.workFacing=Math.atan2(p.y-a.y,p.x-a.x);if(s.simLOD===0)a.workAnimationAt=g.time}
  let active=0,completed=false;for(const p of board.active.concat(board.lumber.slice(0,2))){this.counters.projectsWorked++;if(p.kind==='lumber'){if(!s.attack&&p.treeIds.length)this.clearWork(s,p,s.lumberWorkers);if(!p.treeIds.length){p.done=true;completed=true}continue}
   if(p.awaitingPlot||p.waiting||g.time<=p.createdAt||s.attack&&!['repairBarrier','repairHut'].includes(p.kind))continue;
   const assigned=nearHands.get(p.id)||0;p.cohortId=s.cohorts.find(c=>c.job==='builder')?.id;
   const wallCrew=['barrier','repairBarrier','upgradeBarrier'].includes(p.kind);
   const essential=!!p.perimeter||!!HOUSING[p.kind]||['repairHut','rebuildHut','repairBarrier','upgradeBarrier','repairFacility','garden','workShelter'].includes(p.kind);
   const reserved=Math.max(wallCrew?this.wallPolicy(s).reserve:0,essential?0:board.repairReserve+(s.essentialWoodReserve||0));
   if(p.treeIds.length){const hut=s.huts.find(h=>h.id===p.structureId);if(hut&&HOUSING[p.kind]){hut.treeIds=p.treeIds;hut.clearProgress=p.clearProgress/5}this.clearWork(s,p,builders);continue}if(!assigned||!builders||!p.paidCost&&s.wood<p.timber+reserved)continue;
   // A coordinated wall crew sets repeated panels faster than a bespoke building.
   active++;p.work+=Math.min(p.totalWork*(wallCrew ? .32 : .22),assigned*(wallCrew?2.5:1.25))*(s.attack?.45:1)*(g.kingdom?.modifiers(s).construction||1)*(g.tribalConstruction?.(s)||1);p.progress=clamp(p.work/p.totalWork,0,1);p.stage=Math.min(3,1+Math.floor(p.progress*3));const h=s.huts.find(h=>h.id===p.structureId);if(h&&HOUSING[p.kind]){h.stage=p.stage;h.progress=p.progress}
   if(p.work>=p.totalWork){if(!p.paidCost){s.wood-=p.timber;p.paidCost={wood:p.timber,food:0}}this.complete(s,p);p.stage=4;p.progress=1;completed=true}
  }if(completed){s.projects=s.projects.filter(p=>!p.done);this.invalidate(s)}s.buildProgress=this.board(s).active[0]?.work||0;s.activeConstruction=active;
 }
 hallWorkPoint(p,a){
  // The hall is too wide to repair from its sides. Approach a clear front
  // or rear edge within the same 48-unit reach used by the work tick.
  const near=a.y<p.y?-1:1;
  for(const side of [near,-near])for(const dx of [(hash(a.id)%5-2)*5,0,-14,14]){
   const x=p.x+dx,y=p.y+side*42;
   if(!this.game.world.actorBlocked?.(x,y,11,'ape'))return{x,y,exactWork:true};
  }
  return p;
 }
 wallWorkPoint(s,p,a){
  const wall=['repairBarrier','upgradeBarrier'].includes(p.kind)?s.barriers.find(o=>o.id===p.structureId):p;
  if(!wall)return p;
  const vertical=wall.w&&wall.h?wall.w<wall.h:Math.abs(Math.cos(wall.barrierDir||0))<.5;
  const inside=Math.sign(vertical?s.x-wall.x:s.y-wall.y)||1;
  const offset=(hash(a.id)%5-2)*5;
  // Stand within hammer reach on the village side. Never aim directly at
  // a solid repair target, which would repeatedly trigger a climb.
  for(const sign of [inside,-inside])for(const along of [offset,0,16,-16]){
   const x=wall.x+(vertical?sign*28:along),y=wall.y+(vertical?along:sign*28);
   if(!this.game.world.actorBlocked?.(x,y,11,'ape'))return {x,y,wallWork:true};
  }
  return p;
 }
 activityTarget(a,s){
  if(s.livingVersion!==1)this.init(s);const g=this.game,index=hash(a.id),offset=(index%17-8)*2.2,job=a.state==='young'?'young':a.state==='scout'?'scout':a.job||'guardian';let target,activity,carrying=false,speed=.55;
  if(a.expeditionCargo?.sourceId===s.id){a.activity='delivering gathered supplies';a.carrying=a.expeditionCargo.resource;return{x:s.x,y:s.y,speed:a.speed||90,activity:a.activity,carrying:a.carrying}}
  const station=this.structure(s,a.towerId),academy=this.structure(s,a.trainingFacilityId),tower=station?.hp>0&&DEFENSES[station.kind]?station:null,training=academy?.hp>0&&academy.kind==='training'?academy:null;
  if(tower&&job!=='young'){target=tower.station||{x:tower.x-36,y:tower.y+22};activity='guarding spear tower';speed=.7}
  else if(training&&!s.attack&&job!=='young'){target={x:training.x+62,y:training.y+12};activity='training';speed=.65}
  else if(s.attack){if(job==='young'||job==='forager'||job==='cook'||job==='caretaker'||job==='workshop'||job==='gardener'){target=this.zone(s,'communal');activity=job==='young'?'sheltering':'returning home';speed=.9}
   else if(job==='builder'||job==='lumber'){const repair=this.board(s).active.find(p=>p.kind==='repairBarrier');
    target=repair?this.wallWorkPoint(s,repair,a):this.zone(s,'wood');
    if(repair)a.workTargetId=repair.id;
    activity='repairing defenses';carrying='wood'}
   else if(job==='scout'){target={x:s.x+Math.cos(a.phase||index)*s.radius*1.12,y:s.y+Math.sin(a.phase||index)*s.radius*1.12};activity='watching approaches'}
   else {target=s.entrances?.[index%(s.entrances?.length||1)]||this.zone(s,'guard');activity='defending entrance';speed=.85}
  }else if(job==='young'){const phase=g.time*.2+(a.phase||0);target={x:s.x+Math.cos(phase)*Math.min(55,s.radius*.22),y:s.y+Math.sin(phase)*Math.min(55,s.radius*.22)};activity=g.time%24<15?'playing':'rest';speed=.7}
  else if(job==='scout'){const angle=g.time*.04+(a.phase||0);target={x:s.x+Math.cos(angle)*s.radius*1.35,y:s.y+Math.sin(angle)*s.radius*1.35};activity='scouting'}
  else if(job==='forager'){const home=this.zone(s,'food'),field=s._foragePoint||this.zone(s,'garden'),returning=(g.time+index%7)%16>=8;target=returning?home:field;activity=returning?'hauling food':'gathering';carrying=returning?'food':false}
  else if(job==='builder'||job==='lumber'){const board=this.board(s),candidates=job==='lumber'?board.clearing:board.active,committed=board.byId.get(a.materialProjectId),p=committed&&!committed.done&&!committed.awaitingPlot&&!committed.waiting?committed:candidates[index%Math.max(1,candidates.length)];// Finish the material trip before switching destinations, even on outer rings.
   if(p&&distance(a,this.zone(s,'wood'))<48){a.materialProjectId=p.id;p.materialTripStarted=true}const fetching=p&&a.materialProjectId!==p.id;
   if(p?.treeIds.length){const tree=g.world.objects?.get(p.treeIds[0])||(s._trees||[]).find(t=>t.id===p.treeIds[0]);target=tree||p;if(tree){const dx=a.x-tree.x,dy=a.y-tree.y,d=Math.hypot(dx,dy)||1,r=Math.max(tree.moveRadius||tree.r||20,(tree.w||0)*.5,(tree.h||0)*.5)+22;target={x:tree.x+dx/d*r,y:tree.y+dy/d*r}}activity=tree?.type==='rock'?'clearing rocks':distance(a,target)<48?'chopping':'clearing woodland';a.workTargetId=p.treeIds[0]}
   else if(p){target=fetching?this.zone(s,'wood'):['barrier','repairBarrier','upgradeBarrier'].includes(p.kind)?this.wallWorkPoint(s,p,a):p.kind==='repairFacility'&&this.structure(s,p.structureId)?.kind==='governmentHall'?this.hallWorkPoint(p,a):p;activity=fetching?'collecting timber':distance(a,p)<38?'building':'carrying timber';carrying=activity==='carrying timber'?'wood':false;a.workTargetId=p.id}
   else {target=this.zone(s,'work');activity='rest'}
  }else if(job==='gardener'){const garden=this.structure(s,a.gardenId);target=garden?.hp>0?garden:this.zone(s,'communal');activity=target.id===a.gardenId?'gardening':'rest'}
  else if(job==='workshop'){const place=this.structure(s,a.workshopId),workshop=place?.hp>0?place:null;target=workshop?{x:workshop.x+45,y:workshop.y+14}:this.zone(s,'communal');activity=workshop?'sawing':'rest'}
  else if(job==='cook'){target=this.zone(s,'cook');activity='cooking'}
  else if(job==='caretaker'){target=this.zone(s,'residential');activity='tending young'}
  else if(job==='hauler'){const wood=index%2===0,returning=(g.time+index%6)%14>=7;target=this.zone(s,returning?(wood?'work':'cook'):(wood?'wood':'food'));activity='hauling';carrying=returning?(wood?'wood':'food'):false}
  else {const phase=(g.time+index%31)%36;if(phase<22){const entrance=s.entrances?.[index%(s.entrances?.length||1)]||this.zone(s,'guard'),angle=g.time*.035+index;target={x:entrance.x+Math.cos(angle)*18,y:entrance.y+Math.sin(angle)*18};activity='patrolling'}else {target=this.zone(s,index%3===0?'cook':index%3===1?'residential':'communal');activity=['groom','rest','social'][index%3];speed=.35}}
  target=target||s;let x=target.x+(tower||target.wallWork||target.exactWork?0:offset),y=target.y+(tower||target.wallWork||target.exactWork?0:Math.sin(index)*12);
  // Residents use the radial paths for long trips without individual planning.
  if(distance(a,target)>90&&job!=='scout'&&job!=='young'){const dot=(a.x-s.x)*(target.x-s.x)+(a.y-s.y)*(target.y-s.y);if(distance(a,s)>40&&dot<0){x=s.x+offset;y=s.y}}
  a.activity=activity;a.carrying=carrying;return {x,y,speed:(a.speed||90)*speed,activity,carrying,projectId:a.workTargetId};
 }
 staffFacilities(s){
  const g=this.game,attacked=!!s.attack;
  if(g.time<(s._staffAt||0)&&s._staffAttack===attacked)return;
  s._staffAttack=attacked;s._staffAt=g.time+(attacked?1:4);
  const members=s._members||this.members(s),adults=members.filter(a=>a.hp>0&&a.state==='settled'&&a.settlementId===s.id&&!a.armyOrder&&!a.divisionId&&!a.kingdomMission&&!a.expeditionCargo&&!g.blastActive?.(a));
  const hasWork=this.board(s).ordered.length>0,available=adults.filter(a=>a.id!==s.archGovernorId&&(attacked||!['workshop','gardener'].includes(a.job)&&(a.job!=='builder'||!hasWork))),byId=new Map(available.map(a=>[a.id,a])),reserved=new Set();
  for(const f of s.facilities)if(DEFENSES[f.kind]&&f.staffedBy){const old=g.apesById?.get(f.staffedBy);if(old&&!members.includes(old))delete old.towerId}
  const previous=new Map(members.map(a=>[a.id,a.towerId]));
  for(const a of members){delete a.towerId;delete a.trainingFacilityId}
  const towers=s.facilities.filter(f=>DEFENSES[f.kind]&&f.hp>0&&f.stage===4);
  // Reserve existing crew first, including monkeys still walking to a station.
  for(const tower of towers){const a=byId.get(tower.staffedBy);tower.staffedBy=a&&!reserved.has(a.id)?a.id:null;if(tower.staffedBy)reserved.add(a.id)}
  for(const tower of towers){
   tower.station=tower.station||{x:tower.x-42,y:tower.y+24};tower.range=(window.ATSVillageTowers?.stats(tower,DEFENSES[tower.kind])||DEFENSES[tower.kind]).range;
   let a=byId.get(tower.staffedBy);
   if(!a){let best=Infinity;for(const candidate of available){if(reserved.has(candidate.id))continue;const score=distance(candidate,tower.station)+(candidate.job==='guardian'?0:200);if(score<best){best=score;a=candidate}}}
   tower.staffedBy=a?.id||null;if(a){a.towerId=tower.id;reserved.add(a.id)}
  }
  for(const f of s.facilities)if(DEFENSES[f.kind]&&!towers.includes(f))f.staffedBy=null;
  for(const a of members)if(previous.get(a.id)!==a.towerId){delete a._activityTarget;a._activityAt=0;delete a.garrisonPost;s._garrisonAt=0}
  for(const facility of s.facilities.filter(f=>f.kind==='training'&&f.hp>0&&f.stage===4)){
   const keep=attacked?[]:(facility.trainingResidents||[]).map(id=>byId.get(id)).filter(a=>a&&a.trainingLevel<3&&!reserved.has(a.id));
   if(!attacked)for(const a of available){if(keep.length>=3)break;if(!reserved.has(a.id)&&!keep.includes(a)&&(a.trainingLevel||0)<3)keep.push(a)}
   facility.trainingResidents=keep.slice(0,3).map(a=>a.id);for(const a of keep.slice(0,3)){a.trainingFacilityId=facility.id;reserved.add(a.id)}
  }
 }
 train(s){if(s.attack)return;const g=this.game,byId=new Map((s._adults||[]).map(a=>[a.id,a])),facilities=s.facilities.filter(f=>f.kind==='training'&&f.hp>0&&f.stage===4),selected=Array.from({length:Math.min(6,facilities.length)},(_,i)=>facilities[((s.trainingCursor||0)+i)%facilities.length]);s.trainingCursor=((s.trainingCursor||0)+selected.length)%Math.max(1,facilities.length);let work=0;for(const facility of selected)for(const id of (facility.trainingResidents||[]).slice(0,3)){const a=byId.get(id);if(!a||a.hp<=0||a.state==='young'||g.blastActive?.(a)||distance(a,facility)>80)continue;const level=clamp(Math.floor(a.trainingLevel||0),0,3);if(level>=3){a.trainingProgress=0;continue}const needed=45*(level+1),cost=3+level*2;a.trainingProgress=Math.min(needed,(a.trainingProgress||0)+(g.kingdom?.modifiers(s).training||1));a.activity='training';work++;if(a.trainingProgress>=needed&&s.food>=cost){s.food-=cost;a.trainingProgress=0;a.trainingLevel=level+1;g.applyTraining?.(a,a.trainingLevel);facility.trained=(facility.trained||0)+1}}
  s.trainingWorkers=work;
 }
 spearHeight(spear,elapsed){const t=clamp(elapsed/Math.max(.05,spear.duration||1),0,1),from=spear.fromZ??27,to=spear.targetZ??20;return from+(to-from)*t+Math.sin(t*Math.PI)*72}
 spearRay(a,b,za,zb,sourceId){const g=this.game;return g.siege?g.siege.clearRay(a,b,{za,zb,ignore:sourceId,projectile:true,heightCover:true}):g.world.lineClear(a.x,a.y,b.x,b.y)}
 updateDefenses(dt){if(!(dt>0))return;const g=this.game,counters={projectiles:0,towerChecks:0,losTests:0,collisionChecks:0};this.defenseCounters=counters;const active=[];
  // All saved shafts advance before towers acquire new targets. A shot can
  // therefore never deliver damage on the frame on which it is launched.
  for(const s of g.settlements){s.spears=s.spears||[];for(const spear of s.spears){if(active.length>=128)break;spear.pendingDt=Math.min(.4,(spear.pendingDt||0)+dt);active.push({s,spear})}}
  this._spearCursor=(this._spearCursor||0)%Math.max(1,active.length);for(let i=0;i<Math.min(32,active.length);i++){const {s,spear}=active[this._spearCursor++%active.length];if(spear.life<=0)continue;counters.projectiles++;const step=Math.min(spear.pendingDt,.1);spear.pendingDt-=step;const dx=(spear.vx||0)*step,dy=(spear.vy||0)*step,x=spear.x+dx,y=spear.y+dy;spear.prevX=spear.x;spear.prevY=spear.y;spear.elapsed=(spear.elapsed||0)+step;spear.life-=step;
    let hit=null,best=Infinity;const radius=Math.hypot(dx,dy)*.5+30,intended=g.humansById?.get(spear.targetId)||g.vehicles.find(v=>v.id===spear.targetId),nearby=(g.humanGrid?.near((spear.x+x)/2,(spear.y+y)/2,radius)||[]).concat(g.vehicleGrid?.near((spear.x+x)/2,(spear.y+y)/2,radius)||[]),candidates=(intended?[intended,...nearby.filter(a=>a!==intended)]:nearby).slice(0,24);
    for(const a of candidates){if(a.hp<=0||a.team==='ape'||a.owner==='ape')continue;counters.collisionChecks++;const t=clamp(((a.x-spear.x)*dx+(a.y-spear.y)*dy)/(dx*dx+dy*dy||1),0,1),d=Math.hypot(a.x-spear.x-dx*t,a.y-spear.y-dy*t),vehicle=!!a.vehicleClass||['tank','apc','ifv','truck','jeep'].includes(a.kind),touch=vehicle?24:12,z=this.spearHeight(spear,spear.elapsed-step+step*t);if(d<touch&&Math.abs(z-((a.elevation||0)+20))<(vehicle?42:25)&&t<best){best=t;hit=a}}
    const endX=hit?spear.x+dx*best:x,endY=hit?spear.y+dy*best:y;
    const startZ=this.spearHeight(spear,spear.elapsed-step),endZ=this.spearHeight(spear,spear.elapsed-step+step*(hit?best:1));spear.z=endZ;
    // Elevated friendly defense shafts clear scenery; only hostile actors intercept them.
    spear.x=endX;spear.y=endY;if(hit&&spear.life>0){g.hurt(hit,spear.damage,{id:spear.id,x:spear.fromX,y:spear.fromY,team:'ape',kind:'spear',settlementId:s.id});g.effect?.('spearImpact',endX,endY,{life:.25});spear.life=0}
  }
  for(const s of g.settlements)s.spears=s.spears.filter(p=>p.life>0);let count=active.filter(p=>p.spear.life>0).length;
  if(g.time>=(this._defenseRosterAt||0)){this._defenseRosterAt=g.time+1;this._defenseRoster=g.settlements.flatMap(s=>(s.facilities||[]).filter(f=>DEFENSES[f.kind]&&f.hp>0&&f.stage===4).map(tower=>({s,tower})));this._defenseCursor=(this._defenseCursor||0)%Math.max(1,this._defenseRoster.length)}
  const roster=this._defenseRoster||[],actors=g.apesById||new Map((g.apes||[]).map(a=>[a.id,a]));for(let i=0;i<Math.min(16,roster.length);i++){const {s,tower}=roster[this._defenseCursor++%roster.length];counters.towerChecks++;if(tower.hp<=0||s.spears.length>=32||count>=128||g.time<(tower.shotAt||0)||g.time<(tower.acquireAt||0))continue;const a=actors.get(tower.staffedBy),station=tower.station||tower;if(!a||a.hp<=0||a.state==='young'||a.settlementId!==s.id||g.blastActive?.(a)||distance(a,station)>42)continue;
   tower.acquireAt=g.time+.3;const spec=window.ATSVillageTowers?.stats(tower,DEFENSES[tower.kind])||DEFENSES[tower.kind]||DEFENSES.spearTower,candidates=(g.humanGrid?.near(tower.x,tower.y,spec.range)||[]).concat(g.vehicleGrid?.near(tower.x,tower.y,spec.range)||[]).filter(h=>h.hp>0&&h.team!=='ape'&&h.owner!=='ape'&&distance(h,tower)<=spec.range).sort((a,b)=>distance(a,tower)-distance(b,tower)).slice(0,24);let target=null;
   target=candidates[0]||null;
   if(!target)continue;const range=distance(target,tower)||1,launch={x:tower.x+(target.x-tower.x)/range*Math.min(30,range*.2),y:tower.y+(target.y-tower.y)/range*Math.min(30,range*.2)},length=distance(target,launch)||1,speed=spec.speed,serial=s.spearSerial=(s.spearSerial||0)+1,training=this.trainingBonus(a),damage=spec.damage*training.damageMultiplier;s.spears.push({id:s.id+'-spear-'+serial,towerId:tower.id,sourceId:tower.id,sourceCollisionId:tower.id+':collision',fromZ:spec.height,targetZ:(target.elevation||0)+20,team:'ape',x:launch.x,y:launch.y,prevX:launch.x,prevY:launch.y,fromX:tower.x,fromY:tower.y,targetX:target.x,targetY:target.y,targetId:target.id,start:g.time,duration:length/speed,elapsed:0,life:length/speed+.2,speed,vx:(target.x-launch.x)/length*speed,vy:(target.y-launch.y)/length*speed,damage});count++;tower.lastShot=g.time;tower.shotAt=g.time+spec.reload*(tower.masterwork?.75:1)+(hash(tower.id)%7)*.05;tower.targetId=target.id;a.dir=Math.atan2(target.y-a.y,target.x-a.x);a.attackTimer=.25;
  }
 }
 damageHut(s,h,damage,source){if(h.hp<=0||!(damage>0))return false;h.hp=Math.max(0,h.hp-damage);h.lastHit=this.game.time;this.game.effect?.('hit',h.x,h.y,{life:.3,color:'#c8ac79'});if(h.hp===0){h.destroyedAt=this.game.time;this.updateHousing(s);this.game.sound?.('smash',.65,h.x);this.game.effect?.('smoke',h.x,h.y,{life:2});this.game.notify?.(s.name+' loses a hut — '+(h.capacity||10)+' housing destroyed.','red')}this.game.world.syncSettlementBuildings?.(s,this.game);return true}
 damageFacility(s,f,damage){if(f.hp<=0||!(damage>0))return false;f.hp=Math.max(0,f.hp-damage);f.lastHit=this.game.time;this.game.effect?.('hit',f.x,f.y,{life:.25,color:'#ceb880'});if(!f.hp){f.destroyedAt=this.game.time;s._staffAt=0;this._defenseRosterAt=0;this.game.effect?.('smoke',f.x,f.y,{life:1.7})}this.game.world.syncSettlementBuildings?.(s,this.game);return true}
 growthLabel(s){const family=this.familyGrowth(s),rate=family.rate*(this.game.kingdom?.modifiers(s).growth||1);return this.game.population>=(window.MAX_APE_POPULATION||1000)?'Kingdom population full':family.space<1?'Homes full':rate>0?family.reason+' · ~'+(rate*2).toFixed(1)+' young/min':family.reason}
 familyGrowth(s,members=this.members(s)){
  const parents=members.filter(a=>a.hp>0&&a.state!=='young'&&!a.kingdomMission).length,space=s.housing-s.population;
  const buildings=(s.huts||[]).concat(s.structures||[],s.facilities||[]).filter(o=>o.hp>0&&(o.stage??4)===4&&!o.activityZone&&!['lodge','nursery','rallyGrove'].includes(o.kind));
  const reserve=Math.max(6,s.population*.6),foodFactor=clamp((s.food-6)/reserve,0,1),development=1+Math.min(.35,buildings.length*.03+Math.max(0,(s.level||1)-1)*.02);
  // Half the old small-village baseline; sublinear parents and a bounded
  // development bonus prevent a large settlement feeding exponential births.
  const base=.5*Math.pow(Math.max(1,parents/8),.45)*development/(1+Math.max(0,s.population-40)/200);
  const reason=space<1?'Homes full':parents<1?'Waiting for adult residents':foodFactor===0?'Growth paused · food shortage':foodFactor<1?'Growth slowed · low food':'Growing';
  return{space,structures:buildings.length,foodFactor,reason,rate:parents>0&&space>0?base*this.growthFacilities(s).multiplier*foodFactor:0};
 }
 growthFacilities(s){
  const active=(s.facilities||[]).filter(f=>f.hp>0&&!f.dead&&f.stage===4),nurseries=active.filter(f=>f.kind==='nursery'),groves=active.filter(f=>f.kind==='rallyGrove'),orchards=active.filter(f=>f.kind==='orchard'),n=nurseries.length;
  const nurseryBonus=(n>0?.35:0)+(n>1?.20:0)+(n>2?.12:0)+Math.min(.08,Math.max(0,n-3)*.02);
  return{multiplier:1+nurseryBonus+Math.min(.25,groves.length*.10),nurseryBonus,orchards:orchards.length,centers:nurseries.concat(groves)};
 }
 damageNearby(x,y,radius,damage,source){if(!(radius>0&&damage>0))return;for(const s of this.game.settlements){if(Math.hypot(s.x-x,s.y-y)>Math.max(s.radius||100,this.builtExtent(s,Infinity))+radius)continue;this.init(s);for(const h of s.huts){const d=Math.hypot(h.x-x,h.y-y);if(h.hp>0&&d<radius)this.damageHut(s,h,damage*(1-d/radius*.65),source)}for(const f of s.facilities){const d=Math.hypot(f.x-x,f.y-y);if(f.hp>0&&d<radius){f.hp=Math.max(0,f.hp-damage*(1-d/radius*.65));f.lastHit=this.game.time;if(!f.hp){f.destroyedAt=this.game.time;s._staffAt=0;this._defenseRosterAt=0}}}this.game.world.syncSettlementBuildings?.(s,this.game)}}
 siege(s,raiders){const g=this.game;let budget=64;const buildings=s.huts.concat(s.facilities||[],(s.structures||[]).filter(o=>!o.activityZone)),byId=new Map(buildings.map(o=>[o.id,o]));s._siegeCursor=(s._siegeCursor||0)%Math.max(1,raiders.length);for(let i=0;i<Math.min(64,raiders.length);i++){const h=raiders[s._siegeCursor++%raiders.length];if(!budget||h.hp<=0||h.state==='patrol'||h.raidTarget&&h.raidTarget!==s.id||g.time<(h._hutAttackAt||0))continue;const local=buildings.length<=24?buildings:g.world.getObjects(h.x,h.y,190).filter(o=>o.type==='apeBuilding'&&o.settlementId===s.id).map(o=>byId.get(o.structureId)).filter(Boolean).slice(0,16);let target=null,range=175;for(const building of local){const d=Math.hypot(h.x-building.x,h.y-building.y),face=Math.min(42,d*.5),x=building.x+(h.x-building.x)/(d||1)*face,y=building.y+(h.y-building.y)/(d||1)*face;if(building.hp>0&&d<range&&g.world.lineClear(h.x,h.y,x,y)){target=building;range=d}}if(!target)continue;budget--;h._hutAttackAt=g.time+1.8;h.structureTarget=target.id;h.dir=Math.atan2(target.y-h.y,target.x-h.x);h.attackTimer=.14;h.animation={kind:'recoil',start:g.time,duration:.2};g.effect?.('muzzle',h.x,h.y,{life:.12});g.effect?.('siegeShot',h.x,h.y,{targetX:target.x,targetY:target.y,life:.15});g.sound?.('gun',.3,h.x);const damage=h.role==='heavy'?15:h.role==='engineer'?20:10;if(s.huts.includes(target))this.damageHut(s,target,damage,h);else this.damageFacility(s,target,damage)}}
 action(id,action){const g=this.game,s=g.settlement(id);if(!s)return false;this.init(s);if(['balanced','forage','fortify'].includes(action)){s.policy=action;s._jobsAt=0;g.notify(s.name+' prioritizes '+({balanced:'balanced growth',forage:'food security',fortify:'defense'}[action])+'.');return true}if(Math.hypot(g.king.x-s.x,g.king.y-s.y)>s.radius+110){g.notify('Visit this settlement to move supplies or recruit its apes.','red');return false}
  if(action==='supply'){const amount=Math.min(30,g.food);if(amount<1){g.notify('Gather berries or seize human supplies first.');return false}g.food-=amount;s.food+=amount;g.notify(Math.floor(amount)+' food delivered to '+s.name+'.','green');return true}
  if(action==='recruit'){for(const a of g.apes)if(a.settlementId===id&&a.state!=='young'&&a.hp>0){g.suspendSettlementAssignment?.(a);g.kingdom?.releaseExpeditionActor?.(a);a.state='follow';a.settlementId=null}g.refreshSettlements();g.notify('The adults of '+s.name+' rally to your crown.');return true}return false;
 }
 tick(s){const g=this.game;this.init(s);s.radius=this.footprint(s);s.simLOD=s.attack?0:distance(g.king||s,s)>1800?2:distance(g.king||s,s)>950?1:0;
  const nearby=g.humanGrid.near(s.x,s.y,s.radius+120);s.attack=nearby.some(h=>h.hp>0&&(h.state==='combat'||h.raidTarget===s.id||h.structureTarget));this.siege(s,nearby);if(!s.population)return;s.age++;
  this.resources(s);const buildings=this.buildings(s);s.gardens=buildings.gardens.length;s.cooking=buildings.cooking.length;s.stores=buildings.stores.length;
  const members=this.members(s);if(g.time>=(s._jobsAt||0)||s._memberCount!==members.length||s._jobsAttack!==s.attack){this.assignJobs(s,members);s._memberCount=members.length;s._jobsAttack=s.attack}else{s._members=members;s._adults=members.filter(a=>a.state!=='young'&&a.state!=='scout'&&!a.kingdomMission)}
  const adults=s._adults;s.safety=clamp(s.safety+(s.attack?-.045:.007),0,1);this.expand(s);
  const before=s.food,nodes=s._berries||[],reservedFood=new Set();for(const home of g.settlements)for(const mission of home.kingdomMissions||[])if(mission.kind==='expedition'&&mission.status==='traveling'&&!mission.returning&&mission.target)reservedFood.add(mission.target.resourceId);
  let available=0;for(const b of nodes){b.food=Math.min(b.count||30,(b.food||0)+.025*s.suitability.fertility);if(b.food>.5)b.dead=false;if(!reservedFood.has(b.id))available+=b.food||0}
  let foragers=0;for(const a of adults)if(a.job==='forager'&&a.hp>0&&!a.kingdomMission&&!a.expeditionCargo&&!a.towerId&&!a.trainingFacilityId&&!g.blastActive?.(a))foragers++;
  const kingdom=g.kingdom?.modifiers(s)||{},harvest=Math.min(available,foragers*.32*(s.attack?.25:1)*(kingdom.food||1));let remaining=harvest;for(const b of nodes){if(reservedFood.has(b.id))continue;const take=Math.min(remaining,b.food||0);b.food-=take;remaining-=take;if(b.food<=0)b.dead=true;if(remaining<=0)break}
  const growth=this.growthFacilities(s),income=this.production(s,buildings);s.gardenFoodRate=income.food;s.workshopWoodRate=income.wood;s.foodConsumption=income.consumption;s.food=clamp(s.food+harvest+income.food-income.consumption,0,this.foodCapacity(s));s.foodDelta=s.food-before;s.wood=Math.min(this.woodCapacity(s),s.wood+income.wood);
  this.plan(s);this.work(s);this.staffFacilities(s);this.train(s);s.wood=Math.min(s.wood,this.woodCapacity(s));s.radius=this.footprint(s);
  const family=this.familyGrowth(s,members),space=family.space,canRaise=family.rate>0,population=g.population,cap=window.MAX_APE_POPULATION||1000;s.growthRate=family.rate;s.growthStatus=population>=cap?'Kingdom population full':space<1?'Homes full':family.reason;
  if(population>=cap||space<1||!canRaise){s.birthTimer=Math.min(30,s.birthTimer);if(population>=cap&&canRaise&&!s.capNotified){s.capNotified=true;g.notify('Population limit reached — '+cap.toLocaleString()+' apes. Families wait for space.')}}else{s.capNotified=false;if(canRaise)s.birthTimer+=family.rate*(kingdom.growth||1)}
  if(canRaise&&s.birthTimer>=30&&population<cap){const births=Math.min(Math.floor(s.birthTimer/30),Math.floor(space),Math.floor(s.food/6),cap-population,1);for(let i=0;i<births;i++){const angle=(g.stats.born+i)*2.399,center=growth.centers.length?growth.centers[(g.stats.born+i)%growth.centers.length]:s;const child=g.makeApe(center.x+Math.cos(angle)*42,center.y+Math.sin(angle)*42,'young',s.id,true);if(child)g.settlementMembers?.get(s.id)?.push(child)}if(births>0){s.birthTimer-=births*30;s.food=Math.max(0,s.food-births*6);s.population+=births;s.children=(s.children||0)+births;g.stats.born+=births;g.sound?.('birth',.45,s.x);if(g.stats.born===births)g.notify('A new generation is born in '+s.name+'.','green')}}
  if(s.food<1){s.starveTimer++;if(s.starveTimer===15)g.notify(s.name+' needs food. Forage or deliver supplies.','red');if(s.starveTimer>40)for(const a of adults)g.hurt(a,.6,{x:s.x,y:s.y})}else{s.starveTimer=0;for(const a of adults)if(!s.attack)a.hp=Math.min(a.maxHp,a.hp+.16*(kingdom.recovery||1))}
  s.status=s.attack?'Under attack':s.constructionBlocked?'Need open ground':s.food<s.population?'Food shortage':s.population>=s.housing?'Crowded':s.safety<.5?'Recovering':s.foodDelta<0?'Drawing on stores':'Thriving';
  if(s.attack){const raiders=g.humanGrid.near(s.x,s.y,s.radius);s.food=Math.max(0,s.food-raiders.length*.18);s.defense=Math.max(0,s.defense-raiders.length*.15);if(g.time>s.nextWarn){s.nextWarn=g.time+25;g.notify('Distant roars — '+s.name+' is under attack!','red','villageAttack')}}
  if(s.lookouts.length&&g.time>=(s._lookoutAt||0)){s._lookoutAt=g.time+8;const threat=g.humanGrid.near(s.x,s.y,s.radius+500).find(h=>h.hp>0&&h.state!=='patrol');if(threat&&g.time>=(s._lookoutWarn||0)){s._lookoutWarn=g.time+30;const direction=Math.abs(threat.x-s.x)>Math.abs(threat.y-s.y)?threat.x>s.x?'east':'west':threat.y>s.y?'south':'north';g.notify('Scouts at '+s.name+' sight an approaching force from the '+direction+'.','red','villageAttack');s.warning={x:threat.x,y:threat.y,time:g.time,direction}}}
  this.threatTick(s);
  g.stats.largestSettlement=Math.max(g.stats.largestSettlement,s.population);
 }
 absorb(a,damage){const s=this.game.settlement(a.settlementId);if(!s||s.defense<=0||Math.hypot(a.x-s.x,a.y-s.y)>=s.radius)return damage;const absorbed=Math.min(s.defense,damage*.25);s.defense-=absorbed;return damage-absorbed}
}
window.ATSSettlements=Settlements;
})();
