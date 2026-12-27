import * as C from './core.mjs';
import {lastRound} from './round-trace.mjs';
import * as Studio from './field-studio.mjs';
import * as Pair from './sidekicks.mjs';
import * as PairUI from './sidekick-ui.mjs';
import * as TrailDesk from './trail-desk.mjs';
import * as Quest from './quest-board.mjs';
import * as QuestUI from './quest-ui.mjs';
import * as Chronicle from './chronicle.mjs';
import * as StoryUI from './chronicle-ui.mjs';
import * as Ledger from './trail-ledger.mjs';
import * as Events from './local-events.mjs';
import * as Workshop from './workshop.mjs';
import * as WorkshopUI from './workshop-ui.mjs';
import {playRound,turnSummary,paintSocialImpact} from './paint-battle.mjs';
import {journeyView,claimDestination,nextPainting} from './journeys.mjs';
import {headingSide,atmosphere,pathScene,goalStrip,visitSheet,stampBook,previousScene,followScene} from './paint-walk.mjs';
import * as AdventureUI from './adventure-ui.mjs';
import * as AdventureLife from './adventure-life.mjs';
import * as TeamTechniques from './team-techniques.mjs';
import * as TrailRoutes from './trail-routes.mjs';
import * as WorldEvents from './world-events.mjs';
import * as ExplorationUI from './exploration-ui.mjs';
import * as Sales from './monkey-sales.mjs';
import * as SalesUI from './monkey-sales-ui.mjs';
import * as P from './presentation.mjs';
import * as Friends from './companions.mjs';
import * as CompanionActions from './companion-actions.mjs';
import * as FriendUI from './companions-ui.mjs';
import * as Regions from './regional-adventures.mjs';
import * as World from './living-world.mjs';
import * as WorldUI from './living-world-ui.mjs';
import * as Merchant from './merchant.mjs';
import {renderMerchant} from './merchant-ui.mjs';
import {claimFruitBasket,fruitBasketView} from './fruit-baskets.mjs';
import {renderFruitBasket,refreshFruitBasket} from './fruit-baskets-ui.mjs';
import * as Forge from './forge.mjs';
import * as CampExchange from './camp-exchange.mjs';
import * as ForgeUI from './forge-ui.mjs';
import {attachForgeInteractions} from './forge-interactions.mjs';
import * as EquipmentUI from './equipment-ui.mjs';
import * as Legacy from './legacy.mjs';
import * as LegacyUI from './legacy-ui.mjs';
import * as EquipmentInventory from './equipment-inventory.mjs';
import * as InventoryUI from './inventory-ui.mjs';
import * as PackUI from './pack-ui.mjs';
import {eligibleCompassElements} from './equipment-trail.mjs';
import {habitatUI,speciesHuntUI,regionAdventureUI,trackedRegionalGoalUI,refreshRegionalProgress} from './regional-ui.mjs';
import {renderAbilityCards,renderAbilityGuide,battleActionHints} from './battle-guide.mjs';
import {monkeyPower,teamPower,rankMonkeys,POWER_EXPLANATION} from './power.mjs';
import {SocialController} from './social-controller.mjs';
import {renderSocialView,renderSocialBanner,renderRewardNotices} from './social-ui.mjs';
import * as Hall from './training-hall.mjs';
import {trainingHall,trainingPair,pairFor} from './training-hall-ui.mjs';
import {suggestions,fillEmptySlots} from './quick-equip.mjs';
import {WalkingSource} from './walking-source.mjs';
import {TrailGPS} from './gps.mjs';
import {TrailPedometer} from './pedometer.mjs';
import {treadmillControls,attachTreadmillControls,refreshTreadmillControls,normalizeHeading} from './treadmill-ui.mjs';
import {LocationAccess} from './location.mjs';
import {Vault,importBackup} from './storage.mjs';
import {RememberedAccount} from './remembered-account.mjs';
import {portrait,battlefield,pickupIcon,hydrateHostedPortraits as hostedPortraits} from './art.mjs';
import {vignette} from './vignettes.mjs';
import {mantle,crest} from './crests.mjs';
import {enamel,paintPortraits,warmScenery} from './paint.mjs';
import {mapTexture} from './map-art.mjs';
function hydrateHostedPortraits(el,opts){
  hostedPortraits(el,opts);
  paintPortraits(el);
  if(el.id==='view'&&el.querySelector('.social-battlefield'))paintSocialImpact(el,inHall()?training.match:social.model,opts);
}
import {EncounterRadar} from './radar.mjs';
import {LANDS,landProgress,selectLand} from './lands.mjs';
import {REGION_CHALLENGES,regionChallenges,trackedChallenge,trackChallenge,claimChallenge} from './challenges.mjs';
import {landArt} from './lands-art.mjs';
import {visit as deepVisit,craftDrum} from './deep-settlements.mjs';
import {elementGuide,counterResults} from './element-guide.mjs';
import * as DeepUI from './deep-ui.mjs';
import * as Deep from './deep-journal.mjs';
import {deepSpecies,hosts as deepHosts} from './deep-roster.mjs';
import {terrainMap} from './terrain.mjs';
const $=id=>document.getElementById(id),esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const STARTERS=['capuchin','macaque','langur','mandrill','spider','howler'];
const challengeLandForId=new Map(REGION_CHALLENGES.map(row=>[row.id,row.landId]));
let state=null,vault=null,selected='capuchin',tab='walk',selectedId=null,busy=false,combatBusy=false,lastCheckpoint=0,toastTimer,scores=null,collectionPage=0,collectionFilter='owned',animation='idle',pendingMove=null,lastDiscovery=0,ultraConfirm=false,practiceExpanded=false;
let menuLeaving=false;
let treadmillSteps=0;
let gpsInfo={reason:'Paused · choose Start walking when ready.',mph:null,accuracy:null};
let collectionSearch='',collectionElement='all',collectionRarity='all',collectionSort='number',selectedSpecies=null,abilityEditor=null,modalReturnFocus=null;
let training=Hall.hall();
const inHall=()=>state?.mode==='practice'&&social.model.status==='practice';
function socialPage(){
  if(!inHall())return renderSocialView(social.model);
  return training.match?renderSocialView(training.match):trainingHall(state,training);
}
let practicePath=false;
const onPath=()=>state?.mode==='practice'?practicePath:isTreadmill();
let mapZoom=1,practiceMotionTimer=null,menuProgressPending=false,landPreviewId=null;
let adventureDialog=null,adventureClockKey='';
let adventureJournalKey='';
let companionSection='train',sanctuaryScroll=0,welcomeMode='new',companionDetailOpen=false,detailReturn=null;
const deviceAccount=new RememberedAccount();let rememberedAccount=null,rememberedAccountRequest=0;
let merchantPayment={},merchantBusy=false,merchantUnsaved=false,merchantLocation=null;
let forgeMix={},forgeBusy=false,forgeUnsaved=false,gearPicker=null,forgeOdds={rarity:'all',element:'all',page:0};
let packSection='supplies',supplyRecipe=null,consumableEssence='leaf',equipmentSelection=null,equipmentScroll=0;
const packScroll={};let supplyMarkup='';
let equipRoster=null,forgeResultHidden=null,legacyBusy=false;
const forgeController=attachForgeInteractions({getState:()=>state,getMix:()=>forgeMix,setMix:next=>{forgeMix=next;},isLocked:()=>forgeBusy||forgeUnsaved,getStatus:()=>({busy:forgeBusy,unsaved:forgeUnsaved}),onChange:()=>refreshForge(),modal,closeModal,toast});
let saleFilters={rarity:'all',duplicates:false,minLevel:1,sort:'level'},saleBusy=false,timingChoice=null,timingStarted=0;
const inventoryPreferenceKey='monkey-trails-inventory-v1';
let inventoryPrefs=InventoryUI.inventoryPreferences();
try{inventoryPrefs=InventoryUI.inventoryPreferences(JSON.parse(localStorage.getItem(inventoryPreferenceKey)||'{}'));}catch{}
const discoveryQueue=new P.NotificationQueue();
let discoveryTimer=null;
const social=new SocialController({getState:()=>state,getVault:()=>vault,
  persist:async()=>{if(!vault||!state)throw Error('Open your saved trail first.');await vault.checkpoint(state,true);if(!vault.localOK)throw Error('Save your device checkpoint before moving online supplies.');},
  onUpdate:()=>updateSocialSurfaces(),
  onBattle:()=>{if(!state)return;pause('Friendly battle · your expedition is preserved.');closeModal();tab='social';render();},
  onReturn:()=>{tab='walk';render();window.scrollTo(0,0);}
});
function updateSocialSurfaces(){
  if(!$('social-banner'))return;
  $('social-banner').innerHTML=state?renderSocialBanner(social.model):'';
  if(state){
    const known=new Set(P.activityRows(state).map(row=>row.id)),uid=social.model.me?.uid||social.uid,events=[];
    for(const invite of social.model.challenges||[])if((invite.toId||invite.to)===uid&&invite.status==='pending')events.push({id:`invitation:${invite.id}`,kind:'invitation',title:'A friendly challenge is waiting',detail:'Open Tribe to review the invitation.',important:true});
    for(const receipt of social.model.receipts||[])events.push({id:`social-reward:${receipt.uid}:${receipt.id}`,kind:'reward',title:receipt.title||'Tribe supplies received',detail:'Open Tribe to review the saved reward.',important:true});
    for(const claim of social.model.adventureClaims||[])events.push({id:`tribe-adventure:${claim.id}`,kind:'reward',title:'Shared tribe adventure reward',detail:'A saved reward with a permanent decoration. Open Tribe for details.',important:true});
    let changed=false;for(const event of events)if(!known.has(event.id)){P.recordActivity(state,event);discoveryQueue.push({...event,label:event.title});changed=true;}
    if(changed){if(!discoveryTimer)showNextDiscovery();void checkpoint(true);}
  }
  const applied=state?.social?.applied||{};
  $('social-notices').innerHTML=state?renderRewardNotices(social.model.receipts.filter(r=>applied[`${r.uid}:${r.id}`])):'';
  syncSocialOverlay();
  if(state&&tab==='social'){
    // Snapshot listeners must not erase a half-written tribe name or trade offer.
    const focused=document.activeElement,fields=[...$('view').querySelectorAll('[data-social-form] input,[data-social-form] select')].map(el=>({form:el.closest('form').dataset.socialForm,name:el.name,value:el.value,focused:el===focused,start:el.selectionStart,end:el.selectionEnd}));
    const disclosureKey=d=>d.querySelector('[data-social-form]')?.dataset.socialForm||d.querySelector('summary')?.textContent||'';
    const open=new Map([...$('view').querySelectorAll('details')].map(d=>[disclosureKey(d),d.open]));
    $('view').innerHTML=socialPage();
    [...$('view').querySelectorAll('details')].forEach(d=>{if(open.has(disclosureKey(d)))d.open=open.get(disclosureKey(d));});
    for(const f of fields){const el=[...$('view').querySelectorAll('[data-social-form] input,[data-social-form] select')].find(el=>el.name===f.name&&el.closest('form').dataset.socialForm===f.form);if(el){el.value=f.value;if(f.focused){el.focus({preventScroll:true});if(f.start!==null&&['text','search','tel','url','password'].includes(el.type))el.setSelectionRange(f.start,f.end);}}}
    hydrateHostedPortraits($('view'),{reducedMotion:prefs.reducedMotion||prefs.battery});
  }
}
function syncSocialOverlay(){
  const overlay=$('social-menu-overlay');if(!overlay)return;
  const applied=state?.social?.applied||{},receipts=social.model.receipts.filter(r=>applied[`${r.uid}:${r.id}`]);
  const content=state?renderSocialBanner(social.model)+renderRewardNotices(receipts):'';
  const visible=$('inspect-dialog').open&&(receipts.length||Boolean(renderSocialBanner(social.model)));
  if(visible){if(overlay.parentElement!==$('inspect-dialog'))$('inspect-dialog').append(overlay);overlay.innerHTML=content;if(!overlay.matches(':popover-open'))overlay.showPopover();}
  else{if(overlay.matches(':popover-open'))overlay.hidePopover();if(overlay.parentElement!==document.body)document.body.append(overlay);}
}
const preferenceKey='monkey-trails-display-v2';
let prefs={reducedMotion:false,strongOutlines:true,battery:false,sound:false,vibration:false,keepAwake:true,assistedTiming:true,precisionTiming:false,treadmillMode:false};
try{prefs={...prefs,...JSON.parse(localStorage.getItem(preferenceKey)||'{}')};}catch{}
prefs.treadmillMode=prefs.treadmillMode===true;
let treadmillHeading=normalizeHeading(prefs.treadmillHeading?.east,prefs.treadmillHeading?.north);
const isTreadmill=()=>state?.mode==='gps'&&prefs.treadmillMode;
const trackingActive=()=>walking.active;
function savePreferences(){try{localStorage.setItem(preferenceKey,JSON.stringify(prefs));}catch{}}
const radar=new EncounterRadar(),team=()=>C.team(state),collection=()=>C.sanctuary(state),active=()=>state.run.monkey;
const species=p=>C.SPECIES[p.species]||{},name=p=>p.nickname||species(p).name||'Companion',pstats=p=>C.stats(p,C.equipped(state,p));
const powerOf=p=>monkeyPower(p,C.equipped(state,p)),powerCount=n=>Math.max(0,n).toLocaleString();
const rosterRanks=()=>rankMonkeys(collection(),p=>C.equipped(state,p));
const startingPower=()=>teamPower(team(),p=>C.equipped(state,p));
function companionPower(p){
  const ranked=state.collection[p.id]===p?rosterRanks().find(row=>row.monkey.id===p.id):null;
  return `<div class="companion-power"><span>Power <strong data-monkey-power="${powerOf(p)}">${powerCount(powerOf(p))}</strong></span>${ranked?`<span data-roster-rank="${ranked.rank}">#${ranked.rank} of ${collection().length} in your sanctuary</span>`:''}</div>`;
}
function crewPowerSummary(){
  return `<section class="crew-power-summary" aria-label="Starting team power"><div class="crew-power-symbol" aria-hidden="true">${uiIcon('rival')}</div><div><span class="eyebrow">YOUR STARTING CREW</span><strong data-team-power="${startingPower()}">${powerCount(startingPower())}<small>team power</small></strong><p>The combined power of your ${team().length} selected ${team().length===1?'companion':'companions'}.</p></div><details><summary>How power works</summary><p>${esc(POWER_EXPLANATION)} Matchups and abilities still matter in battle.</p></details></section>`;
}
const feet=n=>Math.max(0,Math.ceil((Number(n)||0)/C.FEET-1e-6)).toLocaleString(),canPrepare=()=>['trail','camp'].includes(state.run.phase),canSwap=()=>CompanionActions.lineupPermission(state).allowed;
function applyPreferences(){document.body.classList.toggle('strong-outlines',prefs.strongOutlines);document.body.classList.toggle('reduce-motion',prefs.reducedMotion);document.body.classList.toggle('battery-saver',prefs.battery);if(state){render();if($('inspect-dialog')?.open&&$('dialog-content').querySelector('img.monkey-art'))closeModal();}}
applyPreferences();
const locationAccess=new LocationAccess(()=>renderLocation());
function acceptWalkingFix(fix){
  const treadmill=fix.source==='treadmill';
  if(treadmill!==isTreadmill()||!(treadmill?pedometer.active:gps.active))return;
  if(!state||state.run.phase!=='trail')return pause();
  if(ultraConfirm){radar.observe(fix,state);renderGPS();return;}
  const oldCache=state.run.discoveries??state.run.nextCache,oldPhase=state.run.phase;
  social.observeLocation(fix);
  const accepted=C.advance(state,fix.meters,fix.east,fix.north,notifyDiscovery);Deep.paceSample(state,accepted/.3048);radar.observe(fix,state);animation='walk';
  clearTimeout(practiceMotionTimer);
  practiceMotionTimer=setTimeout(()=>{if(state?.run.phase==='trail'){animation='idle';updateLandMotion();}},920);
  if(treadmill&&accepted>0){const session=C.beginWalkSession(state);session.treadmillSteps=Math.max(0,Math.floor(Number(session.treadmillSteps)||0))+1;treadmillSteps=session.treadmillSteps;}
  const discovered=(state.run.discoveries??state.run.nextCache)!==oldCache;
  if(state.run.phase!=='trail'){pause('Encounter ready · tracking paused. Stop somewhere safe.');closeModal();tab='walk';}
  if(discovered||oldPhase!==state.run.phase||Date.now()-lastCheckpoint>=5000)void checkpoint(discovered);
  // Keep inputs, filters and scroll stable while accepted fixes update the save.
  if(tab==='walk'&&!$('inspect-dialog').open)render();else{menuProgressPending=true;renderGPS();}
}
const pedometer=new TrailPedometer(acceptWalkingFix,info=>walking.observe('treadmill',info));
pedometer.setHeading(treadmillHeading.east,treadmillHeading.north);
attachTreadmillControls($('view'),{getHeading:()=>treadmillHeading,onHeading:heading=>{
  treadmillHeading=heading;pedometer.setHeading(heading.east,heading.north);
  prefs.treadmillHeading=heading;savePreferences();
}});
const gps=new TrailGPS(acceptWalkingFix,info=>walking.observe('gps',info),fix=>{
  if(!state||state.run.phase!=='trail')return;
  social.observeLocation(fix);
  const before=radar.view(state).withinRadius;radar.observe(fix,state);
  if(before!==radar.view(state).withinRadius){if(tab==='walk'&&!$('inspect-dialog').open)render();else menuProgressPending=true;}
},error=>{
  walking.error('gps',error.code===1?'Location denied.':'GPS unavailable.');
  locationAccess.reportError(error);
});
function setWalkingSource(source,info){
  if(state?.run)delete state.run.pace;
  radar.fix=null;
  prefs.treadmillMode=source==='treadmill';
  savePreferences();
  gpsInfo={accuracy:info?.accuracy??null,mph:null,reason:info
    ?(isTreadmill()?'Pedometer ready · walk continues.':'GPS ready · walk continues.')
    :(isTreadmill()?'Treadmill mode · tap Start walking to count your steps.':'GPS mode · tap Start walking to track your route.')};
  if(info&&source==='gps')locationAccess.update('ready');
  const focus=document.activeElement?.id==='treadmill-mode';
  render();
  if(focus)$('treadmill-mode')?.focus({preventScroll:true});
}
const walking=new WalkingSource({gps,treadmill:pedometer},{
  changed:setWalkingSource,
  failed:(source,reason)=>{
    gpsInfo={...gpsInfo,reason:reason+' '+(isTreadmill()?'Steps still count.':'GPS still active.')};
    renderGPS();toast(gpsInfo.reason);
  },
  status:(source,info)=>{
    if(state?.run?.pace){
      if(!trackingActive()||/Above 10|denied|timed out|unavailable/i.test(info.reason))delete state.run.pace;
      else if(!info.meters&&info.positionValid)Deep.paceSample(state,0);
    }
    gpsInfo=info;
    if(info.accuracy!=null&&locationAccess.status!=='ready')locationAccess.update('ready');
    renderGPS();
  }
});
$('view').addEventListener('focusin',event=>{
  const stick=event.target.closest('[data-treadmill-stick]');
  if(stick&&stick.getBoundingClientRect().bottom>(document.querySelector('#game .tabs')?.getBoundingClientRect().top||innerHeight)-6)
    stick.scrollIntoView({block:'center',behavior:'instant'});
});
function changeWalkingSource(useSteps){
  const source=useSteps?'treadmill':'gps';
  locationAccess.cancel();
  if(!trackingActive()){setWalkingSource(source);return;}
  void walking.request(source);
  if(walking.pending?.source===source&&!prefs.battery){
    warmScenery(useSteps?journeyView(state).painting[0]:mapTexture(state.world.activeLand));
  }
  renderGPS();
}
function sourceStatus(){
  if(!walking.pending)return gpsInfo.reason;
  return walking.pending.source==='gps'?'Finding GPS · steps still count. Tap again to cancel.':'Checking motion · GPS still active. Tap again to cancel.';
}
function locationPanel(){return `<section class="location-access" data-location-panel><div class="location-heading">${uiIcon('play')}<strong>Location for real walks</strong><span data-location-label></span></div><p data-location-message role="status" aria-live="polite"></p><button type="button" data-action="enable-location">Enable location</button><details data-location-help><summary>No permission prompt?</summary><ol><li>In Chrome, tap the site controls beside the address, then Permissions → Location. Allow access or reset the blocked permission.</li><li>On Android, check Settings → Apps → Chrome → Permissions → Location. On iPhone, check Settings → Privacy & Security → Location Services → Chrome. Allow access while using the app; turn on precise location.</li><li>Keep phone location services on. Open the HTTPS game directly in Chrome and try again.</li></ol><p>Already allowed? Chrome can use location without showing another prompt.</p><a href="./monkey-trails.html" target="_top">Open game directly</a></details></section>`;}
function renderLocation(){
  const s=locationAccess.status,copy={
    unknown:['Ready to ask','Tap Enable location to ask your browser for GPS access. A save is not needed for this check.'],
    prompt:['Ready to ask','Tap Enable location, then choose Allow in Chrome’s permission prompt.'],
    requesting:['Waiting for Chrome','Choose Allow if Chrome asks. Waiting for the phone to return a location…'],
    granted:['Access allowed','The browser already allows location, so it may not show a prompt. Check location to verify the phone’s GPS.'],
    ready:['Location ready',state?'Access confirmed. Tap Start walking when you’re ready.':'Access confirmed. Begin or reopen a regular trail, then tap Start walking.'],
    denied:['Location blocked','Chrome or your phone is blocking location. Check the site and phone permissions below, then try again.'],
    timeout:['No location returned','Chrome has not returned a location. If no prompt appeared, check the settings below. Otherwise move to open sky and retry.'],
    unavailable:['Location unavailable','Your phone could not provide a location. Turn on location services, check the settings below, and retry outside.'],
    insecure:['HTTPS needed','This page is not secure. Open the game with https:// so Chrome can ask for location.'],
    unsupported:['Location unavailable','This browser does not expose location here. Open the game directly in Chrome.'],
    policy:['Page blocks location','This page or its embedded browser blocks location. Open the game directly; an embedded page needs location access enabled by its host.'],
    hidden:['Return to the game','Keep the game visible, then tap Enable location again.']
  }[s]||['Ready to ask','Tap Enable location to ask your browser for GPS access.'];
  for(const panel of document.querySelectorAll('[data-location-panel]')){
    panel.hidden=Boolean(gps.active&&panel.closest('#view')&&['ready','granted'].includes(s));panel.dataset.locationState=s;panel.querySelector('[data-location-label]').textContent=copy[0];panel.querySelector('[data-location-message]').textContent=copy[1];
    const b=panel.querySelector('[data-action="enable-location"]');b.disabled=locationAccess.pending||['insecure','unsupported','policy'].includes(s);b.textContent=locationAccess.pending?'Waiting for location…':['granted','ready'].includes(s)?'Check location':['denied','timeout','unavailable'].includes(s)?'Try location again':'Enable location';
    const setup=panel.closest('.map-location-setup');if(setup){const error=['denied','timeout','unavailable','policy','insecure','unsupported'].includes(s);setup.hidden=(gps.active||['ready','granted'].includes(s))&&!error;if(error)setup.open=true;}const help=panel.querySelector('[data-location-help]');help.hidden=['prompt','granted','ready'].includes(s);if(['denied','timeout','unavailable','policy','insecure','unsupported'].includes(s))help.open=true;
  }
}
$('welcome-location').innerHTML=locationPanel();renderLocation();void locationAccess.refresh();
function clearToast(){clearTimeout(toastTimer);$('toast').hidden=true;}
function toast(message){clearTimeout(toastTimer);$('toast').textContent=message;$('toast').hidden=false;toastTimer=setTimeout(()=>$('toast').hidden=true,4800);}
function notifyDiscovery(found){
  lastDiscovery=Date.now();feedback();
  const label=found.category==='essence'?`${C.ELEMENTS[found.id].name} essence`:found.category==='fruit'?'Training fruit':found.category==='fragment'?`${C.GEAR[found.id].name} fragment`:C.ITEMS[found.id]?.name||(found.id==='charmMaterial'?'Charm material':'Trail supply');
  const id=`discovery:${state.run.id}:${state.run.discoveries}`;
  P.recordActivity(state,{id,kind:'discovery',title:label,amount:found.amount});
  discoveryQueue.push({...found,resourceId:found.id,id,kind:'discovery',combineKey:`${found.category}:${found.id}`,label});
  for(const [index,bonus]of(found.foragingBonuses||[]).entries()){
    const companion=state.collection[bonus.monkeyId],resource=bonus.category==='essence'?`${C.ELEMENTS[bonus.id]?.name} essence`:bonus.category==='fruit'?'Trail fruit':C.ITEMS[bonus.id]?.name||(bonus.id==='charmMaterial'?'Charm material':'Trail material'),bonusId=`${id}:forage:${index}`,bonusLabel=`${companion?name(companion):'Your monkey'} foraged ${resource}`;
    P.recordActivity(state,{id:bonusId,kind:'discovery',title:bonusLabel,amount:bonus.amount});
    discoveryQueue.push({...bonus,resourceId:bonus.id,id:bonusId,kind:'discovery',combineKey:`forage:${bonus.monkeyId}:${bonus.category}:${bonus.id}`,label:bonusLabel});
  }
  for(const [index,bonus]of(found.worldBonuses||[]).entries()){
    const resource=bonus.category==='essence'?`${C.ELEMENTS[bonus.id]?.name} essence`:C.ITEMS[bonus.id]?.name||'Trail supply',bonusId=`${id}:world:${index}`,bonusLabel=`${bonus.source||'Trail bonus'} · ${resource}`;
    P.recordActivity(state,{id:bonusId,kind:'discovery',title:bonusLabel,amount:bonus.amount});
    discoveryQueue.push({...bonus,resourceId:bonus.id,id:bonusId,kind:'discovery',combineKey:`world:${bonus.source}:${bonus.id}`,label:bonusLabel});
  }
  if(!discoveryTimer)showNextDiscovery();
}
function showNextDiscovery(){
  const popup=$('discovery-popup');
  const dialog=$('inspect-dialog');
  const upcoming=discoveryQueue.current||discoveryQueue.pending[0];
  if(dialog.open&&(dialog.classList.contains('presentation-dialog')||upcoming?.kind!=='discovery')){discoveryTimer=null;return;}
  if(['battle','replacement','befriend'].includes(state?.run.phase)){discoveryTimer=setTimeout(showNextDiscovery,600);return;}
  const found=discoveryQueue.current||discoveryQueue.next();
  if(!found){discoveryTimer=null;return;}
  const icon=found.category==='fragment'?'fragment':found.category==='fruit'?'fruit':found.resourceId;
  const artwork=found.kind!=='discovery'?'✦':found.category==='essence'?`<span style="color:${C.ELEMENTS[found.resourceId].color}">${C.ELEMENTS[found.resourceId].icon}</span>`:pickupIcon(icon);
  popup.innerHTML=`<span class="discovery-popup-icon" aria-hidden="true">${artwork}</span><span><small>${found.kind==='discovery'?'YOU FOUND':esc(found.kind.toUpperCase())}</small><strong>${esc(found.label)}${found.kind==='discovery'?` ×${found.amount}`:''}</strong></span>`;
  popup.hidden=false;popup.showPopover();
  discoveryTimer=setTimeout(()=>{popup.hidePopover();popup.hidden=true;discoveryQueue.finish();showNextDiscovery();},found.kind==='discovery'?2500:4000);
}
function observeMilestones(){
  if(!state)return;const presentation=P.normalizePresentation(state),u=state.run.ultra;
  const events=landProgress(state).unlocked.map(l=>({id:`region-unlocked:${l.id}`,kind:'unlock',label:`${l.name} is open`,detail:'Visit Regions to explore its habitats and adventure.'}));
  if(u&&!['claimed','battle'].includes(u.status))events.push({id:`ultra-arrival:${u.id}`,kind:'ultra',label:`${C.SPECIES[u.species]?.name||'An Ultra'} has arrived`,detail:'No countdown. Track it or choose the safe-route challenge.'});
  for(const e of events){if(presentation.activity.some(row=>row.id===e.id))continue;P.recordActivity(state,{...e,title:e.label,important:true});if(e.kind==='ultra'||state.run.distance>0){discoveryQueue.push(e);if(e.kind==='ultra')P.playMomentSound('ultra',prefs);}}
  if(!discoveryTimer&&discoveryQueue.entries().length)showNextDiscovery();
}
function showSavedReveal(moment){if(!moment)return;modal(P.renderSavedReveal(state,moment,{portrait}),'Adventure moment','presentation-dialog');if(moment.kind==='recruit'){$('dialog-content').querySelector('[data-action="close-dialog"]')?.setAttribute('data-reveal-id',moment.id);}P.playMomentSound(moment.kind==='recruit'&&C.SPECIES[moment.monkey.species]?.rarity==='ultra'?'ultra':moment.kind,prefs);}

function feedback(){if(prefs.vibration&&navigator.vibrate)navigator.vibrate(25);if(prefs.sound)try{const a=new (window.AudioContext||window.webkitAudioContext)(),o=a.createOscillator(),g=a.createGain();o.connect(g);g.connect(a.destination);o.frequency.value=660;g.gain.setValueAtTime(.035,a.currentTime);g.gain.exponentialRampToValueAtTime(.001,a.currentTime+.12);o.start();o.stop(a.currentTime+.13);o.onended=()=>a.close();}catch{}}
function saveStatus({text,kind},mode=state?.mode){$('save-status').textContent=P.saveFeedback({text,kind},mode);$('save-dot').className=`save-dot ${kind}`;$('cloud-restore').hidden=kind!=='conflict';}
function starters(){$('starters').innerHTML=STARTERS.map(id=>{const p=C.SPECIES[id];return `<button type="button" class="starter ${selected===id?'selected':''}" data-starter="${id}" aria-pressed="${selected===id}">${portrait({species:id,types:[],stage:0})}<span>${esc(p.name)}</span></button>`;}).join('');paintPortraits($('starters'));
  $('pt-host').innerHTML=portrait({species:selected,types:[],stage:0});
  paintPortraits($('pt-host'));
  $('starter-trait').textContent=`${C.SPECIES[selected].role||C.SPECIES[selected].title} · ${C.SPECIES[selected].trait}`;}
$('orchard-invitation').innerHTML=StoryUI.invitation();
starters();$('starters').addEventListener('click',e=>{const b=e.target.closest('[data-starter]');if(b){selected=b.dataset.starter;starters();$('starters').querySelector('.selected')?.focus({preventScroll:true});}});
function setWelcomeMode(mode){rememberedAccountRequest++;welcomeMode=mode;const creating=mode==='new';$('remembered-account').hidden=true;$('welcome-setup').hidden=false;$('starter-setup').hidden=!creating;$('welcome-setup-title').textContent=creating?'Choose your first companion':'Continue your adventure';document.querySelector('#save-form [value="create"]').hidden=!creating;document.querySelector('#save-form [value="open"]').hidden=creating;$('creature-password').autocomplete=creating?'new-password':'current-password';document.querySelectorAll('[data-action^="welcome-"]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.action===`welcome-${creating?'new':'continue'}`)));$('welcome-setup-title').focus({preventScroll:true});}
function loginBusy(value){busy=value;document.querySelectorAll('#save-form button,#practice-button,#import-button,#remembered-account button,.welcome-choices button').forEach(b=>b.disabled=value);}
async function refreshRememberedAccount(){
  const request=++rememberedAccountRequest;let account;
  try{account=await deviceAccount.load();}catch{account=null;}
  if(request!==rememberedAccountRequest)return;
  rememberedAccount=account;
  $('remembered-account').hidden=!rememberedAccount||!$('welcome-setup').hidden||!!state;
  $('remembered-account-name').textContent=rememberedAccount?.name||'';
  $('reopen-account').textContent=rememberedAccount?`Reopen ${rememberedAccount.name}`:'Reopen account';
}
void refreshRememberedAccount();
async function rememberOpenedAccount(nextVault,remember){
  if(nextVault.mode!=='gps')return;
  const request=++rememberedAccountRequest;
  try{const account=remember?await deviceAccount.remember(nextVault):(await deviceAccount.forget(),null);if(request===rememberedAccountRequest)rememberedAccount=account;}
  catch{toast(remember?'This browser could not remember the account. Use your save name and password next time.':'Quick access could not be removed. Use Forget account from the starting menu.');}
}
function clearNotifications(){clearTimeout(discoveryTimer);discoveryTimer=null;discoveryQueue.clear();const popup=$('discovery-popup');if(popup.matches(':popover-open'))popup.hidePopover();popup.hidden=true;}
async function showGame(next,nextVault){clearToast();training=Hall.hall();walking.stop();treadmillSteps=0;gpsInfo={reason:prefs.treadmillMode?'Treadmill mode · tap Start walking to count your steps.':'Paused · choose Start walking when ready.',mph:null,accuracy:null};clearNotifications();locationAccess.cancel();vault=nextVault;state=next;treadmillSteps=Math.max(0,Math.floor(Number(state.meta.walkSessions?.active?.treadmillSteps)||0));companionDetailOpen=false;detailReturn=null;forgeMix={};forgeBusy=false;forgeUnsaved=false;merchantPayment={};merchantBusy=false;merchantUnsaved=false;merchantLocation=null;gearPicker=null;equipRoster=null;forgeResultHidden=null;legacyBusy=false;tab=['walk','team','sanctuary','pack','social'].includes(next.meta.interface?.tab)?next.meta.interface.tab:'walk';if(['battle','replacement','befriend','camp','dead'].includes(next.run.phase))tab='walk';selectedId=next.collection[next.meta.interface?.selectedId]?.id||active().id;await radar.bind(vault);$('creature-password').value='';$('welcome').hidden=true;$('game').hidden=false;$('login-message').textContent='';$('mode-label').textContent=state.mode==='practice'?'PRACTICE · UNRANKED':'GPS · FOREGROUND ONLY';if(state.run.battle)state.run.battle.ready=false;render();const reveal=P.pendingReveal(state);if(reveal)showSavedReveal(reveal);void social.start();window.scrollTo(0,0);}
async function enter(name,password,options){loginBusy(true);const remember=$('remember-account').checked;$('login-message').textContent='Opening your encrypted sanctuary…';const nextVault=new Vault(msg=>saveStatus(msg,nextVault.mode));try{const next=await nextVault.open(name,password,options);await rememberOpenedAccount(nextVault,remember);await showGame(next,nextVault);}catch(error){$('login-message').textContent=error.message;}finally{loginBusy(false);}}
$('reopen-account').addEventListener('click',async()=>{
  if(busy)return;loginBusy(true);$('login-message').textContent='Reopening your remembered sanctuary…';
  try{const account=await deviceAccount.load();if(!account)throw Error('This account is no longer remembered. Continue with your save name and password.');const nextVault=new Vault(msg=>saveStatus(msg,nextVault.mode));await showGame(await nextVault.reopen(account),nextVault);}
  catch(error){if(rememberedAccount)$('creature-name').value=rememberedAccount.name;setWelcomeMode('continue');$('login-message').textContent=error.message;}
  finally{loginBusy(false);}
});
$('different-account').addEventListener('click',()=>{if(busy)return;$('creature-name').value='';$('creature-password').value='';$('login-message').textContent='';setWelcomeMode('continue');$('creature-name').focus();});
$('forget-account').addEventListener('click',async()=>{
  if(busy)return;loginBusy(true);rememberedAccountRequest++;
  try{await deviceAccount.forget();rememberedAccount=null;$('remembered-account').hidden=true;$('creature-name').value='';$('creature-password').value='';$('remember-account').checked=false;setWelcomeMode('continue');$('login-message').textContent='Account forgotten on this device. Your encrypted saves were kept.';}
  catch{$('login-message').textContent='This browser could not forget the account. Try again or clear site data in your browser.';}
  finally{loginBusy(false);}
});
$('save-form').addEventListener('submit',e=>{e.preventDefault();if(!busy)void enter($('creature-name').value,$('creature-password').value,{create:e.submitter?.value!=='open',species:selected,mode:'gps'});});
$('practice-button').addEventListener('click',async()=>{if(busy)return;loginBusy(true);$('login-message').textContent='Opening the separate practice sanctuary…';const v=new Vault(msg=>saveStatus(msg,'practice')),name='Trail Practice',password='practice-only-not-ranked';try{let s;try{s=await v.open(name,password,{mode:'practice'});}catch(e){if(!e.message.startsWith('No save found'))throw e;s=await v.open(name,password,{create:true,species:selected,mode:'practice'});}await showGame(s,v);}catch(e){$('login-message').textContent=e.message;}finally{loginBusy(false);}});
$('import-button').addEventListener('click',()=>{if(!busy)$('backup-file').click();});
$('backup-file').addEventListener('change',async e=>{const file=e.target.files[0];if(!file||busy)return;const name=$('creature-name').value,password=$('creature-password').value;if(!name.trim()||!password){$('login-message').textContent='Enter the backup creature name and password first.';e.target.value='';return;}if(file.size>1100000){$('login-message').textContent='Backup file is too large.';e.target.value='';return;}if(!confirm('Restore this encrypted backup on this device? Existing device progress will be kept as a recovery copy.')){e.target.value='';return;}loginBusy(true);try{const mode=await importBackup(name,password,await file.text());await enter(name,password,{mode});}catch(error){$('login-message').textContent=error.message;}finally{e.target.value='';loginBusy(false);}});
function pause(message='Paused · choose Start walking to resume.'){if(state?.run)delete state.run.pace;walking.stop();animation='idle';gpsInfo={reason:message,mph:null,accuracy:null};renderGPS();if(state&&vault)void checkpoint(true);}
async function checkpoint(urgent=false){if(!state||!vault)return;lastCheckpoint=Date.now();state.meta.interface={tab,selectedId,companionSection};try{await vault.checkpoint(state,urgent);return true;}catch(e){saveStatus({text:e.message,kind:'error'});return false;}}
function chip(type){const e=C.ELEMENTS[type];return e?`<span class="type-chip" style="--element:${e.color}">${crest(type,'pt-type-mark')} ${esc(e.name)}</span>`:'';}
function chips(p){return p.types?.length?p.types.map(chip).join(''):'<span class="type-chip adaptable">◇ Adaptable</span>';}
function bar(value,max,label,kind=''){const n=Math.max(0,Number(value)||0),m=Math.max(1,Number(max)||1);return `<div class="meter-label"><span>${esc(label)}</span><span>${Math.round(n)} / ${Math.round(m)}</span></div><div class="meter ${kind}" role="progressbar" aria-label="${esc(label)}" aria-valuenow="${Math.round(n)}" aria-valuemin="0" aria-valuemax="${Math.round(m)}"><i style="width:${C.clamp(n/m*100,0,100)}%"></i></div>`;}
function miniHealth(p){return `<div class="mini-health"><i style="width:${C.clamp(p.hp/pstats(p).hp*100,0,100)}%"></i></div>`;}
function journal(){return `<button type="button" class="wide adventure-journal-open" data-action="adventure-journal">Open adventure journal</button><details class="panel journal"><summary>Trail journal <span>${state.log.length} recent moments</span></summary><ol class="log">${[...state.log].reverse().map(t=>`<li>${esc(t)}</li>`).join('')}</ol></details>`;}
function uiIcon(id){const paths={leaf:'<path d="M4 20Q1 4 21 3Q22 20 4 20ZM4 20 16 8M10 14V9m0 5h5"/>',rival:'<path d="m5 3 16 18M19 3 3 19M3 15l6 6m6-18 6 6M3 3l5 1-4 4-1-5Zm18 18-5-1 4-4 1 5Z"/>',camp:'<path d="m3 18 9-15 9 15H3ZM12 3v15m-4 3 8-3m-8 0 8 3"/>',arrow:'<path d="M5 12h14m-5-5 5 5-5 5"/>',play:'<path d="m9 5 10 7-10 7V5Z"/>',pack:'<path d="M8 7V5a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2M5 7h14l1 14H4L5 7ZM5 8v4l7 3 7-3V8"/>'};return `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[id]||paths.leaf}</svg>`;}
function practiceControls(){
  return `<div class="map-practice"><span>Practice walk<small>15 m per step</small></span><div class="map-step-buttons">${[['N','↑','north'],['W','←','west'],['S','↓','south'],['E','→','east']].map(([id,arrow,label])=>`<button type="button" data-action="map-step" data-id="${id}" aria-label="Walk ${label} in practice"><b>${arrow}</b><small>${id}</small></button>`).join('')}</div></div><details class="practice-tools" ${practiceExpanded?'open':''}><summary>${uiIcon('play')}<strong>More practice options</strong><span>＋</span></summary><div class="direction-buttons">${Object.entries(C.DIRECTIONS).map(([d,t])=>`<button data-action="practice-step" data-id="${d}"><b>${d}</b><span>${C.ELEMENTS[t].name}</span><small>+250 ft</small></button>`).join('')}</div><p>Separate practice save · no GPS or ranked progress</p><button class="text-button practice-gps-link" data-action="gps-setup">Set up a GPS trail →</button></details>`;
}
function compactLocationPanel(){
  const error=['denied','timeout','unavailable','insecure','unsupported','policy'].includes(locationAccess.status);
  const hidden=(gps.active||['ready','granted'].includes(locationAccess.status))&&!error;
  return `<details class="map-location-setup" ${error?'open':''} ${hidden?'hidden':''}><summary>Location setup & help</summary>${locationPanel()}</details>`;
}

function walkingBonuses(){const b=state.run.bonuses;return `<div class="active-bonuses">${[b.ribbon>0?`Trail Ribbon · ${feet(b.ribbon)} ft left`:'',b.scent>0?`Treasure Scent · ${b.scent} discoveries`:'',b.feather?'Scout Feather · next sighting':'',b.campSeed?'Campfire Seed · next camp':''].filter(Boolean).map(t=>`<span>${esc(t)}</span>`).join('')}</div>`;}
function upgradeReadiness(id){return social.locked?{train:false,evolve:false}:CompanionActions.upgradeReadiness(state,id);}
function upgradeBadges(info){return `${info.train?'<span class="upgrade-ready-badge training-ready">↑ Level up ready</span>':''}${info.evolve?'<span class="upgrade-ready-badge evolution-ready">✦ Evolution ready</span>':''}`;}
function upgradeClasses(info){return `${info.train?'is-training-ready ':''}${info.evolve?'is-evolution-ready':''}`;}
function fillButton(p){
  if(!canPrepare()||forgeUnsaved)return '';
  const plan=suggestions(state,p.id);
  if(!plan.length)return '';
  const gain=plan.reduce((sum,i)=>sum+i.gain,0);
  const items=plan.map(i=>C.GEAR[i.itemId].name).join(', ');
  return `<button type="button" class="pt-fill" data-action="gear-fill" data-id="${esc(p.id)}">
    ${enamel('shield','pt-small')}<span>Fill ${plan.length} empty ${plan.length===1?'slot':'slots'}<small>${esc(items)}</small></span>
    <b>+${gain} power</b></button>`;
}
function openCompanionActions(id){
  const p=state.collection[id];if(!p)return;selectedId=id;const action=CompanionActions.companionAction(state,id),ready=upgradeReadiness(id),copies=collection().filter(x=>x.species===p.species);
  modal(`<section class="companion-action-sheet ${upgradeClasses(ready)}" data-upgrade-monkey="${esc(id)}"><div class="quick-companion-heading">${habitatCard(p,p.hp<=0?'knockout':'idle')}<div><span class="eyebrow">${action.inLineup?'IN YOUR LINEUP':'IN YOUR SANCTUARY'}</span><h2>${esc(name(p))}</h2><small>Lv ${p.level} · ${Math.round(p.hp)} / ${pstats(p).hp} HP</small></div></div><div class="upgrade-statuses">${upgradeBadges(ready)}</div>${copies.length>1?`<label for="companion-action-individual">Choose individual<select id="companion-action-individual">${copies.map(x=>`<option value="${esc(x.id)}" ${x.id===id?'selected':''}>${esc(name(x))} · Lv ${x.level}${state.run.party.includes(x.id)?' · In lineup':''}</option>`).join('')}</select></label>`:''}<h3 class="quick-equipment-heading">Equipment</h3>${EquipmentUI.renderCompactSlots(state,p)}${fillButton(p)}${WorkshopUI.relicSlot(state,p)}${Studio.galleryButton(p)}<div class="companion-quick-actions"><button type="button" class="primary" data-action="${action.inLineup?'companion-swap':'companion-add'}" data-id="${esc(id)}" ${action.allowed?'':'disabled'}><strong>${action.label}</strong><small>${action.inLineup?'Replace this lineup slot':action.full?'Choose who this monkey replaces':'Use an empty lineup slot'}</small></button><button type="button" data-action="companion-details" data-id="${esc(id)}"><strong>Details</strong><small>Upgrades, abilities, evolution & equipment</small></button><button type="button" class="active-monkey-action" data-action="active-monkey" data-id="${esc(id)}" aria-pressed="${C.activeExplorer(state)?.id===id}" ${action.inLineup&&canPrepare()&&p.hp>0?'':'disabled'}><strong>${C.activeExplorer(state)?.id===id?'◉ Active monkey':'◉ Make active monkey'}</strong><small>${!action.inLineup?'Add to your lineup first':p.hp<=0?'Revive before leading a walk':'Map companion, foraging & rare scouting'}</small></button></div>${ExplorationUI.explorationDetails(state,p)}${action.reason?`<p class="fine">${esc(action.reason)}</p>`:''}${!action.inLineup&&(ready.train||ready.evolve)?'<p class="fine">Upgrade requirements are met. Add this companion to your lineup to train or evolve.</p>':''}</section>`,'Monkey actions','companion-actions-dialog');
}
function openReplacementPicker(outgoingId){
  const outgoing=state.collection[outgoingId],permission=CompanionActions.lineupPermission(state);if(!permission.allowed)throw Error(permission.reason);
  if(!outgoing||!state.run.party.includes(outgoingId))throw Error('Choose a current lineup companion.');
  const candidates=collection().filter(p=>!state.run.party.includes(p.id));
  modal(`<span class="eyebrow">SWAP LINEUP SLOT</span><h2>Replace ${esc(name(outgoing))}</h2><p class="fine">Choose a Sanctuary companion. Health, energy and equipment stay with each individual.</p><div class="switch-list">${candidates.map(p=>`<button type="button" data-action="lineup-replace" data-id="${esc(p.id)}" data-outgoing="${esc(outgoingId)}" ${CompanionActions.lineupChoice(state,p.id,outgoingId).allowed?'':'disabled'}>${portrait(p,{state:p.hp>0?'idle':'knockout'})}<span><strong>${esc(name(p))}</strong><small>Lv ${p.level} · ${Math.round(p.hp)} HP${p.hp>0?'':' · Knocked out · Walk to revive'}${CompanionActions.lineupChoice(state,p.id,outgoingId).allowed?'':' · Keep one conscious monkey'}</small></span><b>Choose →</b></button>`).join('')||'<p>No other collected companions are available yet.</p>'}</div>`,'Swap companion');
}
function openLineupSlotPicker(incomingId){
  const p=state.collection[incomingId],permission=CompanionActions.lineupPermission(state);if(!permission.allowed)throw Error(permission.reason);
  if(!p||state.run.party.includes(incomingId))throw Error('Choose a Sanctuary companion outside the lineup.');
  modal(`<span class="eyebrow">ADD TO LINEUP</span><h2>Make room for ${esc(name(p))}</h2><p class="fine">Your lineup holds three monkeys and must include at least one conscious monkey. Knocked-out monkeys can walk to revive.</p><div class="switch-list">${team().map(outgoing=>`<button type="button" data-action="lineup-replace" data-id="${esc(incomingId)}" data-outgoing="${esc(outgoing.id)}" ${CompanionActions.lineupChoice(state,incomingId,outgoing.id).allowed?'':'disabled'}>${portrait(outgoing,{state:outgoing.hp>0?'idle':'knockout'})}<span><strong>Replace ${esc(name(outgoing))}</strong><small>Lv ${outgoing.level} · ${Math.round(outgoing.hp)} HP${CompanionActions.lineupChoice(state,incomingId,outgoing.id).allowed?'':' · Keep one conscious monkey'}</small></span><b>Choose →</b></button>`).join('')}</div>`,'Choose lineup slot');
}
function refreshUpgradeIndicators(){
  if(!state)return;
  for(const el of document.querySelectorAll('[data-upgrade-monkey]')){const info=upgradeReadiness(el.dataset.upgradeMonkey);el.classList.toggle('is-training-ready',info.train);el.classList.toggle('is-evolution-ready',info.evolve);const badges=el.querySelector(':scope > .upgrade-statuses');if(badges)badges.innerHTML=upgradeBadges(info);}
}
function revivalProgress(p){
  const target=C.CONFIG.walkingRevival.feet,meters=Math.max(0,Number(p.reviveWalkMeters)||0),walked=Math.min(target,Math.floor(meters/C.FEET+1e-6));
  return `<span class="revive-progress" data-revive-progress role="progressbar" aria-label="Walking revival for ${esc(name(p))}" aria-valuemin="0" aria-valuemax="${target}" aria-valuenow="${walked}" aria-valuetext="${walked.toLocaleString()} of ${target.toLocaleString()} feet walked to revive"><span class="revive-progress-text">${walked.toLocaleString()} / ${target.toLocaleString()} ft</span><span class="revive-progress-track"><i style="width:${Math.min(100,meters/(target*C.FEET)*100)}%"></i></span></span>`;
}
function revivalLabel(p){const target=C.CONFIG.walkingRevival.feet,walked=Math.min(target,Math.floor(Math.max(0,Number(p.reviveWalkMeters)||0)/C.FEET+1e-6));return `${name(p)}, knocked out. ${walked.toLocaleString()} of ${target.toLocaleString()} feet walked to revive.`;}
function habitatCard(p,pose='idle',label=name(p)){
  const n=(C.SPECIES[p.species]?.number||1)-1;
  const natural=p.types?.[0];
  const frame=n<6?n:({leaf:3,water:4,ice:3,fire:1,storm:1,earth:2,shadow:0,light:1})[natural]??n%6;
  return `<span class="pt-card" data-frame="${frame}">${PairUI.traveling(state,p,{state:pose})}<span class="pt-name" title="${esc(label)}">${esc(label)}</span></span>`;
}
function teamSlot(p,action,showPower){return `<button ${p.hp<=0?`aria-label="${esc(revivalLabel(p))}"`:''} class="team-slot ${ExplorationUI.explorationRosterClass(p)} ${p.id===C.activeExplorer(state)?.id?'exploration-active':''} ${p.id===state.run.activeId?'active':''} ${p.hp<=0?'knocked-out':''} ${upgradeClasses(upgradeReadiness(p.id))}" data-action="${action}" data-id="${esc(p.id)}" data-upgrade-monkey="${esc(p.id)}">${p.hp<=0?`<span class="revive-portrait">${habitatCard(p,'knockout')}${revivalProgress(p)}</span>`:habitatCard(p)}<strong class="pt-visually-hidden">${esc(name(p))}</strong>${ExplorationUI.explorationBadge(p,{selected:p.id===C.activeExplorer(state)?.id})}${miniHealth(p)}<small>${p.hp<=0?'Walk to revive':`Lv ${p.level} · ${Math.round(p.hp)} HP`}</small><span class="upgrade-statuses">${upgradeBadges(upgradeReadiness(p.id))}</span>${showPower?`<span class="team-power-badge" data-monkey-power="${powerOf(p)}">${powerCount(powerOf(p))} power</span>`:''}<span class="slot-elements">${(p.types||[]).map(t=>`<span style="color:${C.ELEMENTS[t].color}">${C.ELEMENTS[t].icon}</span>`).join('')||'◇'}</span></button>`;}
function teamStrip(action='monkey-actions',showPower=false){const members=team();return `<div class="team-strip">${Array.from({length:3},(_,i)=>{const p=members[i];return p?teamSlot(p,action,showPower):`<button class="team-slot empty" data-action="lineup-open-sanctuary" aria-label="Team slot ${i+1} empty"><span class="pt-empty-slot">＋</span><strong>Slot ${i+1}</strong><small>Recruit a companion</small></button>`;}).join('')}</div>`;}
function refreshLineupRecovery(){
  if(!state)return;
  for(const slot of document.querySelectorAll('.team-slot[data-upgrade-monkey]')){
    const p=team().find(member=>member.id===slot.dataset.id);
    if(!p)continue;
    if(p.hp>0&&slot.classList.contains('knocked-out')){
      const focused=document.activeElement===slot,template=document.createElement('template');
      template.innerHTML=teamSlot(p,slot.dataset.action,!!slot.querySelector('[data-monkey-power]'));
      const replacement=template.content.firstElementChild;slot.replaceWith(replacement);
      hydrateHostedPortraits(replacement,{reducedMotion:prefs.reducedMotion||prefs.battery});
      if(focused)replacement.focus({preventScroll:true});
    }else if(p.hp<=0){
      const progress=slot.querySelector('[data-revive-progress]');
      if(progress){progress.outerHTML=revivalProgress(p);slot.setAttribute('aria-label',revivalLabel(p));}
    }
  }
}
function radarView(){
  const u=state.run.ultra,rv=radar.view(state)||{},bearing=Number(rv.bearing??u?.bearing??0),dist=Number(rv.distance??u?.challengeRemaining??0),ring=Math.min(92,Math.max(29,dist/(600*C.FEET)*92)),x=140+Math.sin(bearing*Math.PI/180)*ring,y=140-Math.cos(bearing*Math.PI/180)*ring,showing=u&&!['claimed','battle'].includes(u.status);
  const ticks=Array.from({length:32},(_,i)=>`<path d="M140 31v${i%4===0?6:3}" transform="rotate(${i*11.25} 140 140)"/>`).join('');
  return `<div class="radar-wrap"><div class="radar" role="img" aria-label="Encounter radar. North Leaf, east Storm, south Fire, west Water. Rings are not roads."><svg class="radar-grid" viewBox="0 0 280 280" aria-hidden="true"><defs><radialGradient id="radar-paper"><stop stop-color="#f9f6e9"/><stop offset="1" stop-color="#e7ead5"/></radialGradient><pattern id="radar-dots" width="10" height="10" patternUnits="userSpaceOnUse"><circle cx="1" cy="1" r=".55" fill="#668277" opacity=".22"/></pattern></defs><circle cx="140" cy="140" r="109" fill="url(#radar-paper)" stroke="#9cad92" stroke-width=".7"/><circle cx="140" cy="140" r="105" fill="url(#radar-dots)"/><g fill="none" stroke="#a9b89b" stroke-width=".7"><circle cx="140" cy="140" r="35"/><circle cx="140" cy="140" r="69"/><circle cx="140" cy="140" r="101"/><path d="M140 39v202M39 140h202" stroke-dasharray="2 6"/></g><g stroke="#6f8b76" stroke-width="1">${ticks}</g><g fill="#6d8677" font-size="8" font-family="Arial,sans-serif"><text x="169" y="127">200 ft</text><text x="193" y="101">400 ft</text><text x="213" y="77">600 ft</text></g><path d="m140 43-3 8h6Z" fill="#c28a35"/>${showing?`<g transform="translate(${x},${y})"><circle r="15" fill="#edd28d" stroke="#a87629"/><path d="M0-8 2-2 8 0 2 2 0 8-2 2-8 0-2-2Z" fill="#705225"/></g>`:''}</svg><span class="radar-bearing north"><b>N</b>Leaf</span><span class="radar-bearing east"><b>E</b>Storm</span><span class="radar-bearing south"><b>S</b>Fire</span><span class="radar-bearing west"><b>W</b>Water</span><div class="player-marker">${portrait(active(),{state:trackingActive()?animation:'idle'})}</div></div><span class="radar-caption">ENCOUNTER RADAR <i></i> YOUR ROUTE, YOUR CHOICE</span></div>`;
}
const landDistance=n=>n<1000?`${Math.ceil(Math.max(0,n))} m`:`${(n/1000).toLocaleString(undefined,{maximumFractionDigits:2})} km`;
function smallCompass(heading=0){
  const u=state.run.ultra,rv=radar.view(state),sighting=u&&!['claimed','battle'].includes(u.status),bearing=Number(rv?.bearing??u?.bearing??0)*Math.PI/180;
  const facing=['North','Northeast','East','Southeast','South','Southwest','West','Northwest'][Math.round(heading/45)%8];
  return `<button type="button" class="map-compass" data-action="compass" aria-label="Open encounter compass. Facing ${facing}${sighting?'. Ultra sighting nearby':''}"><svg viewBox="0 0 100 100" aria-hidden="true"><circle cx="50" cy="50" r="47" fill="#fffbe9" stroke="#c4c9a4"/><circle cx="50" cy="50" r="31" fill="none" stroke="#c4c9a4" stroke-dasharray="2 4"/><path d="M50 24v52M24 50h52" stroke="#b5c1a1"/><g fill="#476851" font-family="system-ui,sans-serif" font-size="12" font-weight="700" text-anchor="middle"><text x="50" y="18" fill="#a47736">N</text><text x="88" y="54">E</text><text x="50" y="92">S</text><text x="13" y="54">W</text></g><g transform="rotate(${heading} 50 50)"><path d="m50 29 9 27-9-4-9 4Z" fill="#ae813e"/><path d="m50 71-9-15 9 4 9-4Z" fill="#91a384"/></g><circle cx="50" cy="50" r="4" fill="#355c46"/>${sighting?`<circle cx="${50+Math.sin(bearing)*32}" cy="${50-Math.cos(bearing)*32}" r="5" fill="#e9c76f" stroke="#80622c"/>`:''}</svg></button>`;
}
function landscape(afterMap=''){
  const p=landProgress(state),land=p.active,heading=p.heading||0,percent=p.next?C.clamp(p.totalDistance/p.next.unlock*100,0,100):100;
  const pose=trackingActive()||state.mode==='practice'?animation:'idle';
  const journey=journeyView(state,land.id),path=onPath();
  if(path&&journey.within>=.72&&!prefs.battery&&!document.hidden){
    const next=nextPainting(journey);
    if(next[0]!==journey.painting[0])warmScenery(next[0]);
  }
  const hero=C.activeExplorer(state)||active(),facing=path?'north':headingSide(heading);
  const avatar=`<div class="land-traveler" data-monkey-id="${esc(hero.id)}" data-facing="${facing}" data-pose="${pose}">${PairUI.traveling(state,hero,{state:pose})}<span class="traveler-shadow"></span></div>`;
  return `<section class="landscape terrain-exploration pt-field" data-field="${path?'path':'map'}" aria-label="${esc(land.name)} ${path?'painted path':'exploration map'}">
    <div class="land-heading"><div><span class="eyebrow">${state.mode==='practice'?'PRACTICE · ':''}${path?'PEDOMETER':'GPS MAP'}</span><h2>${esc(land.name)}</h2></div>${state.mode==='practice'?`<button class="pt-view-toggle" data-action="practice-view" title="Preview the other walking view">${enamel(path?'map':'boot','pt-small')}${path?'GPS map':'Path'}</button>`:''}<button type="button" class="land-world-button" data-action="lands" aria-label="Select region">${enamel('map','pt-small')}<span>Regions<b>${p.unlocked.length} / ${LANDS.length}</b></span></button></div>
    <div class="land-scene exploration-map ${pose==='walk'?'is-walking':''}" data-region="${land.id}" style="--land-color:${land.color}">
      ${path?pathScene(state,journey,p,avatar):`${terrainMap(land.id,{uid:'main-map',position:p.position,trail:p.region.trail,heading,zoom:mapZoom,painted:true})}${WorldUI.specialMapMarkersUI(state,{zoom:mapZoom})}<div data-adventure-atmosphere>${AdventureUI.renderEventAtmosphere(state)}</div>
      <div class="map-avatar-direction" style="--heading:${heading}deg"><svg viewBox="0 0 50 50" aria-hidden="true"><path d="m25 2 7 13-7-3-7 3Z" fill="#f8df88" stroke="#496448" stroke-width="1.5"/></svg></div>
      ${avatar}${atmosphere(journey)}
      ${DeepUI.mapLandmarks(state)}${smallCompass(heading)}
      <div class="map-zoom"><button type="button" data-action="map-zoom" data-id="in" aria-label="Zoom in on terrain" ${mapZoom>=1.5?'disabled':''}>+</button><button type="button" data-action="map-zoom" data-id="out" aria-label="Zoom out on terrain" ${mapZoom<=.75?'disabled':''}>−</button></div>
      <span class="map-location" aria-label="Virtual map position">${Math.round(Math.abs(p.position.east))} m ${p.position.east<0?'W':'E'} · ${Math.round(Math.abs(p.position.north))} m ${p.position.north<0?'S':'N'}</span>`}
    </div>
    <div class="pt-quest-dock">${goalStrip(journey)}${StoryUI.mailLink(journey.mail,'walk')}${QuestUI.quickBoard(state)}</div>${afterMap}${WorkshopUI.pinnedStrip(state)}${ExplorationUI.activeMonkeySummary(state,{portrait})}
    <div class="map-progress"><span>${p.next?`<b>${landDistance(p.remaining)}</b> to ${esc(p.next.name)}`:'<b>All lands unlocked</b>'}</span><small>${landDistance(p.totalDistance)} ${state.mode==='practice'?'practice':'total'}</small><div class="land-progress" role="progressbar" aria-label="${p.next?`Progress toward ${esc(p.next.name)}`:'All lands unlocked'}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.round(percent)}"><i style="width:${percent}%"></i></div></div>
  </section>`;
}

function challengeRewardText(reward={}){
  return [reward.fruit?`${reward.fruit} fruit`:'',...Object.entries(reward.items||{}).filter(([,amount])=>amount>0).map(([id,amount])=>`${amount} ${C.ITEMS[id]?.name||id}`),...Object.entries(reward.essence||{}).map(([id,amount])=>`${amount} ${C.ELEMENTS[id]?.name||id} essence`),...(reward.gear||[]).map(id=>`Rare ${C.GEAR[id]?.name||id}`),reward.cosmetic?'Permanent regional keepsake':''].filter(Boolean).join(' · ');
}
function challengeProgress(row){
  const progress=row.unit==='m'?`${landDistance(row.current)} / ${landDistance(row.goal)}`:`${Math.floor(row.current)} / ${row.goal} ${row.unit}`;
  return `<span class="challenge-count"><strong>${progress}</strong><small>${row.claimed?'Reward claimed':row.complete?'Complete · reward ready':`${Math.floor(row.percent)}% complete`}</small></span><span class="challenge-meter" role="progressbar" aria-label="${esc(row.title)} progress" aria-valuemin="0" aria-valuemax="${row.goal}" aria-valuenow="${Math.min(row.current,row.goal)}"><i style="width:${C.clamp(row.percent,0,100)}%"></i></span>`;
}
function trackedChallengePanel(){
  const row=trackedChallenge(state),p=landProgress(state),land=LANDS.find(l=>l.id===(row?.landId||p.activeId));
  if(!row)return `<div class="tracked-region-challenge is-empty"><div><strong>Find your next regional goal</strong><small>Explore, win battles and discover supplies for extra rewards.</small></div><button type="button" data-action="challenge-open" data-id="${p.activeId}">Challenges →</button></div>`;
  return `<div class="tracked-region-challenge ${row.complete?'is-complete':''}" data-challenge-id="${row.id}"><div class="tracked-challenge-title"><span><small>TRACKED · ${esc(land?.name||'Regional challenge')}</small><strong>${esc(row.title)}</strong></span><button type="button" data-action="challenge-open" data-id="${row.landId}">${row.complete?'Claim →':'View →'}</button></div><div class="challenge-progress-host">${challengeProgress(row)}</div></div>`;
}
function refreshChallengeProgress(){
  if(!state)return;
  const nodes=[...document.querySelectorAll('[data-challenge-id]')],unlocks=[...document.querySelectorAll('[data-region-unlock-progress]')];
  if(!nodes.length&&!unlocks.length)return;
  const visibleLands=[...new Set(nodes.map(el=>challengeLandForId.get(el.dataset.challengeId)).filter(Boolean))],rows=visibleLands.flatMap(id=>regionChallenges(state,id)),byId=new Map(rows.map(row=>[row.id,row]));
  for(const el of nodes){
    if(el.closest('.pt-board'))continue;
    const row=byId.get(el.dataset.challengeId);if(!row)continue;
    const host=el.querySelector('.challenge-progress-host');if(host)host.innerHTML=challengeProgress(row);
    el.classList.toggle('is-complete',row.complete);el.classList.toggle('is-claimed',row.claimed);
    const claim=el.querySelector('[data-action="challenge-claim"]');if(claim){claim.disabled=!row.unlocked||!row.complete||row.claimed||!['trail','camp'].includes(state.run.phase);claim.textContent=row.claimed?'Claimed':row.complete?'Claim reward':'Goal in progress';}
    const track=el.querySelector('[data-action="challenge-track"]');if(track){track.disabled=!row.unlocked||row.claimed;track.setAttribute('aria-pressed',String(row.tracked));track.textContent=row.tracked?'Tracking · stop':'Track goal';}
    const open=el.querySelector('[data-action="challenge-open"]');if(open)open.textContent=row.complete?'Claim →':'View →';
  }
  for(const el of document.querySelectorAll('[data-region-challenge-count]')){const local=rows.filter(row=>row.landId===el.dataset.regionChallengeCount);el.textContent=`${local.filter(row=>row.claimed).length} / ${local.length} claimed`;}
  const progress=landProgress(state);
  for(const el of unlocks){const land=LANDS.find(land=>land.id===el.dataset.regionUnlockProgress),unlocked=progress.unlocked.some(known=>known.id===land?.id);if(!land)continue;el.innerHTML=regionUnlockProgress(land,progress,unlocked);}
}
function regionUnlockProgress(land,progress,unlocked){
  const percent=unlocked?100:C.clamp(progress.totalDistance/Math.max(1,land.unlock)*100,0,100);
  return `<span class="challenge-count"><strong>${unlocked?'Region unlocked':`${landDistance(progress.totalDistance)} / ${landDistance(land.unlock)}`}</strong><small>${Math.floor(percent)}%</small></span><span class="challenge-meter" role="progressbar" aria-label="Unlock ${esc(land.name)}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.floor(percent)}"><i style="width:${percent}%"></i></span>`;
}
$('inspect-dialog').addEventListener('scroll',e=>{
  const d=e.currentTarget;
  if(d.matches('.pt-board-dialog,.pt-chronicle-dialog'))d.classList.toggle('is-scrolled',d.scrollTop>75);
},{passive:true});
let boardView=null,storyView=null;
function displayStory(key=null,{confirm,fromBook=false,volume=null}={}){
  const dialog=$('inspect-dialog'),library=key===null;
  const fresh=!storyView||!dialog.open||!dialog.classList.contains('pt-chronicle-dialog');
  if(fresh){
    storyView={back:dialog.classList.contains('pt-board-dialog')&&boardView?{...boardView}:null};
  }
  const grants=storyView.back?.receipts||[];
  const paid=grants.some(r=>Chronicle.chapterForReceipt(r.key)===key);
  const receipt=paid?grants.length+' reward'+(grants.length===1?'':'s')+' collected · '+QuestUI.receiptSummary(grants):'';
  const html=library?StoryUI.library(state):StoryUI.reader(state,key,{confirm,fromBook,receipt});
  Object.assign(storyView,{key,confirm,fromBook});
  modal(html,library?'Story journal':Chronicle.scene(state,key).title,'pt-chronicle-dialog');
  const focus=dialog.querySelector('.pt-saga-answer[tabindex]')||dialog.querySelector('h2');
  dialog.scrollTop=0;
  focus?.focus({preventScroll:true});
  if(library&&volume!==null){
    const row=dialog.querySelector(`[data-volume="${volume}"]`);
    if(row){row.open=true;row.querySelector('summary')?.focus({preventScroll:true});row.scrollIntoView({block:'center'});}
  }else if(focus?.classList.contains('pt-saga-answer'))focus.scrollIntoView({block:'center'});
}
function leaveStory(){
  const item=storyView;
  if(item?.fromBook&&item.key!==null){
    displayStory(null,{volume:item.key>=0?Math.floor(item.key/7):null});return;
  }
  if(item?.back){
    const {id,section,receipts}=item.back;
    showQuestBoard(id,section,{receipts});
  }else closeModal();
  storyView=null;
}
function afterChapterClaim(grants){
  if(trackingActive()||state.meta.chronicle?.quiet)return;
  const key=grants.map(g=>Chronicle.chapterForReceipt(g.key)).find(n=>n!==null);
  if(key!==undefined)displayStory(key);
}
async function storyAction(b,a,id){
  const dialog=$('inspect-dialog');
  const active=dialog.open&&dialog.classList.contains('pt-chronicle-dialog');
  if(a==='story-post'){
    const i=Number(id),letter=Chronicle.readLetter(state,i);
    const board=dialog.open&&dialog.classList.contains('pt-board-dialog')&&boardView;
    storyView={key:Chronicle.pageKey(i,Chronicle.CHOICE),fromBook:active&&(storyView?.key===null||storyView?.fromBook),
      back:board?{...board}:active?storyView?.back:null};
    modal(StoryUI.letter(letter),'Letter from '+letter.sender,'pt-chronicle-dialog');
    dialog.scrollTop=0;
    dialog.querySelector('h2')?.focus({preventScroll:true});
    $('view').querySelector('.pt-letter-entry[data-id="'+i+'"]')?.remove();
    await checkpoint(true);
    return;
  }
  if(a==='story-book'){
    const back=active&&storyView?.key>=0?Math.floor(storyView.key/7):null;
    displayStory(null,{volume:back});return;
  }
  const key=Number(id);
  if(a==='story-open'){
    const fromBook=active&&(storyView?.key===null||storyView?.fromBook);
    displayStory(key,{fromBook});return;
  }
  if(!active||!storyView)return;
  if(a==='story-tasks'){openLands(id);return;}
  if(a==='story-later'){leaveStory();return;}
  if(a==='story-quiet'){
    Chronicle.setQuiet(state,!state.meta.chronicle?.quiet);
    b.setAttribute('aria-pressed',String(!state.meta.chronicle.quiet));
    b.querySelector('b').textContent=state.meta.chronicle.quiet?'Off':'On';
    await checkpoint(true);return;
  }
  if(key!==storyView.key)return;
  const {fromBook}=storyView;
  if(a==='story-decide'){
    displayStory(key,{confirm:Number(b.dataset.value),fromBook});
  }else if(a==='story-confirm'){
    const choice=Number(b.dataset.value);
    if(choice!==storyView.confirm)return;
    const page=Chronicle.decide(state,key,choice);
    P.recordActivity(state,{id:'chronicle:'+key,kind:'message',title:page.title,detail:page.options[choice][0],important:true});
    displayStory(key,{fromBook});
    dialog.querySelector('.pt-saga-answer')?.scrollIntoView({block:'center'});
    await checkpoint(true);
  }else if(a==='story-done'){
    Chronicle.markRead(state,key);
    if(b.dataset.next!=='')displayStory(Number(b.dataset.next),{fromBook});
    else leaveStory();
    await checkpoint(true);
  }
}

function showQuestBoard(id=state.world.activeLand,section='quests',{stay=false,receipts=[]}={}){
  const model=Quest.questBoard(state,id);
  if(!model.open){openLands(id);return;}
  landPreviewId=id;
  const dialog=$('inspect-dialog'),content=$('dialog-content');
  const current=stay&&dialog.open&&dialog.classList.contains('pt-board-dialog');
  const scroll=current?dialog.scrollTop:0,open=current?[...content.querySelectorAll('details[open]')].map(d=>d.dataset.rowDetail):[];
  const focus=current?document.activeElement?.dataset:null;
  boardView={id,section,keys:model.ready.map(t=>t.key),distance:state.run.distance,phase:state.run.phase,receipts};
  modal(QuestUI.boardRoom(state,model,section,receipts,landArt(id,{uid:'preview-land'})),model.land.name+' quests and rewards','pt-board-dialog');
  const heading=content.querySelector('.pt-q-banner h2');
  if(heading)heading.tabIndex=-1;
  for(const d of content.querySelectorAll('details[data-row-detail]'))d.open=open.includes(d.dataset.rowDetail);
  const el=focus?.action?[...content.querySelectorAll('button:not(:disabled)')].find(btn=>btn.dataset.action===focus.action&&btn.dataset.id===focus.id):null;
  (el||heading)?.focus({preventScroll:true});dialog.scrollTop=scroll;dialog.classList.toggle('is-scrolled',scroll>75);
}
function refreshQuestBoard(){
  const d=$('inspect-dialog');
  if(!d.open)return;
  if(d.classList.contains('lands-dialog')){
    const p=landProgress(state);
    if(landPreviewId){
      if(p.unlocked.some(l=>l.id===landPreviewId))showQuestBoard(landPreviewId);
    }else if(d.querySelector('.pt-atlas')?.dataset.distance!==String(Math.floor(p.totalDistance))){
      const top=d.scrollTop,focus=document.activeElement?.dataset;
      $('dialog-content').innerHTML=QuestUI.atlas(state,p,landDistance);
      const target=focus?.action&&[...d.querySelectorAll('button')].find(b=>b.dataset.action===focus.action&&b.dataset.id===focus.id);
      target?.focus({preventScroll:true});d.scrollTop=top;
    }
    return;
  }
  if(!boardView||!d.classList.contains('pt-board-dialog'))return;
  if(boardView.distance!==state.run.distance||boardView.phase!==state.run.phase)showQuestBoard(boardView.id,boardView.section,{stay:true});
}
async function boardAction(b,a,id){
  if(!boardView||!b.closest('.pt-board')||!$('inspect-dialog').open)return;
  const {id:landId,section,keys}=boardView;
  if(a==='board-tab'){
    if(!['quests','places','trail'].includes(id))return;
    showQuestBoard(landId,id);
    const tab=$('dialog-content').querySelector('[data-action="board-tab"][aria-pressed="true"]');
    tab?.focus({preventScroll:true});
    if(tab?.getBoundingClientRect().bottom>$('inspect-dialog').getBoundingClientRect().bottom-95)tab.scrollIntoView({block:'start'});
    return;
  }
  if(a==='board-all'||b.dataset.boardOp==='claim'){
    if(social.busy||combatBusy)throw Error('Finish the battle before collecting rewards.');
    const grants=Quest.collectBoard(state,landId,a==='board-all'?keys:[b.dataset.questKey]);
    for(const row of grants)P.recordActivity(state,{id:'board:'+row.key,kind:'reward',title:row.title,detail:row.reward,important:true});
    render();showQuestBoard(landId,section,{receipts:grants});afterChapterClaim(grants);feedback();await checkpoint(true);return;
  }
  if(b.dataset.boardOp==='track'){
    const on=Quest.trackOnBoard(state,landId,b.dataset.questKey);
    render();showQuestBoard(landId,section,{stay:true});await checkpoint(true);
    toast(on?'Pinned to your trail.':'Pin removed.');return;
  }
  if(['deep-pin','deep-choice','deep-pace'].includes(a)){
    if(a==='deep-pin')Deep.pin(state,Number(id));
    if(a==='deep-choice'){
      const active=Deep.activeQuest(state);
      if(!active||active.q.id!==Number(b.dataset.story)||active.p.stage!==Number(b.dataset.stage))throw Error('This story has changed.');
      Deep.questChoice(state,Number(id));
    }
    if(a==='deep-pace')Deep.startPace(state);
    render();showQuestBoard(landId,'places',{stay:true});await checkpoint(true);
  }
}

function openLands(id){
  landPreviewId=id||null;
  const p=landProgress(state),land=LANDS.find(l=>l.id===id),unlocked=land&&p.unlocked.some(l=>l.id===land.id);
  if(land&&unlocked){showQuestBoard(id);return;}
  const content=land?QuestUI.lockedRegion(state,p,land,landDistance,regionUnlockProgress(land,p,false)):QuestUI.atlas(state,p,landDistance);
  modal(content,land?land.name:'World of Monkey Trails','lands-dialog pt-regions-dialog');
  const heading=$('dialog-content').querySelector('h2');heading?.setAttribute('tabindex','-1');heading?.focus({preventScroll:true});$('inspect-dialog').scrollTop=0;
}
function updateLandMotion(){
  const scene=document.querySelector('.land-scene');if(!scene||!state)return;
  const pose=trackingActive()?animation:state.mode==='practice'?animation:'idle',traveler=scene.querySelector('.land-traveler');
  scene.classList.toggle('is-walking',pose==='walk');
  if(traveler&&traveler.dataset.pose!==pose){traveler.dataset.pose=pose;traveler.innerHTML=PairUI.traveling(state,C.activeExplorer(state)||active(),{state:pose})+'<span class="traveler-shadow"></span>';hydrateHostedPortraits(traveler,{reducedMotion:prefs.reducedMotion||prefs.battery});}
}
function ultraCard(){const u=state.run.ultra;if(!u||['claimed','battle'].includes(u.status))return '';const p={species:u.species,types:C.SPECIES[u.species].types,stage:0},owned=collection().some(x=>x.species===u.species)||u.revealed||state.run.bonuses.feather>0,rv=radar.view(state)||{},eligible=u.status==='ready'||rv.withinRadius||u.safeAlternative&&u.challengeRemaining<=0;return `<section class="ultra-card"><div class="ultra-head"><div class="ultra-portrait ${owned?'':'silhouette'}">${portrait(p,{state:'arrival'})}</div><div><span class="eyebrow">ULTRA SIGHTING · ${esc(u.difficulty||'Challenging')}</span><h2>${owned?esc(C.SPECIES[u.species].name):'An extraordinary presence'}</h2><p>${u.safeAlternative?`${feet(u.challengeRemaining)} ft on any safe route`:rv.calibrating?'Calibrating position':`${feet(rv.distance)} ft · approx. ${Math.round(rv.bearing??u.bearing??0)}°`}</p></div></div><p class="fine">${u.safeAlternative?'Same Ultra, same rewards. Only accepted walking advances this challenge.':u.tracked?'Your selected target stays anchored. Radar cannot tell whether land is safe or public.':'Optional hunt. You can always choose a safe route instead.'}</p><div class="button-row">${!u.tracked?'<button data-action="ultra-track" class="primary">Track sighting</button>':''}${eligible?'<button data-action="ultra-preview" class="primary">Battle available</button>':''}${!u.safeAlternative?'<button data-action="ultra-safe">Cannot safely reach this location</button>':''}</div>${eligible?'<p class="fine">Stop safely, then confirm Begin Battle.</p>':''}</section>`;}
function discoveryText(){const d=state.run.lastDiscovery;if(!d)return 'Your next discovery is waiting.';if(d.category==='essence')return `${d.amount||1} ${C.ELEMENTS[d.id]?.name||''} essence added to your pack`;if(d.category==='fruit')return `${d.amount||2} training fruit added to your pack`;if(d.category==='fragment')return `${C.GEAR[d.id]?.name||'Equipment'} fragment found`;return `${C.ITEMS[d.id]?.name||(d.id==='charmMaterial'?'Charm material':'Trail supply')} added to your pack`;}
function pinnedGoalUI(){if(state.meta.pinnedGoal?.kind==='evolution')return FriendUI.renderEvolutionGoal(Friends.evolutionGoal(state,C.evolutionCost));return trackedRegionalGoalUI(state)||trackedChallengePanel();}
function hydrateAdventureSurfaces(){
  const p=state.collection[selectedId]||active();
  const fill=(selector,content)=>{const el=$('view').querySelector(selector);if(el)el.innerHTML=content;};
  fill('[data-companion-friendship]',FriendUI.renderFriendship(state,p));fill('[data-companion-memories]',FriendUI.renderMemories(p));fill('[data-saved-lineups]',FriendUI.renderLineups(state));
  const ready=Friends.readiness(state,p.id,{trainingCost:C.trainingCost,evolutionCost:C.evolutionCost,unlocked:C.unlocked});
  fill('[data-companion-readiness]',ready?`<button class="companion-readiness" data-action="companion-section" data-id="${ready.section}">${esc(ready.label)} →</button>`:'');
  FriendUI.observeCompanionScenes($('view'));
}
function pendingEncounterCard(){
  const p=state.run.pendingEncounter;if(!p)return '';const origin=LANDS.find(l=>l.id===p.originLandId),enemies=p.enemies||[];
  return `<section class="pending-encounter" aria-label="Encounter ready"><span class="eyebrow">ENCOUNTER READY</span><h3>${enemies.length===1?esc(C.SPECIES[enemies[0].species]?.name)+' is waiting':'A rival crew is waiting'}</h3><div class="pending-preview"><div class="pt-rivals" style="--count:${enemies.length}">${enemies.map(e=>habitatCard(e)).join('')}</div><p><small>${esc(origin?.name||'Trail')} · ${esc(p.habitat?.name||({trail:'Open trail',riverbank:'Riverbank',grove:'Grove',cave:'Cave formations',ruins:'Ancient ruins',landmark:'Landmark clearing'})[p.habitat]||'Open trail')} · ${esc(p.difficulty||state.difficulty)}</small></p></div><p class="fine">Keep walking or stop to battle. This crew will wait for you.</p><div class="button-row"><button class="primary" data-action="pending-begin">Stop safely · Battle</button><button data-action="pending-pass">Pass encounter</button></div><small>Passing grants no battle XP, loot or recruitment.</small></section>`;
}
function socialRiderChoice(kind){
  const move=document.querySelector(`[data-social-rider="${kind}"]`);
  if(!move)return {};
  const target=document.querySelector(`[data-social-rider-target="${kind}"]`);
  return {riderId:move.value,...(target?{riderTarget:Number(target.value)}:{})};
}
function walkRecap(row){
  if(!row)return '<h2>Walk finished</h2><p>No accepted walking has been recorded for this session yet.</p><p>Your expedition is ready to continue.</p>';
  return `<span class="eyebrow">WALK SESSION COMPLETE</span><h2>A little farther together.</h2><div class="recap-stats">${[[feet(row.distance),'accepted feet'],...(row.treadmillSteps?[[row.treadmillSteps,'treadmill steps']]:[]),[row.discoveries,'discoveries'],[row.recruited,'monkeys befriended'],[row.trainingXp,'training XP'],[row.friendship,'friendship gained'],[row.victories,'victories']].map(([value,label])=>`<span><b>${value}</b>${label}</span>`).join('')}</div>${(row.deepRecap||[]).map(line=>`<p>${esc(line)}</p>`).join('')}<h3>Regional exploration</h3><p>${Object.entries(row.regions||{}).map(([id,d])=>`${esc(LANDS.find(l=>l.id===id)?.name||id)}: ${feet(d)} ft${row.regionalGoals?.[id]?` · ${row.regionalGoals[id].discoveries||0} discoveries · ${row.regionalGoals[id].victories||0} victories`:''}`).join(' · ')||'Your next regional adventure is waiting.'}</p><div class="notice">Your expedition, supplies, injuries, and waiting encounter stay saved. Start walking whenever you are ready to continue.</div><div data-recap-goal></div><button class="primary wide" data-action="close-dialog">Back to the adventure</button>`;
}
function nextDiscovery(cacheLeft,progress){return `<div class="discovery ${Date.now()-lastDiscovery<1500?'discovered':''}"><div class="discovery-icon">${uiIcon('leaf')}</div><div class="discovery-copy"><span>NEXT DISCOVERY</span><strong>${feet(cacheLeft)}<small> ft away</small></strong></div><span class="discovery-spark">${uiIcon('pack')}</span><svg class="vine-meter" viewBox="0 0 320 25" preserveAspectRatio="none" aria-label="${Math.round(progress)} percent toward next discovery"><path class="vine-track" pathLength="100" d="M5 14C35 3 64 24 96 14S155 3 190 14 252 25 314 10"/><path class="vine-fill" pathLength="100" stroke-dasharray="${progress} 100" d="M5 14C35 3 64 24 96 14S155 3 190 14 252 25 314 10"/><path class="vine-leaves" d="M49 13q-9-12-15-5 2 8 15 5m74-5q5-11 13-6-1 8-13 6m107 9q8-12 17-7-3 9-17 7"/></svg></div>`;}
let localPuzzle=null;
function openTrailDesk(id='events',message=''){
  localPuzzle=null;
  const section=['events','challenges','roots'].includes(id)?id:'events';
  modal(TrailDesk.trailDesk(state,section,message),'Trail activities','pt-ledger-dialog');
}
function walk(){
  const r=state.run;if(r.phase==='dead')return death();if(['battle','replacement'].includes(r.phase))return battle()+P.renderTutorial(state);if(r.phase==='befriend')return capture()+P.renderTutorial(state);if(r.phase==='camp')return camp();
  const interval=C.discoveryInterval(state),cacheLeft=Math.max(0,r.nextCache-r.distance),encounterLeft=Math.max(0,r.nextEncounter-r.distance),progress=C.clamp((1-cacheLeft/interval)*100,0,100);
  return `<div class="walk-layout"><section class="walk-main" data-mode="${state.mode}"><div class="tracking-controls" data-walking-source="${isTreadmill()?'treadmill':'gps'}"><div class="walking-start-row" ${state.mode==='practice'?'hidden':''}><button type="button" data-action="tracking" id="tracking-button" class="primary">Start walking</button><label class="treadmill-toggle" for="treadmill-mode"><input type="checkbox" role="switch" id="treadmill-mode" data-treadmill-toggle ${isTreadmill()?'checked':''}><span class="pt-source">${enamel('boot','pt-small')}<span>Pedometer<small>Treadmill mode</small></span></span></label></div>${isTreadmill()?treadmillControls({...treadmillHeading,steps:treadmillSteps,active:pedometer.active}):''}${state.mode==='practice'?practiceControls():''}<div class="gps-status-row"><p id="gps-status" class="gps-status" role="status"></p><p id="gps-meta" class="gps-meta"></p></div>${state.mode==='gps'&&!isTreadmill()?compactLocationPanel():''}</div><div class="trail-strip"><div class="distance-block"><span>EXPEDITION ${String(state.meta.runs).padStart(2,'0')}</span><strong>${feet(r.distance)}<small> ft</small></strong><small class="depth-label">${feet(C.expeditionDepth(state))} ft trail depth</small></div><div class="tracking-state"><b id="walking-state">${trackingActive()?'Walking':'Paused'}</b><span id="gps-quality">GPS waiting</span></div><span class="speed-limit"><b>10</b><small>MPH LIMIT</small></span></div>${landscape(nextDiscovery(cacheLeft,progress))}${pendingEncounterCard()}${walkingBonuses()}<div class="next-events"><span>${uiIcon('rival')}<i>Next rival<b>${r.pendingEncounter?'Encounter ready':`${feet(encounterLeft)} ft`}</b></i></span><span>${uiIcon('camp')}<i>Trail camp<b>${feet(r.nextCamp-r.distance)} ft</b></i></span></div><div class="recent-discovery">${uiIcon(r.lastDiscovery?'pack':'leaf')}<span>${esc(discoveryText())}</span></div><details class="pt-party-sheet" data-fold="companions"><summary>${enamel("album")} Walking crew · ${team().length}/3</summary><div class="team-heading"><span>ON YOUR TEAM</span><b>${team().length} / 3</b></div>${teamStrip()}</details><details class="pt-party-sheet" data-fold="habitat"><summary>${enamel("leaf")} Local habitat & possible finds</summary>${habitatUI(state)}</details><button class="text-button session-finish" data-action="finish-walk">Finish walk · view recap</button></section><aside class="walk-aside">${ultraCard()}${TrailDesk.walkNav(state)}<div data-adventure-banner>${AdventureUI.renderWorldBanner(state)}</div><div data-adventure-routes>${AdventureUI.renderRouteChoices(state)}</div>${WorldUI.specialTrackerUI(state)}<div data-fruit-basket-host>${renderFruitBasket(state)}</div><div class="walk-goals" data-walk-goals>${pinnedGoalUI()}${AdventureUI.renderTrackedJournalGoal(state)}</div>${DeepUI.deepPanel(state)}${P.renderTutorial(state)}<div class="pt-logbook"><button class="wide activity-open" data-action="activity-open">Trail activity & saved moments</button>${journal()}</div></aside></div>`;
}
function statusList(p){return Object.entries(p.status||{}).map(([id,v])=>`<span class="status">${esc(id)} ${typeof v==='object'?v.turns??v.duration??'':v}r</span>`).join('');}
let duelStop=null;
function duelTools(b){
  const trace=lastRound(state);
  if(!trace?.done||trace.id!==b.id)return '';
  return `<div class="pt-recap"><span role="status">${esc(turnSummary(trace))}</span><button type="button" data-action="round-replay" aria-label="Replay last exchange">↻ Replay</button></div>`;
}
async function performExchange(commit=null){
  if(combatBusy)return;
  const screen=state,field=document.querySelector('#view .battlefield'),controller=new AbortController();
  combatBusy=true;duelStop=controller;
  const focused=document.activeElement?.dataset?.id;
  try{
    const result=commit?.();
    if($('inspect-dialog')?.open)closeModal();
    const save=commit?checkpoint(true):null,trace=lastRound(screen);
    if(commit)feedback();
    if(field&&trace&&!prefs.battery&&!reducedMotionRequested()&&!document.hidden){
      const panel=field.closest('.battle-panel');
      panel.querySelectorAll('button:not([data-action="skip-exchange"])').forEach(button=>button.disabled=true);
      const bounds=field.getBoundingClientRect();
      if(bounds.top<-12||bounds.bottom>innerHeight-65)field.scrollIntoView({block:'center',behavior:'instant'});
      await playRound(field,trace,{
        signal:controller.signal,
        retarget(fighter,unit,enemy){
          const body=fighter.querySelector('.pt-battler');
          body.innerHTML=PairUI.duo(unit,unit.rider,{enemy,state:'idle'});
          fighter.querySelector('.fighter-meta').innerHTML=`Lv ${unit.level} <span>${chips(unit)}</span>`;
          fighter.querySelector('.statuses')?.replaceChildren();
          const riderLabel=fighter.querySelector('.pt-rider-label');
          if(riderLabel){riderLabel.hidden=!unit.rider;riderLabel.textContent=unit.rider?'With '+Pair.label(unit.rider):'';}
          hydrateHostedPortraits(body,{reducedMotion:false});
        }
      });
    }
    await save;
    return result;
  }finally{
    if(duelStop===controller){
      duelStop=null;combatBusy=false;animation='idle';
      if(state===screen){
        render();
        if(focused)document.querySelector(`[data-action="move"][data-id="${CSS.escape(focused)}"]`)?.focus({preventScroll:true});
      }
    }
  }
}
function fighter(p,isEnemy){const st=isEnemy?C.stats(p):pstats(p),r=!isEnemy&&Deep.rider(state,p);return `<div class="fighter ${isEnemy?'enemy-fighter':''}" data-unit="${esc(p.id)}"><div class="pt-battler">${PairUI.duo(p,r,{enemy:isEnemy,state:p.hp<=0?'knockout':'idle'})}</div><h3>${esc(name(p))}</h3><div class="fighter-meta">Lv ${p.level} <span>${chips(p)}</span></div><small class="pt-rider-label" ${r?'':'hidden'}>${r?'With '+esc(name(r)):''}</small>${bar(p.hp+(r?.hp||0),st.hp+(r?pstats(r).hp:0),r?'Shared health':'Health',isEnemy?'enemy':'')}${bar(p.energy,st.maxEnergy,'Energy','energy')}<div class="statuses">${statusList(p)}${p.revealedWeakness?`<small>Revealed weakness · ${Object.entries(C.ELEMENTS).filter(([id])=>C.effectiveness(id,p.types)>1).map(([,t])=>t.name).join(' / ')||'neutral'}</small>`:''}</div></div>`;}
function enemyStrip(enemies,current){return `<div class="enemy-strip" aria-label="Enemy team">${enemies.map(p=>`<div class="enemy-mini ${p===current?'active':''} ${p.hp<=0?'knocked-out':''}">${portrait(p,{enemy:true,state:p.hp<=0?'knockout':'idle'})}<span>${esc(species(p).name)}</span><i style="--hp:${Math.max(0,p.hp/C.stats(p).hp*100)}%"></i></div>`).join('')}</div>`;}
function moveTiming(p,id,b){const m=C.MOVES[id],cool=Math.max(0,(p.cooldowns?.[id]||0)-b.round),left=m.uses?Math.max(0,m.uses-(p.uses?.[id]||0)):null,relayBlock=m.switch&&(p.status.root||!team().some(x=>x.id!==p.id&&x.hp>0));return {blocked:cool>0||left===0||relayBlock,label:relayBlock?` · ${p.status.root?'Rooted':'Needs teammate'}`:cool?` · ${cool}r cooldown`:left!==null?` · ${left} uses left`:''};}
function effectivenessBadge(multiplier){
  const info=C.effectInfo(multiplier);
  return `<span class="effectiveness-badge is-${info.kind}" data-effectiveness="${info.kind}">${esc(info.label)} <b>×${Number(info.multiplier.toFixed(2))}</b></span>`;
}
function battleFeedback(hits=[]){
  const rows=(Array.isArray(hits)?hits:[]).filter(hit=>hit&&C.MOVES[hit.moveId]?.power).slice(-2);if(!rows.length)return '';
  return `<div class="battle-feedback" aria-live="polite" aria-label="Last battle actions">${rows.map(hit=>{const info=C.effectInfo(hit.multiplier),actor=hit.actorName||name(state.collection[hit.actorId]||{species:''});return `<div class="battle-hit is-${info.kind}" data-hit-side="${hit.side==='enemy'?'enemy':'player'}" data-effectiveness="${info.kind}"><span>${hit.side==='enemy'?'Rival':'Your crew'} · ${esc(actor)}</span><strong>${esc(C.MOVES[hit.moveId].name)} <b>${Math.max(0,Math.round(hit.damage||0))} damage${hit.critical?' · Critical':''}${hit.perfectTiming?' · Perfect Timing':''}${hit.interrupted?' · Interrupted':''}${hit.blocked?' · Blocked':''}${hit.combo?' · Elemental Combo':''}</b></strong>${effectivenessBadge(hit.multiplier)}</div>`;}).join('')}</div>`;
}
function lineupForageContents(p){
  const bonus=C.lineupForageProfile(p);if(!bonus)return '';
  const owned=!!p.id&&state.collection[p.id]===p,inLineup=owned&&Deep.travelers(state).some(q=>q.id===p.id),active=inLineup&&p.hp>0;
  const status=active?'Active while walking':inLineup?'Paused while knocked out':owned?'Add to your lineup to activate':'Add a conscious monkey of this species to your lineup to activate';
  const walked=Math.min(bonus.intervalFeet,Math.max(0,Math.floor(bonus.progressFeet||0)));
  return `<strong>${esc(bonus.name)}</strong><p>${esc(bonus.description)}</p><small>${esc(status)} · Bonuses from conscious lineup members stack. Accepted trail distance counts; progress pauses when knocked out or out of the lineup.</small>${owned?`<div class="lineup-forage-meter"><span>${walked.toLocaleString()} / ${bonus.intervalFeet.toLocaleString()} ${bonus.unit||'ft'} to next bonus</span><progress value="${walked}" max="${bonus.intervalFeet}" aria-label="${esc(name(p))} foraging progress"></progress></div>`:''}`;
}
function lineupForagePanel(p){if(!C.lineupForageProfile(p))return '';return `<section class="lineup-forage-profile" ${p.id?`data-lineup-forage-id="${esc(p.id)}"`:''}><h3>Lineup foraging</h3>${lineupForageContents(p)}</section>`;}
function lineupForageOverview(){const members=Deep.travelers(state).filter(p=>C.lineupForageProfile(p));if(!members.length)return '';return `<section class="panel lineup-forage-overview"><h3>Lineup foraging bonuses</h3><p class="fine">Conscious teammates earn their bonuses together as you walk. These are separate from the active walking monkey's discovery bonuses.</p>${members.map(p=>`<div class="lineup-forage-member" data-lineup-forage-id="${esc(p.id)}"><h4>${esc(name(p))}</h4>${lineupForageContents(p)}</div>`).join('')}</section>`;}
function refreshLineupForaging(){if(!state)return;for(const el of document.querySelectorAll('[data-lineup-forage-id]')){const p=state.collection[el.dataset.lineupForageId];if(!p)continue;const heading=el.matches('.lineup-forage-member')?`<h4>${esc(name(p))}</h4>`:'<h3>Lineup foraging</h3>';el.innerHTML=heading+lineupForageContents(p);}}
function rarityDetails(p){
  const rarity=species(p).rarity||'common',bonus=C.CONFIG.rarity?.[rarity],boost=bonus?Math.round((bonus.stats-1)*100):0;
  return `<div class="rarity-strength ${rarity}" data-rarity="${rarity}"><strong>${esc(rarity[0].toUpperCase()+rarity.slice(1))} strength</strong><span>${boost?`+${boost}% maximum HP, attack and defense · +${Math.round((bonus.speed-1)*100)}% speed · +${bonus.energy} maximum energy`:'Base stats · adaptable strategy'}</span></div>`;
}
function evolutionEssence(offer){
  return `<span class="evolution-essence">${Object.entries(offer.cost||{}).map(([type,required])=>{const current=state.run.essence[type]||0,ready=current>=required,percent=C.clamp(current/Math.max(1,required)*100,0,100);return `<span class="essence-goal ${ready?'is-ready':'is-short'}" data-essence-type="${type}"><span><strong>${esc(C.ELEMENTS[type]?.name||type)} essence</strong><b><span data-essence-current>${current}</span> / <span data-essence-required>${required}</span></b></span><span class="essence-meter" role="progressbar" aria-label="${esc(C.ELEMENTS[type]?.name||type)} essence for evolution" aria-valuemin="0" aria-valuemax="${required}" aria-valuenow="${Math.min(current,required)}"><i style="width:${percent}%"></i></span><small>${ready?'Enough essence':`${required-current} more needed`}</small></span>`;}).join('')}</span>`;
}
function refreshEssenceProgress(){
  if(!state)return;
  for(const el of document.querySelectorAll('.essence-goal[data-essence-type]')){
    const required=Number(el.querySelector('[data-essence-required]')?.textContent)||0,current=state.run.essence[el.dataset.essenceType]||0,ready=current>=required;
    const value=el.querySelector('[data-essence-current]');if(value)value.textContent=current;
    el.classList.toggle('is-ready',ready);el.classList.toggle('is-short',!ready);
    const bar=el.querySelector('[role="progressbar"]');if(bar){bar.setAttribute('aria-valuenow',String(Math.min(current,required)));bar.querySelector('i').style.width=`${C.clamp(current/Math.max(1,required)*100,0,100)}%`;}
    const small=el.querySelector(':scope>small');if(small)small.textContent=ready?'Enough essence':`${required-current} more needed`;
  }
  const button=document.querySelector('#dialog-content [data-action="evolve"]'),p=state.collection[button?.dataset.monkey];
  if(button&&p){const offer=C.evolutionCost(state,button.dataset.id,p.id),ready=offer&&canPrepare()&&state.run.party.includes(p.id)&&p.hp>0&&p.level>=offer.level&&Object.entries(offer.cost).every(([t,n])=>(state.run.essence[t]||0)>=n);button.disabled=!ready;button.textContent=ready?'Commit to this evolution':'Gather essence and reach the required level';}
}
function evolutionGains(p,offer){
  const before=offer.beforeStats||pstats(p),after=offer.stats||C.stats(offer.monkey||{...p,stage:p.stage+1},C.equipped(state,p));
  return `<h3>Every stat grows</h3><div class="evolution-stat-gains">${[['hp','Max HP'],['atk','Attack'],['def','Defense'],['speed','Speed'],['maxEnergy','Max energy']].map(([key,label])=>`<span data-stat="${key}"><small>${label}</small><strong>${before[key]} → ${after[key]}</strong><b>+${after[key]-before[key]}</b></span>`).join('')}</div>`;
}
function battleLeadChoices(){
  return `<section class="battle-lead-picker" aria-label="Choose your first monkey"><h3>Choose your lead</h3><p class="fine">This opening choice costs no turn.</p><div class="team-strip battle-lead-choices" role="group" aria-label="Starting monkey">${team().map(p=>`<button type="button" class="team-slot ${p.id===state.run.activeId?'active':''} ${p.hp<=0?'knocked-out':''}" data-action="battle-lead" data-id="${esc(p.id)}" aria-pressed="${p.id===state.run.activeId}" ${p.hp<=0?'disabled':''}>${habitatCard(p,p.hp<=0?'knockout':'idle')}<strong class="pt-visually-hidden">${esc(name(p))}</strong>${miniHealth(p)}<small>${p.hp<=0?'Knocked out':`${Math.round(p.hp)} / ${pstats(p).hp} HP · ${p.energy} EN`}</small><span class="lead-label">${p.hp<=0?'Needs revival':p.id===state.run.activeId?'Goes first':'Choose first'}</span></button>`).join('')}</div></section>`;
}
function battleOpening(){
  const opening=C.canChooseBattleLead(state);
  return `<div class="notice"><strong>Tracking is paused.</strong> Look up and stop in a safe place before playing.</div>${opening?battleLeadChoices():'<p class="fine">Your battle has already started. Use Switch during your turn to change monkeys.</p>'}<button class="primary wide" data-action="ready" ${active().hp>0?'':'disabled'}>${opening?`Begin battle with ${esc(name(active()))}`:'I have stopped safely · resume battle'}</button>`;
}
function tacticalIntentUI(){const intent=C.battleIntent(state),opportunities=C.battleOpportunities(state);return `<ol class="battle-phases" aria-label="Battle phases"><li>1 · Enemy intent</li><li aria-current="true">2 · Your decision</li><li>3 · Timing & resolution</li><li>4 · Results</li></ol><div class="battle-intent"><strong><span class="pt-threat">RIVAL</span> ${esc(intent.label)}</strong><p>${esc(intent.detail)}</p></div>${opportunities?.length?`<p class="fine">Opportunity: ${opportunities.map(row=>esc(typeof row==='string'?row:row.label||row.detail||row.id)).join(' · ')}</p>`:''}`;}
function openTiming(moveId,targetId){timingChoice={moveId,targetId,battleId:state.run.battle.id,actorId:active().id};timingStarted=performance.now();modal(`<span class="eyebrow">OPTIONAL PRECISION</span><h2>${esc(C.MOVES[moveId].name)}</h2><p>Tap while the needle crosses the golden window. A miss still performs the normal move; a success improves it by up to 10%.</p><div class="timing-track" aria-hidden="true"><span class="timing-window"></span><span class="timing-needle"></span></div><button class="primary wide" data-action="timing-tap">Tap now</button><button class="wide" data-action="timing-skip">Use normal technique</button>`,'Optional timing');}
function reducedMotionRequested(){return prefs.reducedMotion||globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches;}
function precisionOptions(move){return prefs.precisionTiming&&move.timing&&(prefs.assistedTiming||reducedMotionRequested()||prefs.battery)?{timing:{position:.5,assisted:true}}:{};}
function showTechniqueUnlocks(p,before){const gained=C.unlocked(p).filter(id=>!before.includes(id));if(gained.length){const text=gained.map(id=>C.MOVES[id].name).join(' · ');P.recordActivity(state,{id:`techniques:${p.id}:${p.level}:${p.stage}`,kind:'unlock',title:'New techniques available',detail:text,important:true});toast('New techniques: '+text);}}
function progressionUI(p){return `<details class="section-gap"><summary>Evolution and level milestones · through Lv 60</summary><div class="evolution-unlocks">${C.progressionMilestones(p).map(row=>`<article><strong>Lv ${row.level} · ${esc(row.name)}</strong><p>${row.moves.map(info=>`${esc(info.name||C.MOVES[info.id]?.name)} · ${esc(info.requirement)}${info.discovered&&!info.eligible?' · Permanently discovered; expedition requirement locked':''}`).join('<br>')||'A deeper elemental specialization'}</p></article>`).join('')}</div></details>`;}
function battle(){
  const r=state.run,b=r.battle,p=active(),e=b.enemy,m=b.enemyAction?.type==='switch'?{name:'Switch teammate',cost:0,desc:'The rival spends its action bringing in a reserve.'}:C.MOVES[b.intent],replace=r.phase==='replacement';
  return `<section class="battle-panel"><div class="battle-title"><div><span class="eyebrow">${b.ultra?'ULTRA ENCOUNTER':esc((b.style||'Wild encounter').replaceAll('-',' ').toUpperCase())}</span><h2>${b.ultra?esc(C.SPECIES[e.species].name):esc(landProgress(state).active.name)}</h2></div><span class="tag">ROUND ${b.round??b.turn??1}</span></div>${enemyStrip(b.enemies||[e],e)}<div class="battlefield" data-arena="${landProgress(state).activeId}">${combatBusy&&!prefs.reducedMotion&&!prefs.battery?`<div class="tactical-fx ${C.MOVES[b.lastHit?.moveId]?.type||'neutral'}" aria-hidden="true"></div>`:''}${battlefield(e.types)}${fighter(p,false)}<div class="versus">VS</div>${fighter(e,true)}<span class="pt-action-caption" role="status"></span><button data-action="skip-exchange" class="pt-skip" type="button">Skip ›</button></div>${duelTools(b)}<div class="player-bench">${teamStrip('monkey-actions')}</div>${AdventureUI.renderTeamTechniqueFeedback(state)}${battleFeedback(b.hitFeedback||[b.lastHit])}${!b.ready&&!replace?battleOpening():replace?`<div class="notice"><strong>${esc(name(p))} needs a rest.</strong> Choose a conscious teammate. This replacement gives the enemy no extra action.</div>${switchChoices(true)}`:`${tacticalIntentUI()}<div class="intent" hidden><span>Enemy telegraph</span><strong>${esc(b.enemyAction?.intentLabel||m?.name||b.intent||'Preparing an action')}</strong><small>${esc(b.enemyAction?.intentDetail||(m?`${m.cost} energy · ${m.desc}`:''))}</small></div><div class="moves">${renderAbilityCards(state,{busy:combatBusy,escape:esc})}</div>${AdventureUI.renderTeamTechniques(state)}<div class="battle-actions"><button data-action="switch-menu" ${p.status.root?'disabled':''}>⇄ ${p.status.root?'Rooted':'Switch'}</button><button data-action="battle-heal" ${b.itemUsedRound===b.round?'disabled':''}>＋ ${b.itemUsedRound===b.round?'Supply used':'Supplies'}</button><button data-action="move-info">ⓘ Abilities</button><button data-action="element-help">Element Guide</button></div><p class="fine battle-tip">${esc(battleActionHints(state).switch)} ${esc(battleActionHints(state).supply)}</p><p class="fine battle-tip">One supply per round, plus your attack or ability. Switching uses your action. Combat XP: +${b.contributions?.[p.id]?.xp||0} from ${Math.round(b.contributions?.[p.id]?.damage||0)} damage / ${Math.round(b.contributions?.[p.id]?.healing||0)} healing.</p>`}</section>${journal()}`;
}
function switchChoices(forced=false){const e=state.run.battle.enemy;return `<div class="switch-list">${team().filter(p=>p.id!==state.run.activeId).map(p=>`<button data-action="${forced?'replace':'switch-preview'}" data-id="${p.id}" ${p.hp<=0?'disabled':''}>${portrait(p,{state:p.hp<=0?'knockout':'idle'})}<span><strong>${esc(name(p))}</strong><small>${Math.round(p.hp)} / ${pstats(p).hp} HP · ${p.energy} EN</small><small>${e.types.map(t=>`${C.ELEMENTS[t].name} ×${C.effectiveness(t,p.types)}`).join(' · ')}</small><small>${statusList(p)||'No status effects'}${state.run.battle.hazard?` · Hazard: ${esc(state.run.battle.hazard.name||state.run.battle.hazard)}`:''}</small></span><b>${p.hp<=0?'KO':'→'}</b></button>`).join('')}</div>`;}
function profileTraits(p){return `${rarityDetails(p)}<p class="muted">${esc(species(p).trait)}</p>${lineupForagePanel(p)}${ExplorationUI.explorationDetails(state,p)}`;}
function profile(p,short=false){const st=pstats(p);return `<div class="profile-art">${habitatCard(p,p.hp<=0?'knockout':Friends.friendshipInfo(p).tier.pose)}<div><span class="eyebrow">${esc(species(p).role||species(p).rarity||'COMPANION')}</span><h2>${esc(name(p))}</h2>${deepHosts.includes(p.species)&&state.run.party.includes(p.id)?`<button data-action="deep-pairs" data-id="${esc(p.id)}">Sidekicks</button>`:''}${p.stage?`<p>${esc(C.formName(p))}</p>`:''}<small>${esc(Friends.friendshipInfo(p).tier.title)}</small><div class="type-chips">${chips(p)}</div><span class="fine">Lv ${p.level} · Bond ${p.bond||0} · Stage ${p.stage}/3</span></div></div>${companionPower(p)}${short?'':profileTraits(p)}${bar(p.hp,st.hp,'Health')}${bar(p.energy,st.maxEnergy,'Energy','energy')}<div class="stat-grid">${[['atk','Attack'],['def','Defense'],['speed','Speed'],['hp','Max HP']].map(([k,l])=>`<span><b>${st[k]}</b>${l}</span>`).join('')}</div>`;}
function evolutionOffers(p){return `<div class="evolution-grid">${Object.keys(C.ELEMENTS).map(t=>{let o;try{o=C.evolutionPreview(state,t,p.id);}catch{return '';}if(!o)return '';return `<button class="evolution" data-action="evolution-preview" data-id="${t}" data-monkey="${p.id}"><div class="pt-evo-choice" style="--affinity:${C.ELEMENTS[t].color}">${mantle(o.monkey,t,true)}${portrait(o.monkey)}<span>${C.ELEMENTS[t].name}</span></div><strong>${esc(o.name||o.formName||C.ELEMENTS[t].name)}</strong><small>Level ${o.level??o.requiredLevel??3} · all stats ↑</small>${evolutionEssence(o)}<b>Compare stats →</b></button>`;}).join('')}</div>`;}
function abilityIcon(kind){
  const paths={fire:'<path d="M13 2c1 5-3 5-1 9 2-1 3-3 3-5 5 5 7 9 3 13-3 3-9 3-12 0C2 15 4 9 8 6c-1 4 1 5 2 5 1-4 2-5 3-9Z"/>',leaf:'<path d="M4 20C1 8 8 3 21 3c0 13-5 20-17 17Zm0 0L16 8M10 14v-5m0 5h5"/>',water:'<path d="M12 2C9 7 4 11 4 15a8 8 0 0 0 16 0c0-4-5-8-8-13ZM8 15c0 3 2 4 4 4"/>',storm:'<path d="m13 2-9 12h7l-1 8 10-13h-7l1-7Z"/>',earth:'<path d="m3 19 5-12 5 5 3-8 6 15H3Zm5-12 2 12m3-7 3 7M3 22h19"/>',ice:'<path d="M12 2v20M3 7l18 10M3 17 21 7M8 4l4 3 4-3M8 20l4-3 4 3M3 11l4-2V5m14 8-4 2v4M3 13l4 2v4m14-8-4-2V5"/>',light:'<circle cx="12" cy="12" r="4"/><path d="M12 1v3m0 16v3M1 12h3m16 0h3M4 4l2 2m12 12 2 2M4 20l2-2M18 6l2-2"/>',shadow:'<path d="M20 16A9 9 0 0 1 8 4a9 9 0 1 0 12 12Z"/><path d="m17 3 1 2 2 1-2 1-1 2-1-2-2-1 2-1 1-2Z"/>',strike:'<path d="m5 19 2-8 3 2 1-9 3 1v8l3-6 2 2-3 10-4 3H8l-5-5 2-2 3 2"/>',claw:'<path d="m6 3-3 17 6-5M13 2 9 20l6-6M20 4l-4 17 5-5"/>',shield:'<path d="m12 2 9 4v6c0 5-5 8-9 10-4-2-9-5-9-10V6l9-4Z"/><path d="m8 12 3 3 5-6"/>',heal:'<path d="M12 21 3 12C-2 6 5 0 12 7c7-7 14-1 9 5l-9 9Z"/><path d="M12 9v7m-3-3h6"/>',energy:'<path d="M8 3h8v3h3v16H5V6h3V3Z"/><path d="m13 8-4 6h4l-2 5 5-7h-4l1-4Z"/>',switch:'<path d="M3 7h16l-4-4m4 4-4 4M21 17H5l4 4m-4-4 4-4"/>',poison:'<path d="M9 2h6m-5 0v6L4 18c-1 2 0 4 3 4h10c3 0 4-2 3-4L14 8V2M7 15h10"/><circle cx="10" cy="18" r=".6"/><circle cx="14" cy="12" r=".6"/>',slow:'<circle cx="12" cy="13" r="8"/><path d="M12 8v5l-3 2M9 2h6m-3 0v3"/>',weaken:'<path d="M12 3v14m-5-5 5 5 5-5M4 21h16"/>',focus:'<path d="M7 3H3v4m14-4h4v4M3 17v4h4m14-4v4h-4"/><circle cx="12" cy="12" r="4"/>',cleanse:'<path d="m12 2 2 7 7 3-7 2-2 8-2-8-7-2 7-3 2-7Z"/>',counter:'<path d="M4 11a8 8 0 1 1 2 7M4 5v6h6"/>',lock:'<rect x="5" y="10" width="14" height="12" rx="2"/><path d="M8 10V6a4 4 0 0 1 8 0v4m-4 5v3"/>'};
  return `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[kind]||paths.strike}</svg>`;
}
function moveTypes(m){return m.types?.length?m.types:[m.type||'neutral'];}
function moveIcon(m){return m.switch?'switch':m.teamHeal||m.heal?'heal':m.shield||m.teamShield||m.guard?'shield':m.energy||m.drainEnergy?'energy':m.status==='poison'?'poison':m.counter?'counter':m.prepare||m.rally?'focus':m.cleanse?'cleanse':m.type==='neutral'?'strike':m.type;}
function moveEffects(m,p){
  const effects=[],duration=m.duration||2,pct=n=>Math.round(n*100),add=(icon,label)=>effects.push({icon,label});
  if(m.heal)add('heal',`${pct(m.heal)}% self heal`);if(m.teamHeal)add('heal',`${pct(m.teamHeal)}% team heal`);
  if(m.shield)add('shield',`${pct(m.shield)}% shield · ${duration}r`);if(m.teamShield)add('shield',`${pct(m.teamShield)}% incoming shield · ${duration}r`);
  if(m.guard)add('shield',`${p?.species==='mandrill'?70:55}% block · +2 EN`);if(m.counter)add('counter',`${pct(m.counter)}% next-hit counter`);
  if(m.status==='burn'||m.status==='poison')add(m.status==='burn'?'fire':'poison',`${m.status} · 4% HP × ${duration}r`);
  if(m.status==='slow')add('slow',`−35% speed · ${duration}r`);if(m.statusSelf==='speed')add('storm',`+20% speed · ${duration}r`);
  if(m.weaken)add('weaken',`−${pct(typeof m.weaken==='number'?m.weaken:.25)}% next attack`);
  if(m.root||m.status==='root')add('leaf',`No voluntary switch · ${typeof m.root==='number'?m.root:duration}r`);
  if(m.energy)add('energy',`Restore ${m.energy} EN`);if(m.drainEnergy)add('energy',`Steal up to ${m.drainEnergy} EN`);
  if(m.drain)add('heal',`Heal ${pct(m.drain)}% damage dealt`);if(m.cleanse)add('cleanse','Clear own effects');
  if(m.prepare)add('focus',`+${pct(m.prepare)}% next attack`);if(m.rally)add('focus',`+${pct(typeof m.rally==='number'?m.rally:.18)}% next entrant`);
  if(m.switch)add('switch','Switch teammate');if(m.transferSpeed)add('storm','Pass speed boost');if(m.entryEnergy)add('energy',`Incoming +${m.entryEnergy} EN`);
  if(m.priority)add(m.priority>0?'storm':'slow',`Priority ${m.priority>0?'+':''}${m.priority}`);if(m.breakShield)add('claw','Break shield & guard');
  if(m.bondBonus)add('heal',`+${pct(m.bondBonus)} capture points`);
  return effects;
}
function abilityCard(id,p,{action='',slot=null,disabled=false,label='',extra='',className='',battle=false}={}){
  const m=C.MOVES[id];if(!m)return `<button type="button" class="ability-card ability-empty" data-action="ability-open" data-monkey="${esc(p.id)}" data-ability-slot="${slot}"><span class="ability-slot">Ability ${Number(slot)+1}</span><strong>Open technique slot</strong><span>Choose an unlocked ability.</span></button>`;
  const types=moveTypes(m),colors=types.map(t=>C.ELEMENTS[t]?.color||'#a8b5aa'),tag=action?'button':'article',duration=m.duration||2;
  const effect=moveEffects(m,p),st=p?.id?pstats(p):null,heal=st&&m.heal?Math.round(st.hp*m.heal*(p.species==='langur'?1.25:1)):null,shield=st&&m.shield?Math.round(st.hp*m.shield):null;
  return `<${tag} class="ability-card ${m.signature?'signature':''} ${types.length>1?'hybrid':''} ${className}" style="--ability-color:${colors[0]};--ability-second:${colors[1]||colors[0]}" ${action?`type="button" data-action="${action}" data-id="${id}" data-monkey="${esc(p.id)}" ${slot!==null?`data-ability-slot="${slot}"`:''} ${disabled?'disabled':''}`:''} ${label?`aria-label="${esc(label)}"`:''}>
    <span class="ability-topline"><span class="ability-slot">${slot!==null?`ABILITY ${Number(slot)+1}`:m.signature?'SIGNATURE TECHNIQUE':'TECHNIQUE'}</span>${extra?`<span class="ability-state">${esc(extra)}</span>`:''}</span>
    <span class="ability-title"><span class="ability-art">${abilityIcon(moveIcon(m))}</span><strong>${esc(m.name)}</strong></span>
    <span class="ability-elements">${types.map(t=>`<span>${abilityIcon(t==='neutral'?'strike':t)}${esc(C.ELEMENTS[t]?.name||'Neutral')}</span>`).join('<span class="element-plus">+</span>')}${types.length>1?'<small>split elements</small>':''}</span>
    <span class="ability-values">${m.power?`<span><b>${m.power}</b> power</span>`:heal!==null?`<span><b>${heal}</b> HP heal</span>`:shield!==null?`<span><b>${shield}</b> shield</span>`:m.teamHeal?`<span><b>${Math.round(m.teamHeal*100)}%</b> team HP</span>`:m.energy?`<span><b>+${m.energy}</b> energy</span>`:'<span>Support</span>'}<span class="ability-energy">${abilityIcon('energy')}<b>${m.cost||0}</b> EN</span></span>
    <span class="ability-description">${esc(m.desc)}</span>
    ${effect.length?`<span class="ability-effects">${effect.map(x=>`<span>${abilityIcon(x.icon)}${esc(x.label)}</span>`).join('')}</span>`:''}
    <span class="ability-footer">${C.abilityInfo(p,id).requirement?esc(C.abilityInfo(p,id).requirement)+' · ':''}${m.cooldown?`${m.cooldown}-round cooldown`:'No cooldown'}${m.uses?` · ${m.uses} use${m.uses===1?'':'s'} / encounter`:''}${battle?'':m.minStage?` · Stage ${m.minStage}`:''}</span>
  </${tag}>`;
}
function loadout(p){return `<div class="loadout ability-grid">${Array.from({length:4},(_,i)=>abilityCard(p.loadout[i],p,{action:'ability-open',slot:i,label:`Ability ${i+1}: ${C.MOVES[p.loadout[i]]?.name||'Open slot'}. ${i===0?'Required technique. View details.':canPrepare()?'Tap to replace.':'View details. Changes unlock between encounters.'}`,extra:i===0?'Required':canPrepare()?'Change ↗':'View details'})).join('')}</div><p class="loadout-hint">${abilityIcon('switch')} ${canPrepare()?'Tap a card to compare techniques, then confirm your replacement.':'Ability changes are available between encounters.'} Palm Strike stays in slot 1.</p>`;}
function abilityPool(p){if(C.abilityCatalogue)return C.abilityCatalogue(p).map(row=>row.id);return [...new Set([...C.unlocked(p),...C.unlocked({...p,stage:3}),...(species(p).learnset||[]),...(p.learned||[])])].filter(id=>C.MOVES[id]);}
function comparisonSummary(current,next){const a=C.MOVES[current],b=C.MOVES[next];if(!a||!b)return 'Choose a technique below to compare.';const power=(b.power||0)-(a.power||0),cost=(b.cost||0)-(a.cost||0);return `${power?`${power>0?'+':''}${power} power`:'Same power'} · ${cost?`${cost>0?'+':''}${cost} energy cost`:'Same energy cost'}${moveTypes(b).join('+')!==moveTypes(a).join('+')?' · Different elemental coverage':''}. Power is a base value; final damage also uses stats and elemental matchups.`;}
function abilityComparison(p,slot,candidate){return `<div class="ability-compare-heading"><h3>Compare techniques</h3><span>Focus a card or tap Compare</span></div><div class="ability-comparison"><div><span class="comparison-label">CURRENT · SLOT ${slot+1}</span>${abilityCard(p.loadout[slot],p,{className:'comparison-card'})}</div><div id="ability-proposed"><span class="comparison-label">PROPOSED REPLACEMENT</span>${candidate?abilityCard(candidate,p,{className:'comparison-card'}):'<div class="comparison-placeholder">Palm Strike is required in this slot.</div>'}</div></div><p id="ability-comparison-summary" class="comparison-summary" aria-live="polite">${esc(comparisonSummary(p.loadout[slot],candidate))}</p>`;}
function openAbilities(monkeyId,slot){
  const p=state.collection[monkeyId];if(!p||slot<0||slot>3)return;const current=p.loadout[slot],available=C.unlocked(p),replaceable=canPrepare()&&slot!==0,candidate=replaceable?available.find(id=>!p.loadout.includes(id)):null;
  abilityEditor={monkeyId,slot,candidateId:candidate};
  const locked=abilityPool(p).filter(id=>!available.includes(id));
  modal(`<section class="ability-picker"><span class="eyebrow">${esc(name(p))} · TECHNIQUE LIBRARY</span><h2 id="ability-picker-title" tabindex="-1">${replaceable?`Replace ability ${slot+1}`:'Equipped technique'}</h2><p class="ability-picker-intro">${slot===0?'Palm Strike is your required zero-energy action. It always stays in slot 1.':canPrepare()?'Select an available technique to compare it, then confirm the replacement. Your loadout stays unchanged until confirmation.':'Inspect your techniques here. Loadout changes unlock between encounters.'}</p>${abilityComparison(p,slot,candidate)}<details class="ability-equipped"><summary>Equipped · 4 techniques</summary><div class="ability-grid">${p.loadout.map((id,i)=>abilityCard(id,p,{action:'ability-equip',disabled:true,extra:i===0?'Required · slot 1':`Equipped · slot ${i+1}`})).join('')}</div></details><div class="ability-options-heading"><h3>Available for ${esc(name(p))}</h3><span>${available.filter(id=>!p.loadout.includes(id)).length} techniques</span></div><div class="ability-options ability-grid">${available.filter(id=>!p.loadout.includes(id)).map(id=>{const equippedSlot=p.loadout.indexOf(id),isCurrent=id===current,blocked=!replaceable||equippedSlot>=0;return `<div class="ability-option ${isCurrent?'is-current':''}" data-compare-id="${id}">${abilityCard(id,p,{action:'ability-equip',disabled:blocked,className:isCurrent?'is-current':'',extra:isCurrent?'Current':equippedSlot>=0?`In slot ${equippedSlot+1}`:replaceable?'Tap to equip':'Unlocked'})}<button type="button" class="ability-compare-button" data-action="ability-compare" data-id="${id}" ${slot===0?'disabled':''}>Compare ${esc(C.MOVES[id].name)}</button></div>`;}).join('')}</div>${locked.length?`<details class="ability-locked"><summary>${abilityIcon('lock')} ${locked.length} future techniques · evolution unlocks</summary><div class="ability-grid">${locked.map(id=>`<div class="locked-technique">${abilityCard(id,p,{extra:C.abilityInfo(p,id).requirement||`Unlock: stage ${C.MOVES[id].minStage||1}`})}<p>${esc(typeof C.abilityInfo==='function'?C.abilityInfo(p,id)?.lockedReason||`Reach evolution stage ${C.MOVES[id].minStage||1}.`:`Reach evolution stage ${C.MOVES[id].minStage||1}.`)}</p></div>`).join('')}</div></details>`:''}<div class="ability-picker-actions"><button type="button" class="primary" data-action="ability-confirm" ${candidate?'':'disabled'}>Confirm replacement</button><span>Four techniques. One distinct strategy.</span><button type="button" data-action="close-dialog">${replaceable?'Cancel · keep loadout':'Done'}</button></div></section>`,'Ability replacement','ability-dialog');
  $('ability-picker-title')?.focus();
}
function previewAbility(id){if(!abilityEditor||!C.MOVES[id])return;const p=state.collection[abilityEditor.monkeyId];if(!p)return;abilityEditor.candidateId=id;$('ability-proposed').innerHTML=`<span class="comparison-label">PROPOSED REPLACEMENT</span>${abilityCard(id,p,{className:'comparison-card'})}`;$('ability-comparison-summary').textContent=comparisonSummary(p.loadout[abilityEditor.slot],id);document.querySelectorAll('.ability-option').forEach(el=>el.classList.toggle('is-proposed',el.dataset.compareId===id));}
function levelProgress(p){
  if(p.level>=C.CONFIG.maxLevel)return '';
  const cost=C.trainingCost(p);
  return [['xp','XP',p.training??0,cost.xp],['fruit','Fruit',state.run.fruit,cost.fruit]].map(([key,label,amount,required])=>{
    const ready=amount>=required,percent=Math.floor(amount/required*1000)/10,filled=C.clamp(amount/required*100,0,100);
    return `<div class="level-resource ${ready?'is-ready':'is-short'}" data-level-resource="${key}"><div class="level-resource-label"><strong>${label}</strong><span>${amount.toLocaleString()} / ${required.toLocaleString()} · ${percent.toLocaleString()}%</span></div><div class="level-resource-track" role="progressbar" aria-label="${label} toward next level" aria-valuemin="0" aria-valuemax="${required}" aria-valuenow="${Math.min(amount,required)}" aria-valuetext="${amount} of ${required} ${label}, ${percent} percent, ${ready?'ready':`${required-amount} more needed`}"><i style="width:${filled}%"></i></div><small>${ready?'✓ Enough '+label:`${(required-amount).toLocaleString()} more ${label} needed`}</small></div>`;
  }).join('')+ExplorationUI.trainingMaterialsUI(state,cost);
}
function trainingPanel(p){
  const max=p.level>=C.CONFIG.maxLevel,cost=C.trainingCost(p);
  return `<div class="training-row" data-training-monkey="${p.id}"><div class="training-copy"><strong>${max?'Maximum level reached':`Train to level ${p.level+1}`}</strong><small class="training-summary">${max?`Level ${p.level} · ${p.training??0} XP available`:`${cost.fruit} fruit + ${cost.xp} XP${ExplorationUI.trainingMaterialText(cost)?' + '+ExplorationUI.trainingMaterialText(cost):''} · ${p.training??0} XP available`}</small><div class="training-meters">${levelProgress(p)}</div><small>Walking heals 2% max HP / 100 ft · Walking + victory + actual damage/healing · ${C.xpMultiplier(p)}× XP at this level</small></div><button data-action="train" data-id="${p.id}" ${!canPrepare()||!state.run.party.includes(p.id)||p.hp<=0||max||state.run.fruit<cost.fruit||p.training<cost.xp||!ExplorationUI.trainingMaterialsReady(state,cost)?'disabled':''}>${max?'Max level':'Train'}</button></div>`;
}
function refreshTrainingProgress(){
  const row=document.querySelector('[data-training-monkey]'),p=state?.collection[row?.dataset.trainingMonkey];if(!row||!p)return;
  row.querySelector('.training-meters').innerHTML=levelProgress(p);
  const cost=C.trainingCost(p),max=p.level>=C.CONFIG.maxLevel;
  row.querySelector('.training-summary').textContent=max?`Level ${p.level} · ${p.training??0} XP available`:`${cost.fruit} fruit + ${cost.xp} XP${ExplorationUI.trainingMaterialText(cost)?' + '+ExplorationUI.trainingMaterialText(cost):''} · ${p.training??0} XP available`;
  row.querySelector('[data-action="train"]').disabled=!canPrepare()||!state.run.party.includes(p.id)||p.hp<=0||max||state.run.fruit<cost.fruit||p.training<cost.xp||!ExplorationUI.trainingMaterialsReady(state,cost);
}
function equipmentPanel(p){return `<h2>Permanent equipment</h2>${EquipmentUI.renderEquipmentSlots(state,p)}${WorkshopUI.relicSlot(state,p)}<button type="button" data-action="pack" class="text-button wide">Mix resources in the Canopy Forge →</button>`;}
function companionDetails(p){return `<section class="companion-detail-view"><div class="section-title"><div><span class="eyebrow">TRAIL CREW</span><h2>Companion</h2></div><button type="button" data-action="companion-details-back">← Back</button></div><div class="companion-layout section-gap"><section class="panel companion-profile">${profile(p,true)}${Studio.galleryButton(p)}</section><section class="panel companion-controls"><div class="companion-sections" role="group" aria-label="Companion actions">${[['train','Train'],['abilities','Abilities'],['evolve','Evolve'],['equipment','Equip'],['sell','Sell']].map(([id,label])=>`<button data-action="companion-section" data-id="${id}" aria-pressed="${companionSection===id}">${label}</button>`).join('')}</div><div data-companion-readiness></div>${companionSection==='train'?trainingPanel(p):companionSection==='abilities'?`<div class="ability-section-heading"><h2>Four equipped abilities</h2><span>${C.unlocked(p).length} unlocked</span></div>${loadout(p)}`:companionSection==='evolve'?`<h2>Evolution paths</h2><p class="muted">Choose a form to compare stats and essence costs.</p>${evolutionOffers(p)}${progressionUI(p)}`:companionSection==='sell'?SalesUI.salePanelUI(state,p):equipmentPanel(p)}</section></div><section class="panel pt-notebook"><h3>Friendship & field skills</h3><div data-companion-friendship></div><details class="companion-details"><summary>Details · name & adventure records</summary><label for="monkey-nickname">Nickname</label><div class="input-row"><input id="monkey-nickname" maxlength="24" value="${esc(name(p))}"><button data-action="rename" data-id="${p.id}">Save</button></div><p class="fine">Highest discovered form: ${p.highestForm?esc(C.formName({...p,...p.highestForm})):esc(C.formName(p))}. Discovered paths remain after defeat.</p><div data-companion-memories></div></details>${profileTraits(p)}</section>${speciesHuntUI(state,p.species)}</section>`;}
function teamView(){
  const p=state.collection[selectedId]||active();selectedId=p.id;
  return `${companionDetailOpen?companionDetails(p):''}<div class="section-title"><div><span class="eyebrow">EXPEDITION TEAM</span><h2>Trail crew</h2></div><span class="tag">${team().length} / 3</span></div><div class="pt-team">${teamStrip('monkey-actions',true)}${PairUI.teamButton(state)}<div class="pt-loadout-title"><h3>Quick equip</h3><button data-action="pack">Open pack ›</button></div><div class="crew-equipment-overview">${team().map(monkey=>`<article><strong>${esc(name(monkey))}</strong>${EquipmentUI.renderCompactSlots(state,monkey)}${fillButton(monkey)}</article>`).join('')}</div></div>${crewPowerSummary()}${lineupForageOverview()}<p class="fine">${canSwap()?'Tap a portrait to swap, train, evolve or pick your leader.':'Finish the encounter to change your lineup.'}</p>${canSwap()&&team().length<3?'<button type="button" data-action="lineup-open-sanctuary">Add a companion from the Sanctuary</button>':''}<div data-saved-lineups></div>`;
}
function collectionDetail(id){
  const s=C.SPECIES[id];if(!s)return '';const individuals=collection().filter(p=>p.species===id),p=individuals.find(x=>x.id===selectedId)||individuals[0];
  if(p){selectedId=p.id;return `<section class="panel collection-detail" id="selected-companion" aria-label="Selected companion"><div class="collection-detail-heading"><span class="eyebrow">SELECTED COMPANION · ${esc(s.rarity)}</span><button type="button" class="text-button" data-action="collection-detail-close">Close details ×</button></div>${speciesHuntUI(state,id)}${individuals.length>1?`<div class="individual-tabs" aria-label="Your ${esc(s.name)} companions">${individuals.map(x=>`<button type="button" data-action="collection-individual" data-id="${x.id}" aria-pressed="${x.id===p.id}">${esc(name(x))} · Lv ${x.level}</button>`).join('')}</div>`:''}<div class="collection-detail-grid"><div class="selected-profile">${profile(p)}<p class="fine">Highest discovered form: ${esc(C.formName({...p,...p.highestForm}))}. ${team().some(x=>x.id===p.id)?'Traveling in your active team.':'Resting safely in your sanctuary.'}</p><button type="button" data-action="inspect-team" data-id="${p.id}" class="wide">Training, evolution & team →</button></div><div class="selected-loadout">${EquipmentUI.renderEquipmentSlots(state,p)}<div class="ability-section-heading"><h3>Four equipped abilities</h3><span>${C.unlocked(p).length} unlocked</span></div>${loadout(p)}</div></div><details class="collection-evolutions"><summary>Explore evolution paths</summary>${evolutionOffers(p)}</details></section>`;}
  const preview={species:id,types:s.types||[],stage:0,level:1};return `<section class="panel collection-detail undiscovered-detail" id="selected-companion" aria-label="Undiscovered species"><div class="collection-detail-heading"><span class="eyebrow">FIELD GUIDE · ${esc(s.rarity)} · UNDISCOVERED</span><button type="button" class="text-button" data-action="collection-detail-close">Close details ×</button></div>${Studio.galleryButton(preview)}${speciesHuntUI(state,id)}${ExplorationUI.explorationDetails(state,preview)}<div class="unknown-profile"><div class="species-hero">${portrait(preview)}<h2>${esc(s.name)}</h2><div class="type-chips">${chips(preview)}</div></div><div><span class="eyebrow">${esc(s.role)} · #${String(s.number).padStart(2,'0')}</span><h3>${esc(s.title||s.name)}</h3><p>${esc(s.trait)}</p>${rarityDetails(preview)}${lineupForagePanel(preview)}<p class="notice">${s.rarity==='ultra'?'An extraordinary boss companion. Look for a special Ultra map sighting and defeat its team to earn a guaranteed invitation.':'Explore the trail and befriend this species after a wild encounter to discover its forms and customize its techniques.'}</p><div class="stat-grid">${[['hp','Base HP'],['atk','Attack'],['def','Defense'],['speed','Speed']].map(([key,label])=>`<span><b>${C.stats(preview)[key]}</b>${label}</span>`).join('')}</div><h3>Species techniques</h3><p class="fine">${(s.learnset||[]).map(move=>esc(C.MOVES[move]?.name||move)).join(' · ')}</p></div></div></section>`;
}
let galleryState=null;
function showGallery(next,focus=''){
  galleryState=next;
  const pane=$('inspect-dialog'),inGallery=pane.open&&pane.classList.contains('pt-studio-dialog');
  const scroll=inGallery?pane.scrollTop:0;
  modal(Studio.studioView(state,next),'Form gallery','pt-studio-dialog');
  pane.scrollTop=scroll;
  if(focus)pane.querySelector(focus)?.focus({preventScroll:true});
}
function albumLinks(){
  const waiting=journeyView(state).waiting;
  return `<div class="pt-album-links">
    <button data-action="album-scroll">${enamel('album')}My cards</button>
    <button data-action="studio" data-id="${esc(active().id)}">${enamel('scarf')}Forms</button>
    <button data-action="stamp-book">${enamel('sun')}Trail stamps${waiting?`<b>${waiting}</b>`:''}</button>
    <button data-action="adventure-journal">${enamel('legacy')}Journal</button>
  </div>`;
}
function sanctuaryView(){
  if(collectionFilter==='sell')return SalesUI.saleSanctuaryUI(state,saleFilters,{portrait,power:powerOf});
  const roster=Object.entries(C.SPECIES),companions=collection(),powerRanks=rosterRanks(),rankById=new Map(powerRanks.map(row=>[row.monkey.id,row])),strongestBySpecies=new Map([...powerRanks].reverse().map(row=>[row.monkey.species,row])),strongest=id=>strongestBySpecies.get(id),owned=new Set(companions.map(p=>p.species)),ranks={common:1,uncommon:2,rare:3,ultra:4,mythic:5},search=collectionSearch.trim().toLowerCase(),individuals=id=>companions.filter(p=>p.species===id),latest=id=>Math.max(-1,...companions.map((p,i)=>p.species===id?i:-1)),level=id=>Math.max(0,...individuals(id).map(p=>p.level));
  let filtered=roster.filter(([id,s])=>(collectionFilter!=='owned'||owned.has(id))&&(!search||`${s.name} ${individuals(id).map(name).join(' ')}`.toLowerCase().includes(search))&&(collectionRarity==='all'||s.rarity===collectionRarity)&&(collectionElement==='all'||(s.types||[]).includes(collectionElement)||individuals(id).some(p=>p.types.includes(collectionElement))));
  filtered.sort(([a,sa],[b,sb])=>collectionSort==='power'?(strongest(b)?.power||0)-(strongest(a)?.power||0)||sa.number-sb.number:collectionSort==='level'?level(b)-level(a)||sa.number-sb.number:collectionSort==='rarity'?(ranks[sb.rarity]||0)-(ranks[sa.rarity]||0)||sa.number-sb.number:collectionSort==='recent'?latest(b)-latest(a)||sa.number-sb.number:sa.number-sb.number);
  let entries=collectionFilter==='owned'?filtered.flatMap(([id,s])=>individuals(id).filter(p=>(!search||`${s.name} ${name(p)}`.toLowerCase().includes(search))&&(collectionElement==='all'||p.types.includes(collectionElement))).map(p=>({id,s,p}))):filtered.map(([id,s])=>({id,s,p:(collectionSort==='power'?strongest(id)?.monkey:individuals(id).sort((a,b)=>b.level-a.level)[0])||{species:id,types:s.types||[],stage:0}}));
  if(collectionFilter==='owned')entries.sort((a,b)=>collectionSort==='power'?powerOf(b.p)-powerOf(a.p)||a.s.number-b.s.number:collectionSort==='level'?b.p.level-a.p.level||a.s.number-b.s.number:collectionSort==='rarity'?ranks[b.s.rarity]-ranks[a.s.rarity]||a.s.number-b.s.number:collectionSort==='recent'?companions.indexOf(b.p)-companions.indexOf(a.p):a.s.number-b.s.number);
  const perPage=12,pages=Math.max(1,Math.ceil(entries.length/perPage));collectionPage=C.clamp(collectionPage,0,pages-1);
  return `<div class="section-title"><div><span class="eyebrow">SANCTUARY</span><h2>Companion album</h2><p>${owned.size} / ${roster.length} species · ${companions.length} individuals</p></div><span class="collection-badge">${owned.size}<small>discovered</small></span></div>${albumLinks()}${StoryUI.bookLink(state,state.world.activeLand,{album:true})}${DeepUI.nestAtHome(state)}${AdventureUI.renderSanctuaryHome(state,{portrait,reducedMotion:prefs.reducedMotion||prefs.battery})}<details class="adv-original-favorites"><summary>Favorite companions & tribe recognition</summary>${FriendUI.renderSanctuary(state,{portrait,reducedMotion:prefs.reducedMotion||prefs.battery})}</details><div class="collection-power-summary"><span>Your crew <strong>${powerCount(startingPower())} power</strong></span><span>${companions.length} companions ranked by permanent power</span></div><div class="collection-toolbar panel" id="album-cards" tabindex="-1"><div class="segmented"><button data-action="collection-filter" data-id="owned" aria-pressed="${collectionFilter==='owned'}">Collected</button><button data-action="collection-filter" data-id="all" aria-pressed="${collectionFilter==='all'}">Field guide · ${roster.length}</button><button data-action="collection-filter" data-id="sell">Sell & reserve</button></div><label class="collection-search" for="collection-search">Search companions<input type="search" id="collection-search" placeholder="Search a species or nickname…" value="${esc(collectionSearch)}" autocomplete="off"></label><div class="collection-control-row"><label for="collection-element">Element<select id="collection-element" data-collection-control="element"><option value="all">All elements</option>${Object.entries(C.ELEMENTS).map(([key,e])=>`<option value="${key}" ${collectionElement===key?'selected':''}>${e.name}</option>`).join('')}</select></label><label for="collection-rarity">Rarity<select id="collection-rarity" data-collection-control="rarity">${[['all','All rarities'],['common','Common'],['uncommon','Uncommon'],['rare','Rare'],['ultra','Ultra']].map(([key,label])=>`<option value="${key}" ${collectionRarity===key?'selected':''}>${label}</option>`).join('')}</select></label><label for="collection-sort">Sort by<select id="collection-sort" data-collection-control="sort">${[['number','Field guide #'],['power','Highest power'],['level','Highest level'],['rarity','Rarest first'],['recent','Recently captured']].map(([key,label])=>`<option value="${key}" ${collectionSort===key?'selected':''}>${label}</option>`).join('')}</select></label></div><div class="collection-results"><span role="status">${entries.length} matching ${collectionFilter==='owned'?'companions':'species'}${collectionSearch?` for “${esc(collectionSearch)}”`:''}</span><button type="button" class="text-button" data-action="collection-reset">Reset filters</button></div></div>${selectedSpecies&&!owned.has(selectedSpecies)?collectionDetail(selectedSpecies):'<p class="collection-invitation">Tap a collected monkey for lineup options or Details.</p>'}<div class="collection-grid">${entries.slice(collectionPage*perPage,(collectionPage+1)*perPage).map(({id,s,p})=>{const members=individuals(id),ranked=rankById.get(p.id),ready=p.id?upgradeReadiness(p.id):{train:false,evolve:false},inLineup=state.run.party.includes(p.id);return `<button type="button" class="collection-card ${ExplorationUI.explorationRosterClass(p)} ${p.id===C.activeExplorer(state)?.id?'exploration-active':''} ${s.rarity==='ultra'?'ultra':''} ${members.length?'':'uncollected'} ${upgradeClasses(ready)}" data-action="${p.id?'monkey-actions':'species'}" data-id="${esc(p.id||id)}" data-species-id="${esc(id)}" ${p.id?`data-upgrade-monkey="${esc(p.id)}"`:''} aria-label="${esc(p.id?name(p):s.name)}, ${esc(s.rarity)}, ${p.id?`level ${p.level}, ${inLineup?'in lineup':'in Sanctuary'}`:'undiscovered'}"><span class="collection-number">${String(s.number).padStart(2,'0')}</span><span class="discovery-mark ${members.length?'discovered':''}">${members.length?'✓':'?'}</span>${habitatCard(p)}${ExplorationUI.explorationBadge(p,{selected:!!p.id&&p.id===C.activeExplorer(state)?.id})}${C.lineupForageProfile(p)?'<span class="lineup-forage-badge">Lineup forage</span>':''}<strong class="pt-visually-hidden">${esc(p.id?name(p):s.name)}</strong><small>${p.id?`Lv ${p.level} · ${inLineup?'In lineup':'Sanctuary'}`:'Undiscovered'}</small><span class="upgrade-statuses">${upgradeBadges(ready)}</span>${ranked?`<span class="collection-power" data-monkey-power="${ranked.power}" data-roster-rank="${ranked.rank}"><b>${powerCount(ranked.power)} power</b><small>#${ranked.rank} in sanctuary</small></span>`:''}<span class="rarity-label ${s.rarity}">${esc(s.rarity)}</span><span class="slot-elements">${(p.types||[]).map(t=>`<span style="color:${C.ELEMENTS[t].color}">${C.ELEMENTS[t].icon}</span>`).join('')||'◇'}</span></button>`;}).join('')}</div>${!entries.length?'<div class="collection-empty"><h3>No companions found</h3><p>Try another name, element, or rarity.</p><button type="button" data-action="collection-reset">Clear filters</button></div>':''}<div class="pagination"><button data-action="collection-page" data-id="-1" ${collectionPage===0?'disabled':''}>← Previous</button><span>${collectionPage+1} / ${pages}</span><button data-action="collection-page" data-id="1" ${collectionPage===pages-1?'disabled':''}>Next →</button></div><p class="fine">Power ranks compare your collected individuals; tied companions share a rank. Collected shows every individual, including duplicate species. Select Highest power to find your strongest companions. Your active expedition team holds up to three companions.</p>`;
}
function captureDisabled(c){return c.claimed||c.attempts>=c.maxAttempts||(!(c.ultra&&c.guaranteed)&&state.run.items.bondCharm<1);}
function capture(){const c=state.run.capture;if(!c)return '';return `<section class="panel capture-panel"><span class="eyebrow">VICTORY · ${c.candidates.length} AVAILABLE</span><h1>Invite a companion</h1><p>Choose one companion to invite.</p><div class="capture-candidates">${c.candidates.map(p=>{const chance=C.captureChance(state,p.id),duplicates=collection().filter(x=>x.species===p.species).length;return `<article class="capture-card"><div class="pt-candidate">${habitatCard(p,'victory')}<div><h2>${esc(species(p).name)}</h2><div class="type-chips">${chips(p)}</div><p>${esc(species(p).trait)}</p></div></div><div class="capture-odds"><strong>${Math.round(chance>1?chance:chance*100)}%</strong><span>${c.guaranteed?'Guaranteed invitation':`${Math.max(0,c.maxAttempts-c.attempts)} attempts left`}</span></div><label for="capture-name-${esc(p.id)}">Nickname <small>Optional · up to 24 characters</small></label><input id="capture-name-${esc(p.id)}" maxlength="24" placeholder="${esc(species(p).name)}">${duplicates?'<p class="fine">Duplicate species: keep the individual or choose species bond materials after recruitment.</p>':''}<button class="primary wide" data-action="befriend" data-id="${p.id}" ${captureDisabled(c)?'disabled':''}>${c.ultra&&c.guaranteed?'Invite Ultra · no charm needed':'Use 1 Bond Charm'}</button><p class="fine">${team().length<3?'An open team slot is available.':'Your team is full. New friends will join the Sanctuary.'}</p>${lineupForagePanel(p)}</article>`;}).join('')}</div><div class="capture-craft"><p>Bond Charms: <strong data-capture-charm-count>${state.run.items.bondCharm||0}</strong> · Fruit: <strong data-capture-fruit>${state.run.fruit}</strong> · Charm material: <strong data-capture-material>${state.run.items.charmMaterial||0}</strong></p><button type="button" data-action="craft-capture-bond" ${C.consumableCraftAvailability(state,'bondCharm').ok?'':'disabled'}>Craft Bond Charm · ${C.CONSUMABLE_RECIPES.bondCharm.fruit} fruit + ${C.CONSUMABLE_RECIPES.bondCharm.material} charm material</button><p class="fine" data-capture-craft-reason role="status">${esc(C.consumableCraftAvailability(state,'bondCharm').reason||'Ready to craft')}</p></div><p class="fine">Failures build persistent bad-luck protection. Combat bond bonuses improve the displayed chance.</p><button class="text-button" data-action="capture-skip">Continue without recruiting</button></section>${AdventureUI.renderTeamTechniqueFeedback(state)}${battleFeedback(state.run.lastBattleFeedback)}`;}
function camp(){const r=state.run;return `<section class="panel camp-panel">${vignette('camp','<span class="eyebrow">A SAFE PLACE TO PREPARE</span><h1>Canopy camp</h1>')}${DeepUI.deepPanel(state)}<p>${r.camp?.fullRecovery?'Your entire collection was restored to full health on arrival. ':''}${r.camp?.heals??0} camp recovery uses remain.</p>${r.camp?.equipmentReward?`<p class="notice">Supply Satchel · +${r.camp.equipmentReward.count} uncommon ${esc(C.ELEMENTS[r.camp.equipmentReward.element]?.name||'elemental')} essence.</p>`:''}${teamStrip('monkey-actions')}${team().map(p=>`<div class="item-card"><div><h3>${esc(name(p))}</h3><p>${Math.round(p.hp)} / ${pstats(p).hp} HP${p.hp<=0?' · Knocked out.':''}</p></div><button data-action="${p.hp<=0?'revive':'camp-heal'}" data-id="${p.id}" ${(p.hp<=0?!(r.items.revive>0):!(r.camp?.heals>0))?'disabled':''}>${p.hp<=0?`Revive (${r.items.revive||0})`:'Camp recovery'}</button></div>`).join('')}<div class="button-row section-gap"><button data-action="team">Manage team</button><button data-action="pack">Craft & prepare</button><button data-action="camp-leave" class="primary">Continue expedition</button></div><p class="fine">Your entire collection recovers on arrival. Change your lineup, use discounted forging, or trade fruit for essence before continuing.</p><div data-adventure-camp>${AdventureUI.renderCampMoments(state)}</div></section>${journal()}`;}
function suppliesHTML(){
  const html=PackUI.renderSupplies(state,state.collection[selectedId]||active(),{recipeId:supplyRecipe,essence:consumableEssence,pickupIcon,name});
  supplyMarkup=html;return html;
}
function rememberPackFocus(){
  const el=document.activeElement;if(!el?.closest('#pack-content'))return null;
  return {id:el.id,action:el.dataset.action,itemId:el.dataset.id,scroll:window.scrollY};
}
function restorePackFocus(focus){
  if(!focus)return;
  const el=focus.id?$(focus.id):focus.action?document.querySelector(`#pack-content [data-action="${CSS.escape(focus.action)}"]${focus.itemId!==undefined?`[data-id="${CSS.escape(focus.itemId)}"]`:''}`):null;
  const target=el?.disabled?document.querySelector(`[data-supply-card="${CSS.escape(focus.itemId||'')}"] [data-action="supply-recipe"]`)||$('supply-target'):el||document.querySelector(`[data-supply-card="${CSS.escape(focus.itemId||'')}"] [data-action="supply-recipe"]`)||$('supply-target');
  target?.focus({preventScroll:true});window.scrollTo(0,focus.scroll);
}
function refreshSupplies(){
  const panel=document.querySelector('.pack-supplies-panel');if(!state||!panel)return;
  const previous=supplyMarkup,focus=rememberPackFocus(),html=suppliesHTML();
  if(previous===html)return;panel.outerHTML=html;restorePackFocus(focus);
}
function switchPackSection(section,{focusTab=true}={}){
  if(!['supplies','equipment','forge','materials'].includes(section))return;
  if(tab==='pack')packScroll[packSection]=window.scrollY;
  tab='pack';packSection=section;render();window.scrollTo(0,section==='forge'?0:packScroll[section]||0);
  if(focusTab)$(`pack-tab-${section}`)?.focus({preventScroll:true});
}
function packMaterials(){
  const rows=Forge.forgeInventory(state).filter(row=>row.kind!=='equipment'&&(row.kind!=='item'||['item:charmMaterial','item:ingot','item:starOre','item:crownCore'].includes(row.id)));
  return `<section class="panel pack-materials-panel"><span class="eyebrow">GATHERED ALONG THE WAY</span><h2>Crafting materials</h2><p class="muted">Select a material to see what it makes. Fruit, essence and charm material also craft your trail supplies.</p><div class="pack-material-grid">${rows.map(row=>`<button type="button" class="material-pack-tile rarity-${esc(row.rarity)}" data-action="pack-material" data-id="${esc(row.id)}" aria-label="${esc(row.name)}, ${row.owned} owned. See crafting uses.">${ForgeUI.forgeResourceArt(row)}<strong>${esc(row.name)}</strong><small class="material-crafting-value">${row.value} forge value</small><span>×${row.owned}</span></button>`).join('')}</div></section>
    <details class="pack-exchanges"><summary>Trade materials & original recipes</summary><div class="pack-crafting two-col"><div class="stack">${essenceMarket()}<section class="panel"><h2>Essence exchange</h2><p class="muted">Exchange 4 spare essence for 1 of another element.</p><div class="exchange-grid"><label>Give essence<select id="exchange-from">${Object.entries(C.ELEMENTS).map(([id,e])=>`<option value="${id}">${e.name} (${state.run.essence[id]??0})</option>`).join('')}</select></label><span>→</span><label>Receive essence<select id="exchange-to">${Object.entries(C.ELEMENTS).map(([id,e])=>`<option value="${id}" ${id==='earth'?'selected':''}>${e.name}</option>`).join('')}</select></label></div><p class="fine" data-exchange-reason></p><button data-action="exchange" class="wide">Exchange essence</button><details class="pack-supplies"><summary>Original fragment recipes</summary><p class="fine">Use saved fragments for these original recipes or mix them in the forge.</p>${['fang','shell','heart','wind','satchel'].map(id=>`<button class="craft-gear" data-action="craft" data-id="${id}">Craft ${esc(C.GEAR[id].name)} <span>${state.meta.fragments?.[id]||0} / ${C.CONFIG.fragmentCost} fragments</span></button><p class="fine">${!canPrepare()?'Finish the encounter to craft equipment.':state.meta.gear[id]>=12?'Maximum rank reached.':(state.meta.fragments?.[id]||0)<C.CONFIG.fragmentCost?'Gather more fragments to craft this equipment.':'Ready to craft.'}</p>`).join('')}</details></section></div></div></details><details class="pack-exchanges"><summary>Forge Reserve · permanent materials</summary>${SalesUI.reserveUI(state)}</details>`;
}
function showPackMaterial(id){
  const row=Forge.forgeInventory(state).find(row=>row.id===id);if(!row)return;
  const recipes=id==='item:charmMaterial'?['bondCharm','revive']:id==='fruit'?['berry','revive','bondCharm']:row.kind==='essence'?['berry','revive']:[];
  modal(`<div class="pack-material-detail">${ForgeUI.forgeResourceArt(row)}<span class="eyebrow">CRAFTING MATERIAL</span><h2>${esc(row.name)}</h2><p><strong>×${row.owned} owned</strong> · ${row.value} forge value each</p><p>${recipes.length?'Use this material for trail supplies or mix it in the equipment forge.':'Mix this material in the equipment forge. Equipment and species fragments keep their original uses.'}</p><div class="button-row">${recipes.map(recipe=>`<button type="button" data-action="consumable-open-craft" data-id="${recipe}" ${row.kind==='essence'?`data-essence="${esc(row.element)}"`:''}>Craft ${esc(C.ITEMS[recipe].name)}</button>`).join('')}<button type="button" data-action="pack-add-forge" data-id="${esc(id)}" ${row.owned>0?'':'disabled'}>Add to Forge</button></div>${row.owned>0?'':'<p class="fine">Gather this material on the trail before adding it to the forge.</p>'}</div>`,row.name);
}
function pack(){
  const p=state.collection[selectedId]||active();
  const content=packSection==='forge'?`<div id="pack-forge"><div data-forge-result>${forgeResultHidden===state.meta.forge?.last?.operationId?'':EquipmentUI.renderForgeResult(state,p,{unsaved:forgeUnsaved})}</div>${ForgeUI.renderForge(state,forgeMix,{busy:forgeBusy,unsaved:forgeUnsaved})}</div>`:packSection==='equipment'?`${InventoryUI.renderInventory(state,inventoryPrefs,{portrait})}<details class="panel pack-equipment-current"><summary>Current loadout · ${esc(name(p))}</summary><div class="equipment-team-targets">${team().map(monkey=>`<button type="button" data-action="pack-equipment-monkey" data-id="${esc(monkey.id)}" aria-pressed="${monkey.id===p.id}">${portrait(monkey)}<strong>${esc(name(monkey))}</strong></button>`).join('')}</div>${EquipmentUI.renderEquipmentSlots(state,p)}</details>`:packSection==='materials'?WorkshopUI.workshopHeader(state,p)+packMaterials():suppliesHTML();
  return `<div class="pack-hub">${PackUI.renderPackNav(packSection)}<div id="pack-content" role="tabpanel" tabindex="0" aria-labelledby="pack-tab-${packSection}">${content}</div></div>`;
}
function essenceMarket(){
  const offers=CampExchange.exchangeOffers(state);
  return `<section class="panel essence-market"><span class="eyebrow">ESSENCE TRADING</span><h2>Trade spare supplies.</h2><p class="muted">Choose any essence, including scarce Earth, Ice, Light and Shadow. Fruit trades cost less at camp.</p><label for="essence-offer">What to trade<select id="essence-offer">${offers.map(row=>`<option value="${esc(row.id)}">${esc(row.name)}</option>`).join('')}</select></label><div class="forge-filter-row"><label for="essence-element">Receive<select id="essence-element">${['earth','ice','light','shadow','leaf','fire','water','storm'].map(id=>`<option value="${id}">${C.ELEMENTS[id].name} essence</option>`).join('')}</select></label><label for="essence-quantity">Number of trades<input type="number" id="essence-quantity" value="1" min="1" max="25" step="1" inputmode="numeric"></label></div><div data-essence-trade-preview aria-live="polite"></div><button type="button" data-action="essence-buy" class="wide">Trade for essence</button></section>`;
}
function refreshEssenceTrade(){
  const panel=document.querySelector('.essence-market');if(!state||!panel)return;
  const offer=CampExchange.exchangeOffers(state).find(row=>row.id===$('essence-offer').value),quantity=Number($('essence-quantity').value),element=$('essence-element').value,valid=Number.isInteger(quantity)&&quantity>=1&&quantity<=25;
  const costs=offer?.costSummary||[],enough=valid&&costs.every(row=>row.owned>=row.count*quantity),allowed=['trail','camp'].includes(state.run.phase),amount=(offer?.amount||0)*(valid?quantity:1);
  const costText=costs.map(row=>`${row.count*(valid?quantity:1)} ${esc(row.name)} (${row.owned} owned)`).join(' + ');
  panel.querySelector('[data-essence-trade-preview]').innerHTML=`<p><strong>Receive ${amount} ${C.ELEMENTS[element]?.name||''} essence</strong><br>Pay ${costText}</p><p class="fine">${!allowed?'Finish the encounter to trade.':!valid?'Choose 1–25 whole trades.':!enough?'Gather enough supplies for this trade.':state.run.phase==='camp'&&offer?.id==='fruit'?'Camp discount applied to fruit cost.':'Trade only what you can spare for upgrades and recovery.'}</p>`;
  panel.querySelector('[data-action="essence-buy"]').disabled=!allowed||!enough||!offer;
}
function refreshForge(){if(state)forgeController.refresh();}
function updateForgeMix(){refreshForge();}
function showGearPicker(){if(gearPicker)modal(EquipmentUI.renderGearPicker(state,gearPicker),'Choose equipment','forge-dialog');}
function showForgeOdds(){modal(ForgeUI.renderForgeOdds(state,forgeMix,forgeOdds),'Crafting item probabilities','forge-dialog forge-odds-dialog');}
function saveInventoryPreferences(){try{localStorage.setItem(inventoryPreferenceKey,JSON.stringify(inventoryPrefs));}catch{}}
function refreshInventory(){
  const grid=document.querySelector('[data-inventory-grid]');if(!grid||!state)return;
  const rows=InventoryUI.inventoryGroups(state,inventoryPrefs),keys=new Set(rows.map(row=>row.key)),existing=new Map([...grid.children].filter(el=>el.dataset.inventoryKey).map(el=>[el.dataset.inventoryKey,el]));
  for(const child of [...grid.children])if(!keys.has(child.dataset.inventoryKey))child.remove();
  rows.forEach((row,index)=>{const old=existing.get(row.key);let node=old;if(!old||old.dataset.inventoryState!==InventoryUI.inventoryTileFingerprint(row)){const holder=document.createElement('template');holder.innerHTML=InventoryUI.renderInventoryTile(state,row,{portrait});node=holder.content.firstElementChild;if(old?.isConnected)old.replaceWith(node);}if(grid.children[index]!==node)grid.insertBefore(node,grid.children[index]||null);});
  if(!rows.length)grid.innerHTML=InventoryUI.renderInventoryGrid(state,inventoryPrefs,{portrait});
  const count=document.querySelector('[data-inventory-count]');if(count)count.textContent=`${rows.length} equipment groups · select an item to inspect and equip`;
  const summary=document.querySelector('.inventory-filters>summary');if(summary){const filters=inventoryPrefs.rarities.length+inventoryPrefs.affinities.length+inventoryPrefs.purposes.length+(inventoryPrefs.status!=='all')+(inventoryPrefs.collection!=='owned');summary.textContent=`Filters${filters?' · '+filters:''}`;}
  hydrateHostedPortraits(grid,{reducedMotion:true});
}
function showEquipmentItem({preserveScroll=true}={}){
  if(!equipmentSelection)return;const dialog=$('inspect-dialog'),scroll=preserveScroll&&dialog.classList.contains('inventory-detail-dialog')?dialog.scrollTop:0;
  modal(InventoryUI.renderItemDetails(state,equipmentSelection,{portrait,eligibleElements:eligibleCompassElements(state,equipmentSelection.itemId)}),'Equipment details','inventory-detail-dialog');
  const detail=$('dialog-content').querySelector('[data-equipment-detail]');if(detail){equipmentSelection.copyId=detail.dataset.copyId;equipmentSelection.monkeyId=detail.dataset.monkeyId;equipmentSelection.slot=detail.dataset.slot;}
  dialog.scrollTop=scroll;
}
function openEquipmentItem(itemId,{tier=0,copyId=null,monkeyId=null,slot=null,fromOdds=false}={}){
  if(!C.GEAR[itemId])return;equipmentScroll=window.scrollY;equipmentSelection={itemId,tier,copyId,monkeyId:monkeyId||selectedId,slot,fromOdds};showEquipmentItem({preserveScroll:false});
  if(equipmentSelection.copyId){EquipmentInventory.setEquipmentCopyFlag(state,equipmentSelection.copyId,'isNew',false);refreshInventory();void checkpoint(true);}
}
function openMerchant(id){
  if(social.busy)throw Error('Return from the current battle before trading.');
  if(merchantUnsaved&&merchantLocation!==id)throw Error('Retry saving your current purchase before visiting another merchant.');
  if(merchantLocation!==id)merchantPayment={};merchantLocation=id;
  modal(renderMerchant(state,id,merchantPayment,{busy:merchantBusy,unsaved:merchantUnsaved}),'Merchant · Pack barter','world-location-dialog');
}
async function buyFromMerchant(offerId){
  if(merchantBusy)return;merchantBusy=true;
  try{
    if(!merchantUnsaved){Merchant.purchaseMerchant(state,merchantLocation,offerId,merchantPayment,Merchant.nextMerchantOperationId(state));merchantPayment={};merchantUnsaved=true;}
    openMerchant(merchantLocation);vault.localOK=false;await checkpoint(true);
    if(vault.localOK){merchantUnsaved=false;toast('Purchase saved. Any unspent barter value stays as merchant credit.');}
    else toast('Purchase held here. Retry saving before buying again.');
  }finally{merchantBusy=false;render();openMerchant(merchantLocation);}
}
async function rollForge(){
  if(forgeBusy)return;forgeBusy=true;refreshForge();
  try{
    if(!forgeUnsaved){Forge.craftForge(state,forgeMix,Forge.nextForgeOperationId(state));forgeMix={};forgeResultHidden=null;forgeUnsaved=true;}
    // Keep this result and block further rolls until its device checkpoint succeeds.
    vault.localOK=false;await checkpoint(true);
    if(vault.localOK){forgeUnsaved=false;toast('Equipment crafted and saved.');}
    else toast('Crafted item is held here. Retry saving before crafting again.');
  }finally{forgeBusy=false;render();}
}

function recordRows(records){return records?.length?records.map((h,i)=>`<div class="record"><span class="tag">${i+1}</span><div><strong>${esc(h.name)}</strong><small>${esc(h.form)} · ${Number(h.feet).toLocaleString()} ft · ${Number(h.wins)} wins${h.mode==='practice'?' · PRACTICE':''}</small></div><b>${Number(h.score).toLocaleString()}</b></div>`).join(''):'<p class="muted">Finish an expedition to record its story here.</p>';}
function records(){return `${TrailDesk.walkNav(state)}<div class="button-row"><button data-action="legacy-open">Legacy · Trail Wisdom</button><button data-action="legacy-history">Expedition History</button></div><h2>Your trail stories</h2><div class="stat-grid"><span><b>${state.meta.best.toLocaleString()}</b>Best score</span><span><b>${state.meta.runs}</b>Expeditions</span><span><b>${state.meta.legacy}</b>Legacy</span><span><b>${collection().length}</b>Companions</span></div>${recordRows(state.meta.history)}<h3 class="section-gap">Wild Companions leaderboard</h3><p class="fine">Regular expeditions only. Casual client-reported scores; no coordinates are published.</p><button class="wide" data-action="scores" ${state.mode==='practice'?'disabled':''}>Refresh leaderboard</button>${scores?recordRows(scores):''}`;}
function settings(){return `<h2>Make the trail yours</h2><button data-action="element-help">Help · Element counters</button><p class="muted">Effects are optional. Tracking runs only in the foreground.</p><p class="fine">Switching browsers or using incognito? Choose Sync now and wait for Cloud synced before leaving this browser.</p><label for="difficulty-setting">Expedition difficulty<select id="difficulty-setting" ${state.run.distance>0&&state.run.phase!=='dead'?'disabled':''}>${[['relaxed','Relaxed'],['standard','Standard'],['challenging','Challenging']].map(([id,label])=>`<option value="${id}" ${state.difficulty===id?'selected':''}>${label}</option>`).join('')}</select><small>Choose before walking or after an expedition ends. Enemy depth stays tied to distance.</small></label>${state.mode==='gps'?`<label class="setting-row"><span><strong>Treadmill mode</strong><small>Use phone motion for indoor walks. Your current tracker stays on until the other one is ready.</small><small data-source-status role="status">${esc(sourceStatus())}</small></span><input type="checkbox" role="switch" data-treadmill-toggle ${isTreadmill()?'checked':''}></label>`:''}${[['strongOutlines','Stronger monkey outlines','Add a dark outer edge and a bright inner rim on every background.'],['reducedMotion','Reduced motion','Still portraits and simpler transitions.'],['battery','Battery saving','Limit ambient animations and effects.'],['sound','Sound effects','Quiet discovery and battle notes.'],['vibration','Vibration','A short tap when supplies arrive.'],['keepAwake','Keep screen awake','Optional while tracking; your browser may release it.'],['precisionTiming','Optional timing meter','Tap to improve selected attacks or blocks. Skipping performs the normal technique.'],['assistedTiming','Assisted timing','Automatically handles timing when the optional meter is enabled. Online battles always stay turn based.']].map(([id,label,desc])=>`<label class="setting-row"><span><strong>${label}</strong><small>${desc}</small></span><input type="checkbox" data-pref="${id}" ${prefs[id]?'checked':''}></label>`).join('')}<div class="button-row section-gap"><button data-action="export">Export encrypted backup</button><button data-action="sync">Sync now</button></div><button class="text-button wide" data-action="activity-open">Trail activity & saved moments</button><button class="text-button wide" data-action="legacy-open">Legacy · Trail Wisdom upgrades</button><button class="text-button wide" data-action="legacy-history">Expedition History</button><button class="text-button wide" data-action="records">Trail stories & leaderboard</button><button class="text-button wide" data-action="save-recovery">Review saved backups</button><button class="text-button wide" data-action="start-menu">Return to starting menu</button>`;}
async function showSaveRecovery(){
  const owner=vault,copies=await owner.recoveryCopies();if(owner!==vault)return;
  const balance=(essence,uncommon,type)=>`${essence?.[type]??0}${uncommon?.[type]?` + ${uncommon[type]} uncommon`:""}`;
  const currentUncommon=Object.fromEntries(Object.keys(C.ELEMENTS).map(type=>[type,state.run.forgeMaterials?.["essence:"+type]||0]));
  modal(`<section class="save-recovery"><span class="eyebrow">SAVED ON THIS DEVICE</span><h2>Review saved backups</h2><p>Compare the essence in each saved copy with your current inventory. Export a copy to restore through Import backup on the starting menu. Exporting keeps your current game as it is.</p>${copies.map(row=>`<article class="recovery-copy"><h3>${({backup:"Previous device checkpoint",recovery:"Saved recovery copy","reopen-backup":"Retained before reopening"})[row.source]}</h3><p class="fine">Expedition ${row.expedition} · ${esc(row.phase)} · ${row.fruit} fruit</p><table><thead><tr><th scope="col">Essence</th><th scope="col">This backup</th><th scope="col">Current</th></tr></thead><tbody>${Object.entries(C.ELEMENTS).map(([type,e])=>`<tr><th scope="row">${esc(e.name)}</th><td>${balance(row.essence,row.forgeEssence,type)}</td><td>${balance(state.run.essence,currentUncommon,type)}</td></tr>`).join("")}</tbody></table><button type="button" data-action="recovery-export" data-id="${row.source}" data-checkpoint="${esc(row.checkpointId)}">Export this backup</button></article>`).join("")||`<p class="notice">No readable backup was found for this save on this device.</p>`}<button type="button" class="wide" data-action="settings">Back to Settings</button></section>`,"Saved backups");
}
function death(){return LegacyUI.renderExpeditionComplete(state,{portrait})+journal();}
function refreshCraftButtons(){
  if(!state)return;
  document.querySelectorAll('#view [data-action="craft"]').forEach(b=>{b.disabled=!canPrepare()||(state.meta.fragments[b.dataset.id]||0)<C.CONFIG.fragmentCost||state.meta.gear[b.dataset.id]>=12;});
  refreshSupplies();refreshMaterialExchange();
}
function refreshMaterialExchange(){
  const button=document.querySelector('[data-action="exchange"]');if(!button||!state)return;
  const from=$('exchange-from').value,to=$('exchange-to').value;
  const reason=!canPrepare()?'Exchange essence on the trail or at camp.':from===to?'Choose two different elements.':(state.run.essence[from]||0)<4?'Gather at least 4 of the essence you want to give.':'';
  button.disabled=!!reason;document.querySelector('[data-exchange-reason]').textContent=reason||'Ready to exchange 4 essence for 1.';
}
function renderGPS(){
  const pending=walking.pending?.source;
  document.querySelectorAll('[data-treadmill-toggle]').forEach(input=>{
    input.checked=pending?pending==='treadmill':isTreadmill();
    input.setAttribute('aria-busy',String(!!pending));
    input.closest('label')?.classList.toggle('is-acquiring',!!pending);
  });
  for(const status of document.querySelectorAll('[data-source-status]'))status.textContent=sourceStatus();
  refreshTreadmillControls($('view'),{...treadmillHeading,steps:treadmillSteps,active:pedometer.active});if(state)$('mode-label').textContent=state.mode==='practice'?'PRACTICE · UNRANKED':isTreadmill()?'TREADMILL · FOREGROUND ONLY':'GPS · FOREGROUND ONLY';if(state)refreshFruitBasket(state);refreshAdventureJournalProgress();refreshLineupRecovery();refreshLineupForaging();refreshUpgradeIndicators();refreshForge();refreshEssenceTrade();refreshCraftButtons();if(state){refreshRegionalProgress(state);WorldUI.refreshLivingWorldProgress(state);const goals=document.querySelector('[data-walk-goals]');if(goals&&tab!=='walk')goals.innerHTML=pinnedGoalUI();}refreshTrainingProgress();refreshChallengeProgress();if(state)refreshQuestBoard();refreshEssenceProgress();if(state)void social.heartbeat();updateLandMotion();renderLocation();if($('gps-status'))$('gps-status').textContent=state?.mode==='practice'?'':sourceStatus();if($('gps-meta'))$('gps-meta').textContent=gpsInfo.mph==null?'':`${gpsInfo.mph.toFixed(1)} mph`;if($('tracking-button'))$('tracking-button').textContent=trackingActive()?'Pause walking':'Start walking';if($('walking-state'))$('walking-state').textContent=state?.mode==='practice'?'Practice':trackingActive()?'Walking':'Paused';if($('gps-quality'))$('gps-quality').textContent=state?.mode==='practice'?'Unranked trail':isTreadmill()?'Phone step tracking':gpsInfo.accuracy==null?'GPS waiting':`GPS ±${Math.round(gpsInfo.accuracy)} m`;}
function render(){
  const previousPhase=document.body.dataset.trailPhase;
  const onWalk=document.body.dataset.trailTab==='walk';
  const previousPath=previousScene($('view'));
  const openedFolds=[...$('view').querySelectorAll('[data-fold][open]')].map(el=>el.dataset.fold);
  const oldMap=$('view').querySelector('.terrain-map'),camera=oldMap?{id:oldMap.dataset.land,east:Number(oldMap.dataset.mapEast),north:Number(oldMap.dataset.mapNorth),scale:Number(oldMap.dataset.mapScale)}:null;
  if(!state)return;observeMilestones();menuProgressPending=false;document.body.classList.add('in-game');document.body.classList.toggle('is-walk',tab==='walk');document.body.dataset.trailTab=tab;document.body.dataset.trailPhase=state.run.phase;document.body.classList.toggle('is-forge',tab==='pack'&&packSection==='forge');$('creature-label').textContent=`${state.name} · ${state.mode==='practice'?'Practice sanctuary':'Expedition '+state.meta.runs}`;document.querySelectorAll('[data-action="tab"]').forEach(b=>b.setAttribute('aria-current',b.dataset.id===tab?'page':'false'));
  const walkingControls=isTreadmill()?$('view').querySelector('.tracking-controls[data-walking-source="treadmill"]'):null;
  const walkingFocus=walkingControls?.contains(document.activeElement)?document.activeElement:null;
  $('view').innerHTML=tab==='walk'?walk():tab==='team'?teamView():tab==='sanctuary'?sanctuaryView():tab==='social'?socialPage():pack();
  for(const pane of $('view').querySelectorAll('[data-fold]'))pane.open=openedFolds.includes(pane.dataset.fold);
  const nextControls=$('view').querySelector('.tracking-controls');if(walkingControls&&nextControls)nextControls.replaceWith(walkingControls);
  if(walkingFocus?.isConnected)walkingFocus.focus({preventScroll:true});
  refreshCraftButtons();
  if(state.run.phase==='battle'&&(!state.run.battle.ready||state.run.battle.itemUsedRound===state.run.battle.round))document.querySelectorAll('#view [data-action="item"]').forEach(b=>b.disabled=true);
  document.querySelectorAll('#view [data-action="item"][data-id="bondCharm"]').forEach(b=>{b.disabled=true;b.textContent='Befriend';});
  hydrateAdventureSurfaces();renderGPS();renderLocation();hydrateHostedPortraits($('view'),{reducedMotion:prefs.reducedMotion||prefs.battery});
  if(onWalk&&tab==='walk'&&previousPhase&&previousPhase!==state.run.phase){
    // The next decision belongs at the start of its screen. A tall expedition
    // can otherwise land a player deep in the previous turn's scroll offset.
    window.scrollTo({top:0,left:0,behavior:'instant'});
  }
  if(!prefs.reducedMotion&&!prefs.battery)followScene($('view'),previousPath);
  const map=$('view').querySelector('.terrain-map'),layer=map?.querySelector('.terrain-camera');
  if(camera&&layer&&typeof layer.animate==='function'&&camera.id===map.dataset.land&&camera.scale===Number(map.dataset.mapScale)&&!prefs.reducedMotion&&!prefs.battery&&!document.hidden&&!matchMedia('(prefers-reduced-motion: reduce)').matches){
    const x=(Number(map.dataset.mapEast)-camera.east)*camera.scale,y=(camera.north-Number(map.dataset.mapNorth))*camera.scale,distance=Math.hypot(x,y);
    if(distance>0&&distance<=75)layer.animate([{transform:`translate(${x}px,${y}px)`},{transform:'translate(0,0)'}],{duration:450,easing:'cubic-bezier(.2,.7,.3,1)'});
  }
}
let pairSelection;
function showPairs(next,button){
  pairSelection=next;
  const dialog=$('inspect-dialog'),scroll=button?dialog.scrollTop:0;
  modal(PairUI.room(state,next),'Sidekicks','pt-pair-dialog');
  const target=button&&dialog.querySelector(`[data-action="pair-select"][data-field="${CSS.escape(button.dataset.field)}"][data-id="${CSS.escape(button.dataset.id)}"]`);
  dialog.scrollTop=scroll;
  if(target&&!target.disabled)target.focus({preventScroll:true});
  else {
    const head=dialog.querySelector('.pt-pair-heading h2');
    head.tabIndex=-1;head.focus({preventScroll:true});
  }
}
function filterPairs(e){
  const el=e.target;
  if(!pairSelection||!el.closest('.pt-pair-room'))return;
  const key=e.type==='input'&&el.matches('[data-pair-search]')?'query':e.type==='change'&&el.dataset.pairFilter;
  if(!key)return;
  pairSelection=Pair.changePair(state,pairSelection,key,el.value);
  const target=$('dialog-content').querySelector('[data-pair-grid]');
  target.innerHTML=PairUI.grid(state,pairSelection);
  hydrateHostedPortraits(target,{reducedMotion:prefs.reducedMotion||prefs.battery});
}
$('dialog-content').addEventListener('input',filterPairs);
$('dialog-content').addEventListener('change',filterPairs);
function showPairTurn(move,technique='',preferred=''){
  const dialog=$('inspect-dialog'),scroll=preferred?dialog.scrollTop:0;
  const targets={host:$('host-ally')?.value,rider:$('rider-ally')?.value};
  modal(PairUI.turn(state,move,technique,preferred,targets),'Paired turn','pt-pair-dialog');
  dialog.scrollTop=scroll;
  if(preferred)dialog.querySelector('[data-action="pair-move"][aria-pressed=true]')?.focus({preventScroll:true});
}

function modal(content,label='Trail details',className=''){
  if(className!=='adventure-dialog')adventureDialog=null;
  const dialog=$('inspect-dialog');if(!dialog.open){const el=document.activeElement;modalReturnFocus={element:el,monkeyId:el?.dataset?.monkey,slot:el?.dataset?.abilitySlot};}
  // Defer unlock announcements during menus. Live walking finds stay visible.
  const notice=$('discovery-popup');
  if(notice.matches(':popover-open')&&(discoveryQueue.current?.kind!=='discovery'||className==='presentation-dialog')){
    clearTimeout(discoveryTimer);discoveryTimer=null;
    notice.hidePopover();notice.hidden=true;
  }
  dialog.className=className;$('dialog-content').innerHTML=content;dialog.setAttribute('aria-label',label);if(!dialog.open)dialog.showModal();
  // Dialog scroll belongs to the view that opened it. In particular, the
  // commit button at the bottom of a preview must not crop the new form.
  if(['pt-evolution-dialog','presentation-dialog','pt-studio-dialog'].includes(className)){
    const intro=dialog.querySelector('#dialog-content .eyebrow');
    if(intro){intro.tabIndex=-1;intro.focus({preventScroll:true});}
    dialog.scrollTop=0;
  }
  syncSocialOverlay();const popup=$('discovery-popup');if(popup.matches(':popover-open')){popup.hidePopover();if(className==='presentation-dialog'||className.startsWith('pt-'))popup.hidden=true;else popup.showPopover();}hydrateHostedPortraits($('dialog-content'),{reducedMotion:prefs.reducedMotion||prefs.battery});
}
function closeModal(){
  adventureDialog=null;
  const revealId=$('dialog-content').querySelector('[data-reveal-id]')?.dataset.revealId;if(revealId&&state){P.acknowledgeReveal(state,revealId);void checkpoint(true);}
  const inventoryDialog=$('inspect-dialog').classList.contains('inventory-detail-dialog'),closedItem=equipmentSelection?.itemId,landscapeDialog=$('inspect-dialog').matches('.lands-dialog,.pt-board-dialog,.compass-dialog');
  const stopped=ultraConfirm;ultraConfirm=false;$('inspect-dialog').close();
  if(!discoveryTimer&&(discoveryQueue.current||discoveryQueue.entries().length))showNextDiscovery();
  syncSocialOverlay();pendingMove=null;abilityEditor=null;gearPicker=null;equipmentSelection=null;
  if(menuProgressPending)render();const focus=modalReturnFocus;modalReturnFocus=null;
  if(focus?.element?.isConnected)focus.element.focus({preventScroll:true});else if(inventoryDialog&&closedItem)document.querySelector(`[data-inventory-grid] [data-id="${CSS.escape(closedItem)}"]`)?.focus({preventScroll:true});else if(focus?.monkeyId&&focus.slot!==undefined)document.querySelector(`[data-action="ability-open"][data-monkey="${CSS.escape(focus.monkeyId)}"][data-ability-slot="${focus.slot}"]`)?.focus();
  if(inventoryDialog)window.scrollTo(0,equipmentScroll);if(landscapeDialog&&!focus?.element?.isConnected)document.querySelector('[data-action="lands"]')?.focus();if(stopped&&trackingActive())pause('Ultra confirmation closed · Start walking to resume.');
}
function switchPreview(id){const p=state.collection[id],e=state.run.battle.enemy;modal(`<span class="eyebrow">${pendingMove?'RELAY TARGET':'SWITCH PREVIEW'}</span>${profile(p)}<div class="notice">${pendingMove?`${esc(C.MOVES[pendingMove].name)} will bring this teammate in.`:'Switching spends this turn. The incoming teammate may receive the enemy attack.'} Status effects remain attached.</div><h3>Incoming matchup</h3><div class="matchups">${e.types.map(t=>`<span style="color:${C.ELEMENTS[t].color}">${C.ELEMENTS[t].name} ×${C.effectiveness(t,p.types)}</span>`).join('')}</div><p class="fine">${state.run.battle.hazard?`Entry hazard: ${esc(state.run.battle.hazard.name||state.run.battle.hazard)}`:'No entry hazard is visible.'}</p><button class="primary wide" data-action="switch-confirm" data-id="${id}">${pendingMove?'Use relay ability':'Confirm switch · uses turn'}</button>`,'Switch teammate');}
function openEvolution(type,id){
  const p=state.collection[id],o=C.evolutionPreview(state,type,id);if(!o)return;
  const preview=o.monkey||o.preview||{...p,types:o.types||[type],stage:p.stage+1},level=o.level??o.requiredLevel??3,ready=canPrepare()&&state.run.party.includes(p.id)&&p.hp>0&&p.level>=level&&Object.entries(o.cost||{}).every(([t,n])=>(state.run.essence[t]||0)>=n);
  modal(`<span class="eyebrow">EVOLUTION PREVIEW · STAGE ${preview.stage}</span><div class="pt-dais pt-offer-hero" style="--affinity:${C.ELEMENTS[type].color}"><span class="pt-rings" aria-hidden="true"></span>${mantle(preview,type)}${portrait(preview)}<b>${esc(o.name)}</b></div>${evolutionGains(p,o)}<h3>Essence needed</h3>${evolutionEssence(o)}<p class="fine">Requires level ${level} · your companion is level ${p.level}. ${preview.stage===1?'First evolution needs only 6 of each required essence.':''}</p><h3>${esc(o.specialization||C.ELEMENTS[type].name+' path')}</h3><p>${esc(o.desc||o.passive||'A new combat specialization, silhouette and elemental techniques.')}</p><div class="matchups">${Object.keys(C.ELEMENTS).map(t=>`<span style="color:${C.ELEMENTS[t].color}">${C.ELEMENTS[t].name} ×${C.effectiveness(t,preview.types)}</span>`).join('')}</div><h3 class="section-gap">New ability decisions</h3><p>${(o.moves||o.abilities||C.unlocked(preview).filter(x=>!C.unlocked(p).includes(x))).map(x=>esc(C.MOVES[typeof x==='string'?x:x.id]?.name||x)).join(' · ')||'Deepen this role and review your loadout.'}</p><button class="wide" data-action="evolution-track" data-id="${type}" data-monkey="${id}">Track this evolution requirement</button><button class="primary wide" data-action="evolve" data-id="${type}" data-monkey="${id}" ${ready?'':'disabled'}>${ready?'Commit to this evolution':'Gather essence and reach the required level'}</button>`,'Evolution preview','pt-evolution-dialog');
}
document.addEventListener('change',e=>{if(!state||!e.target.matches('[data-sale-filter]'))return;const key=e.target.dataset.saleFilter;saleFilters[key]=key==='duplicates'?e.target.checked:key==='minLevel'?Math.max(1,Math.min(60,Number(e.target.value)||1)):e.target.value;render();document.querySelector(`[data-sale-filter="${key}"]`)?.focus();});
document.addEventListener('keydown',e=>{
  const button=e.target.closest('.pack-navigation [role="tab"]');if(!button||!state||!['ArrowLeft','ArrowRight','Home','End'].includes(e.key))return;
  e.preventDefault();const sections=['supplies','equipment','forge','materials'],index=sections.indexOf(button.dataset.id);
  const next=e.key==='Home'?0:e.key==='End'?sections.length-1:(index+(e.key==='ArrowRight'?1:-1)+sections.length)%sections.length;
  switchPackSection(sections[next]);
});
document.addEventListener('input',e=>{if(state&&e.target.matches('[data-gear-roster-search]')&&equipRoster){const field=e.target,position=field.selectionStart;equipRoster.search=field.value;equipRoster.page=0;modal(EquipmentUI.renderEquipRoster(state,equipRoster,{portrait}),'Equip to Monkey','forge-dialog');const input=document.querySelector('[data-gear-roster-search]');input?.focus();if(position!==null)input?.setSelectionRange(position,position);return;}if(state&&e.target.id==='equipment-search'){inventoryPrefs.search=e.target.value;saveInventoryPreferences();refreshInventory();}});
document.addEventListener('change',async e=>{
  if(!state)return;try{
    if(e.target.matches('[data-inventory-filter]')){const key=e.target.dataset.inventoryFilter,value=e.target.value;inventoryPrefs[key]=e.target.checked?[...new Set([...inventoryPrefs[key],value])]:inventoryPrefs[key].filter(id=>id!==value);saveInventoryPreferences();refreshInventory();}
    if(e.target.matches('[data-inventory-control]')){inventoryPrefs[e.target.dataset.inventoryControl]=e.target.value;saveInventoryPreferences();refreshInventory();}
    if(e.target.matches('[data-equipment-monkey]')&&equipmentSelection){equipmentSelection.monkeyId=e.target.value;equipmentSelection.slot=null;showEquipmentItem();document.querySelector('[data-equipment-monkey]')?.focus({preventScroll:true});}
    if(e.target.matches('[data-equipment-choice]')){EquipmentInventory.setEquipmentChoice(state,e.target.dataset.equipmentChoice,e.target.value);showEquipmentItem();await checkpoint(true);}
  }catch(error){toast(error.message);}
});
document.addEventListener('input',e=>{if(state&&e.target.id==='essence-quantity'){refreshEssenceTrade();return;}if(state&&e.target.matches('[data-forge-quantity]')&&!forgeBusy&&!forgeUnsaved){forgeMix[e.target.dataset.forgeQuantity]=e.target.value===''?NaN:Number(e.target.value);refreshForge();return;}if(e.target.id==='collection-search'&&state){const cursor=e.target.selectionStart;collectionSearch=e.target.value;collectionPage=0;render();const field=$('collection-search');field.focus();if(cursor!==null)field.setSelectionRange(cursor,cursor);}});
document.addEventListener('change',e=>{if(['element-first','element-second'].includes(e.target.id))$('counter-results').innerHTML=counterResults($('element-first').value,$('element-second').value);});
document.addEventListener('change',e=>{
  if(state && galleryState && e.target.matches('[data-studio-field]')){
    const key=e.target.dataset.studioField;
    showGallery(Studio.studioSelect(state,galleryState,key,e.target.value),`[data-studio-field="${CSS.escape(key)}"]`);
    return;
  }
  if(state && e.target.matches('[data-workshop-station]')){
    modal(WorkshopUI.recipeBook(state,'supplies',e.target.dataset.monkey,e.target.value),'Canopy workshop','pt-workshop-dialog');
    document.querySelector('[data-workshop-station]')?.focus({preventScroll:true});
  }
});
document.addEventListener('change',e=>{try{if(e.target.matches('[data-treadmill-toggle]')&&state?.mode==='gps'){changeWalkingSource(e.target.checked);return;}if(state&&e.target.id==='consumable-essence'&&C.ELEMENTS[e.target.value]){consumableEssence=e.target.value;refreshCraftButtons();return;}if(state&&['essence-offer','essence-element','essence-quantity'].includes(e.target.id)){refreshEssenceTrade();return;}if(state&&e.target.matches('[data-gear-filter]')&&gearPicker){const key=e.target.dataset.gearFilter;gearPicker[key]=e.target.value;gearPicker.page=0;showGearPicker();document.querySelector(`[data-gear-filter="${key}"]`)?.focus();return;}if(state&&e.target.matches('[data-odds-filter]')){const key=e.target.dataset.oddsFilter;forgeOdds[key]=e.target.value;forgeOdds.page=0;showForgeOdds();document.querySelector(`[data-odds-filter="${key}"]`)?.focus();return;}if(e.target.id==='companion-action-individual'&&state){openCompanionActions(e.target.value);$('companion-action-individual')?.focus();return;}if(e.target.matches('[data-collection-control]')&&state){const key=e.target.dataset.collectionControl;if(key==='element')collectionElement=e.target.value;if(key==='rarity')collectionRarity=e.target.value;if(key==='sort')collectionSort=e.target.value;collectionPage=0;render();}if(e.target.matches('[data-pref]')){prefs[e.target.dataset.pref]=e.target.checked;localStorage.setItem(preferenceKey,JSON.stringify(prefs));applyPreferences();if(trackingActive())void walking.wake(!prefs.battery&&prefs.keepAwake);}if(e.target.id==='difficulty-setting'&&Object.keys(C.CONFIG.difficulty).includes(e.target.value)&&(state.run.distance===0||state.run.phase==='dead')){state.difficulty=e.target.value;void checkpoint(true);}if(e.target.id==='gear-target'){selectedId=e.target.value;render();}if(e.target.id==='supply-target'){selectedId=e.target.value;refreshSupplies();}if(['exchange-from','exchange-to'].includes(e.target.id))refreshMaterialExchange();if(e.target.name==='restart-member'&&document.querySelectorAll('[name="restart-member"]:checked').length>3){e.target.checked=false;toast('Choose at most three companions.');}}catch(error){toast(error.message);render();}});
document.addEventListener('focusin',e=>{const option=e.target.closest('.ability-option');if(option&&abilityEditor&&!abilityEditor.selectionLocked&&abilityEditor.slot!==0&&option.dataset.compareId!==abilityEditor.candidateId)previewAbility(option.dataset.compareId);});
document.addEventListener('pointerover',e=>{if(e.pointerType==='touch')return;const option=e.target.closest('.ability-option');if(option&&abilityEditor&&!abilityEditor.selectionLocked&&abilityEditor.slot!==0&&option.dataset.compareId!==abilityEditor.candidateId)previewAbility(option.dataset.compareId);});
function openAdventureDialog(kind,{focus=true}={}){
  adventureDialog=kind;
  adventureJournalKey='';
  const forecast=kind==='forecast';
  modal(forecast?AdventureUI.renderForecast(state):AdventureUI.renderAdventureJournal(state),forecast?'World Forecast':'Adventure journal','adventure-dialog');
  if(focus){const heading=$('dialog-content').querySelector('h2');heading?.setAttribute('tabindex','-1');heading?.focus({preventScroll:true});$('inspect-dialog').scrollTop=0;}
}
function refreshAdventureJournalProgress(){
  if(!state)return;
  const tracked=document.querySelector('.adv-followed-goal');
  if(tracked)tracked.outerHTML=AdventureUI.renderTrackedJournalGoal(state);
  if(adventureDialog!=='journal'||!$('inspect-dialog').open)return;
  const view=AdventureLife.journalView(state),key=JSON.stringify([view.distance,view.discoveries,view.guardians,view.companions,view.goals,view.regions]);
  if(key===adventureJournalKey)return;adventureJournalKey=key;
  const dialog=$('inspect-dialog'),scroll=dialog.scrollTop,focused=$('dialog-content').contains(document.activeElement)?document.activeElement:null;
  const focusKey=focused?.dataset.action?{action:focused.dataset.action,id:focused.dataset.id}:null;
  const openDetails=[...$('dialog-content').querySelectorAll('details[open]')].map(el=>el.className);
  $('dialog-content').innerHTML=AdventureUI.renderAdventureJournal(state);
  for(const el of $('dialog-content').querySelectorAll('details'))if(openDetails.includes(el.className))el.open=true;
  if(focusKey){const el=$('dialog-content').querySelector(`[data-action="${focusKey.action}"]${focusKey.id!==undefined?`[data-id="${CSS.escape(focusKey.id)}"]`:''}:not(:disabled)`);el?.focus({preventScroll:true});}
  dialog.scrollTop=scroll;
}
function refreshAdventureClock(){
  if(!state||document.hidden)return;
  const now=Date.now(),forecast=WorldEvents.worldForecast(now),key=`${forecast.current?.id||'quiet'}:${forecast.events[0]?.id||'unknown'}`;
  if(key===adventureClockKey)return;adventureClockKey=key;
  for(const[selector,renderSurface]of [['[data-adventure-banner]',()=>AdventureUI.renderWorldBanner(state,{now})],['[data-adventure-routes]',()=>AdventureUI.renderRouteChoices(state,{now})],['[data-adventure-atmosphere]',()=>AdventureUI.renderEventAtmosphere(state,{now})],['[data-adventure-camp]',()=>AdventureUI.renderCampMoments(state,{now})]]){
    const host=document.querySelector(selector);if(host)host.innerHTML=renderSurface();
  }
  if(adventureDialog==='forecast'&&$('inspect-dialog').open){const scroll=$('inspect-dialog').scrollTop;openAdventureDialog('forecast',{focus:false});$('inspect-dialog').scrollTop=scroll;}
  if($('inspect-dialog').open&&$('inspect-dialog').classList.contains('adventure-camp-dialog'))openAdventureMerchant();
}
function openAdventureMerchant(){modal(`<h2>Traveling Merchant</h2>${AdventureUI.renderMerchantOffers(state)}`,'The traveling merchant','adventure-camp-dialog');}
setInterval(refreshAdventureClock,1000);

document.addEventListener('click',async e=>{
  if(menuLeaving)return;
  const b=e.target.closest('[data-action]');if(!b||b.disabled)return;const a=b.dataset.action,id=b.dataset.id;
  if(a==='read-prologue'&&!state&&!busy){
    // Pointer activation in WebKit may leave focus on the page behind the book.
    // Save the opener so both Escape and the close button return to it.
    b.focus({preventScroll:true});
    storyView=null;
    modal(StoryUI.prologue(),Chronicle.opening.title,'pt-chronicle-dialog');
    $('inspect-dialog').scrollTop=0;
    $('dialog-content').querySelector('h2')?.focus({preventScroll:true});
    return;
  }
  if(a==='skip-exchange'){duelStop?.abort();return;}
  if(duelStop){duelStop.abort();return;}
  if(a==='element-help'){modal(elementGuide(state?.run?.battle?.enemy?.types?.[0]||'water',state?.run?.battle?.enemy?.types?.[1]||''),'Element Guide');return;}if(a==='close-dialog'){if($('inspect-dialog').classList.contains('pt-chronicle-dialog'))leaveStory();else closeModal();return;}if(a==='enable-location'){locationAccess.request();return;}if(a==='welcome-new'||a==='welcome-continue'){setWelcomeMode(a==='welcome-new'?'new':'continue');return;}if(!state)return;
  try{
    if(social.locked&&!(a==='tab'&&id==='social')){toast('Return from your friendly battle before changing your expedition.');return;}
    if(a.startsWith('story-')){await storyAction(b,a,id);return;}
    if(a==='quest-board'){showQuestBoard(id,b.dataset.section||'quests');return;}
    if(b.closest('.pt-board')&&(a==='board-tab'||a==='board-all'||b.dataset.boardOp||['deep-pin','deep-choice','deep-pace'].includes(a))){
      await boardAction(b,a,id);return;
    }
    if(a==='pair-select'){
      showPairs(Pair.changePair(state,pairSelection,b.dataset.field,id),b);return;
    }
    if(inHall()&&(a==='practice-pair-move'||a==='practice-pair-send')){
      const sheet=b.closest('[data-practice-sequence]');
      if(!sheet||!training.match)return;
      const move=sheet.querySelector('[data-host-move]').dataset.hostMove;
      const sequence=Number(sheet.dataset.practiceSequence);
      if(sequence!==pairFor(training.match).fight.sequence)throw Error('This practice turn has ended.');
      if(a==='practice-pair-move'){presentTrainingPair(move,id);return;}
      const targets=practiceTargets(),riderId=$('rider-move').value;
      closeModal();
      applyPracticeAction({type:'move',id:move,riderId,expectedSequence:sequence,
        ...(targets.host!=null?{targetIndex:Number(targets.host)}:{}),
        ...(targets.rider!=null?{riderTarget:Number(targets.rider)}:{})});
      return;
    }
    if(a==='pair-move'){
      const controls=b.closest('.pt-pair-turn').dataset;
      showPairTurn(controls.hostMove,controls.technique,id);return;
    }
    if(a==='deep-attach'||a==='pair-remove'){
      if(combatBusy||!pairSelection||!b.closest('.pt-pair-room'))return;
      const partner=Pair.applyPair(state,pairSelection,{old:b.dataset.old||'',from:b.dataset.from||'',remove:a==='pair-remove'});
      const h=state.collection[pairSelection.host];
      pairSelection=null;
      closeModal();render();await checkpoint(true);
      toast(partner?Pair.label(partner)+' rides with '+Pair.label(h)+'.':'Sidekick returned to the Sanctuary.');return;
    }
    if(a.startsWith('deep-')){
      if(combatBusy)return;
      if(a==='deep-journal'){modal(DeepUI.book(state),'Expedition journal');return;}
      if(a==='deep-hunts'){modal(DeepUI.investigations(state),'Mythic investigations');return;}
      if(a==='deep-pairs'){showPairs(Pair.initialPair(state,id||selectedId));return;}
      if(a==='deep-visit')toast(deepVisit(state,Number(id),WorldEvents.worldForecast().events[0]?.description||'The clouds are quiet.'));
      if(a==='deep-drum')toast(craftDrum(state));
      if(a==='deep-pin')Deep.pin(state,Number(id));
      if(a==='deep-choice')Deep.questChoice(state,Number(id));
      if(a==='deep-pace')Deep.startPace(state);
      if(a==='deep-guardian'||a==='deep-mythic'){C.beginDeepBattle(state,a==='deep-mythic');pause('Tracking paused for the trial.');tab='walk';}
      if(a==='deep-target'){const row=deepSpecies.find(p=>p.id===id);if(row&&Deep.huntReady(state,row))Deep.journal(state).target=id;}
      if(a==='deep-trial')Deep.trial(state,Deep.journal(state).target,Number(id));
      if(a==='deep-technique'){await performExchange(()=>TeamTechniques.useTeamTechnique(state,id,{stats:(p,s)=>C.stats(p,C.equipped(s,p)),turn:(s,move)=>C.turn(s,move,false,{riderId:$('rider-move').value,riderTarget:$('rider-ally').value})}));return;}
      if(a==='deep-turn'){await performExchange(()=>C.turn(state,id,false,{targetId:$('host-ally').value,riderId:$('rider-move').value,riderTarget:$('rider-ally').value}));return;}
      closeModal();render();await checkpoint(true);if(a==='deep-trial'||a==='deep-target')modal(DeepUI.investigations(state),'Mythic investigations');return;
    }
    if(['adventure-forecast','adventure-journal','adventure-route','adventure-goal-track','adventure-goal-claim','adventure-sanctuary-area','adventure-decoration-place','adventure-decoration-clear','adventure-camp','adventure-merchant-trade','adventure-guardian','adventure-technique'].includes(a)){
      if(combatBusy)return;
      const decorating=!!b.closest('.adv-decorate')?.open;
      if(a==='adventure-forecast'){openAdventureDialog('forecast');return;}
      if(a==='adventure-journal'){openAdventureDialog('journal');return;}
      if(a==='adventure-route'){const route=TrailRoutes.chooseRoute(state,id);toast(`${route.name} chosen until your next camp.`);}
      else if(a==='adventure-goal-track'){AdventureLife.trackJournalGoal(state,id||null);openAdventureDialog('journal',{focus:false});}
      else if(a==='adventure-goal-claim'){AdventureLife.claimJournalGoal(state,id);openAdventureDialog('journal',{focus:false});toast('A new keepsake is ready to display at home.');}
      else if(a==='adventure-sanctuary-area'){AdventureLife.setSanctuaryArea(state,id);toast('Sanctuary setting saved.');}
      else if(a==='adventure-decoration-place'){AdventureLife.placeDecoration(state,id,b.dataset.slot);toast('Decoration placed.');}
      else if(a==='adventure-decoration-clear'){AdventureLife.clearDecoration(state,b.dataset.slot);toast('Display spot cleared.');}
      else if(a==='adventure-camp'){
        const result=AdventureLife.chooseCampMoment(state,id);toast(result.message);
        if(result.action==='pack'){closeModal();tab='pack';packSection='supplies';}
        if(result.action==='merchant')openAdventureMerchant();
      }
      else if(a==='adventure-merchant-trade'){AdventureLife.merchantTrade(state,id);toast('Supplies added to your Pack.');if($('inspect-dialog').open)openAdventureMerchant();}
      else if(a==='adventure-guardian'){C.startWorldGuardian(state);pause('Guardian encounter · stop safely before battle.');closeModal();tab='walk';}
      else if(a==='adventure-technique'){
        if(Deep.rider(state,active())){
          const technique=TeamTechniques.teamTechniques(state).find(t=>t.id===id);
          showPairTurn(technique.move,id);return;
        }
        const result=await performExchange(()=>TeamTechniques.useTeamTechnique(state,id,{turn:C.turn,stats:(p,s)=>C.stats(p,C.equipped(s,p))}));
        if(result)toast(result.name+'!');return;
      }
      else return;
      render();
      if(decorating)document.querySelector('.adv-decorate')?.setAttribute('open','');
      const selector=`[data-action="${a}"]${id?`[data-id="${CSS.escape(id)}"]`:''}${b.dataset.slot?`[data-slot="${b.dataset.slot}"]`:''}`,focus=document.querySelector(`${$('inspect-dialog').open?'#dialog-content':'#view'} ${selector}:not(:disabled)`);
      if(focus)focus.focus({preventScroll:true});
      await checkpoint(true);return;
    }
    if(combatBusy&&['move','switch-menu','switch-confirm','battle-heal','battle-item','ready','replace'].includes(a))return;
    if(a==='charm-material-options'){showPackMaterial('item:charmMaterial');return;}
    if(a==='pack-material'){showPackMaterial(id);return;}
    if(a==='charm-material-forge'){closeModal();switchPackSection('forge');forgeController.openQuantity('item:charmMaterial');return;}
    if(a==='consumable-open-craft'){closeModal();supplyRecipe=Object.hasOwn(C.CONSUMABLE_RECIPES,id)?id:'bondCharm';if(C.ELEMENTS[b.dataset.essence])consumableEssence=b.dataset.essence;switchPackSection('supplies',{focusTab:false});document.querySelector(`[data-action="supply-recipe"][data-id="${supplyRecipe}"]`)?.focus();return;}
    if(a==='supply-recipe'){if(Object.hasOwn(C.CONSUMABLE_RECIPES,id)){supplyRecipe=supplyRecipe===id?null:id;refreshSupplies();}return;}
    if(a==='craft-capture-bond'){C.craft(state,'bondCharm');const c=state.run.capture;document.querySelector('[data-capture-charm-count]').textContent=state.run.items.bondCharm||0;document.querySelector('[data-capture-fruit]').textContent=state.run.fruit;document.querySelector('[data-capture-material]').textContent=state.run.items.charmMaterial||0;b.disabled=!C.consumableCraftAvailability(state,'bondCharm').ok;document.querySelector('[data-capture-craft-reason]').textContent=C.consumableCraftAvailability(state,'bondCharm').reason||'Ready to craft';document.querySelectorAll('[data-action="befriend"]').forEach(button=>button.disabled=captureDisabled(c));toast('Bond Charm crafted.');await checkpoint(true);return;}
    if(a==='pack-add-forge'){closeModal();switchPackSection('forge');forgeController.openQuantity(id);return;}
    if(a==='pack-equipment-monkey'){selectedId=id;render();document.querySelector('.pack-equipment-current')?.setAttribute('open','');return;}
    if(a==='pack-section'){switchPackSection(id);return;}
    if(a==='inventory-reset'){inventoryPrefs=InventoryUI.inventoryPreferences();saveInventoryPreferences();if(tab==='pack')render();return;}
    if(a==='inventory-item'){openEquipmentItem(id,{tier:Number(b.dataset.tier)||0,copyId:b.dataset.copy||null,monkeyId:b.dataset.monkey,slot:b.dataset.slot,fromOdds:b.dataset.fromOdds==='true'});if(b.dataset.equipStart==='true')document.querySelector('.equipment-equip-controls')?.scrollIntoView({block:'start'});return;}
    if(a==='inventory-back-odds'){equipmentSelection=null;showForgeOdds();return;}
    if(a==='inventory-copy'){if(equipmentSelection){equipmentSelection.copyId=id;equipmentSelection.slot=null;showEquipmentItem();}return;}
    if(a==='inventory-monkey'){if(equipmentSelection){equipmentSelection.monkeyId=id;equipmentSelection.slot=null;showEquipmentItem();}return;}
    if(a==='inventory-slot'){if(equipmentSelection){equipmentSelection.slot=id;showEquipmentItem();}return;}
    if(['inventory-equip','inventory-unequip','inventory-upgrade','inventory-flag'].includes(a)){
      if(!equipmentSelection)return;const copyId=equipmentSelection.copyId;
      if(a==='inventory-equip'){C.equip(state,id,b.dataset.monkey,b.dataset.slot);toast('Equipment saved. Power and loadout updated.');}
      if(a==='inventory-unequip'){C.unequip(state,id,b.dataset.monkey);toast('Equipment removed.');}
      if(a==='inventory-upgrade'){const upgraded=EquipmentInventory.upgradeEquipmentCopy(state,id);equipmentSelection.tier=upgraded.tier;toast(`Equipment upgraded to rank ${upgraded.tier}.`);}
      if(a==='inventory-flag'){const copy=EquipmentInventory.equipmentCopy(state,copyId);EquipmentInventory.setEquipmentCopyFlag(state,copyId,id,!copy[id]);}
      refreshInventory();showEquipmentItem();const current=document.querySelector('.pack-equipment-current .equipment-slots'),target=state.collection[selectedId]||active();if(current)current.outerHTML=EquipmentUI.renderEquipmentSlots(state,target).replace(/<p class="fine">[\s\S]*$/,'');
      const result=document.querySelector('[data-forge-result]');if(result)result.innerHTML=EquipmentUI.renderForgeResult(state,target,{unsaved:forgeUnsaved});await checkpoint(true);return;
    }
    if(a==='forge-remove'){if(forgeBusy||forgeUnsaved)return;delete forgeMix[id];updateForgeMix();return;}
    if(a==='forge-clear'){if(forgeBusy||forgeUnsaved)return;forgeMix={};updateForgeMix();return;}
    if(a==='forge-roll'){await rollForge();return;}
    if(a==='forge-details'){modal(ForgeUI.renderForgeDetails(state,forgeMix),'Crafting costs and bonuses','forge-dialog forge-details-dialog');return;}
    if(a==='forge-odds'){forgeOdds={rarity:'all',element:'all',page:0};showForgeOdds();return;}
    if(a==='forge-odds-page'){forgeOdds.page=Math.max(0,forgeOdds.page+Number(id));showForgeOdds();return;}
    if(a==='mix-jump'){
      closeModal();switchPackSection('forge');
      const mix=document.querySelector('.forge-workbench');mix?.scrollIntoView({block:'start'});
      mix?.querySelector('button:enabled')?.focus({preventScroll:true});return;
    }
    if(['recipes','recipe','pin-recipe','make-recipe','make-and-fit','relic-slots','relic-confirm','relic-fit','relic-remove'].includes(a)){
      if(forgeBusy||forgeUnsaved)throw Error('Finish saving your last forge result first.');
      const d=b.dataset,p=state.collection[d.monkey]||active(),station=d.station;
      const show=(html,label='Canopy workshop')=>modal(html,label,'pt-workshop-dialog');
      if(a==='recipes'){show(WorkshopUI.recipeBook(state,id,p.id,station));return;}
      if(a==='recipe'){show(WorkshopUI.recipeDetail(state,id,p.id,station,Number(d.count)||1));return;}
      if(a==='relic-slots'){show(WorkshopUI.relicMenu(state,p.id),'Regional relics');return;}
      if(a==='relic-confirm'){show(WorkshopUI.relicConfirmation(state,id,p.id),'Move relic');return;}
      if(a==='pin-recipe'){
        Workshop.pinRecipe(state,id,station);render();show(WorkshopUI.recipeDetail(state,id,p.id,station));
      }else if(a==='relic-fit'||a==='relic-remove'){
        if(a==='relic-fit')Workshop.fitRelic(state,id,p.id,d.from);
        else Workshop.removeRelic(state,p.id);
        render();show(WorkshopUI.relicMenu(state,p.id),'Regional relics');
      }else{
        const result=Workshop.makeRecipe(state,{id,station,count:Number(d.count),sequence:Number(d.sequence),wear:a==='make-and-fit'?p.id:null});
        render();show(WorkshopUI.recipeResult(state,result,p),'Crafting complete');
        feedback();
      }
      await checkpoint(true);
      return;
    }
    if(a==='gear-fill'){
      if(forgeUnsaved)return;
      const inSheet=!!b.closest('.companion-action-sheet');
      const fitted=fillEmptySlots(state,id);
      render();if(inSheet)openCompanionActions(id);
      await checkpoint(true);
      toast(`${name(state.collection[id])} equipped ${fitted.map(x=>C.GEAR[x.itemId].name).join(', ')}.`);return;
    }
    if(a==='gear-picker'){equipRoster=null;gearPicker={monkeyId:b.dataset.monkey,slot:id,element:'all',rarity:'all',page:0};showGearPicker();return;}
    if(a==='legacy-open'){modal(TrailDesk.evergreenLink(state)+LegacyUI.renderLegacy(state),'Trail Wisdom Legacy','legacy-dialog');return;}
    if(a==='legacy-history'){modal(LegacyUI.renderHistory(state),'Expedition History','history-dialog');return;}
    if(a==='legacy-buy'){if(legacyBusy)return;legacyBusy=true;document.querySelectorAll('[data-action="legacy-buy"]').forEach(button=>button.disabled=true);try{Legacy.purchaseLegacyUpgrade(state,id);await checkpoint(true);modal(TrailDesk.evergreenLink(state)+LegacyUI.renderLegacy(state),'Trail Wisdom Legacy','legacy-dialog');if(state.run.phase==='dead')render();toast(vault.localOK?'Permanent upgrade saved for your next expedition.':'Upgrade applied. Check save status before leaving.');}finally{legacyBusy=false;}return;}
    if(a==='gear-select'){if(gearPicker){gearPicker.copyId=id;showGearPicker();}return;}
    if(a==='forge-equip-roster'){if(forgeUnsaved)return;equipRoster={copyId:id,monkeyId:null,slot:null,search:'',page:0};modal(EquipmentUI.renderEquipRoster(state,equipRoster,{portrait}),'Equip to Monkey','forge-dialog');return;}
    if(a==='gear-roster-monkey'){if(equipRoster){equipRoster.monkeyId=id;equipRoster.slot=null;modal(EquipmentUI.renderEquipRoster(state,equipRoster,{portrait}),'Equip to Monkey','forge-dialog');}return;}
    if(a==='gear-roster-slot'){if(equipRoster){equipRoster.slot=id;modal(EquipmentUI.renderEquipRoster(state,equipRoster,{portrait}),'Equip to Monkey','forge-dialog');}return;}
    if(a==='gear-roster-page'){if(equipRoster){equipRoster.page=Math.max(0,equipRoster.page+Number(id));modal(EquipmentUI.renderEquipRoster(state,equipRoster,{portrait}),'Equip to Monkey','forge-dialog');}return;}
    if(a==='gear-equip'){if(forgeUnsaved)return;C.equip(state,id,b.dataset.monkey,b.dataset.slot);await checkpoint(true);closeModal();equipRoster=null;render();toast('Equipment saved. Your crew is ready.');return;}
    if(a==='forge-keep'){forgeResultHidden=state.meta.forge?.last?.operationId;render();return;}
    if(a==='forge-skip-reveal'){b.closest('.forge-result')?.classList.remove('gear-reveal');b.remove();return;}
    if(a==='gear-page'){if(gearPicker){gearPicker.page=Math.max(0,gearPicker.page+Number(id));showGearPicker();}return;}
    if(a==='hunt-info'){modal(speciesHuntUI(state,id),'Find this monkey');return;}
    if(a==='hunt-track'){Regions.trackHunt(state,id);modal(speciesHuntUI(state,id),'Monkey hunt');render();await checkpoint(true);return;}
    if(a==='hunt-begin'){pause('Targeted encounter · tracking paused.');C.beginRegionalHunt(state);closeModal();tab='walk';render();await checkpoint(true);return;}
    if(a==='adventure-open'){modal(regionAdventureUI(state,id),'Regional adventure');return;}
    if(a==='adventure-track'){Regions.trackAdventure(state,id);const row=Regions.REGION_ADVENTURES.flatMap(a=>a.steps).find(step=>step.id===id);modal(regionAdventureUI(state,row?.landId),'Regional adventure');render();await checkpoint(true);return;}
    if(a==='adventure-claim'){const landId=Regions.REGION_ADVENTURES.flatMap(a=>a.steps).find(step=>step.id===id)?.landId;const reward=Regions.claimAdventure(state,id);P.recordActivity(state,{id:`adventure:${id}`,kind:'reward',title:'Regional adventure reward claimed',detail:challengeRewardText(reward)||'Regional keepsake earned',important:true});const grants=[{key:'chapter:'+id,grant:reward}];render();showQuestBoard(landId,'quests',{receipts:grants});afterChapterClaim(grants);await checkpoint(true);return;}
    if(a==='guardian-begin'){pause('Regional guardian · tracking paused.');C.beginRegionalGuardian(state,id);closeModal();tab='walk';render();await checkpoint(true);return;}
    if(a==='friendship-spend'){Friends.spendBondMaterial(state,id);render();await checkpoint(true);toast('1 species material spent · +4 permanent Bond.');return;}
    if(a==='companion-favorite'){Friends.setFavorite(state,id);render();await checkpoint(true);return;}
    if(a==='lineup-save'){Friends.saveLineup(state,$('lineup-name').value);render();await checkpoint(true);return;}
    if(a==='lineup-apply'){Friends.applyLineup(state,id,C.setParty);render();await checkpoint(true);return;}
    if(a==='lineup-remove'){Friends.removeLineup(state,id);render();await checkpoint(true);return;}
    if(a==='evolution-track'){Friends.trackEvolution(state,b.dataset.monkey,id,C.evolutionCost);await checkpoint(true);closeModal();render();toast('Evolution requirement pinned on your trail.');return;}
    if(a==='evolution-goal-open'){selectedId=id;companionDetailOpen=true;companionSection='evolve';tab='team';render();return;}
    if(a==='duplicate-preview'){const offer=Friends.duplicateConversionPreview(state,id);modal(`<h2>Duplicate conversion</h2><p>${esc(offer.explanation)}</p>${offer.allowed?'':`<p class="notice">${esc(offer.reason)}</p>`}<p class="fine">This removes this new individual permanently. Existing companions and material balances remain safe.</p><button class="primary wide" data-action="convert-duplicate" data-id="${esc(id)}" ${offer.allowed?'':'disabled'}>Confirm conversion · +3 species materials</button><button class="wide" data-action="close-dialog">Keep this companion</button>`,'Review duplicate conversion');return;}
    if(a==='compass'){modal(`<span class="eyebrow">YOUR POCKET COMPASS</span><h2>Find your bearings</h2>${radarView()}<p class="fine">North stays up on the terrain map. The gold marker tracks an Ultra sighting when one is active.</p>`,'Encounter compass','compass-dialog');return;}
    if(a==='practice-view'&&state.mode==='practice'){
      practicePath=!practicePath;render();document.querySelector('[data-action="practice-view"]')?.focus({preventScroll:true});return;
    }
    if(a==='journey'){modal(visitSheet(state,id),'Destination','pt-ledger-dialog');return;}
    if(a==='studio'){showGallery(Studio.initialStudio(state,id));return;}
    if(a==='studio-change'){
      const key=b.dataset.key;
      const next=Studio.studioSelect(state,galleryState,key,id);
      if(key==='pose'){
        galleryState=next;
        const dlg=$('inspect-dialog');
        dlg.querySelector('.pt-model').dataset.motion=next.pose;
        const art=dlg.querySelector('.pt-model .monkey-art');
        if(art)art.setAttribute('aria-label',C.formName(Studio.lineup(next.species,next)[next.stage].unit)+' · '+b.textContent);
        for(const key of dlg.querySelectorAll('[data-key="pose"]'))key.setAttribute('aria-pressed',String(key.dataset.id===next.pose));
      }else showGallery(next,`[data-key="${key}"][data-id="${CSS.escape(id)}"]`);
      return;
    }
    if(a==='album-scroll'){
      $('album-cards')?.focus({preventScroll:true});$('album-cards')?.scrollIntoView({block:'start'});return;
    }
    if(a==='trail-desk'){openTrailDesk(id);return;}
    if(a==='contract-review'){
      const c=Ledger.contracts(state)[Number(id)];
      modal(TrailDesk.reviewSwap(c),'Swap challenge','pt-ledger-dialog');return;
    }
    if(a==='contract-collect'||a==='contract-skip'){
      const prize=Ledger.resolveContract(state,Number(id),Number(b.dataset.step),a==='contract-skip');
      render();openTrailDesk('challenges',prize?'Challenge complete · +'+prize+' sun seeds':'New challenge ready.');
      await checkpoint(true);return;
    }
    if(a==='root-buy'){
      const event=Ledger.career(state).roots.find(r=>r.id===id);
      const rank=Ledger.purchaseRoot(state,id,Number(b.dataset.rank));
      render();openTrailDesk('roots',event.name+' reached rank '+rank+'. Active next expedition.');
      feedback();await checkpoint(true);return;
    }
    if(['local-start','local-play','local-retry','local-hint','local-notes'].includes(a)){
      if(!canPrepare())throw Error('Finish this encounter to continue.');
      if(a==='local-start'||a==='local-retry'){
        localPuzzle=Events.startEvent(state,a==='local-start'?id:localPuzzle?.id);
        localPuzzle.showNotes=true;
      }else if(!localPuzzle){openTrailDesk();return;}
      else if(a==='local-hint'){
        localPuzzle.assisted=true;localPuzzle.showNotes=true;
        if(localPuzzle.kind==='p'&&localPuzzle.selected!==null)Events.playEvent(localPuzzle,localPuzzle.selected);
        localPuzzle.assisted=true;
        localPuzzle.message=localPuzzle.kind==='m'?'Remember the pairs and tap a card to continue.':'';
      }else if(a==='local-notes')localPuzzle.showNotes=false;
      else Events.playEvent(localPuzzle,Number(id));
      if(localPuzzle.done){
        const prize=Events.finishEvent(state,localPuzzle);localPuzzle=null;
        render();modal(TrailDesk.eventPrize(prize),'Event complete','pt-ledger-dialog');
        feedback();await checkpoint(true);return;
      }
      modal(TrailDesk.renderPuzzle(localPuzzle),localPuzzle.title,'pt-ledger-dialog');
      if(a==='local-play')$('dialog-content').querySelector(`[data-action="local-play"][data-id="${Number(id)}"]:enabled`)?.focus({preventScroll:true});
      return;
    }
    if(a==='murals'){modal(TrailDesk.murals(state,id),'Mural gallery','pt-ledger-dialog');$('inspect-dialog').scrollTop=0;return;}
    if(a==='stamp-book'){modal(stampBook(state),'Trail stamps','pt-ledger-dialog');return;}
    if(a==='journey-gift'){
      const prize=claimDestination(state,id,Number(b.dataset.round),Number(b.dataset.choice));
      render();await checkpoint(true);
      modal(`<div class="pt-result">${enamel('sun','pt-huge')}<h2>${prize.first?prize.pin:'Welcome back'}</h2><p>${prize.name} · ${prize.first?'Stamp earned':'Visit complete'}</p><p>+${prize.stock} ${prize.material} · ${['2 fruit','2 '+C.ELEMENTS[prize.element].name+' essence','1 berry'][Number(b.dataset.choice)]}</p><p>+1 sun seed · A local event is ready.</p><div class="pt-makers"><button class="primary" data-action="local-start" data-id="${id}">Play event</button><button data-action="stamp-book">View stamps</button></div></div>`,'Journey complete');return;
    }
    if(a==='map-zoom'){mapZoom=C.clamp(Math.round((mapZoom+(id==='in'?.25:-.25))*100)/100,.75,1.5);render();document.querySelector(`[data-action="map-zoom"][data-id="${id}"]`)?.focus();return;}
    if(a==='lands'||a==='lands-preview'){openLands(a==='lands-preview'?id:null);return;}
    if(a==='world-locations'||a==='world-quests'){showQuestBoard(id||state.world.activeLand,a==='world-locations'?'places':'quests');return;}
    if(a==='fruit-basket-open'){if(fruitBasketView(state))modal(renderFruitBasket(state),'Fruit basket');return;}
    if(a==='fruit-basket-claim'){if(social.busy)throw Error('Finish the current battle before collecting.');const receipt=claimFruitBasket(state,id);P.recordActivity(state,{id:receipt.id,kind:'reward',title:'Fruit basket collected',detail:`+${receipt.fruit} fruit after walking 500 feet.`,important:true});await checkpoint(true);closeModal();render();toast(`Fruit basket: +${receipt.fruit} fruit.`);return;}
    if(a==='merchant-open'){openMerchant(id);return;}
    if(a.startsWith('merchant-')){
      if(social.busy)throw Error('Return from the current battle before trading.');
      const location=b.dataset.location||merchantLocation;if(!location||location!==merchantLocation)throw Error('Reopen this merchant before trading.');
      if(merchantBusy)return;
      if(a==='merchant-save-retry'){await buyFromMerchant(null);return;}
      if(merchantUnsaved)throw Error('Retry saving the current purchase first.');
      if(a==='merchant-payment-add'){
        const resource=$('merchant-payment-resource').value,quantity=Number($('merchant-payment-quantity').value);
        if(!resource||!Number.isSafeInteger(quantity)||quantity<=0)throw Error('Choose a pack material and a whole quantity.');
        const next={...merchantPayment,[resource]:(merchantPayment[resource]||0)+quantity},offer=Merchant.merchantView(state,location,next);
        if(offer.reason)throw Error(offer.reason);merchantPayment=offer.payment;openMerchant(location);return;
      }
      if(a==='merchant-payment-remove'){delete merchantPayment[id];openMerchant(location);return;}
      if(a==='merchant-buy'){await buyFromMerchant(id);return;}
      return;
    }
    if(a==='world-location-open'){modal(WorldUI.specialLocationUI(state,id),'Special destination','world-location-dialog');return;}
    if(a.startsWith('world-')||a==='sidequest-claim'){
      if(social.busy)throw Error('Return from the current battle before continuing this destination.');
      let reward=null;
      if(a==='world-pin')World.pinLivingWorldGoal(state,id);
      else if(a==='world-safe')World.useLocationSafeRoute(state,id);
      else if(a==='world-visit')World.visitLocation(state,id);
      else if(a==='world-temple-flexible')World.useTempleFlexibleRoute(state,id);
      else if(a==='world-dismiss')World.dismissLocation(state,id);
      else if(a==='world-puzzle')World.locationPuzzleInput(state,id,b.dataset.symbol);
      else if(a==='world-forge-boost')World.setLocationForgeBoost(state,id,b.dataset.boost==='true');
      else if(a==='world-trial'){C.beginLocationBattle(state,World.locationTrial(state,id));pause('Destination trial · tracking paused.');closeModal();tab='walk';}
      else if(a==='world-encounter'){C.beginLocationBattle(state,World.consumeLocationEncounter(state,id));pause('Special encounter · tracking paused.');closeModal();tab='walk';}
      else if(a==='world-claim')reward=World.claimLocation(state,id);
      else if(a==='sidequest-claim')reward=World.claimSideQuest(state,id);
      else if(a==='world-achievement-claim')reward=World.claimRegionalAchievement(state,id);
      else return;
      if(reward)P.recordActivity(state,{id:reward.operationId||reward.id||id,kind:'reward',title:'Regional reward collected',detail:'Your one-time claim and rewards are saved.',important:true});
      await checkpoint(true);render();
      if(['world-safe','world-visit','world-temple-flexible','world-puzzle','world-forge-boost','world-claim'].includes(a))modal(WorldUI.specialLocationUI(state,id),'Special destination','world-location-dialog');
      else if(a==='sidequest-claim'||a==='world-achievement-claim')openLands(state.world.activeLand);
      else if(a==='world-dismiss')closeModal();
      else if(a==='world-pin')toast('Trail goal pinned.');
      return;
    }
    if(a==='challenge-open'){openLands(id);return;}
    if(a==='challenge-track'||a==='challenge-claim'){
      if(a==='challenge-track'){state.meta.pinnedGoal=null;const current=trackedChallenge(state);trackChallenge(state,current?.id===id?null:id);toast(current?.id===id?'Challenge untracked.':'Challenge tracked on the trail.');}
      else{const reward=claimChallenge(state,id);P.recordActivity(state,{id:`regional-challenge:${id}`,kind:'reward',title:'Regional challenge reward claimed',detail:challengeRewardText(reward),important:true});toast(`Challenge reward claimed: ${challengeRewardText(reward)}.`);}
      refreshChallengeProgress();
      await checkpoint(true);const scroll=$('inspect-dialog').scrollTop;render();refreshChallengeProgress();if($('inspect-dialog').open)$('inspect-dialog').scrollTop=scroll;return;
    }
    if(a==='land-select'){selectLand(state,id);closeModal();render();document.querySelector('[data-action="lands"]')?.focus();await checkpoint(true);feedback();return;}
    if(a==='ability-open'){openAbilities(b.dataset.monkey,Number(b.dataset.abilitySlot));return;}
    if(a==='ability-compare'){previewAbility(id);if(abilityEditor)abilityEditor.selectionLocked=true;return;}
    if(a==='ability-equip'){previewAbility(id);if(abilityEditor)abilityEditor.selectionLocked=true;const confirm=document.querySelector('[data-action="ability-confirm"]');if(confirm)confirm.disabled=false;return;}
    if(a==='ability-confirm'){if(!abilityEditor)return;const id=abilityEditor.candidateId;const {monkeyId,slot}=abilityEditor,p=state.collection[monkeyId];if(!p||!canPrepare()||slot===0)return;C.setMove(state,slot,id,monkeyId);render();closeModal();feedback();toast(`${C.MOVES[id].name} equipped in slot ${slot+1}. Saving automatically.`);await checkpoint(true);return;}
    if(a==='collection-reset'){collectionSearch='';collectionElement='all';collectionRarity='all';collectionSort='number';collectionPage=0;render();return;}
    if(a==='collection-detail-close'){selectedSpecies=null;render();return;}
    if(a==='collection-individual'){openCompanionActions(id);return;}
    if(a==='tab'||['team','pack'].includes(a)){const next=a==='tab'?id:a;if(tab==='sanctuary')sanctuaryScroll=window.scrollY;tab=next;if(next==='team')companionDetailOpen=false;if(next==='pack'){packSection='supplies';}closeModal();render();window.scrollTo(0,next==='sanctuary'?sanctuaryScroll:0);await checkpoint(true);return;}
    if(a==='gps-setup'||a==='start-menu'){const leavingVault=vault;menuLeaving=true;$('game').inert=true;$('inspect-dialog').inert=true;$('game').setAttribute('aria-busy','true');toast('Saving your adventure before returning to the menu…');try{clearNotifications();await social.stop();if(vault!==leavingVault)return;pause();locationAccess.cancel();closeModal();if(!await checkpoint(true))throw Error('Your latest progress could not be saved. Keep this adventure open and retry saving before returning to the menu.');if(vault!==leavingVault)return;const wasGps=state.mode==='gps',cloudSynced=wasGps?await leavingVault.flushCloud():false;if(vault!==leavingVault)return;if(!cloudSynced){if(!leavingVault.localOK||leavingVault.encryptedSeq!==leavingVault.seq)throw Error('Your latest progress could not be saved on this browser. Keep this adventure open and retry saving before returning to the menu.');}leavingVault.retire();clearToast();$('login-message').textContent=wasGps&&!cloudSynced?'Progress is saved on this browser. Cloud sync is unfinished; reopen here and use Sync now before switching browsers or incognito.':'';state=null;vault=null;document.body.classList.remove('in-game','is-walk','is-forge');$('game').hidden=true;$('welcome').hidden=false;$('welcome-setup').hidden=true;$('creature-password').value='';void refreshRememberedAccount();$('mode-label').textContent='WALK · COLLECT · ADVENTURE';$('creature-label').textContent='WILD COMPANIONS';renderLocation();void locationAccess.refresh();window.scrollTo(0,0);return;}finally{menuLeaving=false;$('game').inert=false;$('inspect-dialog').inert=false;$('game').removeAttribute('aria-busy');}}
    if(a==='battle-lead'){C.selectBattleLead(state,id);render();const picker=$('dialog-content').querySelector('.battle-lead-picker');if(picker)picker.outerHTML=battleLeadChoices();const chosen=document.querySelector(`#${$('inspect-dialog').open?'dialog-content':'view'} [data-action="battle-lead"][data-id="${CSS.escape(id)}"]`);chosen?.focus({preventScroll:true});await checkpoint(true);return;}
    if(a==='pending-begin'){pause('Battle · tracking paused.');C.beginPendingEncounter(state);closeModal();tab='walk';render();await checkpoint(true);return;}
    if(a==='pending-pass'){C.passPendingEncounter(state);render();await checkpoint(true);toast('Encounter passed. Your next rival is scheduled from this point.');return;}
    if(a==='finish-walk'){pause('Walk finished · your expedition is saved.');const recap=C.finishWalkSession(state);treadmillSteps=0;renderGPS();await checkpoint(true);modal(walkRecap(recap),'Walk recap');const goal=$('dialog-content').querySelector('[data-recap-goal]');if(goal)goal.innerHTML=`<h3>Next session’s goal</h3>${pinnedGoalUI()}`;return;}
    if(a==='tracking'){if(trackingActive()){pause();await checkpoint(true);}else if(state.mode==='gps'&&state.run.phase==='trail'&&tab==='walk'){locationAccess.cancel();C.beginWalkSession(state);const treadmill=isTreadmill();try{await walking.start(treadmill?'treadmill':'gps',prefs.keepAwake&&!prefs.battery);}catch(error){if(!treadmill)locationAccess.reportError(error);gpsInfo={reason:error.message,mph:null,accuracy:null};}}renderGPS();return;}
    if(a==='sync'){await checkpoint(true);void vault.sync();toast('Encrypted checkpoint queued. See save status below.');return;}
    if(a==='export'){await checkpoint(false);const data=await vault.export(),url=URL.createObjectURL(new Blob([data],{type:'application/json'})),link=document.createElement('a');link.href=url;link.download=`monkey-trails-${state.name.replace(/[^A-Za-z0-9_-]/g,'-')}.json`;link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);return;}
    if(a==='cloud'){pause();if(!confirm('Load the cloud checkpoint? An encrypted recovery copy of device progress will be kept.'))return;clearNotifications();state=await vault.loadCloud();treadmillSteps=Math.max(0,Math.floor(Number(state.meta.walkSessions?.active?.treadmillSteps)||0));await radar.bind(vault);void social.start();if(state.run.battle)state.run.battle.ready=false;render();return;}
    if(a==='save-recovery'){await showSaveRecovery();return;}
    if(a==='recovery-export'){const data=await vault.exportRecovery(id,b.dataset.checkpoint),url=URL.createObjectURL(new Blob([data],{type:'application/json'})),link=document.createElement('a');link.href=url;link.download=`monkey-trails-${state.name.replace(/[^A-Za-z0-9_-]/g,'-')}-${id}.json`;link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);toast('Backup exported. Your current game was kept.');return;}
    if(a==='settings'){modal(settings(),'Settings');renderGPS();return;}
    if(a==='records'){modal(records(),'Trail stories');return;}
    if(a==='scores'){b.disabled=true;b.textContent='Reading scores…';scores=await vault.leaderboard();modal(records(),'Trail stories');return;}
    if(a==='activity-open'){modal(P.renderActivity(state),'Trail activity');return;}
    if(a==='activity-read'){P.markActivityRead(state);modal(P.renderActivity(state),'Trail activity');await checkpoint(true);return;}
    if(a==='reveal-replay'){showSavedReveal(P.normalizePresentation(state).reveals.find(row=>row.id===id));return;}
    if(a==='reveal-done'){P.acknowledgeReveal(state,id);closeModal();await checkpoint(true);return;}
    if(a==='tutorial-dismiss'){P.dismissTutorial(state,id);render();await checkpoint(true);return;}
    if(a==='sell-preview'||a==='sell-ultra-review'){if(social.busy)throw Error('Return from the current battle before selling.');modal(SalesUI.saleConfirmationUI(state,id,{ultra:a==='sell-ultra-review'}),'Review permanent sale');return;}
    if(a==='sell-confirm'){if(saleBusy)return;saleBusy=true;b.disabled=true;try{if(social.busy)throw Error('Return from the current battle before selling.');const receipt=Sales.sellMonkey(state,id,{confirmUltra:b.dataset.ultra==='true'});P.recordActivity(state,{id:receipt.operationId,kind:'reward',title:'Monkey sold · Forge Reserve credited',detail:'Equipment returned to inventory. Reserved resources survive expedition endings.',important:true});selectedId=active().id;closeModal();render();await checkpoint(true);toast('Sale saved. Proceeds are in your Forge Reserve.');}finally{saleBusy=false;}return;}
    if(a==='monkey-protect'){Sales.setMonkeyProtection(state,id,!state.collection[id].protected);render();await checkpoint(true);return;}
    if(a==='reserve-transfer'||a==='reserve-all'){if(social.busy)throw Error('Return from the current battle before transferring resources.');const resources=a==='reserve-all'?Object.fromEntries(Object.entries(Sales.normalizeSales(state).reserve).filter(([,n])=>n>0)):Object.fromEntries([...document.querySelectorAll('[data-reserve-resource]')].map(el=>[el.dataset.reserveResource,Number(el.value)]));Sales.transferReserve(state,resources,Sales.nextReserveOperation(state));render();await checkpoint(true);toast('Reserved resources transferred to this expedition.');return;}
    if(a==='companion-section'){companionSection=id;render();const panel=$('view').querySelector('.companion-controls');
      panel?.querySelector('.companion-sections [aria-pressed=true]')?.focus({preventScroll:true});
      if(panel&&(panel.getBoundingClientRect().top>innerHeight*.40||panel.getBoundingClientRect().top<0))panel.scrollIntoView({block:'start',behavior:'instant'});await checkpoint(true);return;}
    if(a==='active-monkey'){C.setActiveMonkey(state,id);selectedId=id;closeModal();render();await checkpoint(true);toast(`${name(state.collection[id])} is your active walking monkey.`);return;}
    if(a==='select-monkey'||a==='monkey-actions'||a==='inspect'){openCompanionActions(id);return;}
        if(a==='inspect-team'||a==='companion-details'){if(tab==='sanctuary')sanctuaryScroll=window.scrollY;detailReturn={tab,scroll:window.scrollY};selectedId=id;companionDetailOpen=true;tab='team';closeModal();render();document.querySelector('.companion-detail-view')?.scrollIntoView({block:'start'});return;}
    if(a==='companion-details-back'){companionDetailOpen=false;tab=detailReturn?.tab||'team';render();window.scrollTo(0,detailReturn?.scroll||0);detailReturn=null;return;}
    if(a==='companion-swap'){openReplacementPicker(id);return;}
    if(a==='companion-add'){if(state.run.party.length<3){CompanionActions.addLineupCompanion(state,id);closeModal();render();await checkpoint(true);toast('Companion added to your lineup.');}else openLineupSlotPicker(id);return;}
    if(a==='lineup-replace'){CompanionActions.replaceLineupCompanion(state,b.dataset.outgoing,id);closeModal();render();await checkpoint(true);toast('Lineup updated. Individual injuries are preserved.');return;}
    if(a==='lineup-open-sanctuary'){tab='sanctuary';render();return;}
    if(a==='collection-filter'){collectionFilter=id;collectionPage=0;render();return;}
    if(a==='collection-page'){collectionPage+=Number(id);render();return;}
    if(a==='species'){const owned=collection().find(p=>p.species===id);if(owned){openCompanionActions(owned.id);return;}selectedSpecies=id;render();$('selected-companion')?.scrollIntoView({behavior:prefs.reducedMotion?'instant':'smooth',block:'start'});return;}
    if(a==='party-menu'){const outgoing=state.run.party[Number(id)];if(outgoing){openReplacementPicker(outgoing);return;}modal(`<h2>Choose team slot ${Number(id)+1}</h2><p class="fine">Injuries stay with individuals. Keep at least one conscious monkey in your lineup.</p><div class="switch-list">${collection().map(p=>`<button data-action="party-set" data-id="${p.id}" data-slot-index="${id}">${portrait(p,{state:p.hp<=0?'knockout':'idle'})}<span><strong>${esc(name(p))}</strong><small>${Math.round(p.hp)} HP · Lv ${p.level}${team().some(x=>x.id===p.id)?' · In team':''}</small></span><b>→</b></button>`).join('')}</div>`,'Team selection');return;}
    if(a==='evolution-preview'){openEvolution(id,b.dataset.monkey);return;}
    if(a==='switch-menu'){pendingMove=null;modal(`<h2>Switch teammate</h2><p class="fine">Switching spends this turn. Preview health, matchup and hazards first.</p>${switchChoices()}`,'Switch teammate');return;}
    if(a==='switch-preview'){switchPreview(id);return;}
    if(a==='round-replay'){await performExchange();return;}
    if(a==='timing-tap'||a==='timing-skip'){const choice=timingChoice;if(!choice)return;const elapsed=(performance.now()-timingStarted)/1500,cycle=elapsed%2,position=cycle<=1?cycle:2-cycle;timingChoice=null;closeModal();if(state.run.battle?.id!==choice.battleId||active().id!==choice.actorId)throw Error('This battle action is no longer current.');await performExchange(()=>C.turn(state,choice.moveId,false,{targetId:choice.targetId,...(a==='timing-tap'?{timing:{position,assisted:false}}:{})}));return;}
    if(a==='heal-target-confirm'){if(combatBusy)return;await performExchange(()=>C.turn(state,b.dataset.move,false,{targetId:id}));return;}
    if(a==='move-guide'){modal(renderAbilityGuide(state,id),'Ability details');return;}
    if(a==='move-info'){modal(`<span class="eyebrow">${esc(name(active()))} · BATTLE TECHNIQUES</span><h2>Four equipped abilities</h2><div class="ability-grid">${active().loadout.map((id,slot)=>abilityCard(id,active(),{slot,battle:true})).join('')}</div><p class="fine">Power is a base value. Final damage depends on attack, defense and elemental matchups. Combat changes unlock between encounters.</p>`,'Abilities','ability-dialog');return;}
    if(a==='battle-heal'){modal(`<h2>Battle supplies</h2><p class="fine">Use one supply this round, then attack or use an ability. Choose any of your three teammates below.</p><label for="battle-supply-target">Teammate<select id="battle-supply-target">${team().map(p=>`<option value="${p.id}" ${p.id===active().id?'selected':''}>${esc(name(p))} · ${p.hp<=0?'KO':`${Math.round(p.hp)} HP`}</option>`).join('')}</select></label>${Object.entries(C.ITEMS).filter(([x])=>['berry','tonic','salve','revive'].includes(x)).map(([x,item])=>`<div class="item-card"><div><h3>${esc(item.name)} ×${state.run.items[x]||0}</h3><p>${esc(item.desc)}</p></div><button data-action="battle-item" data-id="${x}" ${!state.run.items[x]||state.run.battle.itemUsedRound===state.run.battle.round?'disabled':''}>Use</button></div>`).join('')}`,'Battle supplies');return;}
    if(a==='ultra-preview'){ultraConfirm=true;const u=state.run.ultra;modal(`<span class="eyebrow">AN ULTRA AWAITS</span><div class="species-hero">${portrait({species:u.species,types:C.SPECIES[u.species].types,stage:0},{state:'arrival'})}<h2>${esc(C.SPECIES[u.species].name)}</h2></div><p>A new Ultra joins your sanctuary after victory, with no rare capture item required.</p><div class="notice">Look up. Stop in a safe, permitted place before beginning. Expedition distance is paused while this confirmation is open.</div>${battleLeadChoices()}<button class="primary wide" data-action="ultra-begin">I have stopped safely · Begin Battle</button>`,'Begin Ultra battle');return;}
    if(a==='practice-step'||a==='map-step'){if(state.mode!=='practice'||state.run.phase!=='trail')return;const v={N:[0,1],S:[0,-1],E:[1,0],W:[-1,0]}[id];if(!v)return;const step=a==='map-step'?15:C.RESOURCE_STEP;C.advance(state,step,v[0]*step,v[1]*step,notifyDiscovery);animation='walk';clearTimeout(practiceMotionTimer);practiceMotionTimer=setTimeout(()=>{if(state?.mode==='practice'&&state.run.phase==='trail'){animation='idle';updateLandMotion();}},650);}
    else if(a==='ready')C.readyBattle(state);
    else if(a==='move'){if(combatBusy)return;if(Deep.rider(state,active())){showPairTurn(id);return;}const m=C.MOVES[id];if(m.healTarget){modal(`<h2>${esc(m.name)}</h2><p>${esc(m.desc)}</p><div class="switch-list">${team().filter(p=>p.hp>0).map(p=>`<button data-action="heal-target-confirm" data-id="${p.id}" data-move="${id}">${portrait(p)}<span>${esc(name(p))}<small>${Math.round(p.hp)} / ${pstats(p).hp} HP</small></span></button>`).join('')}</div>`,'Choose a teammate to heal');return;}if(m.switch&&team().filter(p=>p.hp>0).length>1){pendingMove=id;modal(`<h2>${esc(m.name)}</h2><p>${esc(m.desc)}</p>${switchChoices()}`,'Relay teammate');return;}if(m.timing&&prefs.precisionTiming&&!prefs.assistedTiming&&!reducedMotionRequested()&&!prefs.battery){openTiming(id);return;}await performExchange(()=>C.turn(state,id,false,precisionOptions(m)));return;}
    else if(a==='switch-confirm'){
      const moveId=pendingMove;
      pendingMove=null;
      await performExchange(()=>moveId
        ?C.turn(state,moveId,false,{targetId:id,...precisionOptions(C.MOVES[moveId])})
        :C.switchMonkey(state,id));
      return;
    }
    else if(a==='replace')C.chooseReplacement(state,id);
    else if(a==='item'||a==='battle-item'){const target=a==='battle-item'?($('battle-supply-target')?.value||active().id):($('supply-target')?.value||selectedId||active().id);if(['ribbon','scent','feather','seed','trailRibbon','treasureScent','scoutFeather','campfireSeed'].includes(id))C.activateBonus(state,id);else C.useItem(state,id,target);toast(`${C.ITEMS[id]?.name||'Supply'} ${['trailRibbon','treasureScent','scoutFeather','campfireSeed'].includes(id)?'activated':'used'}.`);closeModal();if(tab==='pack'&&packSection==='supplies'){refreshSupplies();await checkpoint(true);return;}}
    else if(a==='train'){const p=state.collection[id],before=C.unlocked(p);C.train(state,id);showTechniqueUnlocks(p,before);}
    else if(a==='rename'){C.renameMonkey(state,id,$('monkey-nickname').value.trim());toast('Nickname saved.');}
    else if(a==='evolve'){const before=structuredClone(state.collection[b.dataset.monkey]);C.evolve(state,id,b.dataset.monkey);const moment=P.evolutionMoment(before,state.collection[b.dataset.monkey],{stats:p=>C.stats(p,C.equipped(state,p)),formName:C.formName,unlocked:C.unlocked});moment.passive=C.progressionPassive(state.collection[b.dataset.monkey]);moment.future=C.abilityCatalogue(state.collection[b.dataset.monkey]).filter(row=>!row.eligible).map(row=>({id:row.id,requirement:row.requirement,discovered:row.discovered}));P.rememberReveal(state,moment);await checkpoint(true);closeModal();showSavedReveal(moment);}
    else if(a==='equip'){C.equip(state,id,b.dataset.monkey||$('gear-target')?.value||selectedId,b.dataset.slot||gearPicker?.slot);if(gearPicker&&$('inspect-dialog').open)showGearPicker();toast('Equipment saved.');}
    else if(a==='gear-unequip'){C.unequip(state,id,b.dataset.monkey);toast('Equipment removed.');}
    else if(a==='party-set'){const ids=team().map(p=>p.id);ids[Number(b.dataset.slotIndex)]=id;C.setParty(state,ids.filter(Boolean));closeModal();}
    else if(a==='camp-heal')C.campHeal(state,id);
    else if(a==='revive')C.useItem(state,'revive',id);
    else if(a==='camp-leave'){C.leaveCamp(state);tab='walk';pause('Camp complete · Start walking to resume.');}
    else if(a==='befriend'){const candidate=state.run.capture.candidates.find(p=>p.id===id),wasDuplicate=collection().some(p=>p.species===candidate.species),nickname=$(`capture-name-${id}`).value.trim(),result=C.befriend(state,id,{duplicate:'keep',nickname});if(result.success){const p=result.monkey,moment=P.recruitMoment(state,p,{duplicate:wasDuplicate});P.rememberReveal(state,moment);await checkpoint(true);showSavedReveal(moment);if(wasDuplicate)$('dialog-content').insertAdjacentHTML('beforeend',`<button class="wide" data-action="duplicate-preview" data-id="${p.id}">Review duplicate conversion</button>`);feedback();}else toast('They are still cautious. Bad-luck protection improves the next displayed chance.');}
    else if(a==='convert-duplicate'){C.convertDuplicate(state,id);closeModal();toast('Duplicate converted to species-specific bond materials.');}
    else if(a==='capture-skip')C.skipBefriend(state);
    else if(a==='ultra-track'){C.trackUltra(state);radar.view(state);toast('Ultra selected. Choose a safe route.');}
    else if(a==='ultra-safe'){C.safeUltraAlternative(state);toast('Same Ultra preserved. Walk the challenge on any safe route.');}
    else if(a==='ultra-begin'){C.beginUltra(state,radar.view(state)||{});pause('Ultra encounter · tracking paused.');C.readyBattle(state);closeModal();}
    else if(a==='craft-consumable'){C.craft(state,id,consumableEssence);toast(`${C.ITEMS[id].name} crafted.`);refreshSupplies();await checkpoint(true);return;}
    else if(a==='craft'){C.craft(state,id);toast('Crafting complete.');}
    else if(a==='essence-buy'){CampExchange.buyEssence(state,{offerId:$('essence-offer').value,element:$('essence-element').value,quantity:Number($('essence-quantity').value)});toast('Essence trade complete.');}
    else if(a==='exchange'){C.exchangeEssence(state,$('exchange-from').value,$('exchange-to').value);toast('Essence exchanged.');}
    else if(a==='restart'){const ids=[...document.querySelectorAll('[name="restart-member"]:checked')].map(x=>x.value);if(!ids.length)throw Error('Choose at least one companion.');C.restart(state);C.setParty(state,ids);await social.queueReceipts();radar.clear();tab='walk';selectedId=active().id;pause();}
    else return;
    if(state.run.phase!=='trail'&&trackingActive())pause('Tracking paused for the encounter.');render();if(a==='map-step')document.querySelector(`[data-action="map-step"][data-id="${id}"]`)?.focus({preventScroll:true});if(a==='restart'||a==='ready')window.scrollTo({top:0,left:0,behavior:'instant'});await checkpoint(true);
  }catch(error){toast(error.message);}
});
$('inspect-dialog').addEventListener('click',e=>{if(e.target===$('inspect-dialog'))closeModal();});
document.addEventListener('toggle',e=>{if(e.target.matches('.practice-tools'))practiceExpanded=e.target.open;},true);
$('inspect-dialog').addEventListener('cancel',e=>{e.preventDefault();if(e.currentTarget.classList.contains('pt-chronicle-dialog'))leaveStory();else closeModal();});
document.addEventListener('visibilitychange',()=>{document.body.classList.toggle('app-inactive',document.hidden);if(document.hidden){duelStop?.abort();locationAccess.cancel();pause('Tracking paused while hidden. Resume manually; the gap earns no distance.');closeModal();void checkpoint(true);}else{renderGPS();void locationAccess.refresh();}});
window.addEventListener('pagehide',()=>{void social.stop();locationAccess.cancel();walking.stop();void checkpoint(true);});
window.addEventListener('focus',()=>{void locationAccess.refresh();});
window.addEventListener('online',()=>{if(vault)void vault.sync();if(state&&social.model.status==='offline')void social.start();});
window.addEventListener('offline',()=>{if(state)saveStatus({text:'Offline · encrypted device saves continue; Firestore will retry.',kind:'offline'});});
setInterval(()=>{if(vault&&state?.mode==='gps'&&vault.dirty&&!document.hidden)void vault.sync();},20000);







const practiceTargets=()=>({host:$('practice-host-ally')?.value,rider:$('practice-rider-ally')?.value});
function presentTrainingPair(move,preferred=''){
  const m=training.match,sequence=pairFor(m).fight.sequence;
  const dialog=$('inspect-dialog'),scroll=preferred?dialog.scrollTop:0;
  modal(`<div data-practice-sequence="${sequence}">${trainingPair(m,move,preferred,practiceTargets())}</div>`,'Paired turn','pt-pair-dialog');
  dialog.scrollTop=scroll;
  if(preferred)dialog.querySelector('[data-action="practice-pair-move"][aria-pressed=true]')?.focus({preventScroll:true});
}
function practiceTurn(b,a,id){
  const h=training;
  if(a==='return'){h.match=null;render();window.scrollTo(0,0);return;}
  const kind=h.match?.kind;
  if(!kind)return;
  const heal=document.querySelector(`[data-social-heal-target="${kind}"]`);
  let action;
  if(a==='surrender')action={type:'surrender'};
  else if(a===kind+'-switch')action={type:'switch',index:Number(b.dataset.index)};
  else if(a===kind+'-move'&&pairFor(h.match).r){
    if(Number(b.dataset.sequence)===h.match[kind].sequence)presentTrainingPair(id);
    return;
  }
  else if(a===kind+'-move')action={type:'move',id,...(heal?{targetIndex:Number(heal.value)}:{})};
  else return;
  applyPracticeAction({...action,expectedSequence:Number(b.dataset.sequence??h.match[kind].sequence)});
}
function applyPracticeAction(action){
  const h=training,match=h.match;
  const pending=Hall.move(h,match.kind,action);
  render();feedback();
  if(pending)setTimeout(()=>{
    // Never let an old animation act on a replacement match or another save.
    if(h!==training||match!==h.match||!inHall())return;
    try{
      Hall.opponent(h);
      if(tab==='social')render();
    }catch(error){h.match=null;if(tab==='social'){render();toast(error.message);}}
  },prefs.reducedMotion||prefs.battery?150:795);
}
document.addEventListener('click',e=>{
  const b=e.target.closest('[data-hall]');
  if(!b||b.disabled||!inHall()||tab!=='social')return;
  const a=b.dataset.hall;
  try{
    if(a==='crew')training.crew=Number(b.dataset.index);
    else if(a==='next'||a==='prev')training.boss=(training.boss+(a==='next'?1:-1)+Hall.bossCount)%Hall.bossCount;
    else{Hall.start(training,state,a==='again'?training.match.kind:a);render();window.scrollTo(0,0);return;}
    render();
    $('view').querySelector(`[data-hall="${a}"]${a==='crew'?'[aria-pressed=true]':''}`)?.focus({preventScroll:true});
  }catch(error){toast(error.message);}
});
function socialFailure(error){social.model.error=error.message;social.emit();toast(error.message);}
document.addEventListener('submit',async e=>{
 const form=e.target.closest('[data-social-form]');if(!form||!state)return;e.preventDefault();const values=Object.fromEntries(new FormData(form)),kind=form.dataset.socialForm;
 try{await social.run(async()=>{
  if(!social.store)throw Error('Connect multiplayer first.');
  if(kind==='directory-search'){await social.refreshDirectory({search:values.search||'',availableOnly:values.availableOnly==='true'});return;}
  if(kind==='create-tribe'){social.requireFree();await social.store.createTribe({name:values.name,admissionMode:values.admissionMode,acceptingApplications:values.acceptingApplications!=='false',emblem:{shape:values.shape,symbol:values.symbol,color:values.color}});await social.refreshTribeRankings();await social.refreshDirectory();}
  else if(kind==='join-tribe'){social.requireFree();await social.store.joinTribe(values.code);await social.refreshTribeRankings();await social.refreshDirectory();}
  else if(kind==='update-emblem')await social.store.updateTribe({name:values.name,admissionMode:values.admissionMode,acceptingApplications:values.acceptingApplications!=='false',emblem:{shape:values.shape,symbol:values.symbol,color:values.color}});
  else if(kind==='deposit')await social.deposit(values.asset,Number(values.amount));
  else if(kind==='withdraw')await social.withdraw(values.asset,Number(values.amount));
  else if(kind==='gift'){await social.fund(values.asset,Number(values.amount));await social.store.gift(values.toId,values.asset,Number(values.amount));}
  else if(kind==='offer-trade'){await social.fund(values.giveAsset,Number(values.giveAmount));await social.store.offerTrade(values.toId,{asset:values.giveAsset,amount:Number(values.giveAmount)},{asset:values.wantAsset,amount:Number(values.wantAmount)});}
 });}catch(error){socialFailure(error);}
});
document.addEventListener('change',e=>{if(e.target.matches('[data-social-action="discoverability"]'))void social.run(()=>social.shareNearby(e.target.checked)).catch(socialFailure);});
document.addEventListener('click',async e=>{
 const b=e.target.closest('[data-social-action]');if(!b||b.disabled||!state)return;const a=b.dataset.socialAction,id=b.dataset.id;if(a==='discoverability')return;
 if(a==='ability-guide'){
   const details=b.closest('.battle-ability-card')?.querySelector('.social-ability-details');
   if(details)modal(details.innerHTML,'Ability details');
   return;
 }
 if(inHall()){try{practiceTurn(b,a,id);}catch(error){toast(error.message);}return;}
 if(a==='open-social'){tab='social';closeModal();render();window.scrollTo(0,0);return;}
 try{
  if(a==='leave-tribe'&&b.dataset.leaveConfirmed!=='true'){modal('<h2>Leave this tribe?</h2><p>Your shared tribe progress stays with the tribe. Pending trades and battles must be resolved first. Weekly participation rules continue to apply after joining another tribe.</p><button class="primary wide" data-social-action="leave-tribe" data-leave-confirmed="true">Confirm leave tribe</button><button class="wide" data-action="close-dialog">Stay with my tribe</button>','Leave tribe');return;}
  if(b.dataset.leaveConfirmed==='true')closeModal();
  if(['challenge','accept-challenge','start-raid'].includes(a)&&b.dataset.leadConfirmed!=='true'){
    social.requireFree();if(active().hp<=0){const first=team().find(p=>p.hp>0);if(first)C.selectBattleLead(state,first.id);}
    const label=a==='start-raid'?'Begin tribe boss attempt':a==='accept-challenge'?'Accept friendly challenge':'Send friendly challenge';
    modal(`<span class="eyebrow">STARTING CREW</span>${battleLeadChoices()}<p class="fine">Friendly battles use protected copies of conscious lineup monkeys. Knocked-out monkeys can join after revival; expedition injuries stay saved.</p><button class="primary wide" data-social-action="${a}" data-id="${esc(id||'')}" data-lead-confirmed="true" ${team().some(p=>p.hp>0)?'':'disabled'}>${label}</button>`,'Choose your starting monkey');return;
  }
  if(b.dataset.leadConfirmed==='true')closeModal();
  await social.run(async()=>{
  if(a==='refresh-rankings')await social.refreshTribeRankings();
  else if(a==='connect'){await social.start();return;}
  if(!social.store)throw Error('Connect multiplayer first.');
  if(a==='join-adventure')await social.joinAdventure();
  else if(a==='claim-adventure')await social.claimAdventure(Number(id));
  else if(a==='leave-tribe')await social.leaveTribe();
  else if(a==='refresh-directory')await social.refreshDirectory();
  else if(a==='view-tribe')await social.viewTribe(id);
  else if(a==='close-tribe-profile')social.closeTribeProfile();
  else if(a==='request-tribe')await social.requestTribe(id);
  else if(a==='accept-application')await social.reviewApplication(id,true);
  else if(a==='reject-application')await social.reviewApplication(id,false);
  else if(a==='cancel-application')await social.cancelApplication(id);
  else if(a==='ranking-metric')await social.setTribeRanking(id);
  else if(a==='challenge')await social.challenge(id);
  else if(a==='accept-challenge')await social.accept(id);
  else if(a==='decline-challenge')await social.store.declineChallenge(id);
  else if(a==='accept-trade'){const offer=social.model.offers.find(o=>o.id===id);if(!offer)throw Error('That trade is no longer available.');await social.fund(offer.want.asset,offer.want.amount);await social.store.acceptTrade(id);}
  else if(a==='decline-trade')await social.store.cancelTrade(id);
  else if(a==='start-raid')await social.startRaid();
  else if(a==='raid-move')await social.raidMove({type:'move',id,...socialRiderChoice('raid'),expectedSequence:Number(b.dataset.sequence),...(document.querySelector('[data-social-heal-target="raid"]')?{targetIndex:Number(document.querySelector('[data-social-heal-target="raid"]').value)}:{})});
  else if(a==='raid-switch')await social.raidMove({type:'switch',index:Number(b.dataset.index),expectedSequence:Number(b.dataset.sequence)});
  else if(a==='submit-raid')await social.submitRaid();
  else if(a==='duel-move'||a==='duel-switch'){const d=social.model.duel;await social.store.act(d.id,a==='duel-move'?{type:'move',id,...socialRiderChoice('duel'),...(document.querySelector('[data-social-heal-target="duel"]')?{targetIndex:Number(document.querySelector('[data-social-heal-target="duel"]').value)}:{})}:{type:'switch',index:Number(b.dataset.index)},Number(b.dataset.sequence));}
  else if(a==='surrender')await social.store.surrender(social.model.duel.id,social.model.duel.revision);
  else if(a==='duel-timeout')await social.store.claimTimeout(social.model.duel.id);
  else if(a==='return')await social.returnToTrail();
  else if(a==='dismiss-reward')await social.dismissReceipt(id);
 });}catch(error){socialFailure(error);}
});

window.addEventListener('pageshow',event=>{if(event.persisted&&state){void social.start();renderGPS();}});

