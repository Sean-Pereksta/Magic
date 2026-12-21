(function(){
'use strict';
const $=id=>document.getElementById(id), SAVE='ats-crown-save-v1', LEGACY='ats-crown-legacy-v1', SETTINGS='ats-crown-settings-v1';
const screens=['menu','guide','pause','settings','death','legacy','overview','ruler','build','coronation','bootError'];
let game=null, screen='menu', running=false, lastTime=0, accumulator=0, hudTimer=0, autosaveTimer=0, overviewTimer=0, deathShown=false, settingsReturn='pause', guideReturn='menu';
let buildSettlementId=null, pendingMenuNotice=null, coronationTier=0;
const attackInput=new ATSAttackCommandInput((kind,aim)=>nearestAttack(kind,aim));
function cancelNearestKey(){attackInput.cancel();}
function nearestAttack(kind,aim){if(screen!=='play'||!game||game.ended)return;pointer.aiming=false;pointer.active=false;army.cancel();game.command(kind,aim);}
function updateNearestKey(now){attackInput.tick(now);}
let settings={enabled:true,volume:.45,musicEnabled:true,musicVolume:.22,quality:'high',reducedMotion:false}, histories=[], saved=null, loadingSave=false,saveWarned=false;
let strikePointer=null;
const keys=new Set(),pointer={x:innerWidth*.7,y:innerHeight*.5,active:false,aiming:false},touchMove={x:0,y:0},joy={id:null,x:0,y:0},fmt=n=>Math.floor(n||0).toLocaleString();
const renderer=new ATSRenderer($('gameCanvas')), audio=new ATSAudio();window.ATS={renderer,audio,get game(){return game},get screen(){return screen},get performance(){return game?.performance.snapshot()},debugPerformance(enabled=true){debugPerf=enabled;if(game)game.performance.enabled=enabled;perfPanel.hidden=!enabled}};
const army=new ATSArmyUI({getGame:()=>game,getScreen:()=>screen,renderer,command:cmd=>{cancelNearestKey();if(['charge','spreadCharge','nearestTarget','nearestHuman'].includes(cmd)&&matchMedia('(pointer:coarse)').matches){pointer.aiming=cmd}else game.command(cmd,currentAim())},find:()=>toggleSettlementFinder(),build:()=>openBuild(),resetInput:()=>{cancelNearestKey();pointer.active=false;pointer.aiming=false}});window.ATS.army=army;
function issueHordeCommand(cmd,options){
 if(screen!=='play'||!game||game.ended)return;
 cancelNearestKey();pointer.active=false;pointer.aiming=false;army.cancel();
 game.command(cmd,options||currentAim());army.update(true);
}
const hordeInput=new ATSHoldCommandInput(issueHordeCommand,state=>{renderer.callPreview=state?.key==='q'&&!state.held?{radius:state.radius}:null;const el=$('commandHoldIndicator');el.hidden=!state;if(state){el.dataset.kind=state.key;el.classList.toggle('completed',state.held);$('commandHoldLabel').textContent=state.held?(state.key==='r'?'All field apes recalled':'Entire horde mobilized'):state.key==='q'?'Q · Release to call within '+Math.round(state.radius)+' paces · hold for entire horde':state.key.toUpperCase()+' · '+state.label;$('commandHoldProgress').value=state.progress;el.setAttribute('aria-label',$('commandHoldLabel').textContent)}});
window.ATSInterfaceArt?.mount(army);
const tribalUI=window.ATSTribalUI?.mount({getGame:()=>game,army,renderer,onBuildChange:()=>{saveGame(false);updateBuild()}});
const mobileCommands=new ATSMobileCommands({canvas:$('gameCanvas'),hud:$('hud'),army,
 enabled:()=>screen==='play'&&game&&!game.ended,blocked:()=>joy.id!==null||strikePointer!==null,
 unlock:()=>{cancelNearestKey();audio.unlock()},
 quickCommand:cmd=>{
  if(cmd==='recallField'&&ATSFieldArmies.active(game)){
   if(game.command('recallScope'))mobileCommands.acknowledge('recallScope','Force recalled');
   army.update(true);
  }else issueHordeCommand(cmd);
 },
 scope:()=>game&&ATSFieldArmies.active(game),
 callHold:{press:token=>{cancelNearestKey();return hordeInput.press('q',token,performance.now())},release:token=>hordeInput.release(token,performance.now()),cancel:token=>hordeInput.cancel(token)},
 command:(cmd,point)=>{cancelNearestKey();pointer.x=point.clientX;pointer.y=point.clientY;pointer.aiming=false;army.cancel();game.command(cmd,currentAim());army.update(true)},
 tap:handleMobileTap,
 drag:(phase,e)=>army[phase](e),
 settlement:action=>{if(screen!=='play'||!game||game.ended)return;cancelNearestKey();if(action==='build')openBuild();else if(action==='overview')show('overview');else if(action==='finder')toggleSettlementFinder();else if(action==='army')mobileCommands.toggleArmy(true);else{game.command(action,currentAim());army.update(true)}}
});window.ATS.mobileCommands=mobileCommands;
const fieldTools=window.ATS.fieldTools=ATSSquads.install({army,renderer,getGame:()=>game,playing:()=>screen==='play'&&game&&!game.ended,reset:()=>{mobileCommands.cancel();cancelNearestKey();pointer.active=false;pointer.aiming=false;audio.unlock()}});

const scopeButton=document.createElement('button');
scopeButton.id='rvScope';scopeButton.type='button';scopeButton.hidden=true;
$('fieldTools').insertBefore(scopeButton,$('fieldTray'));
const ruler=ATSRuler.install({getGame:()=>game,show,save:()=>saveGame(false),setLive:setRulerLive});
window.ATS.watchParty=id=>{if(!game||!ruler.ready(game)||game.ended)return false;show('ruler');return ruler.trackParty(id)};
function setRulerLive(live){
 if(screen!=='ruler')return;
 running=!!live&&!!game&&!game.ended&&!document.hidden;
 // Never simulate the time the player spent planning or in another tab.
 accumulator=0;lastTime=0;audioElapsed=0;
 audio.pause(!running);
}
window.ATSVisualAssets?.onProgress(assets=>{const loading=assets.status==='loading';$('loadingScreen').hidden=!loading;$('artworkProgress').value=assets.progress;$('loadingPercent').textContent=Math.round(assets.progress*100)+'%';$('loadingDetail').textContent=assets.total?'Preparing the forest · '+assets.completed+' of '+assets.total:'Preparing the forest';$('menu').inert=loading;document.body.setAttribute('aria-busy',String(loading))});
const championCouncil=window.ATSChampionsUI?.mount($('championCouncil'),{getGame:()=>game,mapCanvas:$('mapCanvas'),onChange:()=>{saveGame(false);updateOverview()}});
const equipmentCouncil=window.ATSEquipmentUI?.mount($('equipmentCouncil'),{getGame:()=>game,onChange:()=>{saveGame(false);updateBuild()}});
let debugPerf=new URLSearchParams(location.search).has('perf');const perfPanel=document.createElement('pre');perfPanel.id='performanceMonitor';perfPanel.hidden=!debugPerf;perfPanel.style.cssText='position:fixed;right:12px;bottom:12px;z-index:90;margin:0;padding:10px;background:rgba(4,16,22,.9);color:#b7dccb;border:1px solid #3b665c;pointer-events:none;font:11px/1.4 monospace';document.body.append(perfPanel);
function read(key,fallback){try{let raw=localStorage.getItem(key);return raw?JSON.parse(raw):fallback}catch{return fallback}}
const reignStore=ATSReignStorage.create(SAVE);
function write(key,value){
 if(key===SAVE)return reignStore.write(value);
 try{localStorage.setItem(key,JSON.stringify(value));return true}catch{return false}
}
settings={...settings,...read(SETTINGS,{})};settings.quality=window.ATSGraphics?.normalize(settings.quality)||settings.quality;histories=read(LEGACY,[]);if(!Array.isArray(histories))histories=[];saved=read(SAVE,null);
if(saved?.largeReign===1){
 loadingSave=true;
 reignStore.read().then(data=>{validateSave(data);saved=data}).catch(()=>{
  saved=null;menuFeedback('Could not load the saved kingdom. Check device storage or import an exported reign.','red');
 }).finally(()=>{loadingSave=false;updateMenu()});
}
if(saved?.ended||!saved?.king||saved.king.hp<=0)saved=null;
audio.setSettings(settings);audio.pause(true);renderer.quality=settings.quality;renderer.reducedMotion=settings.reducedMotion;document.body.classList.toggle('reduced-motion',settings.reducedMotion);
function show(id){
 if(id==='ruler'&&game?.ended)return;
 if(id==='ruler'&&!ruler.ready(game))id='overview';
 if(id==='play'&&game&&!game.ended&&game.nextCoronation?.()){openCoronation();return}
 const wasBuild=screen==='build',startLive=screen==='play'&&!document.hidden;
 if(screen==='ruler'&&id!=='ruler')ruler.close();
 cancelNearestKey();hordeInput.cancel();mobileCommands.cancel();strikePointer=null;
 for(const s of screens)$(s).hidden=s!==id;
 screen=id;hudTimer=1;running=id==='play';
 $('hud').hidden=!(id==='play'||id==='pause'||id==='overview'||id==='build'||id==='settings'&&game);
 $('hud').inert=id!=='play';$('commandPanel').hidden=true;$('commandToggle').setAttribute('aria-expanded','false');
 keys.clear();army.cancel();pointer.active=false;pointer.aiming=false;touchMove.x=touchMove.y=0;joy.id=null;
 $('joystickKnob').style.transform='translate(0px,0px)';accumulator=0;
 if(game)audio.setReignTier(game.progression?.tier||0);
 if(id!=='ruler')audio.pause(!running||document.hidden);
 if(id!=='build')buildSettlementId=null;
 updateMenu();
 if(id==='overview')updateOverview();
 if(id==='ruler')ruler.open(startLive);
 if(id==='legacy')renderLegacy();
 if(pendingMenuNotice&&id!=='play'){const notice=pendingMenuNotice;pendingMenuNotice=null;menuFeedback(notice.text,notice.color)}
 const target=id==='ruler'?$('rvMap'):$(id)?.querySelector('button:not(:disabled),input');
 if(id!=='play')requestAnimationFrame(()=>{if(screen===id)target?.focus({preventScroll:true})});
 else if(wasBuild)requestAnimationFrame(()=>($('buildButton').hidden?$('commandToggle'):$('buildButton')).focus({preventScroll:true}));
}
function menuFeedback(text,color='gold'){
 const panel=$(screen)?.querySelector('.dialog,.menu-content');if(!panel){pendingMenuNotice={text,color};return}let message=panel.querySelector('.menu-feedback');if(!message){message=document.createElement('p');message.className='menu-feedback';message.setAttribute('role','status');panel.append(message)}message.textContent=text;message.dataset.color=color;
}
function toast(text,color='gold',category='routine'){
 if(category==='menu'){menuFeedback(text,color);return}
 if(category==='command'&&screen==='play'&&game?.lastHordeCommand){mobileCommands.acknowledge(game.lastHordeCommand.cmd,text);return}
 if(category!=='villageAttack')return;
 const area=$('toastArea'),el=document.createElement('div');el.className='toast';el.style.borderLeft='2px solid '+({red:'#e47c6b',green:'#83c8b3',gold:'#cfb46e'}[color]||color);el.textContent=text;area.append(el);while(area.children.length>4)area.firstChild.remove();setTimeout(()=>el.remove(),5500);
}
const hooks={toast,sound:(...args)=>audio.play(...args),death:g=>{deathShown=false;reignStore.remove();saved=null;recordLegacy(g)}};
function updateMenu(){const loading=loadingSave||window.ATSVisualAssets?.status==='loading';$('newRun').disabled=loading;$('continueRun').disabled=!saved||loading;$('menuImportSave').disabled=loading;$('artworkStatus').hidden=!loading;$('highScore').textContent=fmt(Math.max(0,...histories.map(h=>h.score)))}
function startNew(){
 const seed=$('seedInput').value.trim().slice(0,50)||Math.random().toString(36).slice(2,10).toUpperCase();audio.unlock();
 try{game=new ATSGame(seed,$('difficultySelect').value,hooks);game.chooseTribe?.(tribalUI?.selected()||'ironback');renderer.camera.x=game.king.x;renderer.camera.y=game.king.y;renderer.camera.zoom=1;renderer.camera.armyFocus=null;renderer.findSettlements=false;$('findSettlementButton').setAttribute('aria-pressed','false');deathShown=false;$('toastArea').replaceChildren();show('play');saveGame(false)}catch(e){handleError(e)}
}
function loadGame(data=saved){audio.unlock();try{validateSave(data);game=ATSGame.fromJSON(data,hooks);renderer.camera.x=game.king.x;renderer.camera.y=game.king.y;deathShown=false;$('toastArea').replaceChildren();show('play');return true}catch(e){toast('Could not load this run: '+e.message,'red','menu');return false}}
function validateSave(d){if(!d||d.version!==1||!d.king||!Number.isFinite(d.king.x)||!Number.isFinite(d.king.y)||!Number.isFinite(d.king.hp)||d.king.hp<=0||d.ended)throw new Error('The file does not contain a living run.');if(!Number.isFinite(d.time)||d.time<0||!Array.isArray(d.apes)||d.apes.length>3000||!Array.isArray(d.humans)||d.humans.length>3000||!Array.isArray(d.settlements)||!d.world)throw new Error('The save data is incomplete.');if(d.apes.filter(a=>a.hp>0).length>ABSOLUTE_APE_CAP)throw new Error('The saved population exceeds '+ABSOLUTE_APE_CAP.toLocaleString()+'.');for(const list of [d.apes,d.humans,d.settlements,d.vehicles||[],d.helis||[]])for(const a of list)if(!Number.isFinite(a.x)||!Number.isFinite(a.y))throw new Error('A saved position is invalid.')}
// Keep periodic serialization and synchronous storage out of the animation
// callback. A manual save supersedes a queued one, including on tab hide.
let pendingSave=null;
function scheduleAutosave(){
 if(pendingSave||!game||game.ended)return;
 const job=pendingSave={owner:game,deadline:performance.now()+1000};
 function flush(idle){
  if(pendingSave!==job)return;
  if(job.owner!==game||game.ended){pendingSave=null;return}
  const remaining=job.deadline-performance.now();
  if(idle&&!idle.didTimeout&&remaining>0&&idle.timeRemaining()<5){
   window.requestIdleCallback(flush,{timeout:Math.ceil(remaining)});return;
  }
  pendingSave=null;
  saveGame(false);
 }
 if(window.requestIdleCallback)window.requestIdleCallback(flush,{timeout:1000});
 else setTimeout(flush,0);
}
function saveGame(announce=true){
 pendingSave=null;
 if(!game||game.ended)return false;
 const owner=game;
 const finish=ok=>{
  if(game!==owner||owner.ended||ok===null)return false;
  if(!ok){
   if(announce||!saveWarned)toast('Save failed. Export this reign from Pause to keep your progress.','red','menu');
   saveWarned=true;return false;
  }
  saveWarned=false;
  if(announce)toast('Your living run is saved on this device.','green','menu');
  return true;
 };
 try{
  const data=game.serialize(),written=write(SAVE,data);
  if(!written)return finish(false);
  saved=data;updateMenu();
  if(written.then){written.then(finish);return true}
  return finish(true);
 }catch{return finish(false)}
}
function recordLegacy(g){const h={score:g.score,title:g.title,seed:g.seed,difficulty:g.difficulty,time:g.time,stats:{...g.stats},date:new Date().toISOString()};histories.unshift(h);histories.sort((a,b)=>b.score-a.score);histories=histories.slice(0,12);write(LEGACY,histories);updateMenu()}
function renderLegacy(){const list=$('legacyList');list.replaceChildren();if(!histories.length){list.textContent='Every kingdom begins with one ape. Your legacy awaits.';return}for(const h of histories){const row=document.createElement('div');row.className='legacy-row';const title=document.createElement('span');title.textContent=h.title;const score=document.createElement('strong');score.textContent=fmt(h.score);const details=document.createElement('small');details.textContent='Seed '+h.seed+' · '+Math.floor(h.time/60)+'m · '+h.stats.freed+' freed · '+h.difficulty;row.append(title,score,details);list.append(row)}}
function deathScreen(){if(deathShown||!game)return;deathShown=true;show('death');$('legacyTitle').textContent=game.title;$('legacyScore').textContent=fmt(game.score);const stats=$('deathStats');stats.replaceChildren();const lines=[['Apes freed',game.stats.freed],['Apes born',game.stats.born],['Largest traveling horde',game.stats.largestHorde],['Settlements founded',game.stats.settlements],['Settlements surviving',game.settlements.filter(s=>s.population>0).length],['Humans defeated',game.stats.humans],['Bases liberated',game.stats.bases],['Structures destroyed',game.stats.structures],['Days survived',game.day],['Highest human threat',ATSTierNames[game.stats.highestThreat-1]],['Seed',game.seed]];for(const [label,value]of lines){const row=document.createElement('div');row.style.display='flex';row.style.justifyContent='space-between';row.style.gap='20px';const a=document.createElement('span');a.textContent=label;const b=document.createElement('strong');b.textContent=String(value);b.style.color='#cfb46e';row.append(a,b);stats.append(row)}}
function hudText(el,value){
 const text=String(value);
 if(el.textContent!==text)el.textContent=text;
}
function updateHud(){
 if(!game||$('hud').hidden)return;
 army.update();fieldTools.refresh();ruler.updateHud(game);
 const hp=Math.max(0,game.king.hp),king=game.king;
 $('hpFill').style.width=(hp/king.maxHp*100)+'%';
 $('hpFill').style.background=hp<40?'#e37b6b':'';
 hudText($('hpText'),Math.ceil(hp)+' / '+king.maxHp);
 hudText($('hordeCount'),game.followers.length);
 hudText($('populationCount'),'Population '+fmt(game.population)+' / '+fmt(game.populationLimit));
 hudText($('foodCount'),fmt(game.food));
 hudText($('threatText'),ATSTierNames[game.tier-1]);
 hudText($('dayText'),'NIGHT '+game.day+' · '+(window.ATSTribes?.[game.tribe?.id]?.name||'Balanced kingdom'));
 hudText($('regionText'),(window.ATSHabitats?.label(game.world,king.x,king.y)||'Wilds')+' / '+game.world.districtAt(king.x,king.y).name+' · '+(game.weatherInfo?.().label||'Clear night'));
 $('exposureFill').style.width=(game.exposure*100)+'%';
 hudText($('exposureText'),game.exposure>.5?'IN THE LIGHT':game.time-game.lastContact<12?'BEING HUNTED':'IN THE SHADOWS');
 $('exposureText').style.color=game.exposure>.5?'#e37b6b':'#9facaa';
 window.ATSCommandHUD?.update(game);
 const near=game.colonies.lodgeAt(king),workshop=game.equipment?.workshopAt?.(),playing=screen==='play'&&!game.ended;
 mobileCommands.update({near,workshop,playing});
 const build=$('buildButton'),hidden=!playing||!(near||workshop);
 hudText(build.firstChild,workshop?'Workshop ':'Build ');
 hudText($('reignLabel'),['♛ First crown','♛ Jungle King','♛ Warlord'][game.progression?.tier||0]);
 if(build.hidden!==hidden)build.hidden=hidden;
}
function openBuild(){
 if(screen!=='play'||!game||game.ended)return;const settlement=game.colonies.lodgeAt(game.king)||game.equipment?.workshopAt?.()?.settlement;if(!settlement)return;buildSettlementId=settlement.id;$('buildFeedback').textContent='';saveGame(false);show('build');updateBuild();$('closeBuild').focus({preventScroll:true});
}
function updateBuild(){
 if(screen!=='build'||!game)return;const s=game.settlement(buildSettlementId),near=game.colonies.lodgeAt(game.king);
 if(game.ended||!s||near?.id!==s.id&&game.equipment?.workshopAt?.()?.settlement?.id!==s.id){show('play');return}game.colonies.init(s);const options=game.colonies.catalog(s),byKind=new Map(options.map(item=>[item.kind,item]));
 $('buildTitle').textContent=s.name+(near?.id===s.id?' · Main hut':' · Workshop');const equipmentRoot=$('equipmentCouncil');if(near?.id!==s.id)$('buildCatalog').before(equipmentRoot);else $('buildTraining').after(equipmentRoot);const slots=game.colonies.commissioningSlots(s);$('buildResources').textContent=game.colonies.settlementSummary(s)+' · '+fmt(s.wood)+' timber · '+fmt(s.food)+' village food · '+fmt(s.builders)+' builders · '+fmt(s.population)+' / '+fmt(s.housing)+' housed · '+game.colonies.growthLabel(s)+' · '+fmt(slots.active)+' queued commissions';
 const catalog=$('buildCatalog');catalog.replaceChildren();for(const item of options){const card=document.createElement('article');card.className='build-card';const heading=document.createElement('h3');heading.textContent=item.label;const description=document.createElement('p');description.textContent=item.description;const cost=document.createElement('div');cost.className='build-cost';cost.textContent=fmt(item.cost.wood)+' timber'+(item.cost.food?' + '+fmt(item.cost.food)+' food':'')+' · '+(item.blueprint?'estimated · paid per section':fmt(item.totalWork)+' work');const slots=document.createElement('div');slots.className='build-slots';slots.textContent=fmt(item.built)+' built · '+fmt(item.queued)+' queued'+(Number.isFinite(item.limit)?' · Lodge upgrade':' · No building limit');const button=document.createElement('button');button.className='button';button.dataset.structure=item.kind;button.textContent=item.available?'Commission '+item.label:item.reason||'Unavailable';button.disabled=!item.available;button.addEventListener('click',()=>{if(screen!=='build'||!game)return;const result=game.colonies.commission(s.id,item.kind);if(result.ok){saveGame(false);updateBuild();$('buildFeedback').textContent=item.blueprint?result.reason:item.label+' commissioned. Builders will find a plot and clear trees or rocks as needed.';$('buildFeedback').dataset.color='green'}else{updateBuild();$('buildFeedback').textContent=result.reason||'This structure cannot be commissioned.';$('buildFeedback').dataset.color='red'}});card.append(heading,description,cost,slots,button);catalog.append(card)}
 const projects=$('buildQueue');projects.replaceChildren();for(const p of s.projects||[]){if(p.kind==='lumber')continue;const row=document.createElement('li'),label=byKind.get(p.commissionKind||p.kind)?.label||({upgradeBarrier:'Upgrade wall or gate',towerUpgrade:'Upgrade tower',repairBarrier:'Repair wall or gate',repairFacility:'Repair facility',barrier:p.gate?'Village gate':'Palisade',storage:'Food stores',workShelter:'Work shelter',repairBarrier:'Repair defenses',repairHut:'Repair hut',rebuildHut:'Rebuild hut',lodge:'Lodge upgrade'}[p.kind]||p.kind),progress=Math.round((p.progress||0)*100),state=p.pausedForWallPolicy==='timber'?'Waiting for timber above the reserve':p.pausedForWallPolicy?'Paused by wall orders':p.awaitingPlot?'Finding the next open plot':p.waiting?'Queued'+(progress?' ('+progress+'%)':''):p.treeIds?.length?'Clearing ground':progress?'Building '+progress+'%':'Queued';row.textContent=label+' · '+state+(p.commissioned?' · Commissioned':'');projects.append(row)}if(!projects.children.length){const row=document.createElement('li');row.textContent='No building projects waiting.';projects.append(row)}
 const completed=$('buildCompleted');completed.replaceChildren();for(const entry of (s.commissions||[]).filter(p=>p.status==='complete').slice(-8).reverse()){const row=document.createElement('li');row.textContent=byKind.get(entry.kind)?.label||entry.kind;completed.append(row)}if(!completed.children.length){const row=document.createElement('li');row.textContent='Completed commissions will appear here.';completed.append(row)}
 updateExpeditions(s,near?.id===s.id);
 if(equipmentCouncil&&game.equipment.stations().find(p=>p.w.id===equipmentCouncil.selected)?.s.id!==s.id){
  equipmentCouncil.selected=game.equipment.stations().filter(p=>p.s.id===s.id).sort((a,b)=>Number(Math.hypot(game.king.x-a.w.x,game.king.y-a.w.y)>100)-Number(Math.hypot(game.king.x-b.w.x,game.king.y-b.w.y)>100))[0]?.w.id||null;
  equipmentCouncil.section='weapon';equipmentCouncil.scope=game.siege.selectedMembers().length?'selected':'residents';
 }
 equipmentCouncil?.update();tribalUI?.updateBuild(s);
 window.ATSVillageConsole?.build(game,s,()=>{saveGame(false);updateBuild()});
 $('buildTraining').textContent='Staffed training facilities gradually strengthen adult residents through three levels. Each level adds 12 maximum health and 8% strike damage. Recruit them after training to take their strength into battle.';
}
function updateExpeditions(s,atLodge){
 const panel=$('resourceExpeditions');panel.hidden=!atLodge;if(!atLodge)return;
 const info=game.kingdom.expeditionStatus(s);
 $('expeditionFoodRange').value=info.foodRange;$('expeditionWoodRange').value=info.woodRange;$('expeditionPriority').value=info.priority;
 $('expeditionSummary').textContent=fmt(info.parties)+' active parties · '+fmt(info.availableWorkers)+' available adults'+(info.message?' · '+info.message:'');
 const list=$('expeditionParties');list.replaceChildren();for(const party of info.states){const item=document.createElement('li');item.textContent=(party.resource==='wood'?'Lumber':'Food')+' · '+party.phase+' · '+fmt(party.members)+' workers · '+fmt(party.cargo)+' carried'+(party.reason?' · '+party.reason:'');list.append(item)}
}
for(const [id,setting]of [['expeditionFoodRange','foodRange'],['expeditionWoodRange','woodRange'],['expeditionPriority','priority']])$(id).addEventListener('change',()=>{
 if(screen!=='build'||!game)return;const s=game.settlement(buildSettlementId);if(!s)return;
 const result=game.kingdom.configureExpeditions(s.id,{[setting]:$(id).value});
 if(result.ok)saveGame(false);updateBuild();$('expeditionFeedback').textContent=result.reason||'Resource expedition orders updated.';
});
function openCoronation(){
 coronationTier=game.nextCoronation();if(!coronationTier)return;const t=coronationTier,info=ATSReignTiers[t];
 show('coronation');$('coronation').querySelector('.dialog').dataset.tier=t;
 $('coronationThreshold').textContent=info.threshold+' apes stand together';$('coronationTitle').textContent=t===1?'King of the Jungle':'Rise of the Warlord';
 $('coronationMeaning').textContent=t===1?'A hundred lives look to your crown. Your tribe has become a kingdom. Build a home worthy of them—and prepare for a stronger human response.':'Three hundred apes. One war crown. Your kingdom can now become a sprawling fortress, while human siege columns intensify their invasions.';
 const rows=t===1?[['A royal home','Reinforce your main hut with the Royal lodge expansion and a second defensive ring.'],['Arms for your apes','Equip individual spear throwers, wooden gorilla cuffs, and torches for wall climbers.'],['Defend your kingdom','Staff spear batteries to defend your growing villages. Human squads grow and return sooner.'],['Your new crown','Wear the royal crown. Ceremonial Tom accompanies this chapter.']]:[['An expansive citadel','Raise a Warlord citadel with a larger district and three palisade rings.'],['Heavy defenses','Build spear ballistas and expand your garrison across a larger settlement.'],['An armored ruler','Invest timber and food at workshops in armor reaching 500 health and stronger attacks.'],['The war crown','Wear the larger war crown. Primal Roar accompanies fiercer human siege columns.']];
 const list=$('coronationUnlocks');list.replaceChildren();for(const [title,body] of rows){const card=document.createElement('div'),h=document.createElement('strong');card.className='reign-unlock';h.textContent=title;card.append(h,document.createTextNode(body));list.append(card)}
 ATSReignArt.draw($('coronationArt'),renderer,t);saveGame(false);
}
$('continueCoronation').addEventListener('click',()=>{if(screen!=='coronation'||!game)return;game.acknowledgeCoronation(coronationTier);saveGame(false);audio.unlock();show('play')});
function updateOverview(){
 if(!game)return;ruler.overview(game);renderer.drawMap(game,$('mapCanvas'));const site=game.colonies.evaluate(game.king.x,game.king.y);$('overviewStats').textContent='Population '+fmt(game.population)+' / '+fmt(game.populationLimit)+' · Traveling '+game.followers.length+' · Legacy '+fmt(game.score)+' · Seed '+game.seed;
 $('siteAssessment').textContent=site.region+' · '+site.biome+' · '+site.berries+' food patches · '+site.wood+' trees · '+(site.water?'water nearby':'no nearby water')+' · '+(site.risk?'human activity nearby':'quiet surroundings')+' · natural capacity '+site.capacity;
 const list=$('settlementList');list.replaceChildren();for(const settlement of game.settlements){
  game.colonies.init(settlement);const s=settlement,row=document.createElement('div');row.className='settlement-row';const head=document.createElement('strong');head.textContent=(s.known?'✕ ':'')+s.name+' · Level '+s.level;head.style.color=s.known?'#e37b6b':'#cfb46e';
  const detail=document.createElement('p');detail.textContent=game.colonies.settlementSummary(s)+' · '+s.population+'/'+s.housing+' housed · '+s.huts.filter(h=>h.hp>0).length+' huts ('+s.huts.filter(h=>h.hp<=0).length+' ruined) · '+s.scouts+' scouts · '+s.children+' young · '+fmt(s.food)+' food ('+(s.foodDelta>=0?'+':'')+(s.foodDelta||0).toFixed(1)+'/s) · '+fmt(s.wood)+' timber · '+fmt(s.defense)+' defense';
  const project=document.createElement('div');project.textContent=s.status+' · '+game.colonies.growthLabel(s)+' · Building: '+s.project+' · '+Math.round(s.buildProgress)+' work';const label=document.createElement('label');label.textContent='Priority ';const select=document.createElement('select');select.setAttribute('aria-label',s.name+' work priority');
  for(const [value,text]of[['balanced','Balanced growth'],['forage','Food security'],['fortify','Defend and repair']]){const option=document.createElement('option');option.value=value;option.textContent=text;option.selected=s.policy===value;select.append(option)}select.addEventListener('change',()=>{game.colonies.action(s.id,select.value);saveGame(false)});label.append(select);
  const actions=document.createElement('div');actions.className='settlement-actions';for(const [action,text]of[['supply','Deliver up to 30 food'],['recruit','Recruit adults']]){const button=document.createElement('button');button.className='button';button.textContent=text;button.addEventListener('click',()=>{const result=game.colonies.action(s.id,action);saveGame(false);updateOverview();if(!result)menuFeedback(Math.hypot(game.king.x-s.x,game.king.y-s.y)>s.radius+110?'Visit '+s.name+' to move supplies or recruit its apes.':action==='supply'?'Gather food before delivering supplies.':'No adults are ready to recruit.','red')});actions.append(button)}
  row.append(head,detail,project,label,actions);window.ATSKingdomUI?.mountRow(game,s,row,{onChange:()=>{saveGame(false);updateOverview()},feedback:message=>menuFeedback(message,'red')});list.append(row)
 }if(!game.settlements.length)list.textContent='Rescue apes and settle with Z. Water, woodland and food patches support a lasting home.';
 window.ATSVillageConsole?.overview(game,()=>{saveGame(false);updateOverview()},(s,tab)=>{
  buildSettlementId=s.id;$('buildFeedback').textContent='';
  if(tab==='Equipment'&&equipmentCouncil)equipmentCouncil.section='weapon';
  show('build');updateBuild();$('build').querySelector('.dialog').scrollTop=0;
 });
 updateCampaignOverview();
}
function updateCampaignOverview(){
 championCouncil?.update();
 $('campaignWeather').textContent=(game.weatherInfo?.().label||'Clear night')+' · Fog reduces distant sight. Rain and thunder mask movement. Roads stay firm; wet fields and marsh edges slow travel.';
 const panel=$('prisonOperations');panel.replaceChildren();const title=document.createElement('h3');title.textContent='Liberation operations';panel.append(title);
 const sites=game.prisons?.knownSites()||[];
 if(!sites.length){const p=document.createElement('p');p.textContent='Explore human territory to locate regional prisons, research blacksites, transfer fortresses, and quarry labor camps.';panel.append(p);}
 for(const site of sites){const card=document.createElement('article');card.className='prison-card';const h=document.createElement('h3');h.textContent=site.name;const p=document.createElement('p');p.textContent=site.kind+' · '+site.stage+' · '+site.captives+' captive · '+site.escaping+' escaping · '+site.rescued+' safe';const hint=document.createElement('p');hint.textContent='Power: '+site.power+' · Controls: '+site.controls+' · Locked blocks: '+site.lockedBlocks;const ul=document.createElement('ul');for(const objective of site.objectives||[]){const li=document.createElement('li');li.textContent=(objective.done?'✓ ':'○ ')+objective.label;ul.append(li);}card.append(h,p,hint,ul);panel.append(card);}
}
function applySettings(){audio.unlock();const previousQuality=settings.quality;settings={enabled:$('soundToggle').checked,volume:Number($('volumeInput').value),musicEnabled:$('musicToggle').checked,musicVolume:Number($('musicVolumeInput').value),quality:$('qualitySelect').value,reducedMotion:$('reducedMotion').checked};audio.setSettings(settings);renderer.quality=settings.quality;renderer.reducedMotion=settings.reducedMotion;if(previousQuality!==settings.quality){renderer.groundChunks.clear();renderer.groundPixels=0;renderer.lightCache.clear();renderer.resize()}document.body.classList.toggle('reduced-motion',settings.reducedMotion);write(SETTINGS,settings)}
function fillSettings(){$('soundToggle').checked=settings.enabled;$('volumeInput').value=settings.volume;$('musicToggle').checked=settings.musicEnabled;$('musicVolumeInput').value=settings.musicVolume;$('qualitySelect').value=settings.quality;$('reducedMotion').checked=settings.reducedMotion}
function handleError(e){console.error(e);running=false;audio.pause(true);keys.clear();$('errorMessage').textContent='The world paused safely. '+(e?.message||'An unexpected error occurred.')+(saved?' You can return to your latest living checkpoint.':' Return to the menu to begin another run.');$('errorResume').textContent=saved?'Load latest checkpoint':'Return to menu';show('bootError')}
$('newRun').addEventListener('click',startNew);$('continueRun').addEventListener('click',()=>loadGame());$('howToPlay').addEventListener('click',()=>{guideReturn='menu';show('guide')});$('backGuide').addEventListener('click',()=>show(guideReturn));$('legacyButton').addEventListener('click',()=>show('legacy'));$('backLegacy').addEventListener('click',()=>show('menu'));
$('menuSettings').addEventListener('click',()=>{settingsReturn='menu';fillSettings();show('settings')});
$('pauseButton').addEventListener('click',()=>{if(game&&!game.ended){saveGame(false);show('pause')}});$('resumeRun').addEventListener('click',()=>show('play'));$('saveRun').addEventListener('click',()=>saveGame());$('quitRun').addEventListener('click',()=>{saveGame(false);show('menu')});$('settingsButton').addEventListener('click',()=>{settingsReturn='pause';fillSettings();show('settings')});$('backSettings').addEventListener('click',()=>show(settingsReturn));for(const id of ['soundToggle','volumeInput','musicToggle','musicVolumeInput','qualitySelect','reducedMotion'])$(id).addEventListener('input',applySettings);
$('deathNew').addEventListener('click',startNew);$('deathMenu').addEventListener('click',()=>show('menu'));$('mapButton').addEventListener('click',()=>show(screen==='overview'?'play':'overview'));$('closeOverview').addEventListener('click',()=>show('play'));$('errorResume').addEventListener('click',()=>{if(saved)loadGame();else show('menu')});
$('buildButton').addEventListener('click',openBuild);$('closeBuild').addEventListener('click',()=>show('play'));
function toggleSettlementFinder(){if(!game||screen!=='play')return;renderer.findSettlements=!renderer.findSettlements;$('findSettlementButton').setAttribute('aria-pressed',String(renderer.findSettlements));if(renderer.findSettlements)toast(game.settlements.length?'Edge arrows lead to every settlement.':'Found a settlement with Z; its arrow will appear here.')}
$('findSettlementButton').addEventListener('click',toggleSettlementFinder);
$('exportSave').addEventListener('click',()=>{if(!game||game.ended)return;const blob=new Blob([JSON.stringify(game.serialize())],{type:'application/json'}),url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download='Apes_Together_Strong_'+game.seed.replace(/[^a-z0-9_-]/gi,'_')+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),10000);toast('Save file exported.','green','menu')});
for(const id of ['importSave','menuImportSave'])$(id).addEventListener('click',()=>$('importInput').click());$('importInput').addEventListener('change',async e=>{const file=e.target.files[0];if(!file)return;try{if(file.size>64*1024*1024)throw new Error('This save file is too large.');const data=JSON.parse(await file.text());validateSave(data);if(loadGame(data))saveGame(false)}catch(err){toast('Import failed: '+err.message,'red','menu')}e.target.value=''});
$('commandToggle').addEventListener('click',()=>{$('commandPanel').hidden=!$('commandPanel').hidden;$('commandToggle').setAttribute('aria-expanded',String(!$('commandPanel').hidden))});document.querySelectorAll('[data-command]').forEach(btn=>btn.addEventListener('click',()=>{if(!game||screen!=='play')return;cancelNearestKey();const cmd=btn.dataset.command;if(['charge','spreadCharge','nearestTarget','nearestHuman'].includes(cmd)&&matchMedia('(pointer:coarse)').matches){pointer.aiming=cmd}else{pointer.aiming=false;game.command(cmd,currentAim())}$('commandPanel').hidden=true;$('commandToggle').setAttribute('aria-expanded','false')}));
// Pointer capture supports a stationary long press on both the desktop dock and
// touch command palette. The synthetic click after pointerup is consumed.
document.querySelectorAll('[data-army-command="call"],[data-command="call"],[data-army-command="recall"],[data-army-command="recallField"],[data-command="recall"],[data-command="recallField"]').forEach(btn=>{
 const key={call:'q',recall:'r',recallField:'t'}[btn.dataset.armyCommand||btn.dataset.command];let token=null;
 btn.style.touchAction='none';btn.addEventListener('contextmenu',e=>e.preventDefault());
 btn.addEventListener('pointerdown',e=>{if(screen!=='play'||!game||game.ended||e.button!==0||token!==null)return;e.preventDefault();cancelNearestKey();const nextToken='pointer:'+e.pointerId;if(!hordeInput.press(key,nextToken,performance.now()))return;token=nextToken;btn.setPointerCapture(e.pointerId);audio.unlock()});
 btn.addEventListener('pointerup',e=>{if(token!=='pointer:'+e.pointerId)return;e.preventDefault();hordeInput.release(token,performance.now());token=null;$('commandPanel').hidden=true;$('commandToggle').setAttribute('aria-expanded','false')});
 for(const event of ['pointercancel','lostpointercapture'])btn.addEventListener(event,e=>{if(token!=='pointer:'+e.pointerId)return;hordeInput.cancel(token);token=null});
 btn.addEventListener('click',e=>{e.preventDefault();e.stopImmediatePropagation();if(e.detail===0&&screen==='play'&&game&&!game.ended){cancelNearestKey();game.command(key==='q'?'call':key==='r'?'recall':'recallField');army.update(true)}},true);
});
function currentAim(){if(!game)return {x:1,y:0};const p=renderer.unproject(pointer.x,pointer.y),origin=game.siege?.selected.length?game.siege.center():game.king;let x=p.x-origin.x,y=p.y-origin.y;return Math.hypot(x,y)>5?{x,y}:game.aim}
function mobileChargeAim(tap){
 const {left,top,width,height}=renderer.canvas.getBoundingClientRect();
 const centerX=left+width/2,centerY=top+height/2;
 const distance=Math.hypot(tap.clientX-centerX,tap.clientY-centerY);
 if(distance<18||distance>Math.min(width,height)*.34)return null;
 const origin=renderer.unproject(centerX,centerY),target=renderer.unproject(tap.clientX,tap.clientY);
 return {x:target.x-origin.x,y:target.y-origin.y};
}
function handleMobileTap(start,end){
 cancelNearestKey();pointer.x=end.clientX;pointer.y=end.clientY;
 if(pointer.aiming){game.command(pointer.aiming,currentAim());pointer.aiming=false;return}
 const direction=mobileChargeAim(end);
 if((army.mode||!direction)&&army.down(start)){army.up(end);return}
 if(direction){game.command('nearestTarget',direction,{allField:!ATSFieldArmies.active(game),quick:true});army.update(true);return}
 game.aim=currentAim();game.attack(game.aim);
}
window.addEventListener('keydown',e=>{
 if(screen==='coronation'){if(e.key==='Tab'){e.preventDefault();$('continueCoronation').focus()}if(e.key==='Escape')e.preventDefault();return}
 if(screen==='build'&&e.key==='Tab'){const focusable=[...$('build').querySelectorAll('button,input,select,textarea,summary,a[href],[tabindex]')].filter(el=>el.tabIndex>=0&&!el.matches(':disabled')&&el.getClientRects().length),first=focusable[0],last=focusable.at(-1);if(e.shiftKey&&document.activeElement===first){e.preventDefault();last?.focus()}else if(!e.shiftKey&&document.activeElement===last){e.preventDefault();first?.focus()}return}
 if(['INPUT','SELECT','TEXTAREA'].includes(document.activeElement?.tagName)&&e.key!=='Escape')return;
 if(document.activeElement?.tagName==='BUTTON'&&['Enter',' '].includes(e.key))return;
 if(screen==='play'&&game&&['q','r','t'].includes(e.key.toLowerCase())&&!e.ctrlKey&&!e.metaKey&&!e.altKey){e.preventDefault();const key=e.key.toLowerCase();if(!e.repeat){cancelNearestKey();pointer.aiming=false;hordeInput.press(key,'key:'+key,performance.now())}return}
 if(screen==='play'&&e.key.toLowerCase()==='e'&&!e.ctrlKey&&!e.metaKey&&!e.altKey){e.preventDefault();attackInput.press(performance.now(),currentAim(),e.repeat);return}
 if(screen==='play'&&army.key(e)){cancelNearestKey();pointer.active=false;return}
 if(screen==='play'&&e.ctrlKey&&!e.metaKey&&['control','w','a','s','d','arrowup','arrowdown','arrowleft','arrowright'].includes(e.key.toLowerCase())){e.preventDefault();keys.add(e.key.toLowerCase());return}
 if(e.ctrlKey||e.metaKey||e.altKey)return;
 const key=e.key.toLowerCase();if(key==='f3'){e.preventDefault();window.ATS.debugPerformance(!debugPerf);return}if(screen==='play'&&[' ','tab','arrowup','arrowdown','arrowleft','arrowright'].includes(key))e.preventDefault();if(e.repeat){if(screen==='play')keys.add(key);return}
 if(key==='m'&&e.shiftKey&&game&&!game.ended&&['play','overview','ruler'].includes(screen)){show(screen==='ruler'?'play':'ruler');return}
 if(screen==='ruler'){if(key==='escape')ruler.back();return}
 if(key==='escape'){if(screen==='play'){saveGame(false);show('pause')}else if(['pause','overview','build'].includes(screen))show('play');else if(screen==='settings')show(settingsReturn);else if(screen==='guide')show(guideReturn);else if(screen==='legacy')show('menu');return}
 if((key==='tab'||key==='m')&&game&&!game.ended&&['play','overview'].includes(screen)){show(screen==='play'?'overview':'play');return}
 if(screen!=='play'||!game)return;if(key==='v'){toggleSettlementFinder();return}if(key==='b'){openBuild();return}keys.add(key);const map={x:'spreadCharge',f:'hold',z:e.shiftKey?'settleAll':'settle',c:'patrol'};if(map[key]){cancelNearestKey();pointer.aiming=false;game.command(map[key],currentAim())}
});window.addEventListener('keyup',e=>{const key=e.key.toLowerCase();keys.delete(key);if(['q','r','t'].includes(key)){if(screen==='play'&&!game?.ended)hordeInput.release('key:'+key,performance.now());else hordeInput.cancel('key:'+key)}if(key==='e'){if(screen==='play'&&!game?.ended)attackInput.release(performance.now());else cancelNearestKey();}});
$('gameCanvas').addEventListener('pointermove',e=>{pointer.x=e.clientX;pointer.y=e.clientY;army.move(e)});$('gameCanvas').addEventListener('pointerdown',e=>{if(screen!=='play'||e.button!==0&&e.button!==2)return;e.preventDefault();e.currentTarget.setPointerCapture(e.pointerId);document.activeElement?.blur();cancelNearestKey();audio.unlock();pointer.x=e.clientX;pointer.y=e.clientY;if(!pointer.aiming&&army.down(e)){pointer.active=false;return}if(e.button===2)return;if(pointer.aiming){game.command(pointer.aiming,currentAim());pointer.aiming=false;return}if(e.pointerType==='touch'){game.aim=currentAim();game.attack(game.aim)}else{pointer.active=true;game.aim=currentAim();game.attack(game.aim)}});window.addEventListener('pointerup',e=>{if(e.pointerType==='touch')return;if(screen==='play')army.up(e);pointer.active=false});window.addEventListener('pointercancel',e=>{if(e.pointerType==='touch')return;army.cancel();pointer.active=false});$('gameCanvas').addEventListener('contextmenu',e=>e.preventDefault());$('gameCanvas').addEventListener('wheel',e=>{if(screen==='play'){e.preventDefault();renderer.camera.zoom=ATSRenderer.fieldZoom(renderer.camera.zoom-e.deltaY*.0005*Math.max(1,renderer.camera.zoom))}},{passive:false});
const joyEl=$('joystick');joyEl.addEventListener('pointerdown',e=>{if(screen!=='play'||joy.id!==null)return;e.preventDefault();mobileCommands.cancel();joy.id=e.pointerId;joy.x=e.clientX;joy.y=e.clientY;joyEl.setPointerCapture(e.pointerId);audio.unlock()});joyEl.addEventListener('pointermove',e=>{if(joy.id!==e.pointerId)return;let dx=e.clientX-joy.x,dy=e.clientY-joy.y,len=Math.hypot(dx,dy),max=36;if(len>max){dx=dx/len*max;dy=dy/len*max}touchMove.x=dx/max;touchMove.y=dy/max;$('joystickKnob').style.transform='translate('+dx+'px,'+dy+'px)'});const resetJoy=()=>{joy.id=null;touchMove.x=touchMove.y=0;$('joystickKnob').style.transform='translate(0px,0px)'};for(const event of ['pointerup','pointercancel','lostpointercapture'])joyEl.addEventListener(event,e=>{if(joy.id===e.pointerId)resetJoy()});
$('attackButton').addEventListener('pointerdown',e=>{if(screen!=='play'||strikePointer!==null)return;e.preventDefault();mobileCommands.cancel();strikePointer=e.pointerId;e.currentTarget.setPointerCapture(e.pointerId);pointer.active=true;game.attack(game.aim);audio.unlock()});
for(const event of ['pointerup','pointercancel','lostpointercapture'])$('attackButton').addEventListener(event,e=>{if(strikePointer===e.pointerId){strikePointer=null;pointer.active=false}});

function pauseUnattended(){
 cancelNearestKey();hordeInput.cancel();army.cancel();pointer.active=false;pointer.aiming=false;
 keys.clear();resetJoy();
 if(!game||game.ended)return;
 if(screen==='play'){saveGame(false);show('pause')}
 else if(screen==='ruler'&&ruler.live()){ruler.pause();saveGame(false)}
}
window.addEventListener('blur',pauseUnattended);
document.addEventListener('visibilitychange',()=>{
 lastTime=0;accumulator=0;
 if(document.hidden)pauseUnattended();
 audio.pause(document.hidden||!running);
});
window.addEventListener('beforeunload',()=>saveGame(false));window.addEventListener('resize',()=>{mobileCommands.cancel();renderer.resize();if(screen==='overview')updateOverview()});
const coarsePointer=matchMedia('(pointer:coarse)');
function input(){
 let sx=(keys.has('d')||keys.has('arrowright')?1:0)-(keys.has('a')||keys.has('arrowleft')?1:0)+touchMove.x,sy=(keys.has('s')||keys.has('arrowdown')?1:0)-(keys.has('w')||keys.has('arrowup')?1:0)+touchMove.y;
 let x=sx/.8+sy/.42,y=sy/.42-sx/.8,d=Math.hypot(x,y);if(d>1){x/=d;y/=d}const coarse=coarsePointer.matches;if(coarse&&d>.04)game.aim={x,y};return {x,y,sneak:keys.has('control'),sprint:keys.has('shift'),attack:!game.siege?.selected.length&&(pointer.active||keys.has(' ')),aim:coarse?game.aim:currentAim()};
}
// Keep the fast tick for normal play. Under sustained load, combine two
// ticks and pass their full elapsed time to movement, timers and production.
// Separate entry and exit thresholds prevent oscillation near 30 FPS.
let loadedClock=false,slowFor=0,fastFor=0,lastWorldPaint=-Infinity,lastScene='',audioElapsed=0,paintElapsed=0;
function stepDuration(g,dt){
 const ms=g.performance.ema||0;
 slowFor=ms>26?slowFor+dt:0;fastFor=ms>0&&ms<21?fastFor+dt:0;
 if(slowFor>.6)loadedClock=true;
 if(fastFor>3)loadedClock=false;
 return loadedClock?1/30:1/60;
}
function frame(timestamp){
 const frameInterval=lastTime?Math.max(0,timestamp-lastTime):1000/60,dt=Math.min(.05,frameInterval/1000);lastTime=timestamp;
 if(document.hidden){accumulator=0;requestAnimationFrame(frame);return}
 fieldTools.tick(timestamp);const frameStart=performance.now();let simulationMs=0,renderMs=0,navigationMs=0,stepped=false;
 try{
 // Ruler View shares the regular clock, including settlement production,
 // travel and combat, but observing the map can never move or aim the King.
 const observing=screen==='ruler';
 if(running&&game&&(!observing||ruler.live())){
  if(!observing){
   updateNearestKey(timestamp);
   if(game.ended)hordeInput.cancel();else hordeInput.tick(timestamp);
  }
  const simStart=performance.now();accumulator+=dt;
  const step=stepDuration(game,dt);let steps=0;
  while(running&&accumulator+1e-9>=step&&steps<3){
   game.update(step,observing?{}:input());
   navigationMs+=game.performance.navigationMs;
   accumulator=Math.max(0,accumulator-step);steps++;stepped=true;
   if(observing&&game.ended)break;
   if(game.nextCoronation?.()){openCoronation();break}
  }
  if(steps===3&&accumulator>=step)accumulator%=step;
  simulationMs=performance.now()-simStart;
  // Ambient audio ramps over hundreds of milliseconds. Direct action sounds
  // still play immediately through the game hooks.
  if(running){
   audioElapsed+=dt;
   if(audioElapsed>=1/30-1e-9){audio.update({king:game.king,world:game.world,humans:game.humans,threat:game.tier,helicopterActive:game.helis.length>0},audioElapsed);audioElapsed=0}
   autosaveTimer+=dt;if(autosaveTimer>15&&!game.ended){autosaveTimer=0;scheduleAutosave()}
   if(game.ended&&game.deathTimer>2.4)deathScreen();
  }
 }
 const renderStart=performance.now();
 // A fatal hit must still play the field defeat sequence if it coincided
 // with a pause, before the map gets its next animation tick.
 if(screen==='ruler'&&game?.ended)show('play');
 if(screen==='build'&&game?.ended)deathScreen();
 if(screen==='ruler'&&running&&ruler.live())ruler.tick(timestamp);
 if(screen==='bootError'||screen==='ruler'){lastScene=screen}else if(game&&['play','pause','overview','build','settings','coronation','death'].includes(screen)){
   // The strategic map is opaque and paused menus only need occasional
   // refreshes for late artwork and settings. Resume immediately on close.
   const covered=screen==='play'&&$('fieldMap')?.hidden===false,scene=covered?'map':screen;
   // High-refresh displays and the adaptive clock can request several
   // paints of one simulation state. Keep camera easing smooth while moving.
   const cam=renderer.camera,focus=cam.armyFocus&&game.siege?.selected.length?cam.armyFocus:game.king;
   const moving=Math.abs(cam.x-focus.x)+Math.abs(cam.y-focus.y)>.5;
   if(running&&!covered)paintElapsed+=dt;
   else paintElapsed=0;
   const due=running?(stepped||moving||timestamp-lastWorldPaint>=33):timestamp-lastWorldPaint>=250;
   if(scene!==lastScene||(!covered&&due)){
    renderer.draw(game,paintElapsed);paintElapsed=0;lastWorldPaint=timestamp;
   }
   lastScene=scene;
  }else{lastScene='menu';renderer.drawMenu(timestamp/1000)}
 renderMs=performance.now()-renderStart;
 hudTimer+=dt;if(hudTimer>(running?(loadedClock ? .2 : .12):.5)){hudTimer=0;updateHud();if(debugPerf&&game){const p=game.performance.snapshot(),f=n=>Number(n||0).toFixed(1);perfPanel.textContent='Frame '+f(p.frameMs)+' ms · Sim '+f(p.simulationMs)+' · Render '+f(p.renderMs)+' · Nav '+f(p.navigationMs)+'\nApes '+p.simulatedApes+'/'+p.activeApes+' · Humans '+p.simulatedHumans+'/'+p.activeHumans+' · Visible '+(p.visibleActors||0)+'\nA* '+p.aStarSearches+' · Cache '+p.navigationCacheHits+' · Queue '+p.navigationQueue+' · Think '+p.aiThinks+' · LOS '+p.losTests+'\nBullets '+p.projectiles+' · Effects '+p.effects+' · Slow frames '+p.slowFrames+' · Quality '+p.qualityLevel}}
 if(game){game.performance.enabled=debugPerf;game.performance.frame(Math.max(frameInterval,performance.now()-frameStart),simulationMs,renderMs,dt,running);game.performance.navigationMs=navigationMs}
 }catch(e){handleError(e)}requestAnimationFrame(frame);
}
fillSettings();updateMenu();renderer.resize();requestAnimationFrame(frame);
window.ATSVisualAssets?.ready.then(assets=>{renderer.groundChunks.clear();renderer.groundPixels=0;renderer.propSprites.clear();updateMenu();if(assets.failures.length)menuFeedback('Some artwork could not load. The game is playable with its earlier artwork; reopen the downloaded game to retry.','red')});
})();
