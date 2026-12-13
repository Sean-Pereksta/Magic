import {bindSignals} from './signals.mjs';
import {createStage} from './battlefield.mjs';
import {Score} from './score.mjs';
import {paintPortrait} from './hall.mjs';
import {launchMenu, selectHero, placeTeam, pinnedFor, summarize, soloDraft} from './menu.mjs';
import {practiceControls, setupTraining} from './practice.mjs';
import { HEROES, DIFFICULTIES, WORLD, RULES } from './data.mjs';
import { prismAimPoint, prismPlacement, prismPylons } from './prism.mjs';
import { Game } from './engine.mjs';
import {renderPaths} from './paths.mjs';
import {combos} from './combinations.mjs';
import {paintIcon} from './icons.mjs';
import { Renderer, drawPortrait } from './renderer.mjs';
import { resonanceResource } from './expansion-visuals.mjs';
import { pickEnemyAt } from './input.mjs';
import { captureMotion, renderMotion } from './render-motion.mjs';
import { applyOnlineSnapshot } from './online-match.mjs';
import { createOnlineLobby } from './online-ui.mjs';
import { ITEMS, ITEM_BY_ID, purchaseState, describeBonuses, slots, canUndo, saleState } from './items.mjs';
import { PROFILE_KEY, SAVE_KEY, COSMETICS, readProfile, writeProfile, heroCosmetics, equipCosmetic, recordMatch, readSavedMatch, saveMatch, clearSavedMatch, itemPlan, recommendedItems, previewItem, normalizeControls, matchBadges } from './profile.mjs';

const $ = id => document.getElementById(id);
const canvas = $('battlefield');
const keys = new Set();
const hotkeys = ['KeyQ','KeyE','KeyR','KeyF'];
const preferenceKey = 'moba-mania.preferences.v2';
let saved = {};
let storage=null;try{storage=window.localStorage;}catch{/* Storage is optional. */}
let profile=readProfile(storage);
try { saved = JSON.parse(localStorage.getItem(preferenceKey) || '{}') || {}; } catch { /* Storage may be unavailable in private tabs. */ }
let selectedHero = HEROES[saved.hero] ? saved.hero : 'arc';
let soundEnabled = saved.sound !== false;
let game = null;
let renderer = new Renderer(canvas);
let selectedSlot = -1;
let aim = { x: WORLD.width / 2, y: WORLD.height / 2 };
let moveTo = null;
let touchAttack = false;
let previousMotion=null, lastCombatCue=null, lastMotionGame=null;
let joystick = { x:0, y:0, pointerId:null };
let castDrag = null;
let pointer = { x:innerWidth / 2, y:innerHeight / 2, valid:false };
let lastFrame = 0, accumulator = 0, hudTimer = 0;
let lastEventId = null, lastLevel = 1, lastHealth = 1, lastShield=0, lastGoldSound=null;
let announcementUntil = 0, ended = false;
let endSequence = null;
const finaleSeconds = 1.2;
let helpReturn = null;
let audioContext = null, lastToneAt = 0, score=null;
let triedStage=false;
const battleSettings=['quality','priority','music','effects'];
function mix(){
  score?.volumes(soundEnabled?Number($('music').value):0,soundEnabled?Number($('effects').value):0);
}
for(const id of battleSettings){
  const control=$(id);
  if(saved.battle?.[id]!=null){
    control.value=saved.battle[id];
    if(!control.value)control.selectedIndex=0;
  }
  control.addEventListener('input',()=>{
    if(id==='quality')renderer.stage?.setQuality(control.value);
    mix();savePreferences();
  });
}
window.addEventListener('pointerdown',unlockAudio,{once:true});
let shopTier = 1, shopRenderKey = '', pinnedGoal=null;
let controls=normalizeControls(saved.controls),controlsReturn=null;
let saveTimer=0,savedMatchState={status:'empty'};
let minimapDrag=null,ignoreMapClick=false;
const abilities = [];
let animationFrame = 0;
let onlineMatch = false, snapshotAt = 0, snapshotSpan = 75, lastMoveSent = 0, lastNetworkInput = '';
let talentRenderKey = '';
let pendingPurchase = null;
const online = createOnlineLobby({
  getHero: () => selectedHero,
  onSnapshot: receiveOnline,
  onLobby: () => !onlineMatch,
  onStatus: showOnlineStatus,
  onExit: exitOnline
});

function savePreferences() {
  try { localStorage.setItem(preferenceKey, JSON.stringify({hero:selectedHero, difficulty:$('difficulty').value, sound:soundEnabled,controls,battle:Object.fromEntries(battleSettings.map(id=>[id,$(id).value]))})); } catch { /* The game does not require storage. */ }
}
function formatTime(seconds) {
  const value = Math.max(0, Math.floor(seconds || 0));
  return `${Math.floor(value / 60)}:${String(value % 60).padStart(2,'0')}`;
}
function setTouch() { document.body.classList.add('touch'); }
if (matchMedia('(pointer:coarse)').matches || navigator.maxTouchPoints > 0) setTouch();
window.addEventListener('pointerdown', event => { if (event.pointerType === 'touch') {setTouch();applyControls();} }, {passive:true});

function unlockAudio() {
  if (!soundEnabled) return;
  try {
    const Audio = window.AudioContext || window.webkitAudioContext;
    if (!Audio) return;
    audioContext ||= new Audio();
    if(!score){score=new Score(audioContext);mix();}
    if (audioContext.state === 'suspended') audioContext.resume().catch(()=>{});
  } catch { /* Audio is optional. */ }
}
function tone(kind='cast', slot=0) {
  if (!soundEnabled || !audioContext || audioContext.state !== 'running') return;
  const now = audioContext.currentTime;
  if (now-lastToneAt < .055) return;
  lastToneAt = now;
  const notes = kind === 'impact' ? [205,154] : kind === 'gold' ? [880,1320] : kind === 'block' ? [235,315] : kind === 'heavy' ? [125,78] : kind === 'frost' ? [988,740,1110] : kind === 'level' ? [523,659,784] : kind === 'win' ? [392,523,659,784] : kind === 'hurt' ? [110] : kind === 'error' ? [164] : [330 + slot*85, 495 + slot*65];
  notes.forEach((frequency,index)=>{
    const osc = audioContext.createOscillator();
    const gain = audioContext.createGain();
    osc.type = ['hurt','heavy','block','impact'].includes(kind) ? 'triangle' : kind==='frost'||kind==='gold'?'sine':'square';
    osc.frequency.setValueAtTime(frequency, now+index*.06);
    gain.gain.setValueAtTime(0,now+index*.06);
    gain.gain.linearRampToValueAtTime(kind === 'hurt' ? .017 : .014,now+index*.06+.008);
    gain.gain.exponentialRampToValueAtTime(.0001,now+index*.06+.13);
    osc.connect(gain); gain.connect(score.effects);
    osc.start(now+index*.06); osc.stop(now+index*.06+.15);
    osc.onended=()=>{osc.disconnect();gain.disconnect();};
  });
}
function notify(message, duration=3000) {
  $('announcement').textContent = message;
  $('announcement').classList.add('visible');
  announcementUntil = performance.now() + duration;
}
function rewardPulse(element, className) {
  element.classList.remove(className);
  // Restart the brief CSS cue only on an earned reward, never every HUD frame.
  void element.offsetWidth;
  element.classList.add(className);
}
launchMenu(profile,id=>{
  selectedHero=id;drawMenu();savePreferences();unlockAudio();tone('cast');
  document.querySelector('.hall-info').scrollTop=0;
},drawPortrait);
practiceControls(beginMatch,()=>game,openDialog,()=>$('quit-match').click());
function drawMenu() {
  const focusedCosmetic=document.activeElement?.dataset.cosmetic;
  selectHero(selectedHero,profile,drawPortrait);
  renderMastery();
  if(focusedCosmetic)$('mastery-options').querySelector(`[data-cosmetic="${focusedCosmetic}"]`)?.focus({preventScroll:true});
}
function renderMastery(){
  const entry=profile.heroes[selectedHero],next=COSMETICS.find(c=>c.xp>entry.xp);
  $('mastery-title').textContent=`${HEROES[selectedHero].name} mastery`;
  $('mastery-progress').textContent=`${entry.xp} XP · ${entry.matches} matches${next?` · ${next.xp-entry.xp} to ${next.name}`:' · All cosmetics unlocked'}`;
  const options=$('mastery-options');options.replaceChildren();
  for(const cosmetic of COSMETICS){
    const button=document.createElement('button'),unlocked=entry.xp>=cosmetic.xp;
    button.dataset.cosmetic=cosmetic.id;button.disabled=!unlocked;button.setAttribute('aria-pressed',String(entry.equipped===cosmetic.id));
    button.textContent=`${entry.equipped===cosmetic.id?'✓ ':''}${cosmetic.name}${unlocked?'':` · ${cosmetic.xp} XP`}`;
    button.title=unlocked?'Equip armor color, trail, portrait frame and victory crest':`Finish matches with ${HEROES[selectedHero].name} to unlock this cosmetic set`;
    button.style.setProperty('--cosmetic-color',cosmetic.armorTint||HEROES[selectedHero].color);
    button.addEventListener('click',()=>{if(equipCosmetic(profile,selectedHero,cosmetic.id)){writeProfile(storage,profile);drawMenu();}});options.append(button);
  }
}
function refreshSavedMenu(){
  savedMatchState=readSavedMatch(storage,snapshot=>Game.restore(snapshot));
  const ready=savedMatchState.status==='ready';
  $('saved-match-panel').hidden=['empty','unavailable'].includes(savedMatchState.status);
  $('resume-saved-match').hidden=!ready;
  $('saved-match-title').textContent=ready?`${HEROES[savedMatchState.record.heroId].name} · Level ${savedMatchState.game.player.level}`:'Saved match needs a fresh start';
  $('saved-match-description').textContent=ready?`${formatTime(savedMatchState.game.time)} played · Resume safely paused. Saved only on this device.`:'This save could not be loaded. Starting a new match will ask before replacing it. Your mastery is safe.';
}

Object.values(DIFFICULTIES).forEach(difficulty=>{
  const option=document.createElement('option');option.value=difficulty.id;option.textContent=difficulty.name;$('difficulty').append(option);
});
$('difficulty').value=DIFFICULTIES[saved.difficulty] ? saved.difficulty : 'normal';
function updateDifficulty() {
  const difficulty=DIFFICULTIES[$('difficulty').value];
  $('difficulty-description').textContent=difficulty.description;$('difficulty').title=difficulty.description;
  $('match-format').textContent=`3 vs ${difficulty.enemyHeroes||3}`;
  savePreferences();
}
$('difficulty').addEventListener('change',updateDifficulty);
updateDifficulty();
drawMenu();refreshSavedMenu();applyControls();

function buildAbilities() {
  $('ability-bar').replaceChildren();abilities.length=0;
  HEROES[game.player.heroId].abilities.forEach((ability,slot)=>{
    const button=document.createElement('button');button.className='ability';button.dataset.slot=String(slot);
    button.style.setProperty('--ability-color',ability.color);
    button.title=`${hotkeys[slot].slice(3)} · ${ability.name}\n${ability.description}\n${ability.mana} mana · ${ability.cooldown}s cooldown · unlocks at level ${ability.unlock}`;
    button.setAttribute('aria-label',button.title.replaceAll('\n','. '));
    const key=document.createElement('span');key.className='ability-key';key.textContent=hotkeys[slot].slice(3);
    const icon=document.createElement('canvas');icon.width=32;icon.height=32;icon.setAttribute('aria-hidden','true');
    const name=document.createElement('span');name.className='ability-name';name.textContent=ability.name;
    const cost=document.createElement('span');cost.className='ability-cost';cost.textContent=`${ability.mana} MP`;
    const cooldown=document.createElement('span');cooldown.className='ability-cooldown';cooldown.setAttribute('aria-hidden','true');
    const status=document.createElement('span');status.className='ability-status';status.hidden=true;status.setAttribute('aria-hidden','true');
    button.append(key,icon,name,cost,cooldown,status);$('ability-bar').append(button);paintIcon(icon,'ability',ability);
    abilities.push({button,cooldown,status,ability});
    button.addEventListener('pointerdown',event=>{
      if(!playing() || !canArm(slot))return;
      event.preventDefault();unlockAudio();button.setPointerCapture(event.pointerId);
      armAbility(slot);
      castDrag={id:event.pointerId,slot,startX:event.clientX,startY:event.clientY,dragged:false,pointerType:event.pointerType};
    });
    button.addEventListener('pointermove',event=>{
      if(!castDrag || castDrag.id!==event.pointerId)return;
      const dx=event.clientX-castDrag.startX,dy=event.clientY-castDrag.startY,distance=Math.hypot(dx,dy);
      if(distance<9 && !castDrag.dragged)return;
      castDrag.dragged=true;
      const effective=game.getAbility(game.player,slot);
      const range=effective.range||effective.radius||130;
      const reach=Math.min(1,distance/78)*range;
      const worldY=renderer.stage?dy/.78:dy, length=Math.hypot(dx,worldY)||1;
      aim={x:game.player.x+dx/length*reach,y:game.player.y+worldY/length*reach};
      pointer.valid=false;
    });
    button.addEventListener('pointerup',event=>{
      if(!castDrag || castDrag.id!==event.pointerId)return;
      const drag=castDrag;castDrag=null;
      if(!drag.dragged&&ability.id==='warlord-command'){
        aim={x:game.player.x,y:game.player.y};castSelected();return;
      }
      if(drag.dragged || ability.type==='self') castSelected();
    });
    button.addEventListener('pointercancel',()=>{castDrag=null;cancelAim();});
    // Keyboard / assistive activation has no pointer sequence.
    button.addEventListener('click',event=>{if(event.detail===0 && playing() && canArm(slot))armAbility(slot);});
  });
}
function playing() { return !!game && !game.paused && game.winner==null && !$('hud').hidden && (!onlineMatch || online.connected); }
function order(action, local) {
  return onlineMatch ? online.command(action) : local();
}
function clearInput() {
  renderer.peek=endSequence?.game===game&&!ended?endSequence.focus:null;minimapDrag=null;$('peek-hint').hidden=true;
  keys.clear();touchAttack=false;moveTo=null;castDrag=null;
  joystick.x=joystick.y=0;joystick.pointerId=null;
  if(onlineMatch){
    sendOnlineMove(performance.now(),true);
    if(game?.winner==null)online.command({type:'cancel'});
  }else if(game)game.cancelPlayerOrder();
  $('joystick-knob').style.transform='translate(0px,0px)';
  $('attack-button').classList.remove('held');
  cancelAim();
}
function startMatch() {
  let hasSave=false;try{hasSave=!!storage?.getItem(SAVE_KEY);}catch{/* No storage. */}
  if(hasSave&&(!game||ended)){
    $('replace-save-dialog').showModal();return;
  }
  beginMatch();
}
function beginMatch(restored=null,ui={},replace=false,networkGame=null) {
  document.querySelectorAll('dialog[open]').forEach(dialog=>dialog.close());
  clearInput();
  onlineMatch=Boolean(networkGame);
  if(!networkGame)selectedHero=restored?.player.heroId||(HEROES[selectedHero]?selectedHero:'arc');
  game=networkGame||restored||new Game({hero:selectedHero,soloDraft:ui.practice?null:soloDraft(selectedHero),difficulty:$('difficulty').value,seed:Math.floor(Math.random()*0x7fffffff)});
  if(!networkGame&&!restored){
    if(ui.practice)setupTraining(game);
    else placeTeam(game);
  }
  $('practice-tools').hidden=!game.training;
  if(!game.matchId)game.matchId=globalThis.crypto?.randomUUID?.()||`${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const heroId=game.player.heroId;
  game.player.cosmetics=heroCosmetics(profile,heroId);
  ended=false;endSequence=null;document.body.classList.remove('core-finale');$('shop-button').classList.remove('gold-pulse');$('hero-level').classList.remove('level-pulse');lastEventId=null;lastLevel=game.player.level;lastHealth=game.player.hp;lastShield=game.player.shield||0;lastGoldSound=game.player.lastGoldGain?.time??null;accumulator=0;hudTimer=0;saveTimer=0;lastFrame=performance.now();
  shopTier=1;shopRenderKey='';pendingPurchase=null;pinnedGoal=ITEM_BY_ID[ui.pinnedGoal]?.tier>=3?ui.pinnedGoal:restored?null:pinnedFor(heroId);$('shop-owned').open=false;
  $('menu-screen').hidden=true;$('hud').hidden=false;
  $('save-match').hidden=onlineMatch||!!game.training;
  $('quit-match').textContent=onlineMatch?'Leave online lobby':game.training?'Leave training':'Save & return to heroes';
  $('pause-title').textContent=onlineMatch?'Match options':'Rift paused';
  $('pause-button').setAttribute('aria-label',onlineMatch?'Match options':'Pause match');
  $('pause-button').title=onlineMatch?'Match options (Esc)':'Pause (Esc)';
  $('play-again').textContent=onlineMatch?'Return to lobby':game.training?'TRAIN AGAIN':'PLAY AGAIN';
  $('change-hero').textContent=onlineMatch?'Leave online lobby':'CHOOSE ANOTHER HERO';
  const captions=document.querySelectorAll('.map-caption span');
  captions[0].textContent=onlineMatch?'AZURE':'DAWN';
  captions[1].textContent=onlineMatch?'ROSE':'DUSK';
  showOnlineStatus('');
  $('hero-name').textContent=HEROES[heroId].name;
  if(!paintPortrait($('hero-portrait'),heroId))drawPortrait($('hero-portrait'),heroId,48,game.player.cosmetics);
  if(!triedStage){
    triedStage=true;
    try{renderer.stage=createStage(canvas,$('quality').value);}
    catch(error){console.warn('3D battlefield unavailable. Using compatibility renderer.',error);}
  }
  if(!renderer.stage)$('quality').disabled=true;
  aim={x:game.player.x+300,y:game.player.y};pointer.valid=false;
  buildAbilities();renderer.hasCamera=false;renderer.lastTime=null;renderer.peek=null;renderer.resize(innerWidth,innerHeight);
  refreshHUD();savePreferences();unlockAudio();applyControls();
  document.documentElement.dataset.catnmicePlaying='true';window.dispatchEvent(new Event('catnmice-game-started'));
  if(restored){
    setPaused(true);$('pause-message').textContent='Saved match restored. Press Back to the battle when you are ready.';$('pause-dialog').showModal();
  }else{
    game.paused=false;saveCurrent(false,replace);notify(game.training?'Training · Use the Training button to add targets or adjust your hero.':'Stay with your wave. The river beasts awaken soon.',4200);canvas.focus({preventScroll:true});
  }
}
function saveCurrent(manual=false,replace=false){
  if(onlineMatch||!game||game.training||ended||game.winner!=null)return false;
  const result=saveMatch(storage,game,{pinnedGoal},replace);saveTimer=0;
  if(manual)$('pause-message').textContent=result.ok?'Match saved on this device. It will resume paused.':result.reason;
  return result.ok;
}

function receiveOnline(state) {
  const now=performance.now();
  if(!onlineMatch || game.matchId!==state.matchId){
    const view=new Game({hero:'arc',seed:1});
    if(!applyOnlineSnapshot(view,state))return;
    previousMotion=null;
    snapshotSpan=75;
    snapshotAt=now;
    lastMoveSent=0;
    lastNetworkInput='';
    beginMatch(null,{},false,view);
    return;
  }
  const oldMotion=captureMotion(game);
  if(!applyOnlineSnapshot(game,state))return;
  previousMotion=oldMotion;
  snapshotSpan=Math.min(150,Math.max(33,now-snapshotAt));
  snapshotAt=now;
  game.player.cosmetics=heroCosmetics(profile,game.player.heroId);
}

function showOnlineStatus(message,notice=false) {
  if(notice && onlineMatch){notify(message);return;}
  const status=$('online-match-status');
  $('match-reconnect').hidden=!onlineMatch || online.connected;
  status.hidden=!message || !onlineMatch;
  status.textContent=message;
}

function exitOnline() {
  if(!onlineMatch)return;
  onlineMatch=false;
  game=null;endSequence=null;ended=false;previousMotion=null;
  document.body.classList.remove('core-finale');
  $('hud').hidden=true;$('menu-screen').hidden=false;
  document.querySelectorAll('dialog[open]').forEach(dialog=>dialog.close());
  clearInput();drawMenu();refreshSavedMenu();
  delete document.documentElement.dataset.catnmicePlaying;
}
$('start-match').addEventListener('click',startMatch);
$('keep-saved-match').addEventListener('click',()=>closeDialog('replace-save-dialog'));
$('replace-saved-match').addEventListener('click',()=>beginMatch(null,{},true));
$('resume-saved-match').addEventListener('click',()=>{
  refreshSavedMenu();if(savedMatchState.status==='ready')beginMatch(savedMatchState.game,savedMatchState.record.ui||{});
});
$('save-match').addEventListener('click',()=>saveCurrent(true));

function canArm(slot,quiet=false) {
  const hero=game?.player;
  if(!hero?.alive) { if(!quiet)notify('Your hero is returning to the healing well.'); return false; }
  const ability=game.getAbility(hero,slot);
  if(hero.level<ability.unlock) { if(!quiet)notify(`${ability.name} unlocks at level ${ability.unlock}.`);return false; }
  if(ability.id==='warlord-command'&&hero.horde?.doubleUntil>game.time)return true;
  if((hero.cooldowns[slot]||0)>0) { if(!quiet)notify(`${ability.name} ready in ${Math.ceil(hero.cooldowns[slot])}s.`,1600);return false; }
  if(hero.mana<ability.mana) { if(!quiet)notify('Low mana. Recall to your well to recover.',2200);return false; }
  return true;
}
function armAbility(slot) {
  selectedSlot=slot;
  const ability=game.getAbility(game.player,slot);
  $('aim-hint').hidden=false;
  $('aim-hint').querySelector('span').textContent=`${ability.name} · ${ability.type==='self'?'cast around you':'aim & release / tap ground'}`;
  refreshAbilityHUD();
}
function cancelAim() {
  selectedSlot=-1;$('aim-hint').hidden=true;
  for(const {button} of abilities)button.classList.remove('selected');
}
function castSelected() {
  if(selectedSlot<0 || !playing())return;
  const slot=selectedSlot;
  const ability=game.getAbility(game.player,slot);
  if(ability.id==='mirror-veil'&&!prismPlacement(game,game.player,prismAimPoint(game.player,aim,ability.range),ability.range)){
    notify('Aim at open ground away from you and your other mirror.',1800);return;
  }
  if(order({type:'cast',slot,x:aim.x,y:aim.y},()=>game.cast(game.player,slot,aim))) {const id=HEROES[game.player.heroId].abilities[slot].id;if(game.player.horde&&soundEnabled)score?.horn(slot);else tone(['winterfall','glacial-sweep'].includes(id)?'frost':['royal-quake','sky-cleave','execution-cut','shield-bash'].includes(id)?'heavy':'cast',slot);moveTo=null; }
  else if(canArm(slot)) notify('Cannot cast while stunned or recalling.',1500);
  cancelAim();refreshHUD();
}
$('cancel-aim').addEventListener('click',cancelAim);

canvas.addEventListener('contextmenu',event=>event.preventDefault());
canvas.addEventListener('pointermove',event=>{
  pointer={x:event.clientX,y:event.clientY,valid:true};
  if(!castDrag)aim=renderer.screenToWorld(event.clientX,event.clientY);
});
function enemyAt(clientX,clientY,pointerType) {
  const zoom=canvas.getBoundingClientRect().width/renderer.camera.width;
  return pickEnemyAt({units:game.units,team:game.player.team,point:{x:clientX,y:clientY},zoom,pointerType,
    worldToScreen:(x,y)=>renderer.worldToScreen(x,y),canSee:unit=>!game.canSee||game.canSee(game.player.team,unit)});
}
function attackNearest() {
  if(!playing()||!game.player.alive)return;
  moveTo=null;
  const priority=$('priority').value;
  order({type:'attack',priority},()=>game.attackNearest(game.player,priority));
  refreshHUD();
}
function movePlayerTo(point) {
  moveTo=null;
  order({type:'moveTo',x:point.x,y:point.y},()=>game.movePlayerTo(point));
  refreshHUD();
}
canvas.addEventListener('pointerdown',event=>{
  if(!playing()||!game.player.alive||![0,2].includes(event.button))return;
  event.preventDefault();unlockAudio();canvas.focus({preventScroll:true});
  aim=renderer.screenToWorld(event.clientX,event.clientY);
  pointer={x:event.clientX,y:event.clientY,valid:event.pointerType!=='touch'};
  if(event.button===2){cancelAim();movePlayerTo({...aim});return;}
  if(selectedSlot>=0){castSelected();return;}
  const target=enemyAt(event.clientX,event.clientY,event.pointerType);
  if(target){
    moveTo=null;
    if(game.isProtected(target)){
      order({type:'cancel'},()=>game.cancelPlayerOrder());
      notify(target.kind==='core'?'Break an inner tower to expose this crystal.':"Destroy this lane's outer tower first.");
    }else order({type:'attackTarget',targetId:target.id},()=>game.attackTarget(target.id));
    refreshHUD();
  }
  else attackNearest();
});
window.addEventListener('keydown',event=>{
  if(event.target.matches('input,select,textarea'))return;
  if(event.code==='Escape'){
    if(selectedSlot>=0){event.preventDefault();cancelAim();return;}
    if(document.querySelector('dialog[open]'))return;
    if(game&&!ended&&!$('hud').hidden){event.preventDefault();openPause();}return;
  }
  if(!playing())return;
  const controlled=['KeyW','KeyA','KeyS','KeyD','ArrowUp','ArrowDown','ArrowLeft','ArrowRight','Space','KeyQ','KeyE','KeyR','KeyF','KeyB','KeyT','KeyI','Tab'];
  if(!controlled.includes(event.code))return;
  event.preventDefault();unlockAudio();
  if(event.repeat)return;
  keys.add(event.code);
  const slot=hotkeys.indexOf(event.code);
  if(slot>=0&&canArm(slot))armAbility(slot);
  if(event.code==='KeyT')openTalents();
  if(event.code==='KeyI')openShop();
  if(event.code==='KeyB')recall();
  if(event.code==='Tab')openMap();
  if(event.code==='Space')attackNearest();
  if(['KeyW','KeyA','KeyS','KeyD','ArrowUp','ArrowDown','ArrowLeft','ArrowRight'].includes(event.code)){
    moveTo=null;
    if(onlineMatch)sendOnlineMove(performance.now(),true);
    else game.cancelPlayerOrder();
  }
});
window.addEventListener('keyup',event=>{
  keys.delete(event.code);
  if(onlineMatch&&playing())sendOnlineMove(performance.now());
  const slot=hotkeys.indexOf(event.code);
  if(slot>=0 && selectedSlot===slot && playing()){event.preventDefault();
    if(slot===1&&game.player.horde&&(event.shiftKey||game.player.horde.doubleUntil>game.time||!pointer.valid))aim={x:game.player.x,y:game.player.y};
    castSelected();}
});
window.addEventListener('blur',()=>{if(playing())openPause();else clearInput();saveCurrent();});
document.addEventListener('visibilitychange',()=>{if(document.hidden){if(playing())openPause();saveCurrent();}});

const stick=$('joystick');
function updateStick(event) {
  const rect=stick.getBoundingClientRect(),radius=rect.width*.34;
  const dx=event.clientX-rect.left-rect.width/2,dy=event.clientY-rect.top-rect.height/2,distance=Math.hypot(dx,dy),scale=Math.min(1,distance/radius);
  joystick.x=distance>5?dx/(distance||1)*scale:0;joystick.y=distance>5?dy/(distance||1)*scale:0;
  const drawRadius=stick.offsetWidth*.34;
  $('joystick-knob').style.transform=`translate(${joystick.x*drawRadius}px,${joystick.y*drawRadius}px)`;
  moveTo=null;
  if(!onlineMatch&&Math.hypot(joystick.x,joystick.y)>.05)game.cancelPlayerOrder();
}
stick.addEventListener('pointerdown',event=>{
  if(!playing()||joystick.pointerId!=null)return;
  event.preventDefault();unlockAudio();joystick.pointerId=event.pointerId;stick.setPointerCapture(event.pointerId);updateStick(event);
});
stick.addEventListener('pointermove',event=>{if(event.pointerId===joystick.pointerId)updateStick(event);});
function releaseStick(event){if(event.pointerId!==joystick.pointerId)return;joystick.x=joystick.y=0;joystick.pointerId=null;$('joystick-knob').style.transform='translate(0px,0px)';}
stick.addEventListener('pointerup',releaseStick);stick.addEventListener('pointercancel',releaseStick);
$('attack-button').addEventListener('pointerdown',event=>{
  if(!playing())return;event.preventDefault();unlockAudio();touchAttack=true;attackNearest();
  $('attack-button').setPointerCapture(event.pointerId);
});
$('attack-button').addEventListener('pointerup',()=>{touchAttack=false;});
$('attack-button').addEventListener('pointercancel',()=>{touchAttack=false;});
$('attack-button').addEventListener('click',event=>{if(event.detail===0){unlockAudio();attackNearest();}});
function recall(){if(playing()&&order({type:'recall'},()=>game.recall(game.player))){clearInput();notify('Recalling… stay still for 4 seconds.',2500);}else if(game?.player.alive)notify('Recall needs a safe moment.');}
$('recall-button').addEventListener('click',recall);

function setPaused(paused) {
  if(!game)return;
  game.paused=paused;
  clearInput();accumulator=0;lastFrame=performance.now();
}
function openDialog(id) {
  if(game?.winner!=null&&id!=='end-dialog')return;
  setPaused(true);
  const dialog=$(id);if(!dialog.open)dialog.showModal();
}
function closeDialog(id) { $(id).close(); }
function afterDialogClosed() {
  if(game && game.winner==null && !ended && !$('hud').hidden && !document.querySelector('dialog[open]')){setPaused(false);canvas.focus({preventScroll:true});}
}
for(const dialog of document.querySelectorAll('dialog'))dialog.addEventListener('close',afterDialogClosed);
function openPause(){
  if(!game||ended||$('hud').hidden)return;
  $('pause-message').textContent=onlineMatch?'The match continues while this menu is open.':'Your next great play can wait a moment.';
  $('match-reconnect').hidden=!onlineMatch||online.connected;
  openDialog('pause-dialog');
  saveCurrent();
}
$('pause-button').addEventListener('click',openPause);
$('match-reconnect').addEventListener('click',()=>{online.reconnect();$('match-reconnect').hidden=true;});
$('resume-match').addEventListener('click',()=>closeDialog('pause-dialog'));
$('quit-match').addEventListener('click',()=>{
  if(onlineMatch){online.leave();return;}
  if(!game?.training&&!saveCurrent(true))return;
  $('hud').hidden=true;$('menu-screen').hidden=false;game=null;clearInput();
  document.querySelectorAll('dialog[open]').forEach(dialog=>dialog.close());drawMenu();refreshSavedMenu();
  delete document.documentElement.dataset.catnmicePlaying;
});
$('fullscreen-button').addEventListener('click',async()=>{
  try{if(document.fullscreenElement)await document.exitFullscreen();else await document.documentElement.requestFullscreen();}catch{notify('Fullscreen is unavailable on this device.');}
});
function openHelp(from=null){helpReturn=from;if(from)$(from).close();openDialog('help-dialog');}
$('menu-help').addEventListener('click',()=>openHelp());
$('pause-help').addEventListener('click',()=>openHelp('pause-dialog'));
$('close-help').addEventListener('click',()=>closeDialog('help-dialog'));
$('help-dialog').addEventListener('close',()=>{if(helpReturn){const target=helpReturn;helpReturn=null;openDialog(target);}});
$('sound-button').addEventListener('click',()=>{soundEnabled=!soundEnabled;mix();updateSoundButton();savePreferences();if(soundEnabled){unlockAudio();tone('cast');}});
function updateSoundButton(){$('sound-button').textContent=soundEnabled?'♪':'×♪';$('sound-button').setAttribute('aria-label',soundEnabled?'Mute sound':'Enable sound');}
updateSoundButton();

function applyControls(){
  controls=normalizeControls(controls);
  const touch=document.body.classList.contains('touch'),bar=$('bottom-controls'),stick=$('joystick');
  const baseWidth=bar.offsetWidth||174,stickWidth=stick.offsetWidth||96;
  const scale=touch?Math.max(.65,Math.min(controls.scale,(innerWidth-32)/(baseWidth+stickWidth+12))):1;
  const inset=Math.max(0,Math.min(controls.inset,(innerWidth-(baseWidth+stickWidth)*scale-32)/2));
  document.documentElement.style.setProperty('--control-scale',String(scale));
  document.documentElement.style.setProperty('--control-lift',`${Math.min(controls.height,Math.max(0,innerHeight-(innerWidth>560?160:210)-Math.max(bar.offsetHeight||122,stick.offsetHeight||108)*scale-32))}px`);
  document.documentElement.style.setProperty('--control-inset',`${inset}px`);
  document.body.classList.toggle('left-controls',controls.handed==='left');
  $('control-size').value=String(Math.round(controls.scale*100));$('control-size-value').textContent=`${Math.round(controls.scale*100)}%`;
  $('control-height').value=String(controls.height);$('control-height-value').textContent=`${controls.height}px`;
  $('control-inset').value=String(controls.inset);$('control-inset-value').textContent=`${controls.inset}px`;
  $('control-handed').value=controls.handed;
}
function openControls(from=null){controlsReturn=from;if(from)$(from).close();applyControls();openDialog('controls-dialog');}
$('menu-controls').addEventListener('click',()=>openControls());
$('pause-controls').addEventListener('click',()=>openControls('pause-dialog'));
$('close-controls').addEventListener('click',()=>closeDialog('controls-dialog'));
$('controls-dialog').addEventListener('close',()=>{if(controlsReturn){const target=controlsReturn;controlsReturn=null;openDialog(target);}});
for(const id of ['control-size','control-height','control-inset','control-handed'])$(id).addEventListener('input',()=>{
  controls={scale:Number($('control-size').value)/100,height:Number($('control-height').value),inset:Number($('control-inset').value),handed:$('control-handed').value};applyControls();savePreferences();
});
for(const button of document.querySelectorAll('[data-control-preset]'))button.addEventListener('click',()=>{
  controls={...controls,...({default:{scale:1,height:0,inset:0},compact:{scale:.85,height:0,inset:0},large:{scale:1.2,height:30,inset:4}}[button.dataset.controlPreset])};applyControls();savePreferences();
});
const gearTimers={
  'sovereign-aegis':'sovereign','starfire-scepter':'starfire','eternity-hourglass':'hourglass','celestial-font':'font',
  'elderwood-staff':'elder-pulse','crimson-relic':'crimson','ascendant-codex':'ascension','kings-ransom':'victors-spoils',
  'inferno-heart':'inferno-chain','pandemic-engine':'pandemic-burst','winters-dominion':'winter-field'
};
let gearKey=null;
const gearRow=document.createElement('span');
gearRow.id='equipment-row';$('shop-button').append(gearRow);
function refreshGear(hero){
  const key=hero.items.join(',');
  if(gearKey!==key){
    gearRow.replaceChildren();
    for(const item of slots(hero).items){
      const slot=document.createElement('span'),counter=document.createElement('b');
      slot.title=item.name+' · '+(item.passive?.description||item.description);
      slot.style.setProperty('--gear-color',item.color);
      counter.dataset.timer=gearTimers[item.id]||item.id;slot.append(itemIcon(item,24),counter);gearRow.append(slot);
    }
    gearKey=key;
  }
  if(!key)return;
  for(const node of document.querySelectorAll('#equipment-row [data-timer],#shop-inventory [data-timer]')){
    const left=Math.ceil((hero.evolution?.readyAt?.[node.dataset.timer]||0)-game.time);
    const label=left>0?left+'s':'';
    if(node.textContent!==label)node.textContent=label;
  }
}
function shopStateKey(hero) {
  return [pinnedGoal,!!canUndo(game,hero),hero.gold,(hero.items||[]).join(','),hero.level,Object.values(hero.talents).join(',')].join('|');
}
function itemIcon(item, size=40) {
  const icon=document.createElement('canvas');icon.width=size;icon.height=size;icon.setAttribute('aria-hidden','true');
  icon.style.width=size+'px';icon.style.height=size+'px';
  paintIcon(icon,'item',item);return icon;
}
function openShop() {
  if(!game||ended||$('hud').hidden)return;
  clearArmorySearch();
  $('shop-message').textContent=onlineMatch?'Live match · Undo within 4s while idle at your well.':'Match paused · Select ◆ to plan a build. Undo before resuming.';
  document.querySelector('.shop-note').textContent='Prices show extra gold for each step. Selling returns 70% of unshared costs. One Mythic can be equipped.';
  renderShop();openDialog('shop-dialog');
}
function showShopTier(tier, focusItem=null) {
  clearArmorySearch();shopTier=tier;renderShop();
  if(focusItem){
    const card=[...$('shop-items').children].find(el=>el.dataset.itemId===focusItem);
    card?.scrollIntoView({block:'nearest'});card?.focus({preventScroll:true});
  }else $('shop-items').scrollTop=0;
}
const rarityNames=['','Common','Rare','Epic','Legendary','Mythic'];
const armoryRoles={
  Attack:/attack|blade|lifesteal|critical|basic|strike/i,Magic:/mana|spell|ability damage|cooldown|arcane|magic/i,
  Defense:/health|ward|shield|resistance|damage reduction|protection/i,Summoning:/summon|creature|horde|guardian attacks/i,
  Movement:/movement|move speed|slipstream|haste/i,Support:/healing|heal |shield|ally|allies|teammate/i,
  Jungle:/monster|jungle|beast/i,Economy:/gold|income|personal kill XP/i,Control:/slow|freeze|frost|stun/i
};
const searchable=item=>[item.name,item.description,item.passive?.name,item.passive?.description,describeBonuses(item),rarityNames[item.tier]].join(' ').toLowerCase();
const searchIndex=new Map(ITEMS.map(item=>[item.id,searchable(item)]));
function clearArmorySearch(){
  $('shop-search').value='';$('shop-category').value='';$('shop-afford').setAttribute('aria-pressed','false');
}
function armoryOffers(hero){
  const threats=game.units.filter(u=>u.kind==='hero'&&u.team!==hero.team).map(u=>u.heroId);
  const offers=new Map();
  const add=(id,reason)=>{if(!hero.items.includes(id)&&offers.size<3&&!offers.has(id))offers.set(id,reason);};
  if(hero.heroId==='grubnak'||hero.heroId==='druid'||hero.heroId==='rivet')add('horde-crown','Rally your summons');
  if(hero.deaths>hero.kills+1)add('mountain-heart','Stay in the fight');
  if(threats.some(id=>['grubnak','druid','rivet'].includes(id)))add('worldsplitter','Clear enemy summons');
  if(threats.some(id=>['angel','mirelle','solstice'].includes(id)))add('wilt','Limit enemy healing');
  if(threats.filter(id=>['arc','mirelle','prism','cadence','solstice'].includes(id)).length>=2)add('moon-mirror','Resist spell damage');
  for(const item of recommendedItems(hero))add(item.id,'Fits your abilities');
  return offers;
}
function changeEquipment(id,undo=false){
  const hero=game.player,item=ITEM_BY_ID[id];
  if(onlineMatch){
    const requested=online.command({type:undo?'undoBuy':'sell',id});
    $('shop-message').textContent=requested?'Awaiting your host. Check equipment for changes.':'Reconnecting to the host.';
  }else{
    const ok=undo?game.undoPurchase(hero,id):game.sellItem(hero,id);
    $('shop-message').textContent=ok?item.name+(undo?' refunded.':' sold.'):'Recover health and mana before selling that gear.';
    if(ok){renderShop();refreshHUD();saveCurrent();}
  }
}
function renderShop() {
  if(!game)return;
  const hero=game.player,owned=new Set(hero.items||[]);
  const filter=$('shop-search').value.trim().toLowerCase(),role=$('shop-category').value;
  const affordable=$('shop-afford').getAttribute('aria-pressed')==='true',across=!!filter||!!role||affordable;
  const equipment=slots(hero);
  $('shop-undo').disabled=!canUndo(game,hero);
  $('shop-undo').title=$('shop-undo').disabled?'Undo your last unused purchase':'Refund '+ITEM_BY_ID[hero.receipt.id].name;
  shopRenderKey=shopStateKey(hero);
  $('shop-balance').textContent=String(Math.floor(hero.gold||0));
  const stats=$('shop-stats');stats.replaceChildren();
  const spellBoost=((1+game.bonus(hero,'damage'))*(1+game.bonus(hero,'spellDamage'))-1)*100;
  for(const [value,label] of [[Math.round(hero.maxHp),'MAX HEALTH'],[hero.damage.toFixed(1),'ATTACK DAMAGE'],[`+${Math.round(spellBoost)}%`,'SPELL DAMAGE'],[`${Math.round(Math.min(.5,game.bonus(hero,'cooldown'))*100)}%`,'COOLDOWN CUT']]){
    const stat=document.createElement('div'),amount=document.createElement('strong'),caption=document.createElement('small');
    amount.textContent=String(value);caption.textContent=label;stat.append(amount,caption);stats.append(stat);
  }
  document.querySelectorAll('[data-shop-tier]').forEach(button=>{
    button.setAttribute('aria-pressed',String(!across&&Number(button.dataset.shopTier)===shopTier));
  });
  const recommended=armoryOffers(hero);
  renderBuildGoal(recommended);
  const list=$('shop-items'),scrollTop=list.scrollTop;
  const expanded=new Set([...list.querySelectorAll('details[open]')].map(n=>n.closest('[data-item-id]').dataset.itemId));
  list.replaceChildren();list.setAttribute('aria-label',across?'Matching equipment':rarityNames[shopTier]+' items');
  for(const item of ITEMS){
    const text=searchIndex.get(item.id);
    if(!across&&item.tier!==shopTier||filter&&!text.includes(filter)||role&&!armoryRoles[role].test(text))continue;
    if(affordable&&!purchaseState(hero,item.id).ok)continue;
    const state=purchaseState(hero,item.id),isOwned=owned.has(item.id);
    const card=document.createElement('article');card.className=`shop-item ${item.tier>=3?'epic ':''}${isOwned?'owned':state.ok?'ready':state.missing.length?'locked':'short'}`;
    card.dataset.itemId=item.id;card.dataset.itemState=isOwned?'owned':state.ok?'ready':state.missing.length?'locked':'short';card.tabIndex=-1;
    card.style.setProperty('--item-color',item.color);
    const heading=document.createElement('div');heading.className='shop-item-heading';
    const title=document.createElement('h3');title.textContent=item.name;
    const price=document.createElement('span');price.className='shop-price';price.textContent=state.cost+' gold'+(state.materials.length?' with parts':'');
    const titleBlock=document.createElement('div');titleBlock.append(title,price);heading.append(itemIcon(item),titleBlock);
    card.dataset.rarity=item.tier;
    if(item.tier>=3){
      const rarity=document.createElement('small');rarity.className='shop-rarity';rarity.textContent=rarityNames[item.tier].toUpperCase();titleBlock.append(rarity);
      const pin=document.createElement('button');pin.className='shop-pin';pin.dataset.pinItem=item.id;pin.textContent=pinnedGoal===item.id?'◆':'◇';
      pin.setAttribute('aria-pressed',String(pinnedGoal===item.id));pin.setAttribute('aria-label',`${pinnedGoal===item.id?'Unpin':'Pin'} ${item.name} as build goal`);
      pin.addEventListener('click',()=>{pinnedGoal=pinnedGoal===item.id?null:item.id;renderShop();refreshHUD();saveCurrent();});heading.append(pin);
      if(recommended.has(item.id)){const tag=document.createElement('small');tag.className='shop-recommended';tag.textContent=recommended.get(item.id);titleBlock.append(tag);}
    }
    const bonuses=document.createElement('p');bonuses.className='shop-bonuses';bonuses.textContent=describeBonuses(item);
    const description=document.createElement('p');description.className='shop-description';description.textContent=item.description;
    if(item.passive){const passiveName=document.createElement('strong');passiveName.textContent=item.passive.name;description.replaceChildren(passiveName,document.createTextNode(` · ${item.passive.description}`));}
    const compare=createItemComparison(hero,item);
    compare.open=expanded.has(item.id);
    const requirements=document.createElement('div');requirements.className='shop-requirements';
    if(item.requires.length){
      const label=document.createElement('small');label.textContent='REQUIRES · '+itemPlan(hero,item.id).cost+'G TO FINISH';requirements.append(label);
      for(const id of item.requires){
        const required=ITEM_BY_ID[id],hasItem=owned.has(id),button=document.createElement('button');
        button.className=`shop-requirement ${hasItem?'met':'missing'}`;button.dataset.requiresItem=id;
        button.title=`${required.name} · ${hasItem?'owned and active':'view required item'}`;button.setAttribute('aria-label',`${required.name}: ${hasItem?'owned':'required'}. View item.`);
        const name=document.createElement('span');name.textContent=`${hasItem?'✓ ':''}${required.name}`;
        button.append(itemIcon(required,24),name);button.addEventListener('click',()=>showShopTier(required.tier,id));requirements.append(button);
      }
    }else{const label=document.createElement('small');label.textContent='NO REQUIREMENTS';requirements.append(label);}
    const upgrades=ITEMS.filter(next=>next.requires.includes(item.id));
    if(upgrades.length){
      const links=document.createElement('div');links.className='armory-next';
      for(const upgrade of upgrades){
        const link=document.createElement('button');link.textContent='↗ '+upgrade.name;link.addEventListener('click',()=>showShopTier(upgrade.tier,upgrade.id));
        links.append(link);
      }
      requirements.append(links);
    }
    const action=document.createElement('button');action.className='shop-buy';action.dataset.buyItem=item.id;action.disabled=!state.ok;
    action.textContent=isOwned?'✓ ACTIVE':state.ok?`${state.materials.length?'FORGE':'BUY'} · ${state.cost} GOLD`:state.missing.length?'REQUIRES ITEMS':state.reason;
    action.setAttribute('aria-label',isOwned?`${item.name} is owned and active`:`Buy ${item.name} for ${state.cost} gold. ${state.ok?'Ready to buy.':state.reason}`);
    action.title=state.ok?`${describeBonuses(item)} · Activates immediately`:state.reason;
    action.addEventListener('click',()=>{
      if(onlineMatch){
        if(online.command({type:'buy',id:item.id})){
          pendingPurchase={id:item.id,deadline:performance.now()+2500};
          $('shop-message').textContent='Purchase requested.';
        }else $('shop-message').textContent='Reconnecting to the host.';
        return;
      }
      if(!game.buyItem(hero,item.id)){$('shop-message').textContent=purchaseState(hero,item.id).reason;renderShop();return;}
      tone('level');$('shop-message').textContent=`${item.name} is active. ${describeBonuses(item)}.`;
      renderShop();refreshHUD();saveCurrent();
      // Keep keyboard focus near the purchased item after its button becomes disabled.
      const purchased=[...$('shop-items').children].find(el=>el.dataset.itemId===item.id);
      purchased?.scrollIntoView({block:'nearest',inline:'nearest'});purchased?.focus({preventScroll:true});
    });
    card.append(heading,bonuses,description,requirements,compare,action);list.append(card);
  }
  if(!list.children.length){
    const empty=document.createElement('p');empty.textContent='No matching equipment. Select a tier to clear filters.';list.append(empty);
  }
  list.scrollTop=scrollTop;
  $('shop-owned-count').textContent=equipment.gear+'/6 gear · '+Number(equipment.boots)+'/1 movement · '+Number(!!equipment.mythic)+'/1 Mythic';
  const inventory=$('shop-inventory');inventory.replaceChildren();
  for(const item of equipment.items){
    const badge=document.createElement('div');badge.className='shop-owned-item';badge.dataset.ownedItem=item.id;
    const inspect=document.createElement('button');inspect.title=item.name+' · '+describeBonuses(item);
    const timer=document.createElement('b');timer.dataset.timer=gearTimers[item.id]||item.id;
    inspect.append(itemIcon(item,28),item.name,timer);inspect.addEventListener('click',()=>showShopTier(item.tier,item.id));
    const sell=document.createElement('button');sell.textContent='Sell +'+saleState(hero,item.id).refund+'G';
    sell.setAttribute('aria-label','Sell '+item.name+' for '+saleState(hero,item.id).refund+' gold');
    sell.addEventListener('click',()=>changeEquipment(item.id));
    badge.append(inspect,sell);inventory.append(badge);
  }
  if(!owned.size){const empty=document.createElement('p');empty.textContent='No gear equipped. Buy a Common item or select a recommendation.';inventory.append(empty);}
}
function renderBuildGoal(recommended){
  const plan=itemPlan(game.player,pinnedGoal);
  $('shop-goal').hidden=!plan.goal;$('shop-recommendations').hidden=!!plan.goal;
  if(plan.goal){
    $('shop-goal-title').textContent=`◆ ${plan.goal.name}`;
    $('shop-goal-cost').textContent=plan.remaining.length?`${plan.cost} gold remaining · ${plan.remaining.length} parts`:'Build complete';
    const next=$('shop-goal-next');next.hidden=!plan.next;
    if(plan.next){next.textContent=`${plan.affordable?'BUY':'NEXT'} · ${plan.next.name} · ${purchaseState(game.player,plan.next.id).cost}G`;next.dataset.goalNext=plan.next.id;next.classList.toggle('affordable',plan.affordable);}
  }else{
    const recommendations=$('shop-recommendations');recommendations.replaceChildren();
    const label=document.createElement('span');label.textContent=`${HEROES[game.player.heroId].name} builds`;recommendations.append(label);
    for(const [id,reason] of recommended){
      const item=ITEM_BY_ID[id];
      const button=document.createElement('button');button.dataset.recommendItem=item.id;button.textContent=item.name;button.title=reason;const why=document.createElement('small');why.textContent=reason;button.append(why);
      button.addEventListener('click',()=>{pinnedGoal=item.id;renderShop();refreshHUD();saveCurrent();});recommendations.append(button);
    }
  }
}
function createItemComparison(hero,item){
  const preview=previewItem(game,hero,item.id),details=document.createElement('details');details.className='shop-compare';
  const summary=document.createElement('summary');summary.textContent='Compare actual stats';details.append(summary);
  const table=document.createElement('table');table.setAttribute('aria-label',`${item.name} before and after stats`);
  const heading=document.createElement('tr');for(const text of ['Stat','Now','With item']){const cell=document.createElement('th');cell.textContent=text;heading.append(cell);}table.append(heading);
  const rows=[['Health','hp',0],['Mana','mana',0],['Attack','damage',1],['Move speed','speed',1],['Attack interval','attackInterval',2],['Spell power ×','spellMultiplier',2]];
  for(const [label,key,digits] of rows){
    const row=document.createElement('tr');for(const value of [label,preview.before[key].toFixed(digits),preview.after[key].toFixed(digits)]){const cell=document.createElement('td');cell.textContent=value;row.append(cell);}table.append(row);
  }
  const specialRows=[['Final-hit XP','killXp'],['Final-hit gold','killGold'],['Burn damage','burnPower'],['Burn duration','burnDurationPct'],['Poison damage','poisonPower'],['Poison duration','poisonDurationPct'],['Slow strength','slowPower'],['Slow duration','slowDurationPct']];
  let hasSpecial=false;
  for(const [label,key] of specialRows){
    const before=preview.before[key]||0,after=preview.after[key]||0;
    if(!(before>0||after>0))continue;hasSpecial=true;
    const row=document.createElement('tr');for(const value of [label,`+${Math.round(before*100)}%`,`+${Math.round(after*100)}%`]){const cell=document.createElement('td');cell.textContent=value;row.append(cell);}table.append(row);
  }
  preview.before.abilities.forEach((ability,index)=>{
    const row=document.createElement('tr');for(const value of [ability.name,`${ability.cooldown.toFixed(2)}s`,`${preview.after.abilities[index].cooldown.toFixed(2)}s`]){const cell=document.createElement('td');cell.textContent=value;row.append(cell);}table.append(row);
  });details.append(table);
  const cooldown=document.createElement('p');cooldown.textContent=`Cooldown reduction: ${(preview.before.cooldownCut*100).toFixed(0)}% → ${(preview.after.cooldownCut*100).toFixed(0)}%.`;
  if(preview.capped){cooldown.className='cap-warning';cooldown.textContent+=' 50% cap reached; extra reduction adds no benefit.';}details.append(cooldown);
  if(hasSpecial){const limits=document.createElement('p');limits.className='muted';limits.textContent='Item bonuses are capped: kill XP 60%, kill gold 45%, burn/poison damage 75%, effect duration 35%, slow strength 35%. Reward bonuses apply to your finishing blows; assists keep their ordinary XP.';details.append(limits);}
  if(item.passive){const passive=document.createElement('p');passive.textContent=`${item.passive.name}: ${item.passive.description}`;details.append(passive);}
  const note=document.createElement('p');note.className='muted';note.textContent='Includes all missing components at your current level. Active cooldowns and existing casts keep their original values.';details.append(note);
  return details;
}
$('shop-goal-next').addEventListener('click',()=>{const next=itemPlan(game.player,pinnedGoal).next;if(next){
  showShopTier(next.tier,next.id);
  if(purchaseState(game.player,next.id).ok)$('shop-items').querySelector('[data-buy-item="'+next.id+'"]')?.click();
}});
$('shop-goal-clear').addEventListener('click',()=>{pinnedGoal=null;renderShop();refreshHUD();saveCurrent();});
$('shop-button').addEventListener('click',openShop);
$('close-shop').addEventListener('click',()=>closeDialog('shop-dialog'));
for(const button of document.querySelectorAll('[data-shop-tier]'))button.addEventListener('click',()=>showShopTier(Number(button.dataset.shopTier)));

$('shop-search').addEventListener('input',()=>{renderShop();$('shop-items').scrollTop=0;});
$('shop-category').addEventListener('change',()=>{renderShop();$('shop-items').scrollTop=0;});
$('shop-afford').addEventListener('click',event=>{
  const btn=event.currentTarget;btn.setAttribute('aria-pressed',String(btn.getAttribute('aria-pressed')!=='true'));
  renderShop();$('shop-items').scrollTop=0;
});
$('shop-undo').addEventListener('click',()=>{if(canUndo(game,game.player))changeEquipment(game.player.receipt.id,true);});

let pathView={level:null,all:false};
function openTalents() {
  if(!game||ended)return;
  pathView={level:null,all:false};
  renderTalents();openDialog('talent-dialog');
  $('talent-tree').scrollTop=0;
}
function renderTalents() {
  const hero=game.player,definition=HEROES[hero.heroId];
  talentRenderKey=[hero.level,...Object.values(hero.talents)].join('|');
  renderPaths($('talent-dialog'),game,definition,onlineMatch,pathView,(level,id)=>{
    if(onlineMatch){
      if(online.command({type:'talent',level,id})&&!pathView.all)closeDialog('talent-dialog');
      return;
    }
    if(!game.chooseTalent(hero,level,id))return;
    tone('level');refreshHUD();saveCurrent();
    const remaining=game.availableTalents(hero);
    if(!pathView.all&&!remaining.length){closeDialog('talent-dialog');return;}
    if(!pathView.all)pathView.level=remaining[0].level;
    renderTalents();
  });
}
$('talent-button').addEventListener('click',openTalents);
$('close-talents').addEventListener('click',()=>closeDialog('talent-dialog'));
function openMap(){if(!game||ended)return;renderer.drawMinimap($('tactical-map'),game);openDialog('map-dialog');}
$('map-button').addEventListener('click',event=>{if(ignoreMapClick){ignoreMapClick=false;event.preventDefault();return;}openMap();});
const updateSignals=bindSignals($('map-orders-button'),()=>game,playing,
  (id,lane)=>order({type:'ping',order:id,lane,quick:true},()=>game.command(id,lane,game.player,true)),openMap,notify);
function peekAt(event){
  pointer.valid=false;
  const rect=$('minimap').getBoundingClientRect();
  renderer.peek={x:Math.max(0,Math.min(WORLD.width,(event.clientX-rect.left)/rect.width*WORLD.width)),y:Math.max(0,Math.min(WORLD.height,(event.clientY-rect.top)/rect.height*WORLD.height))};
  $('peek-hint').hidden=false;
}
$('map-button').addEventListener('pointerdown',event=>{
  if(!playing())return;event.preventDefault();$('map-button').setPointerCapture(event.pointerId);
  minimapDrag={id:event.pointerId,x:event.clientX,y:event.clientY,started:performance.now(),active:false};
});
$('map-button').addEventListener('pointermove',event=>{
  if(!minimapDrag||event.pointerId!==minimapDrag.id)return;
  if(Math.hypot(event.clientX-minimapDrag.x,event.clientY-minimapDrag.y)>5||performance.now()-minimapDrag.started>160){minimapDrag.active=true;peekAt(event);}
  minimapDrag.x=event.clientX;minimapDrag.y=event.clientY;
});
function releasePeek(event){
  if(!minimapDrag||event.pointerId!==minimapDrag.id)return;
  ignoreMapClick=minimapDrag.active;minimapDrag=null;renderer.peek=null;$('peek-hint').hidden=true;setTimeout(()=>{ignoreMapClick=false;},350);
}
$('map-button').addEventListener('pointerup',releasePeek);$('map-button').addEventListener('pointercancel',releasePeek);
function refreshBeastChoice(){
  const pending=game.pendingBeastChoice,visible=pending&&pending.team===game.player.team&&pending.expiresAt>game.time;
  $('beast-choice').hidden=!visible;if(!visible)return;
  $('beast-choice-label').textContent=`BEAST LANE · ${Math.ceil(pending.expiresAt-game.time)}s`;
  for(const button of document.querySelectorAll('[data-beast-lane]'))button.setAttribute('aria-pressed',String(Number(button.dataset.beastLane)===pending.lane));
}
for(const button of document.querySelectorAll('[data-beast-lane]'))button.addEventListener('click',()=>{
  if(onlineMatch){online.command({type:'beastLane',lane:Number(button.dataset.beastLane),beastId:game.pendingBeastChoice?.beastId});return;}
  if(game?.chooseBeastLane(Number(button.dataset.beastLane))){notify(`Your beast marches ${WORLD.lanes[Number(button.dataset.beastLane)].name}.`);refreshHUD();saveCurrent();}
});
$('close-map').addEventListener('click',()=>closeDialog('map-dialog'));
for(const button of document.querySelectorAll('[data-command]'))button.addEventListener('click',()=>{
  const lane=Number($('order-lane').value),command=button.dataset.command;
  if(game.player.nextPingAt>game.time||!order({type:'ping',order:command,lane},()=>game.command(command,lane))){notify('Team signal recharging.',1000);return;}
  closeDialog('map-dialog');notify(button.dataset.command==='beast'?'Called a river beast hunt.':`Called ${button.dataset.command} on ${$('order-lane').selectedOptions[0].textContent}.`,2500);
});

function refreshAbilityHUD() {
  if(!game)return;
  const hero=game.player;
  const link=hero.level>=8&&hero.alive&&combos[hero.heroId];
  const primed=link&&hero.lastLink?.key===link[0][0]&&!(hero.linkReady>game.time)&&game.time-hero.lastLink.at<=4;
  abilities.forEach(({button,cooldown,status,ability},slot)=>{
    const recast=ability.id==='warlord-command'&&hero.horde?.doubleUntil>game.time;
    const remaining=recast?0:hero.cooldowns[slot]||0,locked=hero.level<ability.unlock,ready=!locked&&remaining<=0&&hero.mana>=ability.mana&&hero.alive;
    button.classList.toggle('locked',locked);button.classList.toggle('cooling',!locked&&remaining>0);button.classList.toggle('ready',ready);button.classList.toggle('selected',selectedSlot===slot);
    button.setAttribute('aria-disabled',String(!ready));
    cooldown.textContent=locked?`LV ${ability.unlock}`:remaining>=1?String(Math.ceil(remaining)):remaining>0?remaining.toFixed(1):'';
    const evolution=HEROES[hero.heroId].talents.flatMap(tier=>tier.choices.filter(choice=>choice.id===hero.talents[tier.level]&&choice.evolution?.slot===slot));
    const details=game.getAbility(hero,slot);
    const effectiveCooldown=Number(details.cooldown.toFixed(1));
    const chain=ready&&primed&&'QERF'[slot]===link[0][1];
    button.classList.toggle('linked',!!chain);
    button.classList.toggle('awakened',!!evolution.length);
    button.classList.toggle('dry',!locked&&remaining<=0&&hero.mana<ability.mana);
    if(remaining>0)button.style.setProperty('--sweep',Math.min(1,remaining/Math.max(.01,details.cooldown))*360+'deg');
    button.title=[ability.name+' · '+details.mana+' MP · '+effectiveCooldown+'s',ability.description,...evolution.map(choice=>choice.description)].join('\n');
    button.setAttribute('aria-label',`${ability.name}. ${locked?`Unlocks at level ${ability.unlock}`:remaining>0?`${Math.ceil(remaining)} second cooldown`:hero.mana<ability.mana?'Not enough mana':'Ready'}. ${button.title}`);
    if(chain){
      button.title+='\n'+link[1]+' · '+link[2];
      button.setAttribute('aria-label',button.getAttribute('aria-label')+' '+link[1]+' available. '+link[2]);
    }
    const recent=hero.cooldownRefunds,refund=recent&&game.time-recent.at<1.7?recent.amounts[slot]||0:0;
    const volley=ability.id==='silver-volley'?hero.channel:null;
    const pylonCount=ability.id==='mirror-veil'&&!locked?prismPylons(game,hero).length:null;
    const activeHorde=ability.id==='great-horde'&&hero.horde?.ultimateUntil>game.time;
    status.textContent=chain?'LINK '+Math.max(1,Math.ceil(4-(game.time-hero.lastLink.at))):recast?'CHARGE':activeHorde?Math.ceil(hero.horde.ultimateUntil-game.time)+'s':volley?`${volley.nextShot}/${volley.shotCount}`:refund>=.05?`−${refund.toFixed(1)}s`:pylonCount!==null?`${pylonCount}/2`:'';
    status.hidden=!status.textContent;
    if(recast)button.setAttribute('aria-label',button.getAttribute('aria-label')+' Press again to charge.');
    if(activeHorde)button.setAttribute('aria-label',button.getAttribute('aria-label')+' Reinforcements active for '+Math.ceil(hero.horde.ultimateUntil-game.time)+' seconds.');
    if(volley)button.setAttribute('aria-label',button.getAttribute('aria-label')+` ${volley.nextShot} of ${volley.shotCount} rounds fired.`);
    if(refund>=.05)button.setAttribute('aria-label',button.getAttribute('aria-label')+` ${refund.toFixed(1)} seconds refunded.`);
    if(pylonCount!==null)button.setAttribute('aria-label',button.getAttribute('aria-label')+` ${pylonCount} of two pylons deployed.`);
    if(ability.id==='polarity-pulse'||ability.id==='grand-finale'){
      const suffix=ability.id==='polarity-pulse'?(hero.resonance?.polarity==='pull'?'PUSH':'PULL'):['SHATTER','SHELTER','DANCE'][resonanceResource(hero,game.time)?.last||0];
      button.querySelector('.ability-name').textContent=ability.id==='polarity-pulse'?`Pulse · ${suffix}`:`Finale · ${suffix}`;
      button.setAttribute('aria-label',button.getAttribute('aria-label')+` Next cast: ${suffix.toLowerCase()}.`);
    }
  });
}
function updateArmy(hero){
  const h=hero.horde;
  $('army').hidden=!h;
  if(h){
    const units=game.units.filter(u=>u.alive&&u.ownerId===hero.id&&u.goblinRole);
    const health=units.reduce((sum,u)=>sum+u.hp,0);
    const max=units.reduce((sum,u)=>sum+u.maxHp,0);
    const extra=units.filter(u=>u.temporary).length;
    const time=h.ultimateUntil-game.time;
    $('army-state').textContent=h.count+'/'+h.cap+(extra?' +'+extra:'')+' · '+h.order+(time>0?' · '+Math.ceil(time)+'s':'');
    $('army-health').textContent=(max?Math.round(100*health/max)+'% HP':'Recruit · Q')+' · '+(h.frenzyUntil>game.time?'Frenzy':Math.floor(h.morale)+' morale');
    $('morale').style.width=(h.frenzyUntil>game.time?100:h.morale)+'%';
  }
  const effects=[hero.blessing,hero.attunement].filter(e=>e?.until>game.time);
  $('wild-status').hidden=!effects.length;
  if(effects.length)$('wild-status').textContent=effects.map(e=>e.name+' · '+Math.ceil(e.until-game.time)+'s').join('  ');
}
function refreshHUD() {
  if(!game)return;
  const hero=game.player;
  updateSignals(game);
  updateArmy(hero);
  const resource=resonanceResource(hero,game.time),heroName=HEROES[hero.heroId].name;
  $('hero-name').textContent=resource?`${heroName} · ${resource.short}`:heroName;
  $('hero-name').title=resource?.detail||heroName;
  const percent=(v,max)=>`${Math.max(0,Math.min(100,v/(max||1)*100))}%`;
  $('health-fill').style.width=percent(hero.hp,hero.maxHp);$('health-text').textContent=`${Math.max(0,Math.ceil(hero.hp))} / ${Math.ceil(hero.maxHp)}`;
  $('mana-fill').style.width=percent(hero.mana,hero.maxMana);$('mana-text').textContent=`${Math.floor(hero.mana)} / ${Math.floor(hero.maxMana)}`;
  const maxLevel=hero.level>=RULES.maxLevel;
  $('xp-fill').style.width=maxLevel?'100%':percent(hero.xp,hero.xpNext);
  $('xp-fill').parentElement.title=maxLevel?`Level ${RULES.maxLevel} · MAX LEVEL`:`Level ${hero.level} · ${Math.floor(hero.xp)} / ${hero.xpNext} XP · Personal kills and assists`;
  $('hero-level').title=maxLevel?'Maximum level reached':`Level ${hero.level} of ${RULES.maxLevel}`;
  $('hero-level').textContent=String(hero.level);$('kda').textContent=`${hero.kills||0} / ${hero.deaths||0} / ${hero.assists||0}`;
  const gold=Math.floor(hero.gold||0);$('shop-gold').textContent=String(gold);
  const plan=itemPlan(hero,pinnedGoal);$('shop-ready').hidden=!plan.affordable;$('shop-button').classList.toggle('goal-ready',plan.affordable);
  $('shop-ready').title=plan.next?`${plan.next.name} is affordable`:'';
  $('shop-button').setAttribute('aria-label',`Open item shop, ${gold} gold`);
  $('shop-button').title=`Grand Armory (I) · ${gold} gold`;
  refreshGear(hero);
  const goldGain=hero.lastGoldGain,showGold=goldGain&&game.time-goldGain.time>=0&&game.time-goldGain.time<2;
  $('gold-earned').hidden=!showGold;
  if(showGold){$('gold-earned').textContent=`+${goldGain.amount} GOLD`;if(goldGain.time!==lastGoldSound){lastGoldSound=goldGain.time;tone('gold');rewardPulse($('shop-button'),'gold-pulse');}}
  if(game.combatCue&&game.combatCue!==lastCombatCue){lastCombatCue=game.combatCue;tone(game.combatCue.kind);}
  else if((hero.shield||0)<lastShield-5&&game.time-(hero.lastDamageAt??-100)<.2)tone('block');
  lastShield=hero.shield||0;
  if(pendingPurchase){
    const item=ITEM_BY_ID[pendingPurchase.id];
    if(hero.items?.includes(item.id)){
      tone('level');
      $('shop-message').textContent=item.name+' is active. '+describeBonuses(item)+'.';
      pendingPurchase=null;
    }else if(performance.now()>=pendingPurchase.deadline){
      $('shop-message').textContent=purchaseState(hero,item.id).reason||'Purchase could not be confirmed. Try again.';
      pendingPurchase=null;
    }
  }
  if($('shop-dialog').open&&shopRenderKey!==shopStateKey(hero))renderShop();
  if(onlineMatch&&$('talent-dialog').open&&talentRenderKey!==[hero.level,...Object.values(hero.talents)].join('|'))renderTalents();
  $('blue-score').textContent=String(game.stats?.kills?.[0]||0);$('red-score').textContent=String(game.stats?.kills?.[1]||0);$('match-clock').textContent=formatTime(game.time);
  const cores=game.units.filter(unit=>unit.kind==='core');
  for(const core of cores){
    const bar=$(core.team===0?'ally-core':'enemy-core');
    bar.style.setProperty('--hp',percent(core.hp,core.maxHp));
    bar.title=core.team===hero.team?'Your crystal':'Enemy crystal';
  }
  const tiers=game.availableTalents(hero),points=tiers.length;
  $('talent-count').hidden=points===0;$('talent-count').textContent=String(points);$('talent-button').classList.toggle('available',points>0);
  $('talent-button').setAttribute('aria-label',points?`Skill tree: ${points} talent choices available`:'View skill tree');
  const river=game.units.filter(unit=>unit.alive&&unit.kind==='beast'&&unit.team===-1);
  $('objective-status').textContent=game.training?'Training grounds · Practice at your own pace':river.length?`✦ RIVER BEAST${river.length>1?'S':''} · TIER ${Math.max(...river.map(b=>b.tier||b.level||1))}`:`✦ Beasts in ${formatTime(game.beastIn)} · Wave ${Math.ceil(game.waveIn||0)}s`;
  const attacking=!!game.attackOrder&&hero.alive;
  const target=attacking&&game.units.find(unit=>unit.alive&&unit.id===hero.targetId);
  $('attack-button').classList.toggle('held',attacking||touchAttack);
  $('attack-button').setAttribute('aria-pressed',String(attacking));
  $('attack-button').setAttribute('aria-label',target?'Attacking automatically. Press to select the nearest nearby enemy.':attacking?'Ready to attack. No nearby enemy.':'Attack the nearest nearby enemy');
  $('attack-button').querySelector('small').textContent=target?'ACTIVE':attacking?'READY':'ATTACK';
  $('target-status').hidden=!attacking;
  $('target-status').textContent=target?`ATTACKING · ${target.name||({footman:'Footman',archer:'Archer',summon:'Summon'}[target.kind])||'Enemy'}`:'ATTACK · No nearby enemy';
  $('respawn-status').hidden=hero.alive;
  if(!hero.alive){$('respawn-status').replaceChildren();const headline=document.createElement('span');headline.textContent=`Return in ${Math.ceil(hero.respawnIn||0)}s`;const caption=document.createElement('small');caption.textContent='Your allies are still fighting.';$('respawn-status').append(headline,caption);}
  if(hero.level>lastLevel){
    tone('level');rewardPulse($('hero-level'),'level-pulse');
    for(const {button,ability} of abilities)if(ability.unlock>lastLevel&&ability.unlock<=hero.level)rewardPulse(button,'ability-unlocked');
    notify(`LEVEL ${hero.level}${points?' · Choose a new talent ✦':' · More power, new possibilities'}`,3400);lastLevel=hero.level;
  }
  if(hero.hp<lastHealth-28&&hero.alive)tone('hurt');lastHealth=hero.hp;
  const events=game.events||[];
  const latest=events[events.length-1];
  if(latest&&latest.id!==lastEventId){lastEventId=latest.id;if(latest.text)notify(latest.text,latest.type==='beast'?3500:2600);}
  refreshBeastChoice();
  refreshAbilityHUD();renderer.drawMinimap($('minimap'),game);
  if(game.winner!=null&&!ended)beginEndSequence();
}
function beginEndSequence(now=performance.now()) {
  if(!game||game.winner==null||ended||endSequence?.game===game)return;
  setPaused(true);
  const core=game.units.find(u=>u.kind==='core'&&!u.alive&&u.team!==game.winner);
  // Resolve persistence immediately, even if the tab closes during the finale.
  const reward=game.training?{earned:0,unlocks:[]}:recordMatch(profile,game),persisted=game.training||writeProfile(storage,profile);
  if(!game.training)clearSavedMatch(storage,game.matchId);
  endSequence={game,startedAt:now,coreId:core?.id,focus:core?{x:core.x,y:core.y}:null,reward,persisted};
  document.querySelectorAll('dialog[open]').forEach(dialog=>dialog.close());
  document.body.classList.add('core-finale');
  if(core){renderer.peek=endSequence.focus;renderer.hasCamera=false;}
}
function endMatch() {
  ended=true;document.body.classList.remove('core-finale');setPaused(true);cancelAim();if(!game.training)clearSavedMatch(storage,game.matchId);
  const won=game.winner===game.player.team,hero=game.player,m=hero.metrics||{},variant=hero.cosmetics?.victory||'classic';
  $('end-dialog').dataset.victory=variant;
  $('end-title').textContent=won?'Victory!':'Defeat';
  $('end-crest').textContent=({classic:won?'✦':'◇',verdant:'❧',astral:'✧',sovereign:'♛'})[variant]||'✦';
  $('end-description').textContent=won?'Their crystal is shattered. Your kingdom prevails.':'Your crystal has fallen. A new strategy awaits in the next rift.';
  $('end-stats').replaceChildren();
  for(const [value,label] of [[`${hero.kills||0}/${hero.deaths||0}/${hero.assists||0}`,'KILLS / DEATHS / ASSISTS'],[hero.level,'HERO LEVEL'],[formatTime(game.time),'MATCH TIME'],[Math.round(m.damageDealt||0),'TOTAL DAMAGE'],[Math.round(m.damageTaken||0),'DAMAGE TAKEN'],[Math.round(m.damageToHeroes||0),'HERO DAMAGE'],[Math.round(m.damageToStructures||0),'STRUCTURE DAMAGE'],[Math.round(m.healingDone||0),'HEALING'],[Math.round(m.shieldingDone||0),'SHIELDING'],[Math.round(m.goldEarned??hero.goldEarned??0),'GOLD EARNED'],[m.lastHits||0,'FINAL HITS'],[m.minionLastHits||0,'MINION FINAL HITS'],[m.jungleLastHits||0,'JUNGLE FINAL HITS'],[m.towersDestroyed||0,'TOWERS'],[m.beastsCaptured||0,'BEASTS CAPTURED'],[m.bestStreak||0,'BEST STREAK'],[m.shutdowns||0,'SHUTDOWNS']]){
    const block=document.createElement('div'),strong=document.createElement('strong'),small=document.createElement('small');strong.textContent=String(value);small.textContent=label;block.append(strong,small);$('end-stats').append(block);
  }
  $('end-badges').replaceChildren();for(const text of matchBadges(hero)){const badge=document.createElement('span');badge.textContent=text;$('end-badges').append(badge);}
  const reward=endSequence?.game===game?endSequence.reward:recordMatch(profile,game),persisted=endSequence?.game===game?endSequence.persisted:writeProfile(storage,profile);
  $('end-mastery').textContent=`+${reward.earned} ${HEROES[hero.heroId].name} mastery XP · ${profile.heroes[hero.heroId].xp} total${reward.unlocks.length?` · Unlocked ${reward.unlocks.join(', ')}`:''}${persisted?'':' · Available this session; browser storage is unavailable.'}`;
  if(game.training){$('end-record')?.remove();$('end-mastery').textContent='Training complete';}
  else summarize(game,formatTime(game.time));
  $('end-dialog').showModal();if(won)tone('win');
}
$('play-again').addEventListener('click',()=>{
  if(game?.training){beginMatch(null,{practice:true});return;}
  if(!onlineMatch){startMatch();return;}
  exitOnline();
  online.returnToLobby();
});
$('change-hero').addEventListener('click',()=>{
  if(onlineMatch){online.leave();return;}
  game=null;endSequence=null;clearInput();$('hud').hidden=true;$('menu-screen').hidden=false;$('end-dialog').close();drawMenu();refreshSavedMenu();delete document.documentElement.dataset.catnmicePlaying;
});
$('end-dialog').addEventListener('cancel',event=>event.preventDefault());
function input() {
  let x=Number(keys.has('KeyD')||keys.has('ArrowRight'))-Number(keys.has('KeyA')||keys.has('ArrowLeft'))+joystick.x;
  let y=Number(keys.has('KeyS')||keys.has('ArrowDown'))-Number(keys.has('KeyW')||keys.has('ArrowUp'))+joystick.y;
  const length=Math.hypot(x,y);if(length>1){x/=length;y/=length;}
  if(moveTo&&Math.hypot(game.player.x-moveTo.x,game.player.y-moveTo.y)<12)moveTo=null;
  // Attack is a persistent command issued on press; holding a control must not
  // reselect targets or resurrect an order canceled by movement or a spell.
  return {move:{x,y},aim,...(moveTo?{moveTo}: {})};
}
function sendOnlineMove(now,force=false) {
  if(!game||game.winner!=null)return;
  const {move:{x,y}}=input();
  const signature=x.toFixed(2)+'|'+y.toFixed(2);
  if(!force&&signature===lastNetworkInput&&((!x&&!y)||now-lastMoveSent<100))return;
  if(!force&&(x||y)&&now-lastMoveSent<40)return;
  if(online.command({type:'move',x,y,aim})){lastNetworkInput=signature;lastMoveSent=now;}
}
function battleView(now=performance.now()) {
  const view={aim,selectedSlot,cameraAim:selectedSlot>=0?aim:null};
  if(endSequence?.game===game)view.presentationTime=game.time+Math.min(finaleSeconds,Math.max(0,(now-endSequence.startedAt)/1000));
  if(game?.effects.some(e=>e.type==='reward-gold'&&e.ownerId===game.playerId)){
    const rect=$('shop-gold').getBoundingClientRect();view.rewardTarget={x:rect.left+rect.width/2,y:rect.top+rect.height/2};
  }
  return view;
}
function resize(){applyControls();renderer.resize(innerWidth,innerHeight);if(game)renderer.draw(game,battleView());}
window.addEventListener('resize',resize);resize();
function frame(now) {
  animationFrame=requestAnimationFrame(frame);
  const delta=Math.min(.1,Math.max(0,(now-lastFrame)/1000));lastFrame=now;
  if(soundEnabled&&(!game||!game.paused))score?.step(game);
  if(!game)return;
  if(minimapDrag&&!minimapDrag.active&&now-minimapDrag.started>=160){minimapDrag.active=true;peekAt({clientX:minimapDrag.x,clientY:minimapDrag.y});}
  if(lastMotionGame!==game){lastMotionGame=game;previousMotion=null;accumulator=0;lastCombatCue=null;}
  if(onlineMatch){
    if(playing()){
      if(pointer.valid&&!castDrag)aim=renderer.screenToWorld(pointer.x,pointer.y);
      sendOnlineMove(now);
    }
  }else if(playing()) {
    accumulator=Math.min(.15,accumulator+delta);
    if(pointer.valid&&!castDrag)aim=renderer.screenToWorld(pointer.x,pointer.y);
    while(accumulator>=1/30){
      previousMotion=captureMotion(game);
      game.update(1/30,input());accumulator-=1/30;if(game.winner!=null)break;
    }
  }else{previousMotion=null;accumulator=0;}
  if(game.winner!=null&&!ended)beginEndSequence(now);
  const interpolation=onlineMatch?Math.min(1,(now-snapshotAt)/snapshotSpan):accumulator*30;
  if(!game.paused||endSequence||renderer.lastTime!==game.time)renderer.draw(renderMotion(game,previousMotion,interpolation),{...battleView(now),frameDelta:delta});
  if(endSequence?.game===game&&!ended&&now-endSequence.startedAt>=finaleSeconds*1000)endMatch();
  if(!ended){saveTimer+=delta;if(saveTimer>=10)saveCurrent();}
  hudTimer+=delta;if(hudTimer>.09){hudTimer=0;refreshHUD();}
  if(announcementUntil&&now>announcementUntil){$('announcement').classList.remove('visible');announcementUntil=0;}
}
requestAnimationFrame(frame);
online.launch();
window.addEventListener('pagehide',()=>{if(onlineMatch)clearInput();saveCurrent();cancelAnimationFrame(animationFrame);audioContext?.suspend().catch(()=>{});});
window.addEventListener('pageshow',event=>{if(event.persisted){lastFrame=performance.now();animationFrame=requestAnimationFrame(frame);if(game)openPause();}});

