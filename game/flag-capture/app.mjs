import {attritionActive,zoneInfluence, armyHP, skillDef, spellRank, actionRecovery, braceActive, canBrace, FACTIONS, MAPS, RECRUIT_ROLES, GROUND_EFFECTS, groundEffectsAt, choirLinks, factionStatus, formationStatus, createGame, unitDef, at, legalActions, applyAction, recruit, advance} from './engine.mjs';
import {CAMPAIGN, readProgress, completeLevel, createCampaignBattle} from './campaign.mjs';
import {actionColor, displayTargets, groundPreviewCells} from './targeting.mjs';
import {parseBattleSave} from './save.mjs';
import {abilityIcon} from './icons.mjs';
import {createDraft,resizeDraft,renderDraft,applyDraftAction} from './draft-ui.mjs';
import {previewActions,createInputController} from './input.mjs';
import {patchBattleMarkup, playBattleEffects, animateMove} from './battle-renderer.mjs';
import {groundLayerHTML,groundDescription,formationOverlayHTML,choirOverlayHTML,groundArt,deviceHTML,deviceDescription,updateDeviceTimers} from './board-effects.mjs';

const $ = q => document.querySelector(q);
const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const factionKeys = ['bloom','chaos','choir'];
const sigils = {bloom:'✧',chaos:'◈',choir:'◎'};
const flagSVG = '<svg viewBox="0 0 64 70" aria-hidden="true"><ellipse cx="31" cy="61" rx="19" ry="5" fill="#36534b" opacity=".25" stroke="none"/><path d="M22 60V11M23 13c13-9 18 10 30 1v26c-12 9-17-10-30-1"/><path d="M16 60h14" fill="none"/></svg>';
const STORAGE = 'riftbound-battle-v2';
let scene='setup', chosen='bloom', opponent='chaos', difficulty='easy', map='glade';
let setupMode='custom', battleMode='beacons', boardSize='9x7', terrain='balanced', campaignLevel=1, progress=readProgress(null);
let setupStep='army', setupSeed=Date.now()>>>0, deploymentSide='player';
let opponentMode='ai', activeSeat='player', seatSelections={player:null,ai:null}, seatModes={player:'auto',ai:'auto'};
let selectedSkillIndex=0, seatSkills={player:0,ai:0};
let startingMoney=24;
let previewCellKey='';
let lastFieldAriaSecond=-1;
const draftCache=new Map();
const consumedPointers=new Map(),heldPointers=new Set();
let deferredEvents=[];
let countdownRemainingMs=0, countdownNumber=0;
const pointers=new Map();
const deploymentPointers=new Map();
const input=createInputController();
const renderStats={calls:0,boardMounts:0,samples:[]};
let game=null, selectedId=null, mode='auto', paused=false, logOpen=false, inspectResult=false, saved=null;
let sound=false, audio=null, toastTimer=null, lastFrame=0, accumulated=0, lastReadySignature='';
const motionReduced=matchMedia('(prefers-reduced-motion: reduce)').matches;

function sprite(faction,role,cls='') {
  return `<span class="sprite ${role==='minion'?'minion':''} ${cls}" style="background:url('./flag-capture/assets/paint/${faction}-${role}.webp') center/contain no-repeat" aria-hidden="true"></span>`;
}
function coordinate(x,y){return `${String.fromCharCode(65+x)}${(game?.height||7)-y}`;}
function alive(side){return game.units.filter(u=>u.hp>0&&(!side||u.side===side));}
function localGame(){return game?.opponentMode==='local';}
function current(side=activeSeat){const id=localGame()?seatSelections[side]:selectedId;return game?.units.find(u=>u.id===id&&u.hp>0);}
function commandMode(side=activeSeat){return localGame()?seatModes[side]:mode;}
function abilities(u){return unitDef(u).abilities.map((_,i)=>skillDef(u,i));}
function skillIndex(side=activeSeat){return localGame()?seatSkills[side]:selectedSkillIndex;}
function selectedSkill(u,side=activeSeat){return abilities(u)[skillIndex(side)]||abilities(u)[0];}
function setMode(next,side=activeSeat){activeSeat=side;if(localGame())seatModes[side]=next;else mode=next;}
function selectUnit(unit){activeSeat=localGame()?unit.side:'player';selectedId=unit.id;mode='auto';if(localGame()){seatSelections[unit.side]=unit.id;seatModes[unit.side]='auto';}}
function remaining(u,special=false,index=0){return Math.max(0,(special?Math.max(u.readyAt,u.abilityReadyAts?.[index]??(index===0?u.abilityReadyAt:0)):u.readyAt)-game.time);}
function cooldownLabel(value){return value>0?`${value.toFixed(1)}s`:'Ready';}
function announce(message){$('#announcer').textContent=message;}
function toast(message){$('#toast').textContent=message;$('#toast').classList.add('show');clearTimeout(toastTimer);toastTimer=setTimeout(()=>$('#toast').classList.remove('show'),2600);announce(message);}
function tone(type='move') {
  if(!sound)return;
  try{
    audio??=new AudioContext();audio.resume();
    const oscillator=audio.createOscillator(),gain=audio.createGain(),now=audio.currentTime;
    const f={move:340,damage:135,heal:680,capture:820,ability:530,shield:590,win:900,recruit:420}[type]||280;
    oscillator.type=type==='damage'?'triangle':'sine';oscillator.frequency.setValueAtTime(f,now);oscillator.frequency.exponentialRampToValueAtTime(f*1.4,now+.13);
    gain.gain.setValueAtTime(.045,now);gain.gain.exponentialRampToValueAtTime(.001,now+.2);oscillator.connect(gain).connect(audio.destination);oscillator.start(now);oscillator.stop(now+.21);
  }catch{/* Sound is optional when a browser has no audio output. */}
}
function persist(){
  if(!game)return;
  if(game.winner==='player'&&game.campaignId){progress=completeLevel(progress,game.campaignId);try{localStorage.setItem('riftbound-campaign-v1',JSON.stringify(progress));}catch{}}
  saved={version:2,game};
  try{localStorage.setItem(STORAGE,JSON.stringify(saved));}catch{/* Battle remains playable if storage is unavailable. */}
}
try{
  progress=readProgress(localStorage.getItem('riftbound-campaign-v1'));
  saved=parseBattleSave(localStorage.getItem(STORAGE));
}catch{/* An old or interrupted save starts at the council. */}

function factionSetupHTML(){
  return `<section class="setup"><div class="setup-intro"><div><span class="eyebrow">RIFTBOUND  /  THE FLOATING FOREST</span><h1>Choose your <em>faction.</em></h1></div><p>Move any ready piece on the board above the forest. Leap with scouts, hold lanes with brutes and grow stronger with every two spells cast.</p></div><div class="faction-grid" aria-label="Choose your faction">${factionKeys.map((key,i)=>{const f=FACTIONS[key];return `<button class="faction-card ${chosen===key?'selected':''}" style="--faction:${f.color}" data-faction="${key}" aria-pressed="${chosen===key}"><span class="choice-mark" aria-hidden="true">${chosen===key?'✓':''}</span><div class="faction-art"></div><div class="faction-content"><div class="faction-number">0${i+1} / ${key==='bloom'?'THE ALIENS':key==='chaos'?'THE CHAOS BEASTS':'THE CELESTIALS'}</div><h2>${f.name}</h2><p>${esc(f.doctrine.description)}</p><div class="faction-trait"><span>${sigils[key]}</span>${esc(f.doctrine.name)}</div></div></button>`;}).join('')}</div><div class="setup-bottom"><div class="setting-fields"><label>${opponentMode==='local'?'Player 2 faction':'AI faction'}<select id="opponent">${factionKeys.map(k=>`<option value="${k}" ${opponent===k?'selected':''}>${FACTIONS[k].name}</option>`).join('')}</select></label><label>Challenge<select id="difficulty"><option value="story" ${difficulty==='story'?'selected':''}>Story · very gentle</option><option value="easy" ${difficulty==='easy'?'selected':''}>Relaxed · slow AI</option><option value="normal" ${difficulty==='normal'?'selected':''}>Balanced</option><option value="hard" ${difficulty==='hard'?'selected':''}>Tactician</option><option value="expert" ${difficulty==='expert'?'selected':''}>Riftlord</option></select></label><label>Battlefield<select id="map">${Object.values(MAPS).map(m=>`<option value="${m.key}" ${map===m.key?'selected':''}>${m.name}</option>`).join('')}</select></label></div><button class="primary start-button" data-command="start">Into the rift <span aria-hidden="true">→</span></button></div><div class="setup-foot"><span>Every piece has its own clock · 21 unique troops · Pause anytime</span><span>REAL-TIME TACTICS</span></div>${saved?`<div class="resume-note">An expedition is waiting on this device.<button data-command="resume">Resume battle →</button></div>`:''}</section>`;
}
function councilTabs(){return `<nav class="council-tabs" aria-label="Battle type"><button data-setup="custom" class="${setupMode==='custom'?'active':''}">Custom skirmish</button><button data-setup="campaign" class="${setupMode==='campaign'?'active':''}">The Little Rift · Campaign <span>${progress.completed.length}/5</span></button></nav>`;}
function customSettingsHTML(){return `<div class="custom-settings"><div><span class="eyebrow">YOUR BATTLE, YOUR RULES</span><p>Fine-tune the chaos.</p></div><div class="setting-fields"><label>Opponent<select id="opponent-mode"><option value="ai" ${opponentMode==='ai'?'selected':''}>AI commander</option><option value="local" ${opponentMode==='local'?'selected':''}>2 players · same screen</option></select></label><label>Game mode<select id="battle-mode"><option value="beacons" ${battleMode==='beacons'?'selected':''}>Flag Capture</option><option value="control" ${battleMode==='control'?'selected':''}>Zone Control</option><option value="elimination" ${battleMode==='elimination'?'selected':''}>Last Army</option><option value="reinforcements" ${battleMode==='reinforcements'?'selected':''}>Reinforcement Clash</option></select></label><label>Starting money<select id="starting-money">${[12,18,24,30,40].map(n=>`<option value="${n}" ${startingMoney===n?'selected':''}>${n} coins</option>`).join('')}</select></label><label>Board size<select id="board-size"><option value="7x5" ${boardSize==='7x5'?'selected':''}>Pocket · 7 × 5</option><option value="9x7" ${boardSize==='9x7'?'selected':''}>Classic · 9 × 7</option><option value="11x9" ${boardSize==='11x9'?'selected':''}>Expanse · 11 × 9</option></select></label><label>Terrain<select id="terrain"><option value="sparse" ${terrain==='sparse'?'selected':''}>Open</option><option value="balanced" ${terrain==='balanced'?'selected':''}>Balanced</option><option value="wild" ${terrain==='wild'?'selected':''}>Wild</option></select></label></div></div>`;}
function campaignHTML(){
  const level=CAMPAIGN[campaignLevel-1]||CAMPAIGN[0];
  return `<section class="setup">${councilTabs()}<div class="setup-intro"><div><span class="eyebrow">A FIVE-BATTLE CAMPAIGN</span><h1>The <em>Little Rift.</em></h1></div><p>One curious expedition. Five increasingly strange battles. Learn each army's tricks as you put a broken little world back together.</p></div><div class="campaign-levels">${CAMPAIGN.map((l,i)=>{const locked=progress.unlocked<i+1,done=progress.completed.includes(l.id);return `<button class="level-card ${campaignLevel===i+1?'active':''} ${done?'complete':''}" data-level="${i+1}" ${locked?'disabled':''}><span>${locked?'⌑':done?'✓':String(i+1).padStart(2,'0')}</span><strong>${esc(l.title)}</strong><small>${locked?'Complete the previous battle':done?'Completed · replay anytime':esc(l.subtitle)}</small></button>`;}).join('')}</div><div class="campaign-briefing" style="--faction:${FACTIONS[level.playerFaction].color}"><div class="campaign-art">${sprite(level.playerFaction,'leader')}${sprite(level.aiFaction,'brute','rival')}</div><div><span class="eyebrow">EXPEDITION ${campaignLevel} / 5</span><h2>${esc(level.title)}</h2><p>${esc(level.briefing)}</p><div class="mission-tags"><span>${FACTIONS[level.playerFaction].name}</span><span>${level.mode==='control'?'Zone Control':level.mode==='elimination'?'Last Army':'Flag Capture'}</span><span>${level.width} × ${level.height}</span><span>${({story:'Story',easy:'Relaxed',normal:'Balanced',hard:'Tactician',expert:'Riftlord'})[level.difficulty]}</span></div><button class="primary" data-command="start">${progress.completed.includes(level.id)?'Replay expedition':'Begin expedition'} <span>→</span></button><p class="campaign-reward">${esc(level.rewardText)}</p></div></div>${saved?'<div class="resume-note">Your current battle is saved.<button data-command="resume">Resume battle →</button></div>':''}</section>`;
}
function draftFor(side){
  const campaign=setupMode==='campaign',level=CAMPAIGN[campaignLevel-1],size=boardSize.split('x').map(Number);
  const options={side,faction:campaign?(side==='player'?level.playerFaction:level.aiFaction):(side==='player'?chosen:opponent),width:campaign?level.width:size[0],height:campaign?level.height:size[1],money:campaign?24:startingMoney};
  const key=`${campaign?level.id:'custom'}:${side}`;
  if(!draftCache.has(key))draftCache.set(key,createDraft(options));else resizeDraft(draftCache.get(key),options);
  return draftCache.get(key);
}
function buildBattleOptions(){
  const level=CAMPAIGN[campaignLevel-1],[width,height]=boardSize.split('x').map(Number);
  const draft=draftFor('player'),otherDraft=opponentMode==='local'&&setupMode!=='campaign'?draftFor('ai'):null;
  const draftOptions={startingMoney:draft.money,playerArmy:[...draft.army],playerDeployment:draft.positions.map(p=>({...p})),...(otherDraft?{aiArmy:[...otherDraft.army],aiDeployment:otherDraft.positions.map(p=>({...p}))}:{})};
  return setupMode==='campaign'?{...createCampaignBattle(level.id),...draftOptions}:{playerFaction:chosen,aiFaction:opponent,difficulty,map,mode:battleMode,width,height,terrain,opponentMode,seed:setupSeed,...draftOptions};
}
function setupStepsHTML(){
  return `<ol class="setup-steps" aria-label="Prepare your battle"><li ${setupStep==='army'?'aria-current="step"':''}><span>${setupStep==='deploy'?'✓':'1'}</span><strong>Choose your army</strong></li><li ${setupStep==='deploy'?'aria-current="step"':''}><span>2</span><strong>Lay out your troops</strong></li><li><span>3</span><strong>Battle!</strong></li></ol>`;
}
function deploymentBoardHTML(preview){
  const local=preview.opponentMode==='local';
  return `<div class="deployment-board" style="--deploy-columns:${preview.width};--deploy-rows:${preview.height}" role="group" aria-label="Deployment battlefield. Place your troops in the two highlighted home rows.">${preview.tiles.map(tile=>{
    const {x,y,terrain}=tile,side=y>=preview.height-2?'player':y<=1?'ai':null,editable=side==='player'||side==='ai'&&local;
    const draft=editable?draftFor(side):null,index=draft?draft.positions.findIndex(p=>p.x===x&&p.y===y):-1,u=at(preview,x,y),selected=editable&&side===deploymentSide&&index===draft.selectedIndex;
    const flag=preview.mode==='elimination'?null:preview.flags.find(f=>f.x===x&&f.y===y),zone=preview.mode==='control'&&preview.flags.some(f=>Math.abs(f.x-x)+Math.abs(f.y-y)<=1);
    const coord=`${String.fromCharCode(65+x)}${preview.height-y}`,name=u?unitDef(u).name:'empty';
    const classes=`deployment-cell ${terrain} ${(x+y)%2?'checker-dark':''} ${side?`deploy-home-${side}`:''} ${editable?'is-placeable':''} ${u?'is-occupied':''} ${selected?'is-selected':''} ${zone?'deployment-zone':''}`;
    const content=`<small class="deployment-coordinate" aria-hidden="true">${coord}</small>${flag?`<span class="flag-marker">${flagSVG}<span>${flag.name.replace('light','').toUpperCase()}</span></span>`:''}${u?`<span class="deployment-token">${sprite(u.faction,u.role)}${u.role==='leader'?'<span class="deployment-crown" aria-hidden="true">★</span>':''}</span>`:''}${editable&&!u?'<span class="deployment-dot" aria-hidden="true">·</span>':''}`;
    return editable?`<button type="button" class="${classes}" data-draft-action="place" data-side="${side}" data-x="${x}" data-y="${y}" ${index>=0?`data-index="${index}"`:''} aria-label="${coord}, ${terrain}, ${local?(side==='player'?'Player 1':'Player 2')+' home rows':'your home rows'}, ${esc(name)}. Place selected troop here." aria-pressed="${selected}">${content}</button>`:`<div class="${classes}" aria-label="${coord}, ${terrain}, ${esc(name)}${flag?', objective':''}">${content}</div>`;
  }).join('')}</div>`;
}
function deploymentHTML(){
  const preview=createGame(buildBattleOptions()),local=preview.opponentMode==='local',level=CAMPAIGN[campaignLevel-1];
  if(!local)deploymentSide='player';
  const modeName={beacons:'Flag Capture',control:'Zone Control',elimination:'Last Army',reinforcements:'Reinforcement Clash'}[preview.mode];
  const objective=preview.mode==='control'&&preview.flags.length===1?`Heartlight scores on the first pulse at ${preview.nextPulseAt}s, then every 6s. A piece on the flag gives 2 influence. Each orthogonal neighbor gives 1. A Choir Beacon within two steps adds 1. A tie stops the point. First to ${preview.goal} light wins.`:{beacons:`Step onto flags to claim them. They stay yours until an enemy steps on them; first to ${preview.goal} light wins. Split your scouts between flags.`,control:`A piece on the flag gives 2 influence. Each orthogonal neighbor gives 1. A Choir Beacon within two steps adds 1. Ties stop scoring; first to ${preview.goal} light wins. Keep a healer near your defenders.`,elimination:'Defeat the enemy army. If time runs out, the army with more surviving HP wins. Summons do not count toward that total. Protect your healer and focus attacks on one exposed enemy.',reinforcements:`Claim persistent flags for ${preview.goal} light. Unspent coins and beacon income buy reinforcements. Choose between a strong opening army and savings for later.`}[preview.mode];
  return `<section class="setup deployment-setup">${setupStepsHTML()}<div class="deployment-intro"><div><span class="eyebrow">YOUR ARMY IS READY. MAKE YOUR FIRST MOVE.</span><h1>Find your <em>formation.</em></h1><p>${esc(objective)}</p></div><div class="deployment-summary"><strong>${setupMode==='campaign'?esc(level.title):modeName}</strong><span>${preview.width} × ${preview.height} · ${MAPS[preview.map].name} · ${local?'2 players':({story:'Story',easy:'Relaxed',normal:'Balanced',hard:'Tactician',expert:'Riftlord'})[preview.difficulty]}</span></div></div><div class="deployment-layout"><div class="deployment-field"><div class="deployment-field-label"><span>${local?'PLAYER 2':'AI'} · ${FACTIONS[preview.factions.ai].name}</span>${setupMode==='custom'?'<button type="button" data-command="reroll-map" class="deployment-reroll" aria-label="Generate a new battlefield">↻ New terrain</button>':''}</div>${deploymentBoardHTML(preview)}<div class="deployment-field-label player-label"><span>${local?'PLAYER 1':'YOU'} · ${FACTIONS[preview.factions.player].name}</span><small>Two home rows · tap to place, or drag a troop</small></div></div><aside class="deployment-controls">${local?`<nav class="deployment-seats" aria-label="Choose army to arrange"><button type="button" data-deploy-side="player" class="${deploymentSide==='player'?'active':''}" aria-pressed="${deploymentSide==='player'}">Player 1 <small>${FACTIONS[preview.factions.player].name}</small></button><button type="button" data-deploy-side="ai" class="${deploymentSide==='ai'?'active':''}" aria-pressed="${deploymentSide==='ai'}">Player 2 <small>${FACTIONS[preview.factions.ai].name}</small></button></nav>`:''}${renderDraft(draftFor(deploymentSide),{phase:'deploy',showGrid:false})}<div class="deployment-tip"><strong>Small choices, big openings.</strong><p>Scouts on the flanks reach objectives sooner. Keep healers behind your front line and leave a path for allies.</p><p>${FACTIONS[preview.factions[deploymentSide]].passive}</p></div></aside></div><div class="deployment-footer"><button type="button" class="secondary" data-command="setup-back">← Edit army</button><span>${local?'Both players ready?':'Happy with your formation?'}<small>The battle begins after a 3-second countdown.</small></span><button type="button" class="primary" data-command="start">Start battle <span aria-hidden="true">→</span></button></div></section>`;
}
function setupHTML(){
  if(setupStep==='deploy')return deploymentHTML();
  const nextButton='<button class="primary start-button" data-command="setup-next">Arrange troops <span aria-hidden="true">→</span></button>';
  if(setupMode==='campaign')return campaignHTML().replace('<section class="setup">',`<section class="setup">${setupStepsHTML()}`).replace('<div class="campaign-briefing"',`${renderDraft(draftFor('player'),{phase:'army'})}<div class="campaign-briefing"`).replace(/<button class="primary" data-command="start">.*?<\/button>/,nextButton);
  return factionSetupHTML().replace('<section class="setup">',`<section class="setup">${councilTabs()}${setupStepsHTML()}`).replace('<div class="setup-bottom">',`${customSettingsHTML()}${renderDraft(draftFor('player'),{phase:'army'})}${opponentMode==='local'?renderDraft(draftFor('ai'),{phase:'army'}):''}<div class="setup-bottom">`).replace(/<button class="primary start-button" data-command="start">.*?<\/button>/,nextButton);
}
function colorFor(action,u){
  return actionColor(action,u,unitDef);
}
function targetActions(side=activeSeat,gesture=null){
  const u=gesture?game.units.find(v=>v.id===gesture.unitId&&v.hp>0):current(side),chosenMode=gesture?.mode??commandMode(side),index=gesture?.skillIndex??skillIndex(side);
  if(!u||(!localGame()&&u.side!=='player')||game.winner)return [];
  const actions=previewActions(game,u.id).filter(a=>chosenMode==='auto'?['move','attack'].includes(a.type):a.type===chosenMode&&(chosenMode!=='ability'||(a.skillIndex||0)===index));
  if(chosenMode!=='ability')return actions;
  return displayTargets(game,u,actions,unitDef);
}
function tileHTML(tile,hints,view){
  const {x,y,terrain}=tile,u=at(game,x,y),f=game.flags.find(f=>f.x===x&&f.y===y),action=hints.find(a=>(a.displayX??a.x)===x&&(a.displayY??a.y)===y);
  const effects=view?.effects.get(`${x},${y}`)||[],member=u&&view?.formation?.active&&view.formation.unitIds.includes(u.id),groundText=groundDescription(effects,game.time,GROUND_EFFECTS,localGame()?'local':'player');
  const d=u&&unitDef(u),color=action&&colorFor(action,game.units.find(v=>v.id===action.unitId));
  const zone=game.mode==='control'?game.flags.find(f=>Math.abs(f.x-x)+Math.abs(f.y-y)<=1):null;
  const influence=f&&game.mode==='control'?['player','ai'].map(side=>zoneInfluence(game,f,side)):null;
  const charge=view?.threats.get(`${x},${y}`),braced=u&&braceActive(game,u);
  const protectionText=u?[braced?'Braced for the next hit':'',u.shield?`${u.shield} ward`:''].filter(Boolean).join(', '):'';
  const isSelected=u&&(localGame()?Object.values(seatSelections).includes(u.id):selectedId===u.id);
  const classes=['tile',terrain,(x+y)%2?'checker-dark':'',y===game.height-1?'home-player':y===0?'home-ai':'',u?'has-unit':'',u?.side==='ai'?'enemy-unit':'',u&&remaining(u)>0?'spent':'',isSelected?'selected':'',action?`hint-${color}`:'',zone?`zone-${zone.contested?'contested':zone.owner||'neutral'}`:'',effects.length?'affected-ground':'',member?'formation-member':'',view?.resonance.has(`${x},${y}`)?'resonance':'',charge?'threat-'+charge:''].filter(Boolean).join(' ');
  const label=[coordinate(x,y),terrain,u?`${u.side==='player'?'Player 1':localGame()?'Player 2':'Enemy'} ${d.name}, ${u.hp} of ${u.maxHp} health, ${remaining(u)>0?'recovering '+cooldownLabel(remaining(u)):'troop recovered'}`:'',protectionText,charge==='impact'?'Foldhorn impact square':charge==='source'?'Ram winding up':charge==='push'?'Projected landing square after knockback':charge?'Foldhorn aiming line':'',f?`${f.name} flag, ${f.contested?'contested':f.owner?sideName(f.owner):'uncontrolled'}`:'',zone?'Control zone':'',influence?`${sideName('player')} influence ${influence[0]}, ${sideName('ai')} influence ${influence[1]}`:'',groundText,deviceDescription(game,x,y),u?.cursed?`Cursed · next hit strips 1 ward first and deals ${u.shield||u.role==='minion'?2:1} extra damage`:'',member?view.formation.name+' formation active':'',action?`${action.type==='ability'?abilities(game.units.find(v=>v.id===action.unitId))[action.skillIndex||0].name:action.type} target`:''].filter(Boolean).join(', ');
  return `<button class="${classes}" style="--depth-order:${x+y*2}" data-cell="${x},${y}" ${effects.length?`data-ground-description="${esc(groundText)}"`:''} ${u?`data-unit="${u.id}" data-faction="${u.faction}"`:''} aria-label="${esc(label)}" title="${esc(label)}" ${isSelected?'aria-pressed="true"':''}><span class="tile-coord" aria-hidden="true">${coordinate(x,y)}</span>${charge==='impact'?'<span class="impact-reticle" aria-hidden="true">⌖</span>':''}${deviceHTML(game,x,y,!!u)}${groundLayerHTML(effects,game.time,GROUND_EFFECTS,localGame()?'local':'player')}${f?`<span class="flag-marker ${f.contested?'contested':f.owner||'neutral'}">${flagSVG}<span>${f.name.replace('light','').toUpperCase()}</span>${influence?`<small class="zone-count" aria-label="Player 1 influence ${influence[0]}, ${localGame()?'Player 2':'AI'} influence ${influence[1]}">${f.contested?'TIE':!f.owner?'OPEN':sideName(f.owner)} ${influence[0]}:${influence[1]}</small>`:''}</span>`:''}${u?`<span class="unit-token" data-unit-token="${u.id}"><span class="upright"><span class="unit-base" aria-hidden="true"></span>${sprite(u.faction,u.role)}${u.role==='leader'?'<span class="leader-crown" aria-hidden="true">★</span>':''}${braced||u.shield?`<span class="defense-mark" aria-hidden="true">${braced?'<b title="Braced">▰</b>':''}${u.shield?`<i title="Ward">◇${u.shield}</i>`:''}</span>`:''}${u.cursed?'<span class="curse-mark" aria-hidden="true">✶</span>':''}<span class="unit-health" aria-hidden="true"><i style="width:${u.hp/u.maxHp*100}%"></i></span><span class="piece-seconds" aria-hidden="true">${Math.ceil(remaining(u))||''}</span><span class="unit-cooldown" aria-hidden="true"><i style="width:${(1-Math.min(1,remaining(u)/(u.lastRecovery||d.moveCooldown)))*100}%"></i></span></span></span>`:''}</button>`;
}
function resultHTML(){
  const won=game.winner==='player',draw=game.winner==='draw';
  const hp={player:armyHP(game,'player'),ai:armyHP(game,'ai')};
  const results=game.mode==='elimination'?hp:game.scores;
  let outcome='The light goal was reached.';
  if(!alive('player').length||!alive('ai').length)outcome='An entire army was defeated.';
  else if(game.mode!=='elimination'&&game.scores.player===game.scores.ai&&game.time<game.duration){
    outcome=draw?'Equal light and army HP':`Equal light · ${hp.player} — ${hp.ai} army HP, excluding summons`;
  }
  else if(game.time>=game.duration){
    if(draw)outcome='Time limit · all tiebreaks even';
    else if(game.mode==='elimination'&&hp.player===hp.ai)outcome='Time limit · equal health, more flags held';
    else if(game.mode==='elimination'||game.scores.player===game.scores.ai)outcome=`Time limit · ${hp.player} — ${hp.ai} army HP, excluding summons`;
    else outcome='Time limit · higher light wins';
  }
  if(localGame())return `<dialog id="victory" class="guide-dialog result-card" aria-labelledby="result-title"><span class="eyebrow">LOCAL BATTLE COMPLETE</span>${sprite(game.factions[game.winner==='ai'?'ai':'player'],'leader')}<h2 id="result-title">${draw?'A perfect balance.':won?'Player 1 wins!':'Player 2 wins!'}</h2><p>${draw?'An even match between two strange armies.':FACTIONS[game.factions[game.winner]].name+' claim this rift.'}</p><p class="outcome-reason">${outcome}</p><div class="result-score">${results.player} — ${results.ai} ${game.mode==='elimination'?'HP':'light'}</div><button class="primary" data-command="council">New battle →</button><button class="quiet-button" data-command="inspect-result">Inspect battlefield</button></dialog>`;
  return `<dialog id="victory" class="guide-dialog result-card" aria-labelledby="result-title"><span class="eyebrow">EXPEDITION COMPLETE</span>${sprite(game.factions[won?'player':'ai'],'leader')}<h2 id="result-title">${draw?'A perfect balance.':won?'Beautifully played.':'The rift fights back.'}</h2><p>${draw?'Even impossible worlds sometimes agree to disagree.':won?`${FACTIONS[game.factions.player].name} have claimed this corner of the impossible.`:'Every strange army has another trick to learn. Try another faction or a new route through the flags.'}</p><p class="outcome-reason">${outcome}</p><div class="result-score">${results.player} <span class="muted">—</span> ${results.ai}${game.mode==='elimination'?' HP':' light'}</div><button class="primary" data-command="council">Another expedition →</button><button class="quiet-button" data-command="inspect-result">Inspect battlefield</button></dialog>`;
}
function sideName(side){
  return side==='player'?(localGame()?'P1':'You'):(localGame()?'P2':'AI');
}
function readyMeterHTML(side){
  const troops=alive(side),count=troops.filter(u=>remaining(u)===0).length;
  return `<span class="order-meter" aria-label="${sideName(side)} · ${count} of ${troops.length} ready">${count}/${troops.length} ready</span>`;
}
function chorusLegend(){
  if(!Object.values(game.factions).includes('choir'))return '';
  return `<div class="chorus-key" aria-label="Choir links point toward the recipient">
    <b>Choir links</b>
    <span class="link-attack"><i></i>+1 attack</span>
    <span class="link-recovery"><i></i>15% less recovery</span>
    <span class="link-ward"><i></i>1 ward / 6s</span>
  </div>`;
}
function chorusBonuses(status,u){
  if(!status.boosts?.length)return '';
  const names={attack:'+1 attack',recovery:'−15% recovery',ward:'1 ward / 6s'};
  return `<span class="chorus-bonuses" aria-label="Bonuses received"><span>Receives</span>${status.boosts.map(type=>`<b class="link-${type}">${names[type]}</b>`).join('')}${['mystic','ranger'].includes(u.role)?`<b>+${status.boosts.length} beam</b>`:''}</span>`;
}
function actionHint(){
  const u=current();
  if(!u)return 'Select any ready piece';
  const mode=commandMode(),skill=mode==='ability'&&abilities(u)[skillIndex()];
  if(skill)return `${esc(skill.name)} · ${actionRecovery(u,{type:'ability',skillIndex:skillIndex()},game)}s recovery · ${skill.cooldown}s recharge`;
  const attack=mode==='attack';
  return `${attack?'Attack · range '+unitDef(u).range:esc(unitDef(u).pattern)} · ${actionRecovery(u,{type:attack?'attack':'move'},game)}s recovery`;
}
function foldhornForecast(mark){
  const target=at(game,mark.x,mark.y);
  if(!target||target.side===mark.side)return {text:'Clear square · will miss'};
  if(braceActive(game,target)&&target.braceUntil>=mark.resolvesAt)return {text:'Braced · holds position'};
  const x=mark.x+Math.sign(mark.x-mark.fromX),y=mark.y+Math.sign(mark.y-mark.fromY);
  const landing=game.tiles.find(t=>t.x===x&&t.y===y);
  const expires=braceActive(game,target)?' · brace expires':'';
  return landing&&!['rock','water'].includes(landing.terrain)&&!at(game,x,y)
    ?{landing,text:`${4+(mark.bonus||0)} power · push to ${coordinate(x,y)}${expires}`}
    :{text:`Blocked landing · ${5+(mark.bonus||0)} power${expires}`};
}
function battleForecastHTML(){
  const {flags,mode}=game,scoring=mode!=='elimination',next=(time)=>Math.max(0,time-game.time).toFixed(1);
  const pending=(game.telegraphs||[]).filter(t=>t.kind==='foldhorn').sort((a,b)=>a.resolvesAt-b.resolvesAt);
  const first=pending[0];
  return `<div class="battle-forecast">
    <div class="pulse-readout">${scoring?`<strong>Light pulse <time data-counts-to="${game.nextPulseAt}" data-clock-kind="pulse">${next(game.nextPulseAt)}s</time></strong><span class="pulse-gains">${['player','ai'].map(side=>`${sideName(side)} +${flags.filter(f=>f.owner===side&&!f.contested).length}`).join(' · ')}</span>`:'<strong data-attrition>Army HP excludes summons</strong>'}</div>
    <span class="refill-readout action-hint">${actionHint()}</span>
  </div>${first?`<div class="ram-warning"><b>⌖ ${sideName(first.side)} · Foldhorn → ${coordinate(first.x,first.y)}</b><time data-counts-to="${first.resolvesAt}">${next(first.resolvesAt)}s</time><strong>${foldhornForecast(first).text}</strong><span>Dodge · Brace · Root the Ram</span>${pending.length>1?`<small>+${pending.length-1} marked</small>`:''}</div>`:''}`;
}
function commandStatus(u,type,index=0){
  if(type==='guard'&&!canBrace(game,u))return `Braced ${Math.max(0,u.braceUntil-game.time).toFixed(1)}s`;
  if(input.pending().some(p=>p.action.unitId===u.id&&p.action.type===type&&(type!=='ability'||(p.action.skillIndex??0)===index)))return 'Queued';
  return cooldownLabel(remaining(u,type==='ability',index));
}
function scoreWing(side,score){
  const faction=game.factions[side],army=FACTIONS[faction],elimination=game.mode==='elimination';
  const fraction=elimination?score/Math.max(1,game.units.filter(u=>u.side===side&&u.role!=='minion').reduce((sum,u)=>sum+u.maxHp,0)):score/game.goal;
  return `<div class="compact-army ${side==='ai'?'army-two':''}" style="--faction:${army.color}" data-banner="${faction}">
    <span class="army-crest" aria-hidden="true">${sprite(faction,'leader')}</span>
    <div class="army-legend"><span class="army-name" title="${esc(army.name)}"><span class="long-name">${esc(army.name)}</span><span class="short-name">${({bloom:'Brood',chaos:'Carnival',choir:'Choir'})[faction]}</span></span>
      <span class="army-readiness"><em>${sideName(side)}</em> ${readyMeterHTML(side)}</span>
      <i class="victory-track" aria-hidden="true"><i style="width:${Math.min(100,fraction*100)}%"></i></i>
    </div>
    <b class="score-total" aria-label="${score} ${elimination?'army health excluding summons':'light'}">${score}</b>
  </div>`;
}
function scoreboardHTML(scores){
  const goal=game.mode==='elimination'?'Army HP':`${({beacons:'Flags',control:'Zones',reinforcements:'Clash'})[game.mode]} · ${game.goal} light`;
  return `<div class="compact-scorebar">${scoreWing('player',scores.player)}
    <div class="compact-clock"><strong id="clock">${formatTime(game.duration-game.time)}</strong><small>${paused?'Paused':goal}</small></div>
    ${scoreWing('ai',scores.ai)}
    <button class="menu-button" data-command="menu" aria-label="Open game menu" title="Battle menu">
      <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 5h18M3 12h18M3 19h18"/></svg><span>Menu</span>
    </button>
  </div>`;
}
function commandCard(side,u,type,label,key,index=0){
  const special=type==='ability',skill=special?skillDef(u,index):null,selected=commandMode(side);
  const active=special?selected===type&&skillIndex(side)===index:selected===type||(type==='move'&&selected==='auto');
  const disabled=!u||game.winner||(!localGame()&&u.side!=='player')||(type==='guard'&&!canBrace(game,u));
  const recovery=u?actionRecovery(u,{type,skillIndex:index},game):0;
  const timing=u?`${recovery}s recovery${special?` · ${skill.cooldown}s recharge`:''}`:'';
  const detail=special?`${skill.description} ${skill.scaling}`:type==='guard'?'Block up to 2 damage from the next hit within 3 seconds.':type==='move'&&u?unitDef(u).movementDescription:type==='attack'&&u?`${unitDef(u).damage} base damage${factionStatus(game,u).boosts?.includes('attack')?' + 1 from Chorus':''} · range ${unitDef(u).range}`:'';
  const title=esc([label,detail,timing].filter(Boolean).join(' · '));
  const status=u?commandStatus(u,type,index):'—';
  const color=special?colorFor({type,skillIndex:index},u):type;
  const ready=status==='Ready';
  const short=({hatchery:'Nest',beacon:'Beacon',bomb:'Bomb',bloomcall:'Bloom',seedgrove:'Seed',broodlings:'Brood',sporehop:'Hop',belch:'Belch',sporeburst:'Burst',nectar:'Nectar',rootguard:'Root',thornfield:'Briar',pinshot:'Pin',pollenstep:'Skate',mycelium:'Carpet',germinate:'Grow',wrongnote:'Note',laughinghex:'Hex',blinkbite:'Bite',foldhorn:'Ram',omen:'Omen',crookedswap:'Swap',pocketmaws:'Maws',grinward:'Snare',cinders:'Cinder',crosscut:'Cut',riftstep:'Step',rift:'Ink',detonate:'Fall',concordance:'Chord',starstep:'Star',mercy:'Mercy',sanctuary:'Haven',ray:'Judge',wardray:'Ward',bellmotes:'Bells',aegislink:'Link',sanctum:'Quiet',sunlance:'Lance',prismwall:'Prism',dawnseal:'Seal',choirswap:'March'})[skill?.kind]||label;
  return `<button class="dock-command ${special?'special-command':type+'-command'} skill-${color} ${active?'active':''} ${ready?'available':''}"
    ${type==='guard'?'data-command="guard"':`data-mode="${type}" aria-pressed="${active}"`} ${special?`data-skill-index="${index}"`:''}
    data-side="${side}" ${disabled?'disabled':''} aria-label="${title}" title="${title}">
    <i class="command-art" aria-hidden="true">${abilityIcon(skill?.kind||type)}</i>
    <kbd>${key}</kbd><span class="command-name long-name">${esc(label)}</span><span class="command-name short-name">${esc(short)}</span>
    <small data-command-timer="${type}" data-skill-index="${index}">${status}</small>
    ${special?`<i class="skill-fill" data-skill-index="${index}" style="transform:scaleX(${1-Math.min(1,remaining(u,true,index)/skill.cooldown)})"></i>`:''}
  </button>`;
}
function abilityDockHTML(side){
  const u=current(side),d=u&&unitDef(u),skills=u?abilities(u):[],rank=u&&spellRank(u),formation=u&&formationStatus(game,u);
  const doctrine=u&&factionStatus(game,u),standing=u&&groundEffectsAt(game,u.x,u.y);
  const local=localGame(),keys=side==='ai'?['Q','W','E','R','F','T']:['1','2','3','4','5','G'];
  const faction=u?.faction||game.factions[side],owner=local?sideName(side):u?.side==='ai'?'Enemy':'';
  const rankText=skills.length?`Rank ${rank} · ${rank===3?'Max':(2-(u.casts||0)%2)+' to next'}`:'';
  const status=[u?.cursed?'Cursed':'',u&&braceActive(game,u)?'Braced':'',u?.shield?`${u.shield} ward`:'',standing?.length?GROUND_EFFECTS[standing.at(-1).kind].name:''].filter(Boolean).join(' · ');
  return `<section class="command-dock icon-dock ${side==='ai'?'p2-dock':'p1-dock'} ${activeSeat===side?'active-seat':''}" data-side="${side}" data-banner="${faction}" style="--faction:${FACTIONS[faction].color}" aria-label="${local?(side==='player'?'Player 1':'Player 2'):'Your'} commands">
    <div class="dock-identity">
      <button class="piece-portrait" data-command="details" data-side="${side}" ${u?'':'disabled'} aria-label="${u?'Inspect '+esc(d.name):'No piece selected'}" title="Creature details">${sprite(faction,u?.role||'leader')}</button>
      <div class="piece-profile">
        <span class="dock-player dock-rank">${[owner,rankText||d?.pattern||'Warband'].filter(Boolean).join(' · ')}</span>
        <strong>${d?esc(d.name):'Select a piece'}</strong>
        ${u?`<div class="dock-health-wrap"><span>${u.hp} / ${u.maxHp} HP${status?' · '+esc(status):''}</span>
          <div class="dock-health" role="progressbar" aria-label="${esc(d.name)} health" aria-valuenow="${u.hp}" aria-valuemin="0" aria-valuemax="${u.maxHp}"><i style="width:${u.hp/u.maxHp*100}%"></i></div></div>`:''}
      </div>
    </div>
    <div class="dock-actions" style="--commands:${skills.length+3}">
      ${commandCard(side,u,'move','Move',keys[0])}${commandCard(side,u,'attack','Attack',keys[1])}
      ${skills.map((skill,index)=>commandCard(side,u,'ability',skill.name,keys[index+2],index)).join('')}
      ${commandCard(side,u,'guard','Brace',keys[5])}
    </div>
    ${u?`<button class="dock-tactics" data-command="details" data-side="${side}" title="${esc(doctrine.summary)} · ${esc(formation.description)}">
      <b class="doctrine ${doctrine.active?'is-active':''}">${esc(doctrine.name)}</b>
      ${chorusBonuses(doctrine,u)||`<span class="doctrine-summary">${esc(doctrine.summary)}</span>`}
      <span class="dock-formation ${formation.active?'is-active':''}" aria-label="${esc(formation.name)} formation ${formation.active?'active':'not active'}. View tactics">${formation.active?'◆':'◇'} ${esc(formation.name)}${formation.active?' · ACTIVE':''}</span>
    </button>`:''}
  </section>`;
}
function countdownHTML(){const count=Math.ceil(countdownRemainingMs/1000);return count>0?`<div class="battle-countdown" aria-live="assertive"><span>${count}</span><small>GET READY</small></div>`:'';}
function compactBattleHTML(){
  const local=localGame(),hints=targetActions(),unit=current(),view={effects:new Map(),threats:new Map(),resonance:new Set(),formation:unit?formationStatus(game,unit):null};
  if(unit){
    const network=factionStatus(game,unit);
    for(const cell of network.cells)view.resonance.add(`${cell.x},${cell.y}`);
    for(const ally of game.units)if(network.unitIds.includes(ally.id))view.resonance.add(`${ally.x},${ally.y}`);
  }
  for(const effect of game.groundEffects||[])if(effect.expiresAt>game.time){const key=`${effect.x},${effect.y}`;if(!view.effects.has(key))view.effects.set(key,[]);view.effects.get(key).push(effect);}
  for(const t of game.telegraphs||[]){
    if(t.kind!=='foldhorn')continue;
    const dx=Math.sign(t.x-t.fromX),dy=Math.sign(t.y-t.fromY),length=Math.abs(t.x-t.fromX)+Math.abs(t.y-t.fromY);
    const push=foldhornForecast(t).landing;
    if(push){
      const key=`${push.x},${push.y}`;if(!view.threats.has(key))view.threats.set(key,'push');
    }
    for(let i=0;i<=length;i++){
      const key=`${t.fromX+dx*i},${t.fromY+dy*i}`,kind=i===length?'impact':i===0?'source':dx?'row':'column';
      if(!view.threats.has(key)||view.threats.get(key)==='push'||kind==='impact')view.threats.set(key,kind);
    }
  }
  const scores=game.mode==='elimination'?{player:armyHP(game,'player'),ai:armyHP(game,'ai')}:game.scores;
  return `<section class="compact-battle ${local?'local-battle':''}"><div class="compact-shell" style="--cols:${game.width};--rows:${game.height}">${local?abilityDockHTML('ai'):''}<div class="arena-panel">${scoreboardHTML(scores)}${battleForecastHTML()}${chorusLegend()}<div class="arena"><div class="board" style="--columns:${game.width};--rows:${game.height}" aria-label="Battlefield, ${game.width} columns and ${game.height} rows">${game.tiles.map(t=>tileHTML(t,hints,view)).join('')}${formationOverlayHTML(game,unit,view.formation)}${choirOverlayHTML(game,[...choirLinks(game,'player'),...choirLinks(game,'ai')])}</div>${countdownHTML()}</div></div>${abilityDockHTML('player')}<span class="sr-only" id="ready-count"></span>${game.winner&&!inspectResult?resultHTML():''}</div></section>`;
}
function menuHTML(){
  const local=localGame();
  return `<form method="dialog"><button class="close-button" aria-label="Close game menu">×</button></form><span class="eyebrow">${local?'TWO PLAYERS · SAME SCREEN':'SOLO EXPEDITION'}</span><h2>Battle menu</h2><p class="menu-battle-info">${game.campaignId?esc(CAMPAIGN.find(l=>l.id===game.campaignId)?.title):MAPS[game.map].name} · ${game.mode==='control'?'Zone Control':game.mode==='elimination'?'Last Army Standing':game.mode==='reinforcements'?'Reinforcement Clash':'Flag Capture'} · ${game.width} × ${game.height}</p><button class="primary" data-command="resume-live">${game.time===0?'Begin battle':'Resume battle'} <span>▶</span></button><div class="menu-actions"><button class="secondary" data-camera>Switch board angle</button><button class="secondary" data-command="details" ${current()?'':'disabled'}>Creature details</button><button class="secondary" data-command="help">Field guide</button><button class="secondary" data-command="restart">New battle</button><button class="secondary" data-command="sound-toggle">Sound ${sound?'on':'off'}</button></div>${game.mode==='reinforcements'?`<details class="menu-reinforcements"><summary>Reinforcements · ${local?'both armies':`${game.supplies.player} coins`}</summary>${(local?['ai','player']:['player']).map(side=>{const faction=game.factions[side];return `<h3>${local?(side==='player'?'Player 1':'Player 2')+' · ':''}${FACTIONS[faction].name} <small>◇ ${game.supplies[side]} · ${alive(side).length} alive · recruit below 8</small></h3><div class="recruits">${RECRUIT_ROLES.map(role=>{const d=FACTIONS[faction].units[role];return `<button class="recruit-button" data-recruit="${role}" data-side="${side}" ${game.winner||game.supplies[side]<d.cost||alive(side).length>=8?'disabled':''}>${sprite(faction,role)}<span><strong>${d.name}</strong><small>${role}</small></span><b>${d.cost} ◇</b></button>`;}).join('')}</div>`;}).join('')}</details>`:''}<details class="ground-guide"><summary>Battlefield effects & formations</summary><p>Ground art stays until its timer expires. ${local?'P1 marks Player 1 fields; P2 marks Player 2 fields.':'Solid ◆ marks your field; hollow ◇ marks the opposing field.'} Matching roots, rifts, and sigils reward different formations.</p>${Object.entries(GROUND_EFFECTS).map(([kind,effect])=>`<div class="ground-guide-row">${groundArt(kind)}<span><strong>${esc(effect.name)}</strong><small>${esc(effect.description)} Lasts ${effect.duration}s.</small></span></div>`).join('')}</details><details class="menu-journal"><summary>Battle journal</summary>${game.log.slice(0,12).map(t=>`<p>${esc(t)}</p>`).join('')}</details><p class="menu-shortcuts">Blue: move · Red: damage · Green: healing · Gold: support.<br>${local?'P1: 1 2 3 4 5 G · P2: Q W E R F T · Drag your own troops with separate fingers.':'Keys 1 2 3 4 5 G · Tap a troop, then a target. Dragging also works.'}<br>Space pauses both the battle and cooldowns.</p>`;
}
function creatureHTML(){
  const u=current();if(!u)return '<h2>Select a creature first.</h2>';
  const d=unitDef(u),f=FACTIONS[u.faction],formation=formationStatus(game,u),fields=groundEffectsAt(game,u.x,u.y);
  return `<form method="dialog"><button class="close-button" aria-label="Close creature details">×</button></form><span class="eyebrow">${f.name}</span><div class="creature-heading">${sprite(u.faction,u.role,'portrait')}<div><h2>${d.name}</h2><p>${u.hp}/${u.maxHp} HP · ${d.damage}${factionStatus(game,u).boosts?.includes('attack')?' + 1 Chorus':''} attack · ${d.range} range${braceActive(game,u)?' · Braced':''}${u.shield?` · Ward ${u.shield}`:''}</p></div></div>${chorusBonuses(factionStatus(game,u),u)}<p>${d.description}</p><p>Move · ${actionRecovery(u,{type:'move'},game)}s recovery &nbsp; Attack · ${actionRecovery(u,{type:'attack'},game)}s recovery &nbsp; Brace · ${actionRecovery(u,{type:'guard'},game)}s recovery</p>${abilities(u).length?`<h3>Spell rank ${spellRank(u)} / 3</h3><p>${spellRank(u)===3?'Maximum rank.':'Every two casts by this piece improve its spells.'}</p>`:''}${abilities(u).map((skill,index)=>`<div class="ability-box ability-detail">${abilityIcon(skill.kind)}<div><h4>${skill.name}</h4><p>${esc(skill.description)} ${esc(skill.scaling)}</p><p>Piece recovers in ${actionRecovery(u,{type:'ability',skillIndex:index},game)}s. Spell recharges in ${skill.cooldown}s.</p></div></div>`).join('')}<h3>${esc(d.pattern)}</h3><p>${d.movementDescription}</p><h3>Formation · ${esc(formation.name)} ${formation.active?'✦ ACTIVE':''}</h3><p>${esc(formation.description)}</p>${fields.length?`<h3>Ground under this troop</h3><p>${esc(groundDescription(fields,game.time,GROUND_EFFECTS,u.side))}</p>`:''}<h3>${esc(f.doctrine.name)}</h3><p>${esc(f.doctrine.description)}</p><p>${esc(factionStatus(game,u).summary)}</p><p>${esc(f.passive)}</p><button class="primary" data-command="resume-live">Resume battle ▶</button>`;
}
for(const [id,cls] of [['battle-menu','compact-menu'],['creature-info','creature-dialog']]){const el=document.createElement('dialog');el.id=id;el.className=`guide-dialog ${cls}`;document.body.append(el);}
function render(){
  const previewSource=document.activeElement?.closest?.('.tile[data-cell]')||document.querySelector('.tile:hover');
  clearGroundPreview();
  const started=performance.now(),previous=new Map(),app=$('#app'),oldBoard=$('.board');
  if(!motionReduced&&scene==='battle')document.querySelectorAll('[data-unit-token]').forEach(el=>{const unit=game.units.find(u=>u.id===el.dataset.unitToken),tile=el.closest('.tile'),cell=tile.dataset.cell;if(unit&&unit.hp>0&&cell!==`${unit.x},${unit.y}`)previous.set(unit.id,{rect:{x:tile.offsetLeft,y:tile.offsetTop},cell});});
  document.body.classList.toggle('playing',scene==='battle');
  if(scene==='battle'&&oldBoard)patchBattleMarkup(app,compactBattleHTML());
  else {app.innerHTML=scene==='setup'?setupHTML():compactBattleHTML();if(scene==='battle')renderStats.boardMounts++;}
  if(scene==='battle'){
    const victory=$('#victory');if(victory&&!victory.open)victory.showModal();
    if(!motionReduced)document.querySelectorAll('[data-unit-token]').forEach(el=>{
      const old=previous.get(el.dataset.unitToken),tile=el.closest('.tile');if(!old||old.cell===tile.dataset.cell)return;
      el.getAnimations().forEach(animation=>animation.cancel());
      const dx=old.rect.x-tile.offsetLeft,dy=old.rect.y-tile.offsetTop;
      if(Math.abs(dx)+Math.abs(dy)>2&&Math.abs(dx)+Math.abs(dy)<1800){
        tile.classList.add('moving');
        animateMove(el,dx,dy).finished.catch(()=>{}).finally(()=>tile.classList.remove('moving'));
      }
    });
    document.querySelectorAll('.queued-target').forEach(el=>el.classList.remove('queued-target'));
    for(const {action} of input.pending())$(`[data-cell="${action.x},${action.y}"]`)?.classList.add('queued-target');
  }
  lastReadySignature=readySignature();
  const dragPreview=[...pointers.values()].filter(p=>p.previewCell&&p.previewGesture).sort((a,b)=>b.previewAt-a.previewAt)[0];
  if(scene==='battle'){if(dragPreview)previewGroundAt($(`[data-cell="${dragPreview.previewCell}"]`),dragPreview.previewGesture);else if(previewSource?.isConnected)previewGroundAt(previewSource);}
  renderStats.calls++;renderStats.samples.push(performance.now()-started);
  if(renderStats.samples.length>200)renderStats.samples.shift();
  app.dataset.renderStats=JSON.stringify(renderStats);
}
function formatTime(t){return `${Math.floor(Math.max(0,t)/60)}:${String(Math.floor(Math.max(0,t)%60)).padStart(2,'0')}`;}
function readySignature(){return !game?'':game.units.filter(u=>u.hp>0).map(u=>`${u.id}:${remaining(u)===0}:${unitDef(u).abilities.map((_,i)=>remaining(u,true,i)===0).join(',')}:${u.rootedUntil>game.time}`).join('|')+':'+game.units.filter(u=>u.hp>0&&u.braceUntil>0&&u.braceUntil>=game.time).map(u=>u.id).join(',')+':'+(game.devices||[]).filter(d=>d.expiresAt>game.time).map(d=>d.id).join(',')+'#'+(game.groundEffects||[]).filter(e=>e.expiresAt>game.time).map(e=>`${e.id}:${e.expiresAt}`).join(',');}
function updateTimers(){
  if(scene!=='battle'||!game)return;
  updateDeviceTimers(game,document);
  const attrition=$('[data-attrition]');
  if(game.mode==='elimination'&&attrition){
    const label=attritionActive(game)?'Attrition · healing and blocks −1':'Attrition in '+Math.ceil(30-game.time)+'s · healing and blocks −1';
    if(attrition.textContent!==label)attrition.textContent=label;
  }
  $('#clock').textContent=formatTime(game.duration-game.time);
  document.querySelectorAll('[data-ground-id]').forEach(el=>{const seconds=Math.max(0,Math.ceil(Number(el.dataset.expiresAt)-game.time)),label=el.querySelector('span');if(label&&label.textContent!==`${seconds}s`){label.textContent=`${seconds}s`;el.setAttribute('aria-label',(el.getAttribute('aria-label')||'').replace(/\d+ seconds remaining$/,`${seconds} seconds remaining`));}});
  if(lastFieldAriaSecond!==Math.ceil(game.time)){lastFieldAriaSecond=Math.ceil(game.time);document.querySelectorAll('.tile[data-ground-description]').forEach(tile=>{const [x,y]=tile.dataset.cell.split(',').map(Number),next=groundDescription(groundEffectsAt(game,x,y),game.time,GROUND_EFFECTS,localGame()?'local':'player'),old=tile.dataset.groundDescription;if(old&&next!==old){for(const name of ['aria-label','title'])tile.setAttribute(name,(tile.getAttribute(name)||'').replace(old,next));tile.dataset.groundDescription=next;}});}
  document.querySelectorAll('[data-counts-to]').forEach(el=>{const until=el.dataset.clockKind==='pulse'?game.nextPulseAt:Number(el.dataset.countsTo);const label=`${Math.max(0,until-game.time).toFixed(1)}s`;if(el.textContent!==label)el.textContent=label;});
  const ready=alive('player').filter(u=>remaining(u)===0).length;
  $('#ready-count').textContent=`${ready} troops recovered`;
  for(const u of alive()){
    const tile=$(`[data-unit="${u.id}"]`);if(!tile)continue;
    const badge=tile.querySelector('.piece-seconds'),seconds=String(Math.ceil(remaining(u))||'');
    if(badge&&badge.textContent!==seconds)badge.textContent=seconds;
    const fill=tile.querySelector('.unit-cooldown i');if(fill)fill.style.width=`${(1-Math.min(1,remaining(u)/(u.lastRecovery||unitDef(u).moveCooldown)))*100}%`;
  }
  document.querySelectorAll('.command-dock').forEach(dock=>{const u=current(dock.dataset.side);if(!u)return;dock.querySelectorAll('[data-command-timer]').forEach(el=>{const label=commandStatus(u,el.dataset.commandTimer,Number(el.dataset.skillIndex)||0);if(el.textContent!==label){el.textContent=label;el.closest('.dock-command').classList.toggle('available',label==='Ready');}});dock.querySelectorAll('.skill-fill').forEach(fill=>{const index=Number(fill.dataset.skillIndex)||0;fill.style.transform=`scaleX(${1-Math.min(1,remaining(u,true,index)/abilities(u)[index].cooldown)})`;});});
}
function combatOutcome(event){
  if(event.type==='damage'){
    const blocked=event.braceAbsorbed?'Brace':event.wardAbsorbed?'Ward':'';
    const main=event.value?`−${event.value} HP`:blocked==='Brace'?'Braced':event.wardBroken?'Ward broken':'Warded';
    const detail=event.wardBroken&&event.value?'Ward broken':blocked?`${blocked} blocked ${event.absorbed}`:'';
    return {main,detail};
  }
  if(event.type==='capture')return {main:event.contested?'Contested':event.side===null?'Uncontrolled':`${sideName(event.side)} claim`};
  return {main:({brace:'Braced',shield:`+${event.value} ward`,heal:`+${event.value} HP`,miss:'Missed',interrupt:'Interrupted',recruit:'Recruited',summon:'Summoned'})[event.type]||''};
}
function showEvents(events=[]){
  if(!events.length)return;
  const message=(events.find(e=>['windup','telegraph','miss','interrupt','death'].includes(e.type))||events.filter(e=>e.text).at(-1))?.text;if(message)announce(message);
  if(!motionReduced)playBattleEffects(game,events,abilities);
  for(const e of events){
    if(e.type==='win')continue;
    const tile=$(`[data-cell="${e.x},${e.y}"]`);if(!tile)continue;
    if(e.type==='death'&&!motionReduced){const fallen=game.units.find(u=>u.id===e.unitId),r=tile.getBoundingClientRect();if(fallen){const farewell=document.createElement('div');farewell.className='fallen-fx';const size=Math.max(r.height,Math.min(tile.offsetWidth,r.width));farewell.style.cssText=`left:${r.x+(r.width-size)/2+scrollX}px;top:${r.y+r.height-size+scrollY}px;width:${size}px;height:${size}px`;farewell.innerHTML=sprite(fallen.faction,fallen.role)+'<span>✧</span>';document.body.append(farewell);setTimeout(()=>farewell.remove(),650);}}
    const outcome=combatOutcome(e);
    if(outcome.main){
      const el=document.createElement('span');el.className=`effect outcome ${e.type}`;el.textContent=outcome.main;
      if(outcome.detail){const detail=document.createElement('small');detail.textContent=outcome.detail;el.append(detail);}
      tile.append(el);setTimeout(()=>el.remove(),1200);
    }
    if(['ability','damage'].includes(e.type)){tile.classList.add('flash');setTimeout(()=>tile.classList.remove('flash'),400);}
  }
  tone(events.find(e=>['damage','heal','capture','ability'].includes(e.type))?.type||events[0].type);
}
function executeOrder(action){
  const result=applyAction(game,action);
  if(result.ok&&action.type==='ability')setMode('auto',game.units.find(u=>u.id===action.unitId)?.side||activeSeat);
  return result;
}
function resetInput(){input.reset();pointers.forEach(p=>p.ghost?.remove());pointers.clear();heldPointers.clear();document.querySelectorAll('.drag-over').forEach(el=>el.classList.remove('drag-over'));}
function perform(action){
  const side=game?.units.find(u=>u.id===action.unitId)?.side||activeSeat;
  const offered=input.offer(game,action,{side,paused,countdown:countdownRemainingMs>0});
  if(offered.status==='queued'){render();announce('Command queued. Executes when ready.');return;}
  if(offered.status==='rejected'){
    const message={paused:'Battle paused · Space to resume',countdown:'Get ready…',recovering:`Recharging · ${Math.max(0,(offered.readyAt||0)-game.time).toFixed(1)}s`,target:'That target is no longer available.'}[offered.reason];
    if(message)toast(message);return;
  }
  const result=executeOrder(offered.action);
  if(!result.ok){toast(result.error||'That command is not available yet.');return;}
  persist();render();showEvents(result.events);updateTimers();
}
function chooseMode(next,side=activeSeat,index=0){
  activeSeat=side;
  const u=current(side);if(!u||(!localGame()&&u.side!=='player')){toast('Select one of your troops first.');return;}
  if(next==='ability'&&!abilities(u)[index]){toast('This creature has no ability in that slot.');return;}
  if(localGame())seatSkills[side]=index;else selectedSkillIndex=index;
  setMode(next,side);render();
  announce(`${next==='ability'?abilities(u)[index].name:next} selected. ${targetActions(side).length} available target squares.`);
}
function start(){
  resetDeploymentPointers();
  if(setupStep!=='deploy'){setupStep='deploy';deploymentSide='player';render();window.scrollTo({top:0,behavior:'instant'});return;}
  const level=CAMPAIGN[campaignLevel-1];
  game=createGame(buildBattleOptions());
  if(setupMode==='campaign')game.campaignId=level.id;
  resetInput();scene='battle';activeSeat='player';seatSelections={player:game.units.find(u=>u.side==='player'&&u.role==='scout')?.id||game.units.find(u=>u.side==='player')?.id||null,ai:game.units.find(u=>u.side==='ai'&&u.role==='scout')?.id||game.units.find(u=>u.side==='ai')?.id||null};selectedId=seatSelections.player;seatModes={player:'auto',ai:'auto'};mode='auto';deferredEvents=[];heldPointers.clear();pointers.clear();selectedSkillIndex=0;seatSkills={player:0,ai:0};paused=false;countdownRemainingMs=3000;countdownNumber=3;inspectResult=false;accumulated=0;persist();render();window.scrollTo({top:0,behavior:'instant'});announce('Get ready. Battle begins in three seconds.');
}
function council(){
  resetDeploymentPointers();
  $('#restart').close();$('#victory')?.close();$('#battle-menu').close();$('#creature-info').close();resetInput();paused=true;scene='setup';setupStep='army';setupSeed=(Math.imul(setupSeed,1664525)+1013904223)>>>0;deploymentSide='player';selectedId=null;render();window.scrollTo({top:0,behavior:'instant'});
}
document.addEventListener('click',event=>{
  if(event.target.closest('[data-cell],[data-draft-action]')&&(consumedPointers.get(event.pointerId)||0)>performance.now())return;
  const draftButton=event.target.closest('[data-draft-action]');
  if(draftButton){const data=draftButton.dataset;if(setupStep==='deploy'&&data.side!==deploymentSide){deploymentSide=data.side;if(data.index!==undefined)applyDraftAction(draftFor(data.side),{type:'select',index:data.index});render();announce(`${data.side==='ai'?'Player 2':'Player 1'} army selected.`);return;}const result=applyDraftAction(draftFor(data.side),{type:data.draftAction,role:data.role,index:data.index,x:data.x,y:data.y});if(!result.ok)toast(result.error);else{render();if(result.message)announce(result.message);}return;}
  const deploymentSeat=event.target.closest('[data-deploy-side]');if(deploymentSeat){deploymentSide=deploymentSeat.dataset.deploySide;render();return;}
  const setupCommand=event.target.closest('[data-command="setup-next"],[data-command="setup-back"],[data-command="reroll-map"]');
  if(setupCommand){resetDeploymentPointers();const command=setupCommand.dataset.command;if(command==='reroll-map'){setupSeed=(Math.imul(setupSeed,1664525)+1013904223)>>>0;render();announce('New terrain ready. Your troop positions are preserved.');}else{setupStep=command==='setup-next'?'deploy':'army';deploymentSide='player';render();window.scrollTo({top:0,behavior:'instant'});announce(setupStep==='deploy'?'Lay out your troops in the two home rows, then start battle.':'Choose your army.');}return;}
  const tab=event.target.closest('[data-setup]');if(tab){setupMode=tab.dataset.setup;setupStep='army';deploymentSide='player';render();return;}
  const levelButton=event.target.closest('[data-level]');if(levelButton){campaignLevel=Number(levelButton.dataset.level);setupStep='army';render();return;}
  const factionButton=event.target.closest('.faction-card[data-faction]');
  if(factionButton){chosen=factionButton.dataset.faction;if(opponent===chosen)opponent=factionKeys.find(k=>k!==chosen);render();$(`[data-faction="${chosen}"]`).focus({preventScroll:true});return;}
  const commandButton=event.target.closest('[data-command]');
  if(commandButton){
    const c=commandButton.dataset.command;
    if(c==='menu'){resetInput();paused=true;render();$('#battle-menu').innerHTML=menuHTML();$('#battle-menu').showModal();}
    if(c==='resume-live'){$('#battle-menu').close();$('#creature-info').close();paused=false;render();}
    if(c==='details'){activeSeat=commandButton.dataset.side||activeSeat;resetInput();paused=true;render();$('#battle-menu').close();$('#creature-info').innerHTML=creatureHTML();$('#creature-info').showModal();}
    if(c==='sound-toggle'){$('#sound').click();$('#battle-menu').innerHTML=menuHTML();}
    if(c==='help'){$('#battle-menu').close();if(game&&scene==='battle'){paused=true;render();}$('#guide').showModal();}
    if(c==='start')start();
    if(c==='pause'){resetInput();paused=!paused;persist();render();announce(paused?'Battle paused.':'Battle resumed.');}
    if(c==='restart'){$('#battle-menu').close();paused=true;render();$('#restart').showModal();}
    if(c==='council')council();
    if(c==='resume'&&saved){resetInput();game=structuredClone(saved.game);chosen=game.factions.player;opponent=game.factions.ai;map=game.map;difficulty=game.difficulty;opponentMode=game.opponentMode;activeSeat='player';seatSelections={player:game.units.find(u=>u.side==='player'&&u.hp>0)?.id||null,ai:game.units.find(u=>u.side==='ai'&&u.hp>0)?.id||null};selectedId=seatSelections.player;seatModes={player:'auto',ai:'auto'};scene='battle';paused=false;countdownRemainingMs=game.winner?0:3000;countdownNumber=3;inspectResult=false;render();window.scrollTo({top:0,behavior:'instant'});}
    if(c==='inspect-result'){inspectResult=true;$('#victory').close();render();}
    if(c==='guard'){activeSeat=commandButton.dataset.side||activeSeat;const u=current();if(u&&(u.side==='player'||localGame()))perform({type:'guard',unitId:u.id,x:u.x,y:u.y});else toast('Select one of your troops first.');}
    return;
  }
  const modeButton=event.target.closest('[data-mode]');if(modeButton){chooseMode(modeButton.dataset.mode,modeButton.dataset.side||activeSeat,Number(modeButton.dataset.skillIndex)||0);return;}
  const recruitButton=event.target.closest('[data-recruit]');if(recruitButton){const result=recruit(game,recruitButton.dataset.recruit,recruitButton.dataset.side||'player');if(!result.ok)toast(result.error);else{persist();render();showEvents(result.events);if($('#battle-menu').open)$('#battle-menu').innerHTML=menuHTML();}return;}
  const cell=event.target.closest('[data-cell]');
  if(cell&&game){
    const [x,y]=cell.dataset.cell.split(',').map(Number),u=at(game,x,y);
    if(localGame()&&u&&u.side!==activeSeat&&commandMode()==='auto'){selectUnit(u);render();return;}
    const action=targetActions().find(a=>(a.displayX??a.x)===x&&(a.displayY??a.y)===y);
    if(action){const {displayX,displayY,...canonical}=action;perform(canonical);return;}
    if(u){selectUnit(u);render();announce(`${unitDef(u).name} selected. ${u.hp} health. ${u.side==='player'||localGame()?'Choose a blue square or red target.':'Enemy troop.'}`);}
    else if(selectedId&&!paused)toast(mode==='ability'?'Choose a highlighted skill target.':'Choose a blue move square or a red attack target.');
  }
});
document.addEventListener('change',event=>{if(event.target.id==='opponent'){opponent=event.target.value;render();}if(event.target.id==='difficulty')difficulty=event.target.value;if(event.target.id==='map')map=event.target.value;});
document.addEventListener('change',event=>{if(event.target.id==='battle-mode')battleMode=event.target.value;if(event.target.id==='board-size'){boardSize=event.target.value;render();}if(event.target.id==='terrain')terrain=event.target.value;if(event.target.id==='starting-money'){startingMoney=Number(event.target.value);render();}});
document.addEventListener('change',event=>{if(event.target.id==='opponent-mode'){opponentMode=event.target.value;render();}});
$('#sound').addEventListener('click',()=>{sound=!sound;$('#sound').textContent=sound?'Sound on':'Sound off';$('#sound').setAttribute('aria-pressed',sound);$('#sound').setAttribute('aria-label',`${sound?'Disable':'Enable'} sound`);if(sound)tone('capture');});
document.addEventListener('keydown',event=>{
  if(scene!=='battle'||event.repeat||event.ctrlKey||event.metaKey||event.altKey||document.querySelector('dialog[open]')||['INPUT','SELECT','TEXTAREA'].includes(event.target.tagName))return;
  if(event.key.startsWith('Arrow')&&event.target.dataset.cell){const [x,y]=event.target.dataset.cell.split(',').map(Number),[dx,dy]=({ArrowLeft:[-1,0],ArrowRight:[1,0],ArrowUp:[0,-1],ArrowDown:[0,1]})[event.key]||[0,0];event.preventDefault();$(`[data-cell="${Math.max(0,Math.min(game.width-1,x+dx))},${Math.max(0,Math.min(game.height-1,y+dy))}"]`)?.focus({preventScroll:true});return;}
  if(event.code==='Space'){event.preventDefault();if(!game.winner){resetInput();paused=!paused;render();announce(paused?'Battle paused.':'Battle resumed.');}return;}
  if(event.key==='Escape'){if(localGame())seatSelections[activeSeat]=null;selectedId=null;setMode('auto');render();return;}
  if(game.winner)return;
  const modes={'1':'move','2':'attack','3':'ability'};
  if(modes[event.key]){event.preventDefault();chooseMode(modes[event.key],'player');}
  if(event.key==='4'){event.preventDefault();chooseMode('ability','player',1);}
  if(event.key==='5'){event.preventDefault();chooseMode('ability','player',2);}
  if(event.key.toLowerCase()==='g'){event.preventDefault();activeSeat='player';const u=current();if(u?.side==='player')perform({type:'guard',unitId:u.id,x:u.x,y:u.y});}
  if(localGame()){
    const p2modes={q:'move',w:'attack',e:'ability'},key=event.key.toLowerCase();
    if(p2modes[key]){event.preventDefault();chooseMode(p2modes[key],'ai');}
    if(key==='r'){event.preventDefault();chooseMode('ability','ai',1);}
    if(key==='f'){event.preventDefault();chooseMode('ability','ai',2);}
    if(key==='t'){event.preventDefault();activeSeat='ai';const u=current('ai');if(u)perform({type:'guard',unitId:u.id,x:u.x,y:u.y});}
  }
});
function clearGroundPreview(){
  previewCellKey='';document.querySelectorAll('.ground-preview').forEach(el=>{el.classList.remove('ground-preview','preview-attack','preview-support','preview-heal','preview-move','preview-center');});
}
function previewGroundAt(cell,gesture=null){
  if(scene!=='battle'||!cell||game.winner)return;
  const side=gesture?.side||activeSeat,u=gesture?game.units.find(unit=>unit.id===gesture.unitId&&unit.hp>0):current(side);
  const key=`${u?.id}:${side}:${gesture?.mode??commandMode(side)}:${gesture?.skillIndex??skillIndex(side)}:${cell.dataset.cell}`;if(key===previewCellKey)return;
  clearGroundPreview();previewCellKey=key;
  if(!u)return;
  const [x,y]=cell.dataset.cell.split(',').map(Number),action=targetActions(side,gesture).find(a=>(a.displayX??a.x)===x&&(a.displayY??a.y)===y);
  if(!action)return;
  const cells=groundPreviewCells(game,u,action,unitDef),color=colorFor(action,u);
  for(const point of cells){const tile=$(`[data-cell="${point.x},${point.y}"]`);tile?.classList.add('ground-preview',`preview-${color}`);if(point.x===action.x&&point.y===action.y)tile?.classList.add('preview-center');}
}
document.addEventListener('pointerover',event=>{const cell=event.target.closest?.('.tile[data-cell]');if(cell)previewGroundAt(cell);});
document.addEventListener('focusin',event=>{const cell=event.target.closest?.('.tile[data-cell]');if(cell)previewGroundAt(cell);else clearGroundPreview();});
document.addEventListener('pointerout',event=>{if(event.target.closest?.('.board')&&!event.relatedTarget?.closest?.('.board'))clearGroundPreview();});
document.addEventListener('pointerdown',event=>{const cell=event.target.closest?.('.tile[data-cell]');if(cell)previewGroundAt(cell);});
function resetDeploymentPointers(){
  for(const [pointerId,p] of deploymentPointers){p.ghost?.remove();if($('#app')?.hasPointerCapture(pointerId))$('#app').releasePointerCapture(pointerId);}
  deploymentPointers.clear();document.querySelectorAll('.deployment-drag-over').forEach(el=>{el.classList.remove('deployment-drag-over');delete el.dataset.deployPointer;});
}
document.addEventListener('pointerdown',event=>{
  const cell=event.target.closest?.('.deployment-cell.is-occupied[data-index]');
  if(!cell||scene!=='setup'||setupStep!=='deploy'||event.button!==0)return;
  const side=cell.dataset.side;if([...deploymentPointers.values()].some(p=>p.side===side))return;
  const sprite=cell.querySelector('.sprite'),rect=cell.getBoundingClientRect();
  deploymentPointers.set(event.pointerId,{side,index:Number(cell.dataset.index),x:event.clientX,y:event.clientY,width:rect.width,height:rect.height,sprite:sprite?.cloneNode(true),dragging:false,ghost:null});
});
document.addEventListener('pointermove',event=>{
  const p=deploymentPointers.get(event.pointerId);if(!p)return;
  if(!p.dragging&&Math.hypot(event.clientX-p.x,event.clientY-p.y)<8)return;
  if(!p.dragging){
    p.dragging=true;deploymentSide=p.side;applyDraftAction(draftFor(p.side),{type:'select',index:p.index});render();$('#app').setPointerCapture(event.pointerId);
    p.ghost=document.createElement('div');p.ghost.className='drag-ghost';p.ghost.style.width=`${p.width}px`;p.ghost.style.height=`${p.height}px`;if(p.sprite)p.ghost.append(p.sprite);document.body.append(p.ghost);
  }
  p.ghost.style.left=`${event.clientX}px`;p.ghost.style.top=`${event.clientY}px`;
  document.querySelectorAll(`.deployment-drag-over[data-deploy-pointer="${event.pointerId}"]`).forEach(el=>{el.classList.remove('deployment-drag-over');delete el.dataset.deployPointer;});
  const target=document.elementFromPoint(event.clientX,event.clientY)?.closest('.deployment-cell[data-draft-action="place"]');
  if(target?.dataset.side===p.side){target.classList.add('deployment-drag-over');target.dataset.deployPointer=event.pointerId;}
  event.preventDefault();
},{passive:false});
function finishDeploymentPointer(event,cancelled=false){
  const p=deploymentPointers.get(event.pointerId);if(!p)return;
  deploymentPointers.delete(event.pointerId);p.ghost?.remove();if($('#app').hasPointerCapture(event.pointerId))$('#app').releasePointerCapture(event.pointerId);
  document.querySelectorAll(`.deployment-drag-over[data-deploy-pointer="${event.pointerId}"]`).forEach(el=>{el.classList.remove('deployment-drag-over');delete el.dataset.deployPointer;});
  if(!p.dragging)return;
  event.preventDefault();consumedPointers.set(event.pointerId,performance.now()+500);setTimeout(()=>consumedPointers.delete(event.pointerId),550);
  if(cancelled||scene!=='setup'||setupStep!=='deploy')return;
  const target=document.elementFromPoint(event.clientX,event.clientY)?.closest('.deployment-cell[data-draft-action="place"]');
  if(target?.dataset.side!==p.side){announce('Drop a troop in its own two home rows.');return;}
  const draft=draftFor(p.side);applyDraftAction(draft,{type:'select',index:p.index});const result=applyDraftAction(draft,{type:'place',x:target.dataset.x,y:target.dataset.y});
  deploymentSide=p.side;if(result.ok){render();if(result.message)announce(result.message);}else toast(result.error);
}
document.addEventListener('pointerup',event=>finishDeploymentPointer(event),{passive:false});
document.addEventListener('pointercancel',event=>finishDeploymentPointer(event,true),{passive:false});
document.addEventListener('visibilitychange',()=>{if(document.hidden)resetDeploymentPointers();});
document.addEventListener('pointerdown',event=>{
  const tile=event.target.closest?.('.tile[data-unit]');if(!tile||scene!=='battle'||event.button!==0||game.winner||paused||countdownRemainingMs)return;
  const u=game.units.find(v=>v.id===tile.dataset.unit&&v.hp>0);if(!u||(!localGame()&&u.side!=='player'))return;
  const selected=current(u.side)?.id===u.id;
  input.beginPointer(event.pointerId,{unitId:u.id,side:u.side,mode:selected?commandMode(u.side):'auto',skillIndex:selected?skillIndex(u.side):0,x:event.clientX,y:event.clientY});
  pointers.set(event.pointerId,{unitId:u.id,side:u.side});
});
document.addEventListener('pointermove',event=>{
  const gesture=input.movePointer(event.pointerId,{x:event.clientX,y:event.clientY}),p=pointers.get(event.pointerId);if(!gesture?.dragging||!p)return;
  if(!p.ghost){
    const u=game.units.find(v=>v.id===p.unitId&&v.hp>0);if(!u)return;
    if(current(p.side)?.id!==u.id)selectUnit(u);else activeSeat=p.side;
    render();$('#app').setPointerCapture(event.pointerId);
    const token=$(`[data-unit-token="${u.id}"]`),r=(token.querySelector?.('.upright .sprite')||token).getBoundingClientRect();
    p.ghost=document.createElement('div');p.ghost.className='drag-ghost';p.ghost.style.width=`${r.width}px`;p.ghost.style.height=`${r.height}px`;p.ghost.innerHTML=sprite(u.faction,u.role);document.body.append(p.ghost);
  }
  p.ghost.style.left=`${event.clientX}px`;p.ghost.style.top=`${event.clientY}px`;
  document.querySelectorAll(`.drag-over[data-drag-pointer="${event.pointerId}"]`).forEach(el=>{el.classList.remove('drag-over');delete el.dataset.dragPointer;});
  const cell=document.elementFromPoint(event.clientX,event.clientY)?.closest('[data-cell]');
  if(cell){p.previewCell=cell.dataset.cell;p.previewGesture=gesture;p.previewAt=performance.now();previewGroundAt(cell,gesture);}else{delete p.previewCell;delete p.previewGesture;clearGroundPreview();}
  if(cell){const [x,y]=cell.dataset.cell.split(',').map(Number);if(targetActions(p.side,gesture).some(a=>(a.displayX??a.x)===x&&(a.displayY??a.y)===y)){cell.classList.add('drag-over');cell.dataset.dragPointer=event.pointerId;}}
  event.preventDefault();
},{passive:false});
document.addEventListener('pointerup',event=>{
  const gesture=input.endPointer(event.pointerId),p=pointers.get(event.pointerId);pointers.delete(event.pointerId);p?.ghost?.remove();
  document.querySelectorAll(`.drag-over[data-drag-pointer="${event.pointerId}"]`).forEach(el=>{el.classList.remove('drag-over');delete el.dataset.dragPointer;});
  if(!gesture?.dragging)return;
  event.preventDefault();consumedPointers.set(event.pointerId,performance.now()+500);setTimeout(()=>consumedPointers.delete(event.pointerId),550);
  const cell=document.elementFromPoint(event.clientX,event.clientY)?.closest('[data-cell]');if(!cell)return;
  const [x,y]=cell.dataset.cell.split(',').map(Number);
  const action=targetActions(gesture.side,gesture).find(a=>(a.displayX??a.x)===x&&(a.displayY??a.y)===y);
  if(action){const {displayX,displayY,...canonical}=action;perform(canonical);}
},{passive:false});
document.addEventListener('pointercancel',event=>{input.cancelPointer(event.pointerId);pointers.get(event.pointerId)?.ghost?.remove();pointers.delete(event.pointerId);document.querySelectorAll(`.drag-over[data-drag-pointer="${event.pointerId}"]`).forEach(el=>el.classList.remove('drag-over'));});
document.addEventListener('lostpointercapture',event=>{if(event.target!==$('#app'))return;finishDeploymentPointer(event,true);input.cancelPointer(event.pointerId);pointers.get(event.pointerId)?.ghost?.remove();pointers.delete(event.pointerId);document.querySelectorAll(`.drag-over[data-drag-pointer="${event.pointerId}"]`).forEach(el=>{el.classList.remove('drag-over');delete el.dataset.dragPointer;});});
document.addEventListener('visibilitychange',()=>{if(document.hidden&&game&&scene==='battle'){resetInput();paused=true;persist();render();}});
window.addEventListener('pagehide',persist);
function frame(ms){
  const elapsedMs=lastFrame?Math.min(1000,ms-lastFrame):0,dt=elapsedMs/1000;lastFrame=ms;
  if(scene==='battle'&&game&&!paused&&!game.winner&&!document.hidden&&!document.querySelector('dialog[open]')){
    if(countdownRemainingMs){
      countdownRemainingMs=Math.max(0,countdownRemainingMs-elapsedMs);
      const count=Math.ceil(countdownRemainingMs/1000),countEl=$('.battle-countdown span');
      if(count>0){if(count!==countdownNumber){countdownNumber=count;if(countEl)countEl.textContent=count;announce(`Get ready. ${count}`);}requestAnimationFrame(frame);return;}
      countdownRemainingMs=0;countdownNumber=0;if(countEl){countEl.textContent='GO!';countEl.parentElement.classList.add('countdown-go');const overlay=countEl.parentElement;setTimeout(()=>overlay.remove(),450);}announce('Go! Capture the rift.');
    }
    accumulated+=dt;
    if(accumulated>=.05){
      const events=[],pendingBefore=JSON.stringify(input.pending());
      while(accumulated>=.05&&!game.winner){events.push(...advance(game,.05));for(const action of input.drain(game)){const result=executeOrder(action);if(result.ok)events.push(...result.events);}accumulated-=.05;}
      if(events.length)deferredEvents.push(...events);
      if(deferredEvents.length||readySignature()!==lastReadySignature||pendingBefore!==JSON.stringify(input.pending())){if(!current()){if(localGame())seatSelections[activeSeat]=null;selectedId=null;}render();showEvents(deferredEvents);if(deferredEvents.length)persist();deferredEvents=[];}
      updateTimers();
    }
  }
  requestAnimationFrame(frame);
}
render();requestAnimationFrame(frame);
