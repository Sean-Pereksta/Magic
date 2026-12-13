import {STYLES,PRESETS,GAME_ALERTS,PLAYER_ALERTS} from './announcer.mjs';
import {PLAY_TYPES} from './play-formatter.mjs';
import {settingsForGame} from './play-settings.mjs';

function element(tag,text,cls){
  const node=document.createElement(tag);
  if(text)node.textContent=text;
  if(cls)node.className=cls;
  return node;
}
function switches(labels,container,onchange){
  const grid=element('div',null,'alertGrid');
  for(const [value,title] of Object.entries(labels)){
    const label=element('label'),input=element('input');
    input.type='checkbox';input.value=value;
    label.append(input,title);grid.append(label);
  }
  grid.onchange=()=>onchange([...grid.querySelectorAll(':checked')].map(input=>input.value));
  container.append(grid);
  return values=>{for(const input of grid.querySelectorAll('input'))input.checked=values.includes(input.value);};
}
function range(id,title,min,max,step,unit,oninput){
  const label=element('label',null,'speechSlider'),input=element('input'),value=element('output');
  Object.assign(input,{id,type:'range',min,max,step});
  const update=v=>{input.value=v;value.textContent=unit==='%'?Math.round(v*100)+'%':Number(v).toFixed(2)+unit;};
  input.oninput=()=>{update(input.value);oninput(Number(input.value));};
  label.append(title,value,input);
  return {label,update};
}
export function gameRules(row,settings,id,save){
  const panel=element('details',null,'gameRules'),summary=element('summary','Customize alerts');
  const {alerts,playTypes,mode}=settingsForGame(settings,id);
  const override=settings.overrides[id];
  panel.append(summary);
  const edit=(key,values)=>{
    settings.overrides[id]??={alerts,playTypes};
    settings.overrides[id][key]=values;
    save();
  };
  if(!['scores','touchdowns','off'].includes(mode)){
    panel.append(element('p','Play types · none checked means all','settingHint'));
    switches(PLAY_TYPES,panel,values=>edit('playTypes',values))(playTypes);
  }
  panel.append(element('p','Extra alerts for this game','settingHint'));
  switches({...GAME_ALERTS,...PLAYER_ALERTS},panel,values=>edit('alerts',values))(alerts);
  const reset=element('button','Use default rules');
  reset.onclick=()=>{delete settings.overrides[id];delete settings.modeByGame[id];save(true);};
  panel.append(reset);
  if(override)summary.textContent='Custom alerts';
  if(mode!=='off')row.append(panel);
}
export function installAnnouncerControls({getSettings,getVoice,onPreset,onSave,onVoice,onMute}){
  const $=id=>document.getElementById(id);
  const preset=element('select'),label=element('label','How often should I speak?','announcerPreset'),hint=element('p',null,'settingHint');
  preset.id='announcementFrequency';
  for(const [id,[title]] of Object.entries(PRESETS))preset.add(new Option(title,id));
  preset.onchange=()=>onPreset(preset.value);
  label.append(preset);
  const mode=$('defaultPlayMode');
  mode.add(new Option('Alerts only, no play calls','scores'));
  $('listenFilterHeading').after(label,hint);
  const advanced=element('details',null,'alertChoices');
  advanced.append(element('summary','Game & player alerts'));
  const renderGame=switches(GAME_ALERTS,advanced,values=>setGroup(GAME_ALERTS,values));
  advanced.append(element('p','Selected players · Based on available play reports and updated box scores.','settingHint'));
  const renderPlayers=switches(PLAYER_ALERTS,advanced,values=>setGroup(PLAYER_ALERTS,values));
  function setGroup(group,values){
    const settings=getSettings();
    settings.alerts=[...settings.alerts.filter(value=>!(value in group)),...values];
    settings.preset='custom';onSave();
  }
  const apply=element('button','Apply defaults to all games','applyToAll');
  apply.onclick=()=>{
    const settings=getSettings();
    settings.overrides=Object.create(null);settings.modeByGame=Object.create(null);onSave(true);
    $('playByPlayStatus').textContent='All games now use your default rules.';
  };
  const playChoices=element('details',null,'alertChoices'),typeSummary=element('summary','Play types');
  $('playTypeChoices').after(playChoices,advanced,apply);
  playChoices.append(typeSummary,$('playTypeChoices'));
  const picker=element('details',null,'alertChoices');
  $('playerSelection').before(picker);
  picker.append(element('summary','Choose players for play calls'),$('playerSelection'));
  mode.addEventListener('change',()=>{
    if(mode.value==='players'){picker.open=true;playChoices.open=true;}
  });
  const voice=$('voiceOutputSettings');
  const style=$('voiceStyle'),description=element('p',null,'settingHint');
  style.replaceChildren(...Object.entries(STYLES).map(([id,[title]])=>new Option(title,id)));
  style.addEventListener('change',()=>{description.textContent=STYLES[style.value][1];});
  const tuning=element('div',null,'voiceSliders');
  const controls=[
    ['speed','Speaking speed',.65,1.5,.05,'×',1],
    ['pitch','Pitch · device voice',.6,1.4,.05,'×',1],
    ['energy','Excitement',0,1,.05,'%',.5],
    ['volume','Voice volume',0,1,.05,'%',1]
  ].map(([id,title,min,max,step,unit,fallback])=>{
    const slider=range('voice-'+id,title,min,max,step,unit,value=>{getVoice()[id]=value;onVoice();});
    tuning.append(slider.label);
    return ()=>slider.update(getVoice()[id]??fallback);
  });
  style.closest('.voiceRow').after(description,tuning);
  // Keep the main voice controls ahead of the optional model download.
  voice.querySelector('.playByPlayControls').prepend(style.closest('.voiceRow'),description,tuning);
  const engine=$('voiceEngine');
  const natural=[...voice.querySelectorAll('label[for="naturalVoice"],#naturalVoice,#loadNaturalVoice,#naturalVoiceStatus,#naturalVoiceStatus+p')];
  const showEngine=()=>{for(const el of natural)el.hidden=engine.value!=='natural';};
  engine.addEventListener('change',showEngine);
  const mixing=element('label','During announcements','announcerPreset');
  const mix=element('select');
  mix.id='radioMix';mix.add(new Option('Lower the radio','lower'));mix.add(new Option('Pause the radio','pause'));mix.add(new Option('Speak over the radio','over'));
  mixing.append(mix);
  const level=range('radioLevel','Maximum radio volume during speech',0,1,.01,'%',v=>{getSettings().radioLevel=v;onSave();});
  mix.onchange=()=>{const s=getSettings();s.radioMix=mix.value;s.duckRadio=mix.value!=='over';onSave();};
  const old=$('playByPlayDuckRadio').closest('label');old.hidden=true;old.after(mixing,level.label);
  const mute=element('button','Quiet for 15 min','voiceSnooze');
  mute.id='snoozeVoice';
  $('playByPlayEnabled').closest('label').after(mute);
  const shortcuts=element('div',null,'voiceShortcuts');
  const sections={voice,filters:$('playFilters'),players:$('playerSelection'),mix:mix.closest('details')};
  for(const [key,text] of [['filters','Alerts'],['players','Players'],['voice','Voice'],['mix','Radio']]){
    const shortcut=element('button',text);shortcut.onclick=()=>focus(key);shortcuts.append(shortcut);
  }
  $('playByPlayDialog').querySelector('.dialogTitle').after(shortcuts);
  function focus(section){
    if(section==='players')picker.open=true;
    const target=sections[section];
    if(!target)return;
    if(target.tagName==='DETAILS')target.open=true;
    target.scrollIntoView({block:'start'});
  }
  function render(muted){
    const s=getSettings(),v=getVoice();
    mute.textContent=muted?'Resume now':'Quiet for 15 min';mute.disabled=!muted&&!s.enabled;
    mute.onclick=()=>onMute(muted?0:15);
    preset.value=s.preset;hint.textContent=PRESETS[s.preset][1];
    renderGame(s.alerts);renderPlayers(s.alerts);
    description.textContent=STYLES[v.style][1];
    for(const update of controls)update();
    showEngine();mix.value=s.radioMix;level.update(s.radioLevel);level.label.hidden=s.radioMix!=='lower';
    playChoices.hidden=['scores','touchdowns'].includes(s.mode);
    typeSummary.textContent=s.playTypes.length?'Play types · '+s.playTypes.length+' selected':'Play types · All';
    advanced.querySelector('summary').textContent='Game & player alerts'+(s.alerts.length?' · '+s.alerts.length:'');
  }
  return {render,focus};
}
