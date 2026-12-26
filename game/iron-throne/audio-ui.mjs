import { CampaignAudio, orderCue } from './campaign-audio.mjs';

export function installCampaignAudio(){
  const byId=id=>document.getElementById(id);
  const status=byId('music-status'),mute=byId('mute-game'),next=byId('next-track');
  const controls={music:byId('music-volume'),effects:byId('effects-volume')};
  let storage,positions;
  try{storage=window.localStorage;}catch{}
  const update=player=>{
    const {levels}=player;
    for(const [key,input] of Object.entries(controls)){
      input.value=levels[key];
      input.style.setProperty('--amount',levels[key]+'%');
      input.setAttribute('aria-valuetext',levels[key]+'%');
      byId(key+'-value').value=levels[key]+'%';
    }
    mute.setAttribute('aria-pressed',String(levels.muted));
    mute.textContent=levels.muted?'Unmute':'Mute all';
    next.disabled=levels.muted||!levels.music;
    status.textContent=player.caption;
  };
  const player=new CampaignAudio({storage,update});
  update(player);
  for(const [key,input] of Object.entries(controls)){
    input.addEventListener('input',()=>{
      player.set({[key]:input.valueAsNumber});
      player.unlock();
    });
  }
  controls.effects.onchange=()=>player.cue('choose');
  mute.onclick=()=>{player.set({muted:!player.levels.muted});player.unlock();};
  next.onclick=()=>player.next();
  const visible=()=>player.visible(!document.hidden);
  visible();
  document.addEventListener('visibilitychange',visible);
  window.addEventListener('pagehide',()=>player.visible(false));
  window.addEventListener('pageshow',visible);
  // Multiplayer can attach after the initiating gesture has already ended.
  // Retry only when the browser receives an actual player interaction.
  for(const event of ['pointerdown','keydown','click'])
    document.addEventListener(event,()=>player.unlock(),{capture:true,passive:true});

  function stop(){positions=null;player.stop();}
  return {
    start:()=>player.start(),stop,
    selected:()=>player.cue('choose'),
    accepted:(type,args)=>player.cue(orderCue(type,args)),
    board(view,owner){
      if(!player.active)return;
      if(view.outcome){stop();return;}
      // A standing route can advance on later turns without another click.
      // Observe only the player's own pieces, once per resolved turn.
      if(positions?.owner===owner&&positions.turn===view.turn)return;
      const previous=positions?.owner===owner&&positions.turn+1===view.turn?positions:null;
      positions={owner,turn:view.turn};
      let moved;
      for(const [group,clip] of [['fleets','oar'],['armies','march']]){
        const units=new Map();
        for(const u of view[group]||[])if(u.owner===owner){
          units.set(u.id,u.tile);
          const last=previous?.[group].get(u.id);
          if(last&&last!==u.tile)moved??=clip;
        }
        positions[group]=units;
      }
      if(moved)player.cue(moved);
    }
  };
}
