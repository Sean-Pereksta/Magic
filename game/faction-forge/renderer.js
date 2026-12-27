import {NEW_PORTRAITS,painting} from './painting.js';
import {animationDefinition,frameRectangle,drawSpriteFrame} from "./assets.js";
import {createBattleEffects,UNIT_EFFECTS} from "./effects.js";
import {evolutionFor} from "./evolutions.js";

/** Battle evolution changes artwork, independently of permanent Forge statistics. */
export function unitArtTier(unit){return Math.max(1,Math.min(3,Math.max(Number(unit.forgeTier)||1,Number(unit.battleRank||unit.lvl)||1)));}

/** Visual interpolation never changes logical coordinates or creates network writes. */
export class MotionTrack {
  constructor(x,y,time=0){this.x=x;this.y=y;this.fromX=x;this.fromY=y;this.targetX=x;this.targetY=y;this.startedAt=time;this.duration=320;this.facing=1;}
  sample(time){
    const t=Math.max(0,Math.min(1,(time-this.startedAt)/Math.max(1,this.duration)));
    const ease=t*t*(3-2*t);
    this.x=this.fromX+(this.targetX-this.fromX)*ease;this.y=this.fromY+(this.targetY-this.fromY)*ease;
    return {x:this.x,y:this.y,moving:t<1&&(this.fromX!==this.targetX||this.fromY!==this.targetY),facing:this.facing};
  }
  move(x,y,time,duration=320){
    if(x===this.targetX && y===this.targetY)return;
    this.sample(time);this.fromX=this.x;this.fromY=this.y;this.targetX=x;this.targetY=y;this.startedAt=time;this.duration=Math.min(500,Math.max(100,duration));
    if(Math.abs(x-this.x)>.001)this.facing=x>this.x?1:-1;
  }
  snap(x,y,time){
    this.x=this.fromX=this.targetX=x;this.y=this.fromY=this.targetY=y;this.startedAt=time;
  }
}

// Both boards and attached effects use one transit clock. Only the endpoints
// are ever visible, even when a frame skips the entire underground interval.
const DESCEND=100,EMERGE=150,SURFACE=280;
export function burrowPose(reaction,time,reducedMotion){
  if(!(reaction?.burrowUntil>time))return null;
  const elapsed=Math.max(0,time-reaction.burrowStart);
  const arriving=reducedMotion||elapsed>=EMERGE;
  const t=reducedMotion?0:arriving?(SURFACE-elapsed)/(SURFACE-EMERGE):Math.min(1,elapsed/DESCEND);
  return {
    x:arriving?reaction.burrowToX:reaction.burrowFromX,
    y:arriving?reaction.burrowToY:reaction.burrowFromY,
    hidden:!arriving&&elapsed>=DESCEND,depth:t*t*(3-2*t)
  };
}

export function animationFrame(spec,state,elapsed){
  const definition=animationDefinition(spec,state),frames=definition.frames;
  const progress=Math.max(0,elapsed)/Math.max(1,definition.duration);
  const index=definition.loop ? Math.floor(progress*frames.length)%frames.length : Math.min(frames.length-1,Math.floor(progress*frames.length));
  return frames[index];
}

export function resolveAnimation(unit,time,moving=false){
  if(unit.removing || unit.hp<=0)return "death";
  if(unit.actionClass==="casting" || unit.animType==="cast" && unit.animUntil>time)return "cast";
  if(unit.actionClass==="attacking" || unit.animType==="attack" && unit.animUntil>time)return "attack";
  if(unit.hitUntil>time)return "hit";
  return moving ? "move" : "idle";
}

export function unitEffectLabels(unit,time=Date.now()){
  const labels=[];
  if((unit.comboShield||0)>0&&(unit.comboShieldUntil||0)>time||(unit.startShield||0)>0&&(unit.startShieldUntil||0)>time)labels.push('Shielded');
  if((unit.statusPoisonUntil||0)>time)labels.push('Poisoned');
  if((unit.statusAcidUntil||0)>time)labels.push('Corroded');
  if((unit.bindUntil||0)>time)labels.push('Bound');
  if(Math.max(unit.statusShockUntil||0,unit.shockUntil||0)>time)labels.push('Shocked');
  if((unit.woundUntil||0)>time)labels.push('Wounded');
  if(Math.max(unit.suppressedUntil||0,unit.suppressUntil||0,unit.slowUntil||0)>time)labels.push('Slowed');
  return labels;
}

export function createBattleRenderer({layer,viewport,assets,cell=64,gap=4,now=()=>performance.now(),troops={},fallbackPath=()=>"",reducedMotion=globalThis.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches || false,...effectOptions}={}){
  const records=new Map(),reactions=new Map();let running=0;
  const clock=now;
  let table=null,loading=false,unavailable=false,classic=false,disposed=false,field=null,themeName;
  function fallback(error){
    unavailable=true;
    table?.dispose();table=null;
    console.warn("Faction Forge is using the classic board.",error);
  }
  // Optional graphics must never gate sign-in, a choice, or a match tick.
  function prepare(){
    if(!viewport||table||classic||disposed||unavailable||loading)return;
    loading=true;
    import('./tabletop.js').then(({createTabletop})=>{
      if(!disposed&&!classic)table=createTabletop(viewport,troops,cell,gap,fallback);
    }).catch(fallback).finally(()=>{loading=false;});
  }
  function configure(settings={}){
    if('board' in settings)classic=settings.board==='classic';
    if(classic)table?.hide();else prepare();
    return effects.configure(settings);
  }
  const effects=createBattleEffects({layer,cell,gap,now,reducedMotion,...effectOptions,artTierFor:id=>records.get(id)?.tier,sizeFor:id=>records.get(id)?.unit.size||troops[records.get(id)?.unit.type]?.size||1,positionFor:id=>{const entry=records.get(id);return entry?.burrow||(entry?.node?entry.motion.sample(clock()):entry?.unit);},artFor:id=>{const entry=records.get(id);return entry?.sheet?{...entry.sheet,frame:animationFrame(entry.sheet.spec,entry.state,clock()-entry.stateAt),flip:entry.motion.facing<0}:null;}});
  function record(unit,time){
    let entry=records.get(unit.id);
    if(!entry){entry={id:unit.id,type:unit.type,tier:unitArtTier(unit),unit:{...unit},motion:new MotionTrack(unit.x,unit.y,time),state:"idle",stateAt:time,frame:null,pending:false,loadAttempted:false,loadVersion:0,sheet:null,canvas:null,host:null,lastHp:unit.targetHp??unit.hp,lastActionUntil:unit.animUntil||0};entry.motion.facing=unit.p===1?-1:1;records.set(unit.id,entry);}
    return entry;
  }
  async function load(entry){
    if(entry.pending || entry.loadAttempted || !assets?.enabled())return;
    entry.pending=true;entry.loadAttempted=true;const key=entry.type,tier=entry.tier,version=entry.loadVersion;
    let sheet=null;
    for(let candidate=tier;candidate>=1&&!sheet;candidate--){try{sheet=await assets.unit(key,candidate);}catch{}}
    if(entry.loadVersion!==version)return;
    entry.pending=false;
    if(entry.type===key && entry.tier===tier){entry.sheet=sheet||entry.sheet;entry.frame=null;}
  }
  function positionBurrow(entry,reaction,time){
    const pose=burrowPose(reaction,time,effects.settings.reducedMotion);
    entry.burrow=pose;
    if(!pose)return;
    // The main game owns a visual MotionTrack. Standalone renderers own a
    // second one. Cancel a pending walk to the exit on either track.
    const motion=entry.unit.motion||entry.motion;
    if(motion.targetX===reaction.burrowToX&&motion.targetY===reaction.burrowToY&&
      (motion.fromX!==motion.targetX||motion.fromY!==motion.targetY)){
      motion.snap?.(motion.targetX,motion.targetY,time);
    }
  }
  function classicBurrow(entry,host){
    const pose=entry.burrow;
    if(!pose&&!entry.clipped)return;
    const node=entry.node||host.closest?.('.vu')||host;
    if(pose&&node!==host)node.style.transform=`translate(${pose.x*(cell+gap)}px,${pose.y*(cell+gap)}px)`;
    node.style.visibility=pose?.hidden?'hidden':'';
    host.style.translate=pose?.depth?`0 ${pose.depth*100}%`:'';
    host.style.clipPath=pose?.depth?`inset(-100% -100% ${pose.depth*100}% -100%)`:'';
    entry.clipped=!!pose;
  }
  function renderUnit(host,unit,time=clock(),options={}){
    if(!host)return false;
    const entry=record(unit,time);entry.unit={...unit};entry.host=host;
    const reaction=reactions.get(unit.id);
    if(reaction?.burrowStart!=null||entry.clipped){
      positionBurrow(entry,reaction,time);
      classicBurrow(entry,host);
    }
    const wallTime=Date.now(),labels=unitEffectLabels(unit,wallTime),evolution=unit.evolution&&evolutionFor(unit.type,unit.evolution);
    const bound=unit.bindUntil>wallTime,shocked=unit.statusShockUntil>wallTime||unit.shockUntil>wallTime;
    const effectStamp=JSON.stringify([unit.type,unit.battleRank||unit.lvl,evolution?.id,labels]);
    if(host._ffEffectStamp!==effectStamp&&host.ownerDocument){
      host._ffEffectStamp=effectStamp;
      // Put status light on the host so fallback illustrations keep it too.
      host.style.filter=bound?"drop-shadow(0 0 4px #e185ff)":shocked?"drop-shadow(0 0 4px #8cdcff)":"";
      let badge=host.querySelector('.ff-unit-upgrade');
      if(evolution&&(unit.battleRank||unit.lvl||1)>=2){
        if(!badge){badge=host.ownerDocument.createElement('span');badge.className='ff-unit-upgrade';host.appendChild(badge);Object.assign(badge.style,{position:'absolute',right:'-5px',top:'-7px',zIndex:'8',padding:'2px 4px',border:'1px solid #dfc270',borderRadius:'3px',background:'#111b27ec',color:'#ffe8a7',font:'700 8px system-ui',lineHeight:'11px',letterSpacing:'.03em',maxWidth:'80px',pointerEvents:'none'});}
        const short=evolution.signature==='burst'?(unit.type==='rifleman'?'BURST':unit.type==='roach'?'ACID ×2':'FOLLOW-UP'):evolution.signature.replaceAll('-',' ').toUpperCase().slice(0,18);
        badge.textContent=`${(unit.battleRank||unit.lvl)>=3?'III':'II'} · ${short}`;
        badge.title=`${evolution.name}: ${evolution.description}`;
      }else badge?.remove();
      host.setAttribute('aria-label',[troops[unit.type]?.name||unit.type,evolution?.name,...labels].filter(Boolean).join(' · '));
    }
    host.classList.toggle("ff-illusion",!!unit.illusion);host.classList.toggle("ff-marked",(unit.markedUntil||0)>Date.now());
    host.classList.toggle("ff-bound",bound);host.classList.toggle("ff-shocked",shocked&&!bound);
    host.classList.toggle("ff-suppressed",(unit.suppressedUntil||unit.suppressUntil||0)>Date.now());
    if(entry.type!==unit.type || entry.tier!==unitArtTier(unit)){const previousSheet=entry.type===unit.type?entry.sheet:null;entry.type=unit.type;entry.tier=unitArtTier(unit);entry.sheet=previousSheet;entry.frame=null;entry.pending=false;entry.loadAttempted=false;entry.loadVersion++;}
    const waitingForImpact=time<effects.impactDeadline(unit.id),currentHp=unit.targetHp??unit.hp;
    if(!waitingForImpact){if(currentHp<entry.lastHp)entry.hitUntil=Date.now()+200;entry.lastHp=currentHp;}
    entry.moving=options.moving;
    if(!assets?.enabled())return false;
    if(table?.visible&&!classic)return true;
    if(!entry.loadAttempted)load(entry);
    if(!entry.sheet)return false;
    let art=host.querySelector(".troop-art");
    if(!art){art=host.ownerDocument.createElement("div");art.className="troop-art";host.appendChild(art);}
    if(!entry.canvas || !art.contains(entry.canvas)){
      art.replaceChildren();entry.canvas=host.ownerDocument.createElement("canvas");entry.canvas.className="ff-unit-sprite";entry.canvas.setAttribute("aria-hidden","true");art.appendChild(entry.canvas);entry.frame=null;
    }
    host.classList.add("ff-sprite");
    const moving=options.moving ?? (Math.hypot((unit.targetX??unit.x)-unit.x,(unit.targetY??unit.y)-unit.y)>.03);
    const alivePresentation=waitingForImpact?{...unit,hp:Math.max(1,unit.hp),removing:false}:unit;
    let state=resolveAnimation({...alivePresentation,hitUntil:waitingForImpact?0:entry.hitUntil},Date.now(),moving);
    if(reaction && state!=="death"){
      if(reaction.attackStart>time&&!effects.settings.reducedMotion)state="idle";
      else if(reaction.castUntil>time)state="cast";else if(reaction.attackUntil>time)state="attack";
      else if(reaction.hitUntil>time&&!waitingForImpact)state="hit";
    }
    if(state!==entry.state || ["cast","attack"].includes(state) && (unit.animUntil||0)>entry.lastActionUntil){entry.state=state;entry.stateAt=time;entry.frame=null;}
    entry.lastActionUntil=unit.animUntil||0;
    const frame=animationFrame(entry.sheet.spec,state,effects.settings.reducedMotion && ["idle","move"].includes(state)?0:time-entry.stateAt);
    const facing=options.facing || entry.motion.facing || (unit.p===1?-1:1), stamp=JSON.stringify(frame)+"/"+facing;
    const pulse=reaction?.swellingUntil>time&&!effects.settings.reducedMotion?1+Math.sin((time-(reaction.swellingUntil-180))/180*Math.PI)*.12:1;
    const hit=!waitingForImpact&&entry.hitUntil>Date.now(),flash=effects.settings.screenFlash&&hit;
    entry.canvas.style.filter=flash?"brightness(1.22)":"";
    entry.canvas.style.transform=`translate(${-100*(entry.sheet.spec.pivot?.[0]??.5)}%, ${-100*(entry.sheet.spec.pivot?.[1]??.9375)}%) scale(${pulse})`;
    if(stamp===entry.frame)return true;
    const rect=frameRectangle(entry.sheet.spec,frame,entry.sheet.image),canvas=entry.canvas;
    canvas.width=rect.width;canvas.height=rect.height;
    const context=canvas.getContext("2d",{alpha:true});if(!context)return false;
    context.clearRect(0,0,rect.width,rect.height);context.imageSmoothingEnabled=false;
    drawSpriteFrame(context,entry.sheet.image,rect,{flip:facing<0});
    canvas.style.width=`${(entry.sheet.spec.displayScale || 1.35)*100}%`;canvas.style.height="auto";
    entry.frame=stamp;return true;
  }
  function sync(battle,time=clock()){
    const live=new Set();
    for(const unit of battle?.units || []){
      live.add(unit.id);const entry=record(unit,time);
      entry.motion.move(unit.x,unit.y,time,battle.tickMs || 340);entry.unit={...unit};entry.removingAt=null;
      if(!entry.host && layer){
        const node=layer.ownerDocument.createElement("div");node.className="ff-visual-unit";node.dataset.unitId=String(unit.id);node.innerHTML='<div class="unit"><div class="troop-art"></div></div><div class="hp"><i></i></div>';layer.appendChild(node);entry.node=node;entry.host=node.querySelector(".unit");
        const art=entry.host.querySelector(".troop-art"),path=fallbackPath(unit.type);if(NEW_PORTRAITS.includes(unit.type)){art.innerHTML=painting(unit.type);}else if(path){const img=layer.ownerDocument.createElement("img");img.className="troop-image";img.src=path;img.alt=troops[unit.type]?.name||unit.type;art.appendChild(img);}else art.textContent=troops[unit.type]?.emoji||"◆";
      }
    }
    for(const entry of records.values())if(!live.has(entry.id) && !entry.removingAt){entry.removingAt=time;entry.unit.removing=true;}
  }
  function step(time){
    for(const [id,reaction] of reactions){
      const entry=records.get(id);
      if(entry&&reaction.burrowStart!=null)positionBurrow(entry,reaction,time);
    }
    effects.step(time,!table?.visible||classic);
    if(field&&table&&!classic){
      try{table.draw(field,themeName,records,reactions,effects,time);}
      catch(error){fallback(error);}
    }
    field=null;
    for(const [id,reaction] of reactions)if(time>Math.max(reaction.attackUntil||0,reaction.castUntil||0,reaction.hitUntil||0,reaction.swellingUntil||0,reaction.burrowUntil||0)+1000)reactions.delete(id);
    for(const [id,entry] of records){
      // Existing game nodes already receive renderUnit from their visual loop.
      // Only nodes owned by this renderer are advanced a second time here.
      if(!entry.node)continue;
      const visual=entry.motion.sample(time),unit=entry.unit,size=unit.size===2||troops[unit.type]?.size===2?2:1;
      if(entry.node){entry.node.style.transform=`translate(${visual.x*(cell+gap)}px,${visual.y*(cell+gap)}px)`;entry.node.style.width=entry.node.style.height=`${size*cell+(size-1)*gap}px`;const hp=entry.node.querySelector(".hp i");hp.style.width=`${Math.max(0,100*(unit.hp||0)/Math.max(1,unit.maxhp||unit.hp||1))}%`;}
      renderUnit(entry.host,unit,time,{moving:visual.moving,facing:visual.facing});
      if(entry.removingAt && time>effects.impactDeadline(id)&&time-entry.removingAt>deathDuration(unit.type,unit.forgeTier)){entry.node?.remove();records.delete(id);}
    }
  }
  function start(){if(running)return;const loop=t=>{step(t);running=requestAnimationFrame(loop);};running=requestAnimationFrame(loop);}
  function event(ev){
    const handled=effects.event(ev);if(!handled||!ev)return handled;
    if(ev.kind==='ward-shot')return handled;
    const time=clock();
    if(ev.sourceId!=null){
      const reaction=reactions.get(ev.sourceId)||{};
      const dx=(ev.x2??ev.targetX)-(ev.x1??ev.x),dy=(ev.y2??ev.targetY)-(ev.y1??ev.y);
      if(Math.hypot(dx,dy)>.01){reaction.dx=dx;reaction.dy=dy;reaction.faceUntil=time+800;}
      if(ev.kind==='burrow'&&[ev.x,ev.y,ev.targetX,ev.targetY].every(Number.isFinite)){
        reaction.burrowStart=time;reaction.burrowUntil=time+SURFACE;
        reaction.burrowFromX=ev.x;reaction.burrowFromY=ev.y;
        reaction.burrowToX=ev.targetX;reaction.burrowToY=ev.targetY;
        const entry=records.get(ev.sourceId);
        if(entry)positionBurrow(entry,reaction,time);
      }
      else if(['attack','rocket','rail-shot','rail-overload','evolution-echo','precision-hit'].includes(ev.kind)){
        reaction.attackStart=!effects.settings.reducedMotion&&reaction.burrowUntil>time
          ?Math.max(time,reaction.burrowStart+EMERGE):time;
        reaction.attackUntil=reaction.attackStart+480;reaction.castUntil=0;
        if(ev.unitType==='blood')reaction.swellingUntil=time+180;
      }
      else if(!['death','hit','rail-impact','ward-break','rocket-explosion','shockwave','shield-hit'].includes(ev.kind)){reaction.castUntil=time+500;}
      reactions.set(ev.sourceId,reaction);
    }
    if(ev.kind==='hit'&&ev.targetId!=null){const reaction=reactions.get(ev.targetId)||{};reaction.hitUntil=Math.max(time,effects.impactDeadline(ev.targetId))+220;reactions.set(ev.targetId,reaction);}
    return handled;
  }
  function deathDuration(key,tier=1){const entries=[...records.values()],entry=entries.find(e=>e.type===key&&e.tier===tier)||entries.find(e=>e.type===key);return entry?.sheet?animationDefinition(entry.sheet.spec,"death").duration:700;}
  async function paintTerrain(cells,viewport,theme="contested-forge"){
    themeName=theme;
    if(!assets?.enabled())return false;
    const [terrain,background]=await Promise.all([assets.asset("terrain",theme),assets.asset("backgrounds",theme)]);
    if(background && viewport){viewport.style.backgroundImage=`linear-gradient(#070c1590,#070c15a0),url("${background.url}")`;viewport.style.backgroundSize="cover";viewport.style.backgroundPosition="center";}
    if(!terrain || !cells)return !!background;
    const spec=terrain.spec,width=spec.frameWidth||128,height=spec.frameHeight||128,columns=spec.columns||Math.floor(terrain.image.width/width),rows=spec.rows||Math.floor(terrain.image.height/height),total=Math.max(1,columns*rows);
    for(let i=0;i<cells.children.length;i++){const node=cells.children[i],frame=(i*7+Math.floor(i/8)*3)%total,col=frame%columns,row=Math.floor(frame/columns);node.classList.add("ff-ground-cell");node.style.backgroundImage=`url("${terrain.url}")`;node.style.backgroundSize=`${columns*100}% ${rows*100}%`;node.style.backgroundPosition=`${columns>1?col/(columns-1)*100:0}% ${rows>1?row/(rows-1)*100:0}%`;}
    return true;
  }
  function paintFields(battle,time=Date.now()){
    field=battle;prepare();
    effects.syncFields(battle,time,clock());
  }
  function clear(){field=null;table?.hide();for(const entry of records.values())entry.node?.remove();records.clear();reactions.clear();effects.clear();}
  function destroy(){disposed=true;if(running)cancelAnimationFrame(running);running=0;clear();table?.dispose();table=null;effects.destroy();}
  return {renderUnit,sync,step,start,event,clear,destroy,deathDuration,paintTerrain,paintFields,configure,unlockAudio:effects.unlockAudio,impactDeadline:effects.impactDeadline,createMotionTrack:(x,y,time=clock())=>new MotionTrack(x,y,time),forget:id=>{records.delete(id);reactions.delete(id);},get projectiles(){return effects.projectiles;},get attachments(){return effects.attachments;},get quality(){return effects.quality;},get settings(){return effects.settings;},get stats(){return effects.stats;},get size(){return records.size;}};
}
