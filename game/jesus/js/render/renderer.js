import { Vista, drawOverlook } from './vistas.js';
import { PALETTES } from './landmarks.js';
import { drawWaterDrop, drawPlatform, drawGateArt, drawSealArt, drawVehicle, drawVine, drawPool, drawSupports, dressSurface, drawUpdraft, drawWaterfall, drawPursuer, drawSpring } from './journey-terrain.js';
import { drawGift, drawHints, drawMiracles, drawPlayerLight } from './miracle-art.js';
import { drawGuardianArena, drawGuardianBody, drawGuardianAura, drawGuardianCurtain } from '../bosses/guardian-art.js';
import { VIEW } from '../config.js';
import { TRIAL_TYPES } from '../world/trial-hazards.js';
import { drawTrialHazard } from './trial-hazards.js';
import { drawFooting } from './footing.js';
import { paintedRunnerReady } from '../assets/painted.js';
import { drawRunner } from './runner-art.js';
import { drawFoe, drawCrown } from '../enemies/painted-foes.js';
import { drawEnemyAccent, enemyArt } from '../enemies/specialists.js';
import { telegraphShapes } from '../bosses/boss-attacks.js';
import { biomeKey, HAZARD_ART, DYNAMIC_HAZARD_ART, sampleFrame, namedFrame, AssetLoadError } from '../assets/asset-manager.js';
import { INTERIOR_TEXTURE_RECTS } from '../assets/terrain-textures.js';
import { ART_ALPHA_BOUNDS, PLATFORM_SURFACES } from '../assets/art-anchors.js';

const CELL=512, TILE=64, PLATFORM_CONTACT_INSET=8;
const EFFECT_ALIASES={'fx-impact':'fx-gold-impact','fx-enemy-death':'fx-damage-burst','hit-spark':'fx-gold-impact',jump:'fx-jump-dust',land:'fx-landing-dust',dash:'fx-dash-trail',pickup:'fx-pickup-collect',checkpoint:'fx-checkpoint-activation',hurt:'fx-damage-burst',attack:'fx-blessing-attack-arc'};
const PROJECTILE_ART={orb:'fx-radial-orb',fire:'fx-fire-meteor',shockwave:'fx-ground-shockwave',javelin:'projectile-javelin',light:'projectile-lightning',lightning:'projectile-lightning',debris:'projectile-stone',stone:'projectile-stone',tablet:'projectile-tablet',thorn:'projectile-thorn',sweep:'fx-boss-sweep-slam',judgment:'fx-holy-light-judgment',eruption:'fx-fire-eruption',attackZone:'fx-boss-sweep-slam'};
const PICKUP_ART={faith:'faith-light',light:'faith-light',coin:'faith-light',bread:'bread',fish:'fish',scroll:'scroll',relic:'sun-relic',sunRelic:'sun-relic',shield:'ability-shield',sandals:'ability-sandals',wings:'ability-wings',holyLight:'ability-holy-light',fireRain:'ability-fire-rain',chest:'secret-chest-closed',secret:'secret-chest-closed'};
const GATE_PALETTES={countryside:['#525d49','#a4ad87','#f5d68d'],desert:['#805d42','#c5a16b','#ffe2a0'],city:['#4c4847','#9f8b70','#e9c474'],mountains:['#46545d','#91a1aa','#c6edf5'],ruins:['#4b5650','#94a58b','#c7f0b1'],storm:['#333f55','#7c98b3','#c1deff'],hell:['#35252a','#865044','#ffb36c'],heaven:['#8897af','#e6edf5','#ffe7a0']};
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));
const mix=(a,b,t)=>a+(b-a)*t;
function position(e,alpha) {return {x:mix(e.prevX??e.previousX??e.x,e.x,alpha),y:mix(e.prevY??e.previousY??e.y,e.y,alpha)};}
function visible(e,v,pad=100) {return e.x+(e.w||180)>v.x-pad&&e.x<v.x+v.w+pad&&e.y+(e.h||180)>v.y-pad&&e.y<v.y+v.h+pad;}
function imageRect(ctx,image,r,x,y,w,h) {if(w>0&&h>0)ctx.drawImage(image,r.x,r.y,r.width,r.height,x,y,w,h);}
function content(frame) {const c=frame.tile?.drawContentRect||frame.contentBounds;return c?{x:frame.rect.x+c.x,y:frame.rect.y+c.y,width:c.width,height:c.height}:frame.rect;}
export function platformArtFrame(meta,p,time,moving=true) {
  let name;
  if(!moving)name=p.dead?(p.resetTimer>3.75?'breaking':p.resetTimer<.7?'reforming':'fallen'):p.shaking?(p.collapseTimer>.4?'warning':'cracking'):'stable';
  else name=p.hidden||p.retracting?'inactive-cue':p.motion==='timed'&&p.warning?'warning':p.warning?'activation':Math.abs(p.vx||p.vy||p.dx||p.dy||0)>.01?'travel':'idle';
  if(meta.kind==='bridge')name=({cracking:'sagging',breaking:'broken',fallen:'broken'})[name]||name;
  return namedFrame(meta,name)||sampleFrame(meta,time+(p.timeOffset||0),name)||meta.frames[0];
}
export function mechanismArtFrame(meta,h,time) {
  const period=h.period||5.8,cycle=((time+(h.timeOffset||0)+(h.phase||0))%period+period)%period,warn=h.warningDuration??1.2;
  let name=h.warning?(cycle<warn/2?'warning-a':'warning-b'):h.active?'active':cycle<warn+(h.activeDuration??1)+.6?'recovery':'idle-restored';
  if(h.type==='crusher'&&h.active)name='impact';
  if(h.type==='rotatingBeam'&&h.warning)name='warning';
  if(h.type==='retractSpikes')name=h.warning?'warning':h.active?(h.progress<1/6?'emerging':h.progress>5/6?'returning':'extended'):'retracted';
  // The gameplay gate is fully passable during its warning; a closed warning
  // drawing would conceal that safe interval. Amber telegraphs announce closure.
  if(h.type==='timedGate')name=h.active?'closed':'open';
  return namedFrame(meta,name)||meta.frames[0];
}
function hazardArtTime(meta,h,time) {
  if(h.active===false)return 0;
  if(['fallingRock','fireJet','flameJet','lightning'].includes(h.type)) {
    const period=h.period||3.6,cycle=((time+(h.timeOffset||0)+(h.phase||0))%period+period)%period;
    const progress=clamp(h.progress??(cycle-(h.warningDuration||.8))/(h.activeDuration||.65),0,.999);
    return progress*(meta.animations?.[meta.defaultAnimation]?.durationMs||600)/1000;
  }
  return time+(h.timeOffset||0)+(h.phase||0);
}
function colliderArtPlacement(frame,collider,x,y,w,h) {
  if(collider?.type==='circle') {
    const sx=w/(collider.radius*2),sy=h/(collider.radius*2);
    return {x:x+w/2-collider.x*sx,y:y+h/2-collider.y*sy,w:frame.rect.width*sx,h:frame.rect.height*sy};
  }
  const sx=w/(collider?.width||frame.rect.width),sy=h/(collider?.height||frame.rect.height);
  return {x:x-(collider?.x||0)*sx,y:y-(collider?.y||0)*sy,w:frame.rect.width*sx,h:frame.rect.height*sy};
}
export function groundedArtPlacement(meta,frame,centerX,groundY,frameSize,visualWidth=null,visualHeight=null) {
  const b=ART_ALPHA_BOUNDS[`${meta.id}:${frame.index}`]||frame.contentBounds||{x:0,y:0,width:frame.rect.width,height:frame.rect.height};
  const scale=frameSize/frame.rect.width,sx=visualWidth?visualWidth/b.width:scale,sy=visualHeight?visualHeight/b.height:sx;
  const pivot=frame.origin||meta.origin;
  return {source:{x:frame.rect.x+b.x,y:frame.rect.y+b.y,width:b.width,height:b.height},x:centerX+(b.x-pivot.x)*sx,y:groundY-b.height*sy,w:b.width*sx,h:b.height*sy};
}

export class Renderer {
  constructor(canvas,assets) {
    this.canvas=canvas;this.ctx=canvas.getContext('2d',{alpha:false});this.assets=assets;
    this.terrainCache=new Map();this.missingAssets=new Set();this.lastWorld=null;
    this.quality=1;this.drawnSprites=0;this.frameCost=0;this.ctx.imageSmoothingEnabled=true;
  }
  get error(){return this.missingAssets.size?new AssetLoadError([...this.missingAssets]):null;}
  clearCache(){this.terrainCache.clear();}
  _asset(id,required=true){const e=this.assets?.get(id);if(!e&&required)this.missingAssets.add(id);return e;}
  draw(game,alpha=1) {
    if(!game.world||!game.player||!this.assets)return;
    const started=performance.now(),ctx=this.ctx,world=game.world,time=world.time??game.time??0;
    alpha=clamp(alpha,0,1);this.missingAssets.clear();this.drawnSprites=0;
    const biome=biomeKey(world.biome||world.region),camera=game.camera||{x:0,y:0},cam=position(camera,alpha),view={x:cam.x,y:cam.y,w:VIEW.width,h:VIEW.height};
    // Power and next-region prefetch revisions do not invalidate the current
    // terrain tiles. Only the optional bridge sheet changes an existing tile.
    if(this.lastWorld!==world)this.transition=null;
    const bridge=this.assets.get('platform-unstable-bridge');
    if(this.lastWorld!==world||this.lastBridge!==bridge){
      this.clearCache();this.lastWorld=world;this.lastBridge=bridge;
    }
    ctx.setTransform(this.canvas.width/VIEW.width,0,0,this.canvas.height/VIEW.height,0,0);
    ctx.globalAlpha=1;ctx.globalCompositeOperation='source-over';ctx.clearRect(0,0,VIEW.width,VIEW.height);
    const menu=game.screen==='menu'||game.screen==='worlds'||game.screen==='info'&&game.infoReturn==='menu';
    this.reducedMotion=Boolean(game.settings?.reducedMotion);
    const forced={low:.45,medium:.7,high:1}[game.settings?.graphics];
    if(forced)this.quality=forced;
    const region=world.chapter??world.artChapter;
    this.chapter=menu?'countryside':Object.hasOwn(PALETTES,region)?region:null;
    const motion=this.reducedMotion?0:menu?started/1000:time;
    if(this.chapter){
      if(this.vista?.id!==this.chapter)this.vista=new Vista(this.chapter);
      const landscape=menu?{x:motion*6,y:0,w:view.w,h:view.h}:view;
      this.vista.draw(ctx,landscape,menu?{}:world,motion,this.quality,menu,
        (layer,opacity)=>this._background(menu?'countryside':biome,landscape,layer,opacity,!menu));
      if(!menu&&world.mode==='endless'&&!world.endingBoss&&Object.hasOwn(PALETTES,world.nextChapter)){
        const remaining=world.width-view.w-view.x;
        if(remaining<world.chunkWidth){
          // Keep only a flattened portrait of the next horizon during the last
          // section. This also works when device settings disable prefetch.
          if(!this.transition||this.transition.width!==view.w||this.transition.height!==view.h){
            const plate=document.createElement('canvas');plate.width=view.w;plate.height=view.h;
            const next=new Vista(world.nextChapter);
            next.draw(plate.getContext('2d'),{...view,x:0},{width:world.width},0,.7,false,()=>{});
            this.transition=plate;
          }
          const a=clamp(1-remaining/world.chunkWidth,0,1);
          ctx.save();ctx.globalAlpha=a*a*(3-2*a)*.86;ctx.drawImage(this.transition,0,0);ctx.restore();
        }
      }
      if(menu){
        drawOverlook(ctx,view.w,view.h,motion,actor=>this._sprite('player.jesus.idle',actor,motion));
        this.vista.weather(ctx,landscape,{},motion,this.quality,true);
        return {missingAssets:[...this.missingAssets],sprites:this.drawnSprites,quality:this.quality};
      }
    }else this._background(biome,cam);
    ctx.save();const shake=this.reducedMotion?0:camera.shake||0;ctx.translate(-cam.x+Math.sin(time*117)*shake*.4,-cam.y+Math.sin(time*93)*shake*.25);
    for(const e of world.props||[])if(e.kind==='chamberBackdrop'&&visible(e,view,100))this._chamber(e,biome,view,time);
    if(this.chapter)drawSupports(ctx,world,view);
    for(const v of world.vines||[])if(visible(v,view,25))drawVine(ctx,v,motion);
    for(const h of world.hazards||[])if(h.waterfall&&!h.dead&&visible(h,view,25))drawWaterfall(ctx,h,view,motion,this.quality);
    for(const h of world.hazards||[])if(h.swim&&!h.dead&&visible(h,view,25))drawPool(ctx,h,view,motion,game.player);
    this._terrain(world,biome,view);
    for(const e of world.scenery||[])if(visible(e,view,220))this._decoration(e,biome,motion,true);
    for(const p of world.platforms||[])if(p.kind==='gate'&&p.mandatory&&visible(p,view,100))this._gate(p,biome,view,time,world);
    for(const p of world.platforms||[])if(['collapsing','collapse'].includes(p.kind)&&visible(p,view))this._dynamicPlatform(p,biome,time,alpha);
    for(const p of world.movers||[])if(!p.dead&&visible(p,view))this._dynamicPlatform(p,biome,time,alpha,true);
    for(const e of world.props||[])if(e.kind!=='chamberBackdrop'&&!e.dead&&visible(e,view,180))this._decoration(e,biome,motion,false);
    for(const e of world.switches||[])if(visible(e,view,60))this._switch(e,time,world);
    if(world.bossArena)drawGuardianArena(ctx,game,time,view);
    drawMiracles(ctx,world,view,motion,this.quality,game.player.facing);
    drawFooting(ctx,world,game.player,position(game.player,alpha),alpha);
    for(const e of world.hazards||[])if(!e.dead&&!e.swim&&visible(e,view,180)){
      if(e.creature){drawPursuer(ctx,e,motion);continue;}
      if(e.waterfall)continue;
      this._hazard(e,time,alpha);
      if(e.updraft)drawUpdraft(ctx,e,view,motion);
    }
    this._checkpoints(game,view,time);this._telegraphs(game,view,time);this._navigation(game,view,time);
    for(const p of world.pickups||[])if(!p.collected&&visible(p,view,50))this._pickup(p,motion,world);
    drawHints(ctx,world,game.player,view,motion);
    for(const e of world.enemies||[])if(visible(e,view,560)&&(!e.dead||(e.fade??1)>0))this._enemy(e,time,alpha);
    const boss=game.bossController?.boss;if(boss&&visible(boss,view,300))this._boss(boss,time,alpha);
    for(const e of [...(world.enemyProjectiles||[]),...(world.bossHazards||[])])if(visible(e,view,160))this._projectile(e,time,alpha);
    this._player(game.player,time,alpha);this._effects(world.effects||[],view);this._exit(game,view);
    ctx.restore();
    if(!this.reducedMotion&&(!this.chapter||this.chapter===biome))this._weather(biome,cam,time,world.weather);
    if(this.chapter)this.vista.weather(ctx,view,world,motion,this.reducedMotion?.45:this.quality,false);
    if(world.bossArena)drawGuardianCurtain(ctx,game,time,view);
    if(game.debug)this.drawDebug(game);
    this.frameCost=this.frameCost*.94+(performance.now()-started)*.06;
    if(!forced){
      if(this.frameCost>13)this.quality=Math.max(.45,this.quality-.015);
      else if(this.frameCost<7)this.quality=Math.min(1,this.quality+.004);
    }
    return {missingAssets:[...this.missingAssets],sprites:this.drawnSprites,quality:this.quality};
  }
  _background(biome,camera,only=null,opacity=1,required=true) {
    for(const layer of only?[only]:['sky','far','near']) {
      const entry=this._asset(`${biome}-background-${layer}`,required);if(!entry)continue;
      const {image,meta}=entry,p=meta.parallax,h=layer==='sky'?VIEW.height:VIEW.height+80,scale=h/meta.height;
      // Translucent mirrored paintings meet at one edge. A wide overlap
      // composites the sky twice and creates a conspicuous vertical stripe.
      const width=meta.width*scale,step=width-(opacity<1&&p.alternateMirrorX?.5:(p.overlapPixels||0)*scale);
      const offset=camera.x*p.speed,first=Math.floor(offset/step)-1;
      const y=layer==='sky'?0:Math.max(VIEW.height-h,Math.max(VIEW.floorY+88,VIEW.height+48)-h-camera.y*p.speed);
      for(let i=first;i<first+4;i++) {
        const x=i*step-offset,mirror=p.alternateMirrorX&&Math.abs(i%2)===1;
        if(x>VIEW.width||x+width<0)continue;
        this.ctx.save();this.ctx.globalAlpha=opacity;this.ctx.translate(x+(mirror?width:0),y);this.ctx.scale(mirror?-1:1,1);
        imageRect(this.ctx,image,meta.frames[0].rect,0,0,width,h);this.ctx.restore();
      }
    }
  }
  _terrain(world,biome,view) {
    const platforms=(world.platforms||[]).filter(p=>!p.dead&&!p.open&&!(p.kind==='gate'&&p.mandatory)&&!['collapsing','collapse'].includes(p.kind));
    for(let gy=Math.floor((view.y-32)/CELL);gy<=Math.floor((view.y+view.h)/CELL);gy++)for(let gx=Math.floor(view.x/CELL);gx<=Math.floor((view.x+view.w)/CELL);gx++) {
      const x=gx*CELL,y=gy*CELL,parts=platforms.filter(p=>p.x+p.w>x-18&&p.x<x+CELL+18&&Math.max(p.y+(p.oneWay?100:p.h||64),p.supportBottom||0)>y-32&&p.y<y+CELL+(p.vehicle?200:100));
      if(!parts.length)continue;
      const key=`${biome}/${gx}/${gy}/${parts.map(p=>`${p.id}:${p.x}:${p.y}:${p.w}:${p.h}:${p.visualKind}:${p.supportBottom}:${p.supportStyle}`).join('|')}`;
      let cell=this.terrainCache.get(key);
      if(!cell) {
        const canvas=document.createElement('canvas');canvas.width=CELL;canvas.height=CELL;
        const local=canvas.getContext('2d');local.translate(-x,-y);const original=this.ctx;this.ctx=local;
        const bounds={x,y,w:CELL,h:CELL};
        for(const p of parts){
          local.save();
          if(p.secret)local.globalAlpha=.52;
          if(p.vehicle)drawVehicle(local,p,p,0);
          else if(!drawPlatform(local,p,this.chapter,bounds))this._staticPlatform(p,biome,bounds);
          dressSurface(local,p,this.chapter,bounds);
          local.restore();
        }
        this.ctx=original;cell={canvas,lastUsed:0};if(!this.missingAssets.size)this.terrainCache.set(key,cell);
      }
      cell.lastUsed=performance.now();this.ctx.drawImage(cell.canvas,x,y);
    }
    if(this.terrainCache.size>12) {
      const oldest=[...this.terrainCache.entries()].sort((a,b)=>a[1].lastUsed-b[1].lastUsed);
      for(let i=0;i<oldest.length-12;i++)this.terrainCache.delete(oldest[i][0]);
    }
  }
  _staticPlatform(p,biome,view) {
    const blocks=this._asset(`${biome}-blocks`),terrain=this._asset(`${biome}-terrain`);if(!blocks||!terrain)return;
    const ctx=this.ctx;
    if(p.kind==='slope') {
      const frame=namedFrame(terrain.meta,p.slopeDirection==='down'?'slope-down':'slope-up'),rise=p.rise||p.h,up=p.slopeDirection!=='down';
      ctx.save();ctx.beginPath();ctx.moveTo(p.x,p.y+(up?rise:0));ctx.lineTo(p.x+p.w,p.y+(up?0:rise));ctx.lineTo(p.x+p.w,p.y+p.h);ctx.lineTo(p.x,p.y+p.h);ctx.closePath();ctx.clip();
      this._fillTiles(blocks,p.x,p.y,p.w,p.h,view);if(frame)imageRect(ctx,terrain.image,content(frame),p.x,p.y,p.w,rise+1);ctx.restore();return;
    }
    if(p.artFrame&&namedFrame(terrain.meta,p.artFrame)) {imageRect(ctx,terrain.image,content(namedFrame(terrain.meta,p.artFrame)),p.x,p.y-5,p.w,p.h+5);return;}
    if(p.kind==='wall'||p.kind==='gate') {
      const a=namedFrame(blocks.meta,'wall-a'),b=namedFrame(blocks.meta,'wall-b');
      ctx.save();ctx.beginPath();ctx.rect(p.x,p.y,p.w,p.h);ctx.clip();
      for(let y=p.y;y<p.y+p.h;y+=TILE)imageRect(ctx,blocks.image,content(Math.floor(y/TILE)%2?a:b),p.x,y,p.w,TILE+1);
      ctx.restore();return;
    }
    if(p.oneWay) {this._oneWayPlatform(p,biome,terrain);return;}
    ctx.save();ctx.beginPath();ctx.rect(p.x,p.y-8,p.w,p.h+8);ctx.clip();
    this._fillTiles(blocks,p.x,p.y+56,p.w,Math.max(0,p.h-56),view);
    const a=namedFrame(blocks.meta,'top-middle-a'),b=namedFrame(blocks.meta,'top-middle-b'),start=Math.max(0,Math.floor((view.x-p.x)/TILE));
    for(let i=start;i*TILE<p.w&&p.x+i*TILE<view.x+view.w+TILE;i++)imageRect(ctx,blocks.image,content(i%3===1?b:a),p.x+i*TILE,p.y-8,TILE+1,64);
    ctx.restore();
  }
  _oneWayPlatform(p,biome,terrain) {
    if(p.visualKind==='bridge'&&this._upgradePlatform(p,biome,0,1,false,'platform-unstable-bridge'))return;
    const ctx=this.ctx,structures=this._asset(`${biome}-structures`);if(!structures)return;
    // Feet rest inside the illustrated top plane rather than on its rear edge.
    const top=p.y-PLATFORM_CONTACT_INSET;
    const type=p.visualKind||'ledge',bottom=Math.max(p.y+70,p.supportBottom||p.y+150);
    if(type==='bridge') {
      const frame=namedFrame(structures.meta,'bridge'),b=ART_ALPHA_BOUNDS[`${structures.meta.id}:${frame.index}`]||frame.contentBounds;
      const deck=PLATFORM_SURFACES[`${structures.meta.id}:${frame.index}`],crop={x:frame.rect.x+b.x,y:frame.rect.y+b.y,width:b.width,height:b.height};
      const sx=p.w/deck.spanWidth,x=p.x+(b.x-deck.spanX)*sx,w=b.width*sx;
      const deckHeight=Math.min(34,p.h+6),deckScale=deckHeight/Math.max(1,deck.bottomY-deck.y);
      // The support body sits behind the traversable deck. Its reduced contrast
      // identifies posts and braces as background, leaving the platform top clear.
      ctx.save();ctx.globalAlpha=.54;
      const above={x:crop.x,y:crop.y,width:crop.width,height:Math.max(0,deck.y-b.y)};
      imageRect(ctx,structures.image,above,x,top-above.height*sx,w,above.height*sx);
      const below={x:crop.x,y:frame.rect.y+deck.bottomY,width:crop.width,height:Math.max(0,b.y+b.height-deck.bottomY)};
      imageRect(ctx,structures.image,below,x,top+deckHeight,w,bottom-top-deckHeight);ctx.restore();
      const deckCrop={x:crop.x,y:frame.rect.y+deck.y,width:crop.width,height:Math.max(1,deck.bottomY-deck.y)};
      imageRect(ctx,structures.image,deckCrop,x,top,w,deckCrop.height*deckScale);
      return;
    }
    if(type==='supported') {
      ctx.save();ctx.globalAlpha=.4;
      const supportStyle=p.supportStyle||(biome==='city'||biome==='ruins'?'arch':biome==='mountains'||biome==='storm'?'rock':'posts');
      if(supportStyle==='arch') {
        const frame=namedFrame(structures.meta,'arch'),crop=content(frame);
        imageRect(ctx,structures.image,crop,p.x+8,p.y+6,p.w-16,bottom-p.y-6);
      } else if(supportStyle==='posts') {
        const frame=namedFrame(structures.meta,'bridge'),crop=content(frame),deck=PLATFORM_SURFACES[`${structures.meta.id}:${frame.index}`];
        const top=frame.rect.y+deck.bottomY,below={x:crop.x,y:top,width:crop.width,height:crop.y+crop.height-top};
        imageRect(ctx,structures.image,below,p.x+8,p.y+18,p.w-16,bottom-p.y-18);
      } else {
        const frame=namedFrame(terrain.meta,'spire'),crop=content(frame),width=Math.min(72,p.w*.4);
        imageRect(ctx,terrain.image,crop,p.x+(p.w-width)/2,p.y+15,width,bottom-p.y-15);
      }
      ctx.restore();
    }
    // Anchor the opaque stone deck, not the estimated collider or grass tips,
    // to the landing plane used by characters, pickups, and decorations.
    const frame=namedFrame(terrain.meta,'ledge'),key=`${terrain.meta.id}:${frame.index}`;
    const b=ART_ALPHA_BOUNDS[key]||frame.contentBounds,c=frame.collider;
    const crop={x:frame.rect.x+b.x,y:frame.rect.y+b.y,width:b.width,height:b.height};
    const surfaceY=PLATFORM_SURFACES[key]?.y??c.y;
    const sx=p.w/c.width,depth=type==='supported'?48:60,sy=depth/(b.y+b.height-surfaceY);
    imageRect(ctx,terrain.image,crop,p.x+(b.x-c.x)*sx,top+(b.y-surfaceY)*sy,b.width*sx,b.height*sy);
  }
  _fillTiles(entry,x,y,w,h,view) {
    const a=namedFrame(entry.meta,'fill-a'),b=namedFrame(entry.meta,'fill-b');if(!a||!b||h<=0)return;
    const sx=Math.max(0,Math.floor((view.x-x)/TILE)),sy=Math.max(0,Math.floor((view.y-y)/TILE));
    for(let row=sy;row*TILE<h&&y+row*TILE<view.y+view.h+TILE;row++)for(let col=sx;col*TILE<w&&x+col*TILE<view.x+view.w+TILE;col++) {
      const frame=(row*7+col*11)%5<2?a:b;
      const source=INTERIOR_TEXTURE_RECTS[`${entry.meta.id}:${frame.index}`]||content(frame),tw=Math.min(TILE+1,w-col*TILE),th=Math.min(TILE+1,h-row*TILE);
      imageRect(this.ctx,entry.image,{...source,width:source.width*tw/(TILE+1),height:source.height*th/(TILE+1)},x+col*TILE,y+row*TILE,tw,th);
    }
  }
  _chamber(room,biome,view,time) {
    const ctx=this.ctx,palette=GATE_PALETTES[biome]||GATE_PALETTES.ruins,cave=room.chamberStyle==='cave';
    ctx.save();ctx.beginPath();ctx.rect(room.x,room.y,room.w,room.h);ctx.clip();
    const shade=ctx.createLinearGradient(0,room.y,0,room.y+room.h);
    shade.addColorStop(0,cave?'rgba(10,19,28,.88)':'rgba(24,36,42,.52)');shade.addColorStop(1,cave?'rgba(17,28,32,.75)':'rgba(28,42,45,.12)');
    ctx.fillStyle=shade;ctx.fillRect(room.x,room.y,room.w,room.h);
    const blocks=this._asset(`${biome}-blocks`,false);
    if(blocks){ctx.globalAlpha=cave?.17:.11;this._fillTiles(blocks,room.x,room.y,room.w,room.h,view);ctx.globalAlpha=1;}
    // Large, low contrast arches and ledges establish depth behind the actual
    // collision shelves. Their subdued palette leaves landing edges readable.
    const start=Math.max(0,Math.floor((view.x-room.x)/240));
    ctx.lineWidth=14;ctx.strokeStyle=cave?'rgba(112,135,137,.14)':'rgba(191,203,173,.13)';
    for(let i=start;i*240<room.w&&room.x+i*240<view.x+view.w+240;i++){
      const x=room.x+i*240+24;
      ctx.beginPath();ctx.moveTo(x,room.y+room.h);ctx.lineTo(x,room.y+145);
      ctx.quadraticCurveTo(x+90,room.y+12,x+180,room.y+145);ctx.lineTo(x+180,room.y+room.h);ctx.stroke();
    }
    ctx.globalAlpha=cave?.12:.08;ctx.fillStyle=palette[2];
    for(let i=0;i<3;i++){
      const x=room.x+room.w*(i+.3)/3;
      ctx.beginPath();ctx.moveTo(x,room.y);ctx.lineTo(x+80,room.y);ctx.lineTo(x+230,room.y+room.h);ctx.lineTo(x-70,room.y+room.h);ctx.fill();
    }
    ctx.globalAlpha=.3;ctx.fillStyle=palette[2];
    for(let i=0;i<Math.round(8*this.quality);i++){
      const x=room.x+((i*193+Math.sin(time*.2+i)*22)%room.w),y=room.y+((i*127-time*5+room.h*2)%room.h);
      if(x>view.x&&x<view.x+view.w&&y>view.y&&y<view.y+view.h)ctx.fillRect(x,y,2,2);
    }
    ctx.restore();
  }
  _gate(gate,biome,view,time,world) {
    const ctx=this.ctx,palette=GATE_PALETTES[biome]||GATE_PALETTES.ruins;
    const progress=gate.open?1:clamp(gate.openProgress??gate.openingProgress??0,0,1),ease=progress*progress*(3-2*progress);
    const kind=gate.appearance||'slab',crumble=['boulder','rubble','cave'].includes(kind),iron=kind==='iron',seal=kind==='seal';
    const top=gate.frameTop??gate.y,bottom=gate.frameBottom??gate.y+gate.h;
    const y=Math.max(top,view.y-70),height=Math.max(0,Math.min(bottom,view.y+view.h+70)-y);
    if(!height)return;
    ctx.save();ctx.beginPath();ctx.rect(gate.x-45,y-30,gate.w+90,height+60);ctx.clip();
    if(!drawGateArt(ctx,gate,y,height,time,progress)){
      // The stone jambs stay after opening and visibly join the ceiling and floor.
      ctx.fillStyle=palette[0];ctx.fillRect(gate.x-15,y,15,height);ctx.fillRect(gate.x+gate.w,y,15,height);
      ctx.strokeStyle=palette[1];ctx.lineWidth=2;
      for(const x of [gate.x-13,gate.x+gate.w+12]){ctx.beginPath();ctx.moveTo(x,y);ctx.lineTo(x,y+height);ctx.stroke();}
      if(progress<1){
        ctx.save();ctx.beginPath();ctx.rect(gate.x,top,gate.w,bottom-top);ctx.clip();
        const shake=gate.opening?Math.sin(time*47)*(1-progress)*2:0;
        ctx.translate(shake,0);
        if(crumble){
          const step=kind==='cave'?96:kind==='rubble'?43:74,columns=kind==='rubble'?3:2,half=gate.w/columns/2;
          const first=Math.floor((y-top)/step),last=Math.ceil((y+height-top)/step);
          for(let row=first;row<last;row++)for(let col=0;col<columns;col++){
            const direction=col<(columns/2)?-1:1,phase=clamp((progress-(row%4)*.045)/.8,0,1);
            const x=gate.x+col*gate.w/columns+direction*phase*55,by=top+row*step+phase*phase*170;
            ctx.save();ctx.globalAlpha=1-phase;ctx.translate(x+half,by+step/2);ctx.rotate(direction*phase*.9);
            ctx.fillStyle=(row+col)%3?palette[0]:palette[1];ctx.strokeStyle='#263332';ctx.lineWidth=3;
            ctx.beginPath();ctx.moveTo(-half+2,-step*.35);ctx.lineTo(-5,-step/2);ctx.lineTo(half+3,-step*.28);ctx.lineTo(half-1,step*.36);ctx.lineTo(-3,step/2);ctx.lineTo(-half-3,step*.27);ctx.closePath();ctx.fill();ctx.stroke();
            ctx.strokeStyle=palette[1];ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(-half+6,-step*.24);ctx.lineTo(-3,-step*.36);ctx.lineTo(half-4,-step*.19);ctx.stroke();ctx.restore();
          }
        }else{
          const lift=ease*(bottom-top+40),segmentTop=Math.max(top,y+lift),segmentBottom=Math.min(bottom,y+height+lift),segmentHeight=Math.max(0,segmentBottom-segmentTop);
          ctx.translate(0,-lift);ctx.fillStyle=palette[0];ctx.fillRect(gate.x,segmentTop,gate.w,segmentHeight);
          const blocks=this._asset(`${biome}-blocks`,false);
          if(blocks&&!iron){ctx.globalAlpha=.75;this._fillTiles(blocks,gate.x,top,gate.w,bottom-top,{...view,y:view.y+lift});ctx.globalAlpha=1;}
          if(iron){
            ctx.fillStyle='#19232b';ctx.fillRect(gate.x,segmentTop,gate.w,segmentHeight);ctx.strokeStyle=palette[1];ctx.lineWidth=5;
            for(let x=gate.x+7;x<gate.x+gate.w;x+=13){ctx.beginPath();ctx.moveTo(x,segmentTop);ctx.lineTo(x,segmentBottom);ctx.stroke();}
          }
          ctx.strokeStyle=kind==='fortress'?'#302e2b':palette[1];ctx.lineWidth=kind==='fortress'?7:3;
          for(let by=Math.floor(segmentTop/64)*64;by<segmentBottom;by+=64){ctx.beginPath();ctx.moveTo(gate.x,by);ctx.lineTo(gate.x+gate.w,by);ctx.stroke();}
          if(kind==='fortress'){
            ctx.strokeStyle=palette[2];ctx.lineWidth=2;
            for(let by=Math.floor(segmentTop/64)*64;by<segmentBottom;by+=64)for(const x of [gate.x+9,gate.x+gate.w-9]){ctx.beginPath();ctx.arc(x,by,2,0,Math.PI*2);ctx.stroke();}
          }
          if(seal){ctx.globalAlpha=.22+.1*Math.sin(time*3);ctx.fillStyle=palette[2];ctx.fillRect(gate.x+8,segmentTop,gate.w-16,segmentHeight);ctx.globalAlpha=1;}
          if(kind==='temple'){
            ctx.strokeStyle=palette[2];ctx.lineWidth=2;
            for(let by=Math.floor(segmentTop/120)*120;by<segmentBottom;by+=120){ctx.beginPath();ctx.moveTo(gate.x+gate.w/2,by+14);ctx.lineTo(gate.x+gate.w-10,by+42);ctx.lineTo(gate.x+gate.w/2,by+70);ctx.lineTo(gate.x+10,by+42);ctx.closePath();ctx.stroke();}
          }
          if(kind==='slab'){
            ctx.strokeStyle='rgba(18,28,28,.7)';ctx.lineWidth=3;
            for(let by=Math.floor(segmentTop/190)*190;by<segmentBottom;by+=190){ctx.beginPath();ctx.moveTo(gate.x+4,by);ctx.lineTo(gate.x+gate.w*.7,by+30);ctx.lineTo(gate.x+gate.w*.5,by+55);ctx.stroke();}
          }
          ctx.strokeStyle=palette[2];ctx.lineWidth=2;ctx.strokeRect(gate.x+6,top+5,gate.w-12,bottom-top-10);
        }
        ctx.restore();
      }
    }
    // Gate and unlock objects carry the same glyph; one item cannot be mistaken
    // for another seal when adjacent streamed encounters overlap.
    const crestY=gate.markerY??gate.passageY??VIEW.floorY-112;
    if(!gate.open&&crestY>view.y-60&&crestY<view.y+view.h+60){
      ctx.globalAlpha=1-ease;this._lockGlyph(gate.id,gate.x+gate.w/2,crestY,18,palette[2]);
      if(progress>0){ctx.globalAlpha=(1-progress)*.6;ctx.strokeStyle=palette[2];ctx.lineWidth=2;ctx.beginPath();ctx.arc(gate.x+gate.w/2,crestY,22+progress*40,0,Math.PI*2);ctx.stroke();}
    }
    ctx.restore();
    if(!gate.open&&!gate.opening){
      const clue=(world?.switches||[]).find(s=>gate.unlockIds?.includes(s.id)&&!s.activated);
      if(clue){
        ctx.save();
        const dx=clue.x-gate.x,dy=clue.y-crestY,length=Math.max(1,Math.hypot(dx,dy));
        ctx.globalAlpha=.4+.16*Math.sin(time*2);ctx.strokeStyle=palette[2];ctx.lineWidth=2;ctx.setLineDash([3,8]);ctx.lineDashOffset=-time*14;
        ctx.beginPath();ctx.moveTo(gate.x-24,crestY);ctx.lineTo(gate.x-24+dx/length*78,crestY+dy/length*78);ctx.stroke();ctx.setLineDash([]);
        ctx.translate(gate.x-24+dx/length*78,crestY+dy/length*78);ctx.rotate(Math.atan2(dy,dx));
        ctx.beginPath();ctx.moveTo(-11,-6);ctx.lineTo(0,0);ctx.lineTo(-11,6);ctx.stroke();
        ctx.restore();
      }
    }
    this.drawnSprites++;
  }
  _lockGlyph(identity,x,y,size,color) {
    const ctx=this.ctx,variant=[...String(identity||'seal')].reduce((n,c)=>(n+c.charCodeAt(0))%4,0);
    ctx.save();ctx.translate(x,y);ctx.strokeStyle=color;ctx.fillStyle='rgba(16,25,31,.9)';ctx.lineWidth=2;
    ctx.beginPath();ctx.moveTo(0,-size);ctx.lineTo(size,0);ctx.lineTo(0,size);ctx.lineTo(-size,0);ctx.closePath();ctx.fill();ctx.stroke();
    ctx.beginPath();ctx.arc(0,-3,size*.26,0,Math.PI*2);ctx.moveTo(0,2);ctx.lineTo(0,size*.65);
    ctx.moveTo(0,size*.4);ctx.lineTo(size*.33,size*.4);
    if(variant&1){ctx.moveTo(-size*.52,0);ctx.lineTo(-size*.52,size*.33);}
    if(variant&2){ctx.moveTo(size*.48,-size*.4);ctx.lineTo(size*.48,-size*.12);}
    ctx.stroke();ctx.restore();
  }
  _dynamicPlatform(p,biome,time,alpha,moving=false) {
    if(p.vehicle&&!p.dead&&p.motion!=='pivot'){
      drawVehicle(this.ctx,p,position(p,alpha),this.reducedMotion?0:time);this.drawnSprites++;return;
    }
    if(this._upgradePlatform(p,biome,time,alpha,moving))return;
    if(p.dead)return;
    const entry=this._asset(`${biome}-structures`);if(!entry)return;
    const frame=namedFrame(entry.meta,moving?'moving-platform':'collapse-platform');if(!frame)return;
    if(p.hidden) {
      const ctx=this.ctx;ctx.save();ctx.globalAlpha=.3;ctx.strokeStyle='#b8e3d0';ctx.lineWidth=2;ctx.setLineDash([6,7]);
      ctx.beginPath();ctx.moveTo(p.x,p.y);ctx.lineTo(p.x+p.w,p.y);ctx.stroke();ctx.restore();return;
    }
    if(p.motion==='pivot'&&Number.isFinite(p.startX)&&Number.isFinite(p.endX)) {
      const ctx=this.ctx,deck=PLATFORM_SURFACES[`${entry.meta.id}:${frame.index}`];
      const x=mix(p.prevStartX??p.startX,p.startX,alpha),y=mix(p.prevStartY??p.startY,p.startY,alpha);
      const ex=mix(p.prevEndX??p.endX,p.endX,alpha),ey=mix(p.prevEndY??p.endY,p.endY,alpha),length=Math.hypot(ex-x,ey-y);
      // Only the measured load-bearing deck rotates; its upper edge is the exact contact line.
      const crop={x:frame.rect.x+deck.spanX,y:frame.rect.y+deck.y,width:deck.spanWidth,height:deck.bottomY-deck.y};
      ctx.save();ctx.translate(x,y);ctx.rotate(Math.atan2(ey-y,ex-x));
      imageRect(ctx,entry.image,crop,0,-PLATFORM_CONTACT_INSET,length,Math.max(18,p.h||28));ctx.restore();this.drawnSprites++;return;
    }
    const point=position(p,alpha),crop=content(frame),b=frame.contentBounds,c=frame.collider;
    const surface=PLATFORM_SURFACES[`${entry.meta.id}:${frame.index}`],surfaceY=surface?.y??c.y,sx=p.w/c.width;
    const above=surfaceY-b.y,below=b.y+b.height-surfaceY;
    const sy=moving?Math.max(.35,Math.min(2,(p.supportTop?point.y-p.supportTop:above*sx)/Math.max(1,above))):Math.min(.75,70/Math.max(1,below));
    const shake=p.collapseTimer>0?Math.sin(time*65)*2.2:0;
    this.ctx.save();this.ctx.globalAlpha=p.retracting?.3:p.falling?Math.max(.2,1-(p.fallTime||0)):1;
    imageRect(this.ctx,entry.image,crop,point.x+(b.x-c.x)*sx+shake,point.y-PLATFORM_CONTACT_INSET+(b.y-surfaceY)*sy,b.width*sx,b.height*sy);this.ctx.restore();
    if(p.warning||p.shaking) {
      const ctx=this.ctx;ctx.save();ctx.globalAlpha=.45+.3*Math.sin(time*14)**2;ctx.strokeStyle='#ffe3a0';ctx.lineWidth=3;
      ctx.beginPath();ctx.moveTo(point.x,point.y-4);ctx.lineTo(point.x+p.w,point.y-4);ctx.stroke();ctx.restore();
    }
  }
  _upgradePlatform(p,biome,time,alpha,moving=true,artId=null) {
    const id=artId||(moving?`platform-${biome}`:p.visualKind==='bridge'?'platform-unstable-bridge':'platform-collapsing-stone');
    const entry=this._asset(id,false);if(!entry)return false;
    const frame=platformArtFrame(entry.meta,p,time,moving),guide=frame.collisionGuide;
    if(guide?.type!=='oneWaySegment')return false;
    const point=position(p,alpha),pivot=p.motion==='pivot'&&Number.isFinite(p.startX)&&Number.isFinite(p.endX);
    const x=pivot?mix(p.prevStartX??p.startX,p.startX,alpha):point.x,y=pivot?mix(p.prevStartY??p.startY,p.startY,alpha):point.y;
    const ex=pivot?mix(p.prevEndX??p.endX,p.endX,alpha):x+p.w,ey=pivot?mix(p.prevEndY??p.endY,p.endY,alpha):y;
    const span=Math.hypot(guide.to.x-guide.from.x,guide.to.y-guide.from.y),scale=Math.hypot(ex-x,ey-y)/Math.max(1,span),ctx=this.ctx;
    ctx.save();if(pivot){ctx.translate(x,y);ctx.rotate(Math.atan2(ey-y,ex-x));}
    ctx.globalAlpha=p.hidden?.16:p.retracting?.3:p.dead&&frame.name==='fallen'?.5:1;
    imageRect(ctx,entry.image,frame.rect,(pivot?0:x)-guide.from.x*scale,(pivot?0:y)-guide.from.y*scale-PLATFORM_CONTACT_INSET,frame.rect.width*scale,frame.rect.height*scale);
    ctx.restore();if(!artId)this.drawnSprites++;return true;
  }
  _decoration(e,biome,time,background) {
    if(e.kind==='checkpoint')return;
    const structures=['bridge','moving-platform','collapse-platform','stairs','gate-closed','gate-open','arch','landmark'];
    let name=e.artFrame||e.sprite||e.kind||e.type;
    if(name==='breakableColumn')name='spire';
    const entry=this._asset(`${biome}-${e.structure||structures.includes(name)?'structures':'terrain'}`);if(!entry)return;
    const frame=namedFrame(entry.meta,name);if(!frame)return;
    const bounds=ART_ALPHA_BOUNDS[`${entry.meta.id}:${frame.index}`];
    const crop=bounds?{x:frame.rect.x+bounds.x,y:frame.rect.y+bounds.y,width:bounds.width,height:bounds.height}:content(frame);
    const scale=e.scale||1,boxW=e.w||crop.width*.65*scale,boxH=e.h||crop.height*.65*scale,ctx=this.ctx;
    const fit=Math.min(boxW/crop.width,boxH/crop.height);
    const w=e.groundId?crop.width*fit:boxW,h=e.groundId?crop.height*fit:boxH;
    ctx.save();ctx.globalAlpha=e.opacity??(background?.8:1);
    // Place the measured alpha bottom inside the painted deck. Animate around
    // that contact so even flipped vegetation never slides at its roots.
    const bottom=(e.y??VIEW.floorY)+(e.topAligned||e.type==='breakableColumn'?h:0)-(e.groundId?3:0);
    ctx.translate(e.x+(boxW-w)/2+(e.flip?w:0),bottom);ctx.scale(e.flip?-1:1,1);
    if(e.groundId){
      ctx.fillStyle='rgba(23,27,28,.25)';ctx.beginPath();ctx.ellipse(w/2,0,w*.38,2.6,0,0,Math.PI*2);ctx.fill();
    }
    if(/grass|wheat|reeds|flowers|fern|shrub|tree|pine|cedar|palm|heather/.test(name)){
      const breeze=biome==='storm'?.039:.022;
      ctx.transform(1,0,Math.sin(time*1.7+(e.phase??e.x))*breeze,1,0,0);
    }
    imageRect(ctx,entry.image,crop,0,-h,w,h);ctx.restore();this.drawnSprites++;
  }
  _hazard(h,time,alpha=1) {
    if(TRIAL_TYPES.includes(h.type)){drawTrialHazard(this.ctx,h,time);return;}
    const upgrade=this._asset(DYNAMIC_HAZARD_ART[h.type],false);
    if(upgrade){this._upgradeMechanism(h,time,alpha,upgrade);return;}
    const id=h.artId||HAZARD_ART[h.type]||(h.type?.startsWith('hazard-')?h.type:null);if(!id)return;
    const entry=this._asset(id);if(!entry)return;
    if(['pendulum','crusher','retractSpikes','rotatingBeam','timedGate'].includes(h.type)) {this._mechanism(h,time,entry,alpha);return;}
    const frame=sampleFrame(entry.meta,hazardArtTime(entry.meta,h,time)),ctx=this.ctx;
    ctx.save();ctx.globalAlpha=['wind','chase','windGust'].includes(h.type)?.3:h.active===false?.42:1;
    if(id==='hazard-water-surface') {
      ctx.beginPath();ctx.rect(h.x,h.y,h.w,Math.max(h.h,32));ctx.clip();
      for(let x=h.x;x<h.x+h.w;x+=128)imageRect(ctx,entry.image,frame.rect,x,h.y-22,128,72);
    } else {
      const point=position(h,alpha),at=colliderArtPlacement(frame,frame.collider||entry.meta.collider,point.x,point.y,h.w||64,h.h||50);
      imageRect(ctx,entry.image,frame.rect,at.x,at.y,at.w,at.h);
    }
    ctx.restore();this.drawnSprites++;
  }
  _mechanism(h,time,entry,alpha=1) {
    const ctx=this.ctx,clip=entry.meta.animations?.[entry.meta.defaultAnimation];
    const seconds=h.active?Math.min(.999,h.progress??0)*(clip?.durationMs||1000)/1000:0;
    const frame=sampleFrame(entry.meta,seconds),c=frame.collider||entry.meta.collider;
    const sprite=(x,y,w,height)=>{
      if(w<=0||height<=0)return;
      const at=colliderArtPlacement(frame,c,x,y,w,height);
      imageRect(ctx,entry.image,frame.rect,at.x,at.y,at.w,at.h);
    };
    ctx.save();ctx.globalAlpha=h.warning?.75+.25*Math.sin(time*14)**2:h.active===false?.38:1;
    if(h.type==='pendulum') {
      const x=mix(h.prevTipX??h.tipX??h.x+h.w/2,h.tipX??h.x+h.w/2,alpha),y=mix(h.prevTipY??h.tipY??h.y+h.h/2,h.tipY??h.y+h.h/2,alpha),r=h.ballRadius??Math.min(h.w,h.h)/2;
      ctx.strokeStyle='#8e8b78';ctx.lineWidth=5;ctx.beginPath();ctx.moveTo(h.anchorX??x,h.anchorY??y-(h.length||120));ctx.lineTo(x,y);ctx.stroke();
      sprite(x-r,y-r,r*2,r*2);
    } else if(h.type==='rotatingBeam'&&Number.isFinite(h.startX)&&Number.isFinite(h.endX)) {
      const x=mix(h.prevStartX??h.startX,h.startX,alpha),y=mix(h.prevStartY??h.startY,h.startY,alpha),ex=mix(h.prevEndX??h.endX,h.endX,alpha),ey=mix(h.prevEndY??h.endY,h.endY,alpha);
      const length=Math.hypot(ex-x,ey-y),thickness=h.thickness||h.beamThickness||(h.radius||10)*2;
      ctx.translate(x,y);ctx.rotate(Math.atan2(ey-y,ex-x));sprite(0,-thickness/2,length,thickness);
    } else {
      const point=position(h,alpha);sprite(point.x,point.y,h.w,h.h);
      if(h.type==='crusher') {
        ctx.strokeStyle='#8e8b78';ctx.lineWidth=4;ctx.beginPath();ctx.moveTo(point.x+h.w/2,h.baseY??point.y-90);ctx.lineTo(point.x+h.w/2,point.y);ctx.stroke();
      }
      if(h.type==='retractSpikes') {
        const base=h.baseY??h.y+h.h;ctx.strokeStyle=h.warning?'#ffe3a0':'#8e8b78';ctx.lineWidth=4;
        ctx.beginPath();ctx.moveTo(h.x,base);ctx.lineTo(h.x+h.w,base);ctx.stroke();
        if(h.warning){ctx.lineWidth=2;ctx.setLineDash([5,5]);ctx.strokeRect(h.x,base-(h.maxHeight||46),h.w,h.maxHeight||46);}
      }
      if(h.type==='timedGate'&&h.active===false) {
        ctx.strokeStyle='#b8e3d0';ctx.lineWidth=2;ctx.setLineDash([6,7]);ctx.strokeRect(h.x,h.baseY??h.y,h.w,h.fullHeight??h.h);
      }
    }
    ctx.restore();this.drawnSprites++;
  }
  _upgradeMechanism(h,time,alpha,entry) {
    const ctx=this.ctx,frame=mechanismArtFrame(entry.meta,h,time),guide=frame.collisionGuide,point=position(h,alpha);
    ctx.save();ctx.globalAlpha=h.active?1:h.warning?.92:.55;
    if(h.type==='pendulum') {
      const x=mix(h.prevTipX??h.tipX,h.tipX,alpha),y=mix(h.prevTipY??h.tipY,h.tipY,alpha),scale=h.ballRadius/guide.radius;
      const angle=-Math.atan2(x-h.anchorX,y-h.anchorY),attach=frame.anchors.chainAttach,origin=guide.center;
      const ax=(attach.x-origin.x)*scale,ay=(attach.y-origin.y)*scale;
      const attachX=x+ax*Math.cos(angle)-ay*Math.sin(angle),attachY=y+ax*Math.sin(angle)+ay*Math.cos(angle);
      ctx.strokeStyle='#8e8b78';ctx.lineWidth=4;ctx.beginPath();ctx.moveTo(h.anchorX,h.anchorY);ctx.lineTo(attachX,attachY);ctx.stroke();
      ctx.translate(x,y);ctx.rotate(angle);imageRect(ctx,entry.image,frame.rect,-origin.x*scale,-origin.y*scale,frame.rect.width*scale,frame.rect.height*scale);
    } else if(h.type==='rotatingBeam') {
      const x=mix(h.prevStartX??h.startX,h.startX,alpha),y=mix(h.prevStartY??h.startY,h.startY,alpha),ex=mix(h.prevEndX??h.endX,h.endX,alpha),ey=mix(h.prevEndY??h.endY,h.endY,alpha);
      const sx=Math.hypot(ex-x,ey-y)/Math.hypot(guide.to.x-guide.from.x,guide.to.y-guide.from.y),sy=(h.radius||10)/guide.radius;
      ctx.translate(x,y);ctx.rotate(Math.atan2(ey-y,ex-x));imageRect(ctx,entry.image,frame.rect,-guide.from.x*sx,-guide.from.y*sy,frame.rect.width*sx,frame.rect.height*sy);
    } else if(h.type==='retractSpikes') {
      const points=guide.polygons.flat(),left=Math.min(...points.map(p=>p[0])),right=Math.max(...points.map(p=>p[0])),slotY=frame.anchors.slotCenters[0].y,tipY=Math.min(...points.map(p=>p[1]));
      const sx=h.w/(right-left),extended=entry.meta.frames[3].collisionGuide.polygons.flat(),fullTip=Math.min(...extended.map(p=>p[1]));
      const sy=(h.maxHeight||46)/(slotY-fullTip),base=h.baseY??h.y+h.h,x=h.x-left*sx;
      const plate={x:frame.rect.x,y:frame.rect.y+slotY,width:frame.rect.width,height:frame.rect.height-slotY};
      imageRect(ctx,entry.image,plate,x,base,frame.rect.width*sx,plate.height*sy);
      const spikeScale=h.active&&h.h>0?h.h/Math.max(1,slotY-tipY):sy;
      const spikes={x:frame.rect.x,y:frame.rect.y,width:frame.rect.width,height:slotY};
      imageRect(ctx,entry.image,spikes,x,base-slotY*spikeScale,frame.rect.width*sx,slotY*spikeScale);
    } else if(h.type==='timedGate') {
      const closed=entry.meta.frames[0].collisionGuide,sx=h.w/guide.width,sy=h.h/closed.height,origin=frame.origin;
      imageRect(ctx,entry.image,frame.rect,h.x+h.w/2-origin.x*sx,h.y+h.h-origin.y*sy,frame.rect.width*sx,frame.rect.height*sy);
    } else {
      const sx=h.w/guide.width,sy=h.h/guide.height,attach=frame.anchors?.shaftAttach;
      if(attach){const x=point.x+(attach.x-guide.x)*sx,y=point.y+(attach.y-guide.y)*sy;ctx.strokeStyle='#8e8b78';ctx.lineWidth=5;ctx.beginPath();ctx.moveTo(x,h.baseY-40);ctx.lineTo(x,y);ctx.stroke();}
      imageRect(ctx,entry.image,frame.rect,point.x-guide.x*sx,point.y-guide.y*sy,frame.rect.width*sx,frame.rect.height*sy);
    }
    ctx.restore();this.drawnSprites++;
  }
  _navigationIcon(name,x,y,size=26,flip=false) {
    const entry=this._asset('ui-navigation',false);if(!entry)return;
    const frame=namedFrame(entry.meta,name);if(!frame)return;
    const b=frame.contentBounds,scale=size/Math.max(b.width,b.height),ctx=this.ctx;
    ctx.save();ctx.translate(x,y);ctx.scale(flip?-scale:scale,scale);
    imageRect(ctx,entry.image,frame.rect,-frame.origin.x,-frame.origin.y,frame.rect.width,frame.rect.height);ctx.restore();this.drawnSprites++;
  }
  _navigation(game,view,time) {
    let budget=2;
    for(const p of game.world.movers||[]) {
      if(!budget||!p.route||!visible(p,view,30)||Math.abs(p.x-game.player.x)>600)continue;
      const wait=p.hidden||p.retracting||p.warning&&p.warningMode==='retraction';
      this._navigationIcon(wait?'wait':p.axis==='y'?'move-up':'move-right',p.x+p.w/2,p.y-64,25,p.axis==='x'&&(p.vx||0)<0);
      if(!wait)this._navigationIcon('safe-landing',p.x+p.w/2,p.y-28,20);
      budget--;
    }
  }
  _pickup(p,time,world=null) {
    if(drawGift(this.ctx,p,time)){this.drawnSprites++;return;}
    if(p.type==='gateKey'||p.type==='gateRelic') {
      const ctx=this.ctx,x=p.x+(p.w||28)/2,y=p.y+(p.h||28)/2+Math.sin(time*3+p.x*.02)*4;
      const gate=world?.platforms?.find(g=>g.id===p.gateId),palette=GATE_PALETTES[biomeKey(world?.biome||'ruins')]||GATE_PALETTES.ruins;
      const mechanism=world?.switches?.find(s=>s.id===p.unlockId),guardian=mechanism?.guardianId&&world?.enemies?.find(e=>e.id===mechanism.guardianId);
      const locked=Boolean(p.locked || guardian&&!guardian.dead&&mechanism.requiredGuardian);
      ctx.save();ctx.translate(x,y);ctx.globalAlpha=locked?.55:1;
      ctx.shadowColor=palette[2];ctx.shadowBlur=locked?3:14;
      if(p.type==='gateRelic'){
        ctx.fillStyle=palette[1];ctx.strokeStyle=palette[2];ctx.lineWidth=2;
        ctx.beginPath();ctx.moveTo(0,-25);ctx.lineTo(17,-5);ctx.lineTo(12,18);ctx.lineTo(0,25);ctx.lineTo(-12,18);ctx.lineTo(-17,-5);ctx.closePath();ctx.fill();ctx.stroke();
      }else{
        ctx.strokeStyle=palette[2];ctx.lineWidth=7;ctx.lineCap='round';
        ctx.beginPath();ctx.arc(-7,-10,10,0,Math.PI*2);ctx.moveTo(0,-2);ctx.lineTo(16,15);ctx.moveTo(12,10);ctx.lineTo(18,4);ctx.moveTo(17,15);ctx.lineTo(23,9);ctx.stroke();
      }
      ctx.shadowBlur=0;ctx.restore();
      this._lockGlyph(gate?.id||p.gateId,x,y-43,9,palette[2]);
      if(locked){ctx.save();ctx.strokeStyle='#d4a68e';ctx.lineWidth=3;ctx.beginPath();ctx.moveTo(x-19,y+8);ctx.lineTo(x+19,y-8);ctx.stroke();ctx.restore();}
      this.drawnSprites++;return;
    }
    if(p.type==='water') {
      const ctx=this.ctx,x=p.x+(p.w||28)/2,y=p.y+(p.h||28)/2+Math.sin(time*3.4+p.x*.02)*3;
      if(drawWaterDrop(ctx,x,y)){this.drawnSprites++;return;}
      ctx.save();ctx.translate(x,y);ctx.shadowColor='#65dfff';ctx.shadowBlur=12;
      const fill=ctx.createLinearGradient(0,-22,0,20);fill.addColorStop(0,'#edffff');fill.addColorStop(.45,'#58d9f4');fill.addColorStop(1,'#1677b9');
      ctx.fillStyle=fill;ctx.strokeStyle='#ecddad';ctx.lineWidth=1.5;ctx.beginPath();ctx.moveTo(0,-22);
      ctx.bezierCurveTo(-4,-12,-17,-1,-16,8);ctx.bezierCurveTo(-15,25,16,25,16,8);ctx.bezierCurveTo(17,-1,4,-12,0,-22);ctx.fill();ctx.stroke();
      ctx.shadowBlur=0;ctx.strokeStyle='#e1ffff';ctx.lineWidth=2;ctx.beginPath();ctx.moveTo(-7,-3);ctx.quadraticCurveTo(-12,6,-7,11);ctx.stroke();ctx.restore();this.drawnSprites++;return;
    }
    const entry=this._asset('collectibles-atlas');if(!entry)return;
    const frame=namedFrame(entry.meta,p.artFrame||(p.type==='wind'?'ability-sandals':PICKUP_ART[p.type])||p.type);if(!frame)return;
    const size=p.type==='chest'?70:46;
    if(p.grounded) {
      const at=groundedArtPlacement(entry.meta,frame,p.x+(p.w||28)/2,p.groundY??p.y+p.h,size,p.visualWidth,p.visualHeight);
      imageRect(this.ctx,entry.image,at.source,at.x,at.y,at.w,at.h);this.drawnSprites++;return;
    }
    const bob=p.type==='chest'?0:Math.sin(time*3.4+p.x*.02)*4;
    imageRect(this.ctx,entry.image,frame.rect,p.x+(p.w||28)/2-size/2,p.y+(p.h||28)/2-size/2+bob,size,size);this.drawnSprites++;
  }
  _switch(s,time,world=null) {
    if(s.exploration){
      if(s.kind==='key'||s.kind==='relic')return;
      const ctx=this.ctx,gate=world?.platforms?.find(g=>g.unlockIds?.includes(s.id)),palette=GATE_PALETTES[biomeKey(world?.biome||'ruins')]||GATE_PALETTES.ruins;
      if(!drawSealArt(ctx,s,time)){
        ctx.save();ctx.fillStyle=s.activated?palette[2]:palette[0];ctx.strokeStyle=palette[1];ctx.lineWidth=3;
        const y=s.y+s.h-(s.kind==='pressure'?10:6);ctx.fillRect(s.x-8,y,s.w+16,10);ctx.strokeRect(s.x-8,y,s.w+16,10);
        if(s.kind==='switch'){
          ctx.strokeStyle=palette[2];ctx.lineWidth=5;ctx.beginPath();ctx.moveTo(s.x+s.w/2,y);ctx.lineTo(s.x+s.w/2+(s.activated?13:-13),y-30);ctx.stroke();
        }
        ctx.restore();
      }
      if(s.requiresLanding&&!s.activated){
        const x=s.x+s.w/2,y=s.y+s.h;
        const pulse=this.reducedMotion?0:Math.cos(time*5)*3;
        ctx.save();
        ctx.shadowColor="#ffb13f";ctx.shadowBlur=10;
        ctx.strokeStyle="#fff199";ctx.lineWidth=3;
        ctx.beginPath();ctx.moveTo(s.x,y);ctx.lineTo(s.x+s.w,y);ctx.stroke();
        ctx.beginPath();ctx.moveTo(x-7,y-21+pulse);ctx.lineTo(x,y-15+pulse);ctx.lineTo(x+7,y-21+pulse);ctx.stroke();
        ctx.restore();
      }
      this._lockGlyph(gate?.id,s.x+s.w/2,s.y-23,11,palette[2]);this.drawnSprites++;return;
    }
    const entry=this._asset('collectibles-atlas');if(!entry)return;
    const frame=namedFrame(entry.meta,s.activated?'sun-relic':'checkpoint-lantern');
    const at=groundedArtPlacement(entry.meta,frame,s.x+s.w/2,s.groundY??s.y+s.h,s.w+16);
    imageRect(this.ctx,entry.image,at.source,at.x,at.y,at.w,at.h);
    if(s.activated)this._effect({type:'fx-platform-activation',x:s.x+s.w/2,y:s.y+s.h,time:time%.7,scale:.24},false);
  }
  _checkpoints(game,view,time) {
    if(!game.world.checkpoints?.length)return;
    const entry=this._asset('collectibles-atlas');if(!entry)return;
    for(const c of game.world.checkpoints||[]) {
      if(!visible({...c,y:c.y-70,h:140},view,160))continue;
      const frame=namedFrame(entry.meta,'checkpoint-shrine'),size=112,floor=c.floorY??c.y+game.player.h,x=c.x+(c.w||34)/2;
      const at=groundedArtPlacement(entry.meta,frame,x,floor,size);
      this.ctx.save();this.ctx.globalAlpha=c.activated||c.active?1:.72;imageRect(this.ctx,entry.image,at.source,at.x,at.y,at.w,at.h);this.ctx.restore();
      if(c.optional)drawSpring(this.ctx,x,floor,this.reducedMotion?0:time);
      if(c.activated||c.active)this._effect({type:'fx-checkpoint-activation',x,y:floor,time:time%1.2,scale:.55},false);
    }
  }
  _sprite(id,e,seconds,alpha=1,opacity=1) {
    if(id.startsWith('player.jesus.')&&drawRunner(this.ctx,e,id.slice(13),position(e,alpha),seconds,opacity)){
      this.drawnSprites++;return;
    }
    const entry=this._asset(id);if(!entry)return;
    const frame=sampleFrame(entry.meta,seconds),point=position(e,alpha),pivot=frame.origin||entry.meta.origin,c=frame.collider||entry.meta.collider,scale=e.spriteScale||e.h/(c?.height||frame.rect.height),ctx=this.ctx;
    ctx.save();ctx.globalAlpha=opacity;ctx.translate(point.x+e.w/2,point.y+e.h);ctx.scale((e.facing||e.patrol||1)*scale,scale);
    imageRect(ctx,entry.image,frame.rect,-pivot.x,-pivot.y,frame.rect.width,frame.rect.height);ctx.restore();this.drawnSprites++;
  }
  _player(p,time,alpha) {
    const state=p.state||(p.onGround?(Math.abs(p.vx)>20?'run':'idle'):(p.vy<0?'jump':'fall'));
    const alias={doubleJump:'double-jump',wallJump:'wall-jump',wallSlide:'wall-slide',holyLight:'holy-light',fireRain:'fire-rain',landing:'land',running:'run',falling:'fall',jumping:'jump',dead:'death'};
    const point=position(p,alpha),ctx=this.ctx,motion=this.reducedMotion?0:time;
    drawPlayerLight(ctx,p,point,motion,this.quality,this.chapter);
    const moving=state!=='hurt'&&state!=='death'&&!p.attackTimer;
    let action=alias[state]||state;
    if(moving){
      if(p.vine)action='wall-slide';
      else if(p.ledgeTimer)action='recover';
      else if(p.swimming)action='jump';
    }
    if(action==='glide'&&!paintedRunnerReady()&&!this.assets.get('player.jesus.glide'))action='fall';
    ctx.save();
    let poseTime=p.animTime??p.stateTime??time;
    if(p.sliding&&moving){
      // Hold the crouched frames at full body scale. Their painted height is
      // already 34–38px. Scaling to the short collider would halve it again.
      poseTime=Math.min(poseTime,.14);
      const x=point.x+p.w/2,y=point.y+p.h;
      ctx.translate(x,y);ctx.scale(1.79,1.68);ctx.translate(-x,-y);
    }else if(p.wallRunTimer&&moving){
      const x=point.x+p.w/2,y=point.y+p.h*.5;
      action='run';poseTime=(.29-p.wallRunTimer)*1.55;
      ctx.translate(x,y);ctx.rotate(-(p.wall||p.facing)*.49);ctx.translate(-x,-y);
    }else if(p.ledgeTimer&&moving){
      poseTime=(.14-p.ledgeTimer)*3.42;
    }else if(p.swimming&&moving){
      const x=point.x+p.w/2,y=point.y+p.h*.55;
      ctx.translate(x,y);ctx.rotate((p.facing||1)*(.47+.08*Math.sin(motion*6)));ctx.translate(-x,-y);
    }
    if(this.chapter&&this.quality>.46){
      ctx.shadowColor='#162227b8';ctx.shadowBlur=4;ctx.shadowOffsetY=2;
    }
    const opacity=p.invulnerable>0?(this.reducedMotion?.8:Math.floor(time*16)%2?.55:1):1;
    this._sprite(`player.jesus.${action}`,p,poseTime,alpha,opacity);
    ctx.restore();
    if(p.dashTimer>0&&!p.wallRunTimer)this._effect({type:'fx-dash-trail',x:p.x+p.w/2-p.facing*24,y:p.y+p.h,time:p.animTime||0,scale:.36,facing:p.facing},false);
    if(p.boosts?.wind>0&&Math.abs(p.vx)>100)this._effect({type:'fx-sandals-speed-trail',x:p.x+p.w/2-p.facing*20,y:p.y+p.h,time:time%.6,scale:.26,facing:p.facing},false);
    if(p.powers?.shield&&p.shieldActive>0)this._effect({type:'fx-shield-pulse',x:p.x+p.w/2,y:p.y+p.h,time,scale:.46},false);
    if(p.state==='glide'&&!p.miracles?.seraphim&&!p.miracles?.ascent&&!(p.miracles?.sprint&&p.powers?.wings))this._effect({type:'fx-wings-flight-aura',x:p.x+p.w/2,y:p.y+p.h,time,scale:.4},false);
  }
  _enemy(e,time,alpha) {
    let state=e.animState||e.state||(Math.abs(e.vx||0)>2?'move':'idle');if(state==='attack2')state='attack';
    if(!['idle','move','attack','hurt','death'].includes(state))state=e.dead?'death':'move';
    const pos=position(e,alpha),motion=this.reducedMotion?0:time;
    if(drawFoe(this.ctx,e,pos,state,time,this.reducedMotion))this.drawnSprites++;
    else this._sprite(`enemy-${e.spriteType||enemyArt(e.type)}-${state}`,e,e.animTime??time,alpha,e.dead?clamp((e.fade??.6)/.6,0,1):1);
    drawEnemyAccent(this.ctx,e,pos,motion);
    if(e.elite&&!e.dead){
      const ctx=this.ctx,point=pos,x=point.x+e.w/2,y=point.y-22,width=Math.max(40,e.w);
      ctx.save();
      if(!drawCrown(ctx,x,y,motion)){
        ctx.strokeStyle=e.requiredGuardian?'#ffc397':'#f5db8d';ctx.fillStyle='rgba(27,32,39,.8)';ctx.lineWidth=2;
        ctx.beginPath();ctx.moveTo(x-11,y-4);ctx.lineTo(x-12,y-13);ctx.lineTo(x-5,y-9);ctx.lineTo(x,y-18);ctx.lineTo(x+5,y-9);ctx.lineTo(x+12,y-13);ctx.lineTo(x+11,y-4);ctx.closePath();ctx.fill();ctx.stroke();
      }
      ctx.fillStyle='#25303b';ctx.fillRect(x-width/2,y+2,width,5);ctx.fillStyle=e.requiredGuardian?'#f7b18c':'#ebce7a';ctx.fillRect(x-width/2,y+2,width*clamp((e.hp??1)/(e.maxHp??e.hp??1),0,1),5);
      ctx.globalAlpha=.18+.08*Math.sin(time*3);ctx.strokeStyle='#f5d68d';ctx.beginPath();ctx.ellipse(x,point.y+e.h,Math.max(26,e.w*.7),8,0,0,Math.PI*2);ctx.stroke();ctx.restore();
    }
  }
  _boss(b,time,alpha) {
    const state=b.animState||({INTRO:'idle',IDLE:'idle',TELL:'attack',ACTIVE:'attack2',RECOVER:'idle',VULNERABLE:'hurt',HURT:'hurt',DEFEATED:'death'}[b.state]||'idle');
    if(!drawGuardianBody(this.ctx,b,this.reducedMotion?0:time,position(b,alpha),this.chapter))
      this._sprite(`enemy-${b.spriteType||b.definition?.id||b.kind||b.id}-${state}`,b,b.animTime??b.stateTime??time,alpha,b.state==='DEFEATED'?clamp(b.fade??1,0,1):1);
    drawGuardianAura(this.ctx,b,this.reducedMotion?0:time,position(b,alpha));
  }
  _projectile(p,time,alpha) {
    if(p.active===false)return;const id=p.artId||(p.type==='fire'&&p.h>70?'fx-fire-eruption':PROJECTILE_ART[p.type]);if(!id)return;
    const entry=this._asset(id);if(!entry)return;
    const frame=sampleFrame(entry.meta,p.animTime??p.age??time),point=position(p,alpha),ctx=this.ctx,w=Math.max(32,p.w*1.65),h=Math.max(32,p.h*1.65);
    ctx.save();ctx.translate(point.x+p.w/2,point.y+p.h/2);if(['javelin','stone','tablet','thorn'].includes(p.type))ctx.rotate(Math.atan2(p.vy||0,p.vx||1));
    imageRect(ctx,entry.image,frame.rect,-w/2,-h/2,w,h);ctx.restore();this.drawnSprites++;
  }
  _effects(effects,view) {
    let budget=Math.round(64*this.quality);
    for(let i=effects.length-1;i>=0&&budget>0;i--) {const e=effects[i];if(e.time>e.duration||!visible({...e,x:e.x-100,y:e.y-200,w:200,h:240},view,50))continue;this._effect(e);budget--;}
  }
  _effect(e,required=true) {
    const entry=e.type==='fx-platform-activation'?(this._asset(e.type,false)||this._asset('fx-landing-dust',required)):this._asset(EFFECT_ALIASES[e.type]||e.type,required);if(!entry)return;
    const frame=sampleFrame(entry.meta,e.time||0),pivot=frame.origin||entry.meta.origin,scale=e.scale??.6,ctx=this.ctx;
    ctx.save();ctx.translate(e.x,e.y);ctx.scale((e.facing||1)*scale,scale);ctx.globalAlpha=e.opacity??1;
    imageRect(ctx,entry.image,frame.rect,-pivot.x,-pivot.y,frame.rect.width,frame.rect.height);ctx.restore();this.drawnSprites++;
  }
  _telegraphs(game,view,time) {
    const ctx=this.ctx,boss=game.bossController?.boss,shapes=[];
    if(boss?.state==='TELL')shapes.push(...telegraphShapes(boss.currentAttack,game.bossController.arena));
    for(const e of game.world.enemies||[])if(e.telegraph&&visible(e.telegraph,view,80))shapes.push(e.telegraph);
    for(const h of game.world.hazards||[])if((h.warning||h.telegraph)&&!TRIAL_TYPES.includes(h.type))shapes.push(h.telegraph||h);
    ctx.save();ctx.lineWidth=2;ctx.setLineDash([8,5]);ctx.lineDashOffset=-time*22;
    for(const s of shapes) {
      const safe=s.type==='safe';ctx.strokeStyle=safe?'#f7eab0':'#ffc0a0';ctx.fillStyle=safe?'rgba(244,221,130,.11)':'rgba(217,78,46,.16)';
      if(s.type==='circle'){ctx.beginPath();ctx.ellipse(s.x,s.y,s.radius,Math.max(14,s.radius*.2),0,0,Math.PI*2);ctx.fill();ctx.stroke();}
      else {ctx.fillRect(s.x,s.y,s.w,s.h);ctx.strokeRect(s.x,s.y,s.w,s.h);}
    }
    ctx.restore();
  }
  _exit(game,view) {
    const e=game.world.exit;if(!e||!visible(e,view,180))return;
    const entry=this._asset('collectibles-atlas');if(!entry)return;
    const frame=namedFrame(entry.meta,game.world.exitOpen||!game.world.bossId?'exit-gate-open':'exit-gate-closed');
    const at=groundedArtPlacement(entry.meta,frame,e.x+e.w/2,e.groundY??e.y+e.h,e.w+16);
    imageRect(this.ctx,entry.image,at.source,at.x,at.y,at.w,at.h);
  }
  _weather(biome,cam,time,weather) {
    if(weather?.disabled)return;
    if(!['storm','desert'].includes(biome)){
      const ctx=this.ctx,snow=biome==='mountains',ruins=biome==='ruins';
      const wrap=(n,size)=>((n%size)+size)%size;
      const count=Math.round((snow?76:38)*this.quality);
      ctx.save();ctx.fillStyle=snow?'#f1faff':ruins?'#cbffe0':'#ffe9ac';
      for(let i=0;i<count;i++){
        const depth=.24+(i%7)*.09;
        const x=wrap(i*271+time*(snow?34:9)*depth+12*Math.sin(time*.7+i)-cam.x*depth,VIEW.width);
        const y=wrap(i*157+time*(snow?56:-7)*depth+7*Math.sin(time+i*2)-cam.y*depth,VIEW.height);
        ctx.globalAlpha=(snow?.62:.38)+.16*Math.sin(time*1.5+i);
        ctx.beginPath();ctx.arc(x,y,.35+depth*(snow?1.8:1.1),0,Math.PI*2);ctx.fill();
      }
      ctx.restore();return;
    }
    const entry=this._asset(biome==='storm'?'fx-weather-rain':'fx-weather-sandstorm',false);if(!entry)return;
    const frame=sampleFrame(entry.meta,time),ctx=this.ctx,size=320,dx=(time*(biome==='storm'?-90:-38)-cam.x*.08)%size,dy=biome==='storm'?(time*160)%size:0;
    ctx.save();ctx.globalAlpha=biome==='storm'?.2:.12;
    for(let y=-size+dy;y<VIEW.height;y+=size)for(let x=-size+dx;x<VIEW.width;x+=size)imageRect(ctx,entry.image,frame.rect,x,y,size,size);
    ctx.restore();
  }
  drawDebug(game) {
    const ctx=this.ctx,s=this.assets.stats(),lines=[`${Math.round(game.fps||0)} fps · ${this.frameCost.toFixed(1)} ms`,`${this.drawnSprites} sprites · ${this.terrainCache.size} terrain cells`,`${s.images} images · ${Math.round(s.decodedBytes/1048576)} MB decoded`,`${game.world.biome} · ${game.world.chunks?.length||0} chunks`,`${Math.round(game.player.x)}, ${Math.round(game.player.y)} · ${game.player.state}`];
    ctx.save();ctx.fillStyle='rgba(10,24,28,.88)';ctx.fillRect(12,96,285,lines.length*18+20);ctx.fillStyle='#f5edd1';ctx.font='12px ui-monospace, monospace';lines.forEach((text,i)=>ctx.fillText(text,22,118+i*18));ctx.restore();
  }
}
