import { fieldMarker, capitalStandard } from './field-markers.mjs';
import { drawMist } from './frontier-mist.mjs';
import { Shore, inland } from './shore.mjs';
import { keepScale } from './keep.mjs';
import { Atlas, cityStyle } from './atlas.mjs';
import { roadNetwork, routePoints, drawRoads } from './roads.mjs';
import { drawCrossings } from './crossings.mjs';
import { planting, paintTree, outcrop } from './woodland.mjs';
import { strategicMarkers } from './strategic-locations.mjs';
import { premiumMapMarkers } from './ambition-ui.mjs';
import { leadUnit, drawMiniature, markerWidth, drawPlaque } from './miniatures.mjs';
import { drawOrderIndicators, drawLandOrders } from './map-orders.mjs';
import { drawFleets } from './naval-art.mjs';
import { capitalSeparation, foundedCapitals } from './founding.mjs';
import { distance as hexDistance } from './world-hex.mjs';
import { localHouseId, isHumanHouse } from './house-control.mjs';
import { ART, AssetCache } from './asset-manifest.mjs';
import { SPRITE_ANIMATIONS, SpritePlayback, SpriteScheduler, spriteVisible, constructionStage } from './sprite-animations.mjs';
import { buildingLevel } from './economy.mjs';
import { familyCount } from './warfare.mjs';
import { BUILDINGS, UNITS } from './data.mjs';
import { settlements, sizeOf, tileId } from './core.mjs';

import { BattleEffects } from './battle-effects.mjs';
import { MapArt, tileVariant } from './art.mjs';
import { HEX_DIRECTIONS, GeographyCache } from './geography.mjs';
import { GeographyArt, landClipPath } from './geography-art.mjs';

const DIRECTIONS = HEX_DIRECTIONS;
const RADIUS = 25, SQRT3 = Math.sqrt(3);
export const hexPixel = t => ({ x: RADIUS * SQRT3 * (t.q + t.r / 2), y: RADIUS * 1.5 * t.r });
export function pixelHex(x, y) {
  const q = (SQRT3 / 3 * x - y / 3) / RADIUS, r = 2 / 3 * y / RADIUS;
  let rq = Math.round(q), rr = Math.round(r), rs = Math.round(-q - r);
  const dq = Math.abs(rq - q), dr = Math.abs(rr - r), ds = Math.abs(rs + q + r);
  if (dq > dr && dq > ds) rq = -rr - rs; else if (dr > ds) rr = -rq - rs;
  return tileId(rq, rr);
}
export class WorldMap {
  constructor(canvas, { getState, onSelect, onStrategicMarker=null, selectionOnly=false }) {
    this.selectionOnly=selectionOnly; this.onStrategicMarker=onStrategicMarker; this.hovered=null;
    this.canvas = canvas; this.ctx = canvas.getContext('2d'); this.getState = getState; this.onSelect = onSelect;
    this.shore=new Shore(()=>this.draw()); this.atlas = new Atlas(()=>this.draw());this.layer='terrain';this.art = new MapArt(); this.assets=new AssetCache(()=>this.draw()); this.effects = new BattleEffects(); this.reducedEffects = false; this.motion = matchMedia('(prefers-reduced-motion: reduce)');
    this.visibilityChange=()=>{if(document.hidden){this.shore?.motion?.stop();this.spriteScheduler?.cancel();if(this.frame)cancelAnimationFrame(this.frame);this.frame=null;}else this.draw();};
    document.addEventListener('visibilitychange',this.visibilityChange);
    this.motion.addEventListener('change',()=>{
      if(this.motion.matches)this.spriteScheduler?.cancel();
      if(this.spriteReduced!==(this.motion.matches||this.reducedEffects))this.draw();
    });
    this.zoom = 1; this.x = 0; this.y = 0; this.selected = '5,6'; this.armyId = null; this.pointers = new Map(); this.drag = null; this.moved = false; this.frame = null;
    this.resize();
    this.observer = new ResizeObserver(() => this.resize()); this.observer.observe(canvas);
    // A selection can open a sheet underneath the finger. The pointer-up
    // handler already issued the tap. Suppress the subsequent compatibility
    // click so it cannot activate a newly positioned button (even Confirm).
    canvas.addEventListener('touchend',e=>{if(e.cancelable)e.preventDefault();},{passive:false});
    canvas.addEventListener('pointerdown', e => {
      canvas.setPointerCapture(e.pointerId); this.pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
      this.drag = { x: e.clientX, y: e.clientY, startX: e.clientX, startY: e.clientY };
      this.moved = this.pointers.size > 1; this.pinch = this.pinchDistance();
    });
    canvas.addEventListener('pointermove', e => {
      if (!this.pointers.has(e.pointerId)) {
        if(this.selectionOnly){const rect=canvas.getBoundingClientRect();this.hovered=pixelHex((e.clientX-rect.left-this.width/2)/this.zoom+this.x,(e.clientY-rect.top-this.height/2)/(this.zoom*this.pitch)+this.y);this.draw();}
        return;
      }
      const old = this.pointers.get(e.pointerId); this.pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
      if (this.pointers.size === 2) {
        const d = this.pinchDistance(); if (this.pinch > 0) this.setZoom(this.zoom * d / this.pinch); this.pinch = d; this.moved = true;
      } else if (this.drag) {
        this.x -= (e.clientX - old.x) / this.zoom; this.y -= (e.clientY - old.y) / (this.zoom*this.pitch);
        if (Math.hypot(e.clientX - this.drag.startX, e.clientY - this.drag.startY) > 6) this.moved = true;
        this.draw();
      }
    });
    const release = e => {
      if (!this.pointers.has(e.pointerId)) return;
      const click = e.type === 'pointerup' && !this.moved && this.pointers.size === 1;
      this.pointers.delete(e.pointerId);
      if (click) {
        const {id,badge}=this.pick(e.clientX,e.clientY);
        if(badge?.strategic && this.onStrategicMarker)this.onStrategicMarker(badge.strategic);
        else if (this.getState().tiles[id]) this.onSelect(id);
      }
      if (!this.pointers.size){this.drag=null;if(this.moved)this.draw();}
      else { const p = [...this.pointers.values()][0]; this.drag = { ...p, startX: p.x, startY: p.y }; this.moved = true; }
    };
    canvas.addEventListener('pointerup', release); canvas.addEventListener('pointercancel', release); canvas.addEventListener('lostpointercapture', release);
    canvas.addEventListener('wheel', e => { e.preventDefault(); this.setZoom(this.zoom * Math.exp(-e.deltaY * .001)); }, { passive: false });
    canvas.addEventListener('keydown', e => {
      const delta = { ArrowRight: [1, 0], ArrowLeft: [-1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] }[e.key];
      if (delta) { e.preventDefault(); const s = this.getState(), t = s.tiles[this.selected]||s.tiles[pixelHex(this.x,this.y)]||Object.values(s.tiles)[0], next = s.tiles[tileId(t.q + delta[0], t.r + delta[1])]; if (next) { this.selected = next.id; this.center(next.id); this.onSelect(next.id); } }
      if (e.key === 'Enter' && this.selected) { e.preventDefault(); this.onSelect(this.selected); }
      if (e.key === '+' || e.key === '=') this.setZoom(this.zoom * 1.2);
      if (e.key === '-') this.setZoom(this.zoom / 1.2);
      if (e.key === 'Home') { e.preventDefault(); this.home(); }
    });
    this.home();
  }
  pick(clientX,clientY) {
    const rect=this.canvas.getBoundingClientRect();
    const x=(clientX-rect.left-this.width/2)/this.zoom+this.x;
    const y=(clientY-rect.top-this.height/2)/(this.zoom*this.pitch)+this.y;
    const badge=!this.selectionOnly&&this.hits?.findLast(h=>x>=h.left&&x<=h.right&&y>=h.top&&y<=h.bottom);
    return {id:badge?.tile||pixelHex(x,y),badge};
  }
  mailPins(c,s,inView){
    const viewer=localHouseId(s),house=s.kingdoms.find(k=>k.id===viewer);
    const stamped=new Set();
    for(const m of [...s.intelligence.letters].reverse()){
      const tile=s.tiles[m.place];
      if(!tile||m.owner!==localHouseId(s)||s.turn-m.turn>6||m.casual||tile.fog==='unknown'||tile.inferredOwner||stamped.has(tile.id))continue;
      const p=hexPixel(tile);if(!inView(p))continue;
      fieldMarker(this,c,{type:'letter',letterId:m.thread},house,tile,p,-23);
      stamped.add(tile.id);
    }
  }
  tileAt(x,y){return this.pick(x,y).id;}
  pinchDistance() { const p = [...this.pointers.values()]; return p.length === 2 ? Math.hypot(p[0].x - p[1].x, p[0].y - p[1].y) : 0; }
  resize() {
    const rect = this.canvas.getBoundingClientRect();
    const narrow=rect.width<=500;
    if(this.width && narrow!==(this.width<=500) && this.zoom>2.5 && narrow){
      this.zoom=2.45;
    } this.width = rect.width; this.height = rect.height;
    this.dpr = Math.min(2, globalThis.devicePixelRatio || 1);
    this.canvas.width = Math.round(this.width * this.dpr); this.canvas.height = Math.round(this.height * this.dpr); this.draw();
  }
  get pitch() {
    // Compress the ground plane at detail zoom. Camera input uses the inverse.
    return 1-.23*Math.min(1,Math.max(0,(this.zoom-1)/1.7));
  }
  get citySize(){
    if(this.layer==='borders'||this.selectionOnly)return 54;
    const size=Math.min(111,57+Math.max(0,this.zoom-1)*23);
    return this.aiming?Math.min(size,91):size;
  }
  setZoom(zoom) { this.zoom = Math.min(this.selectionOnly?4.5:10, Math.max(.08, zoom)); this.draw(); }
  frameOrder(route){
    const tiles=this.getState().tiles;
    if(!tiles[route.to]||!tiles[route.from])return;
    const bounds=this.canvas.getBoundingClientRect();
    const card=this.canvas.closest('main')?.querySelector('.side-panel')?.getBoundingClientRect();
    if(!bounds.width||!bounds.height)return;
    const overlap=card&&card.left>bounds.left&&card.left<bounds.right?bounds.right-card.left:0;
    const w=bounds.width-overlap,h=bounds.height,at=hexPixel(tiles[route.to]);
    const bias=(w-bounds.width)/2;
    // Reframe as little as possible. The near edge of the card and the
    // floating controls must leave the destination and its name visible.
    const mx=Math.min(w*.275,Math.max(58,(overlap?(route.order==='attack'?49:81):27)*this.zoom));
    const my=Math.min(h*.29,Math.max(65,30*this.zoom));
    const dx=(at.x-this.x)*this.zoom-bias,dy=(at.y-this.y)*this.zoom*this.pitch;
    let aim=Math.max(mx-w/2,Math.min(dx,w/2-mx));
    let height=Math.max(my-h/2,Math.min(dy,h/2-my));
    if(w<570){
      const start=hexPixel(tiles[route.from]);
      // Keep both plinths and the flags in the small area above a phone sheet.
      const span=(at.x-start.x)*this.zoom;
      if(Math.abs(span)<w-50)aim=span*.5;
      height=Math.min(h*.27,Math.max(0,57+this.zoom*54-h*.5));
    }
    this.x+=(dx-aim)/this.zoom;
    this.y+=(dy-height)/(this.zoom*this.pitch);
    this.draw();
  }
  center(id) {
    const t=this.getState().tiles[id];if(!t)return;
    const p=hexPixel(t);
    this.x=p.x;this.y=p.y;
    if(t.building==='city'&&!t.knownCapital){
      const level=buildingLevel(t,'city');
      const height=this.keepWidth(level)*(level===1 ? .43 : .5);
      this.y-=(height-17)/this.pitch;
    }
    this.draw();
  }
  keepWidth(level,width=this.citySize){
    return Math.min(width,Math.max(60,width*keepScale(level)));
  }
  home() {
    const state=this.getState(), capital=settlements(state,localHouseId(state))[0];
    if(state.phase==='founding'&&!capital){this.fit();return;}
    this.zoom=Math.min(this.width<600?2.45:3.6,Math.max(1.35,this.height/150));
    this.center(capital?.id||'5,6');
  }
  fit() { const bottom = hexPixel({ q: this.getState().width-1, r: this.getState().height-1 }); this.x = bottom.x / 2; this.y = bottom.y / 2; this.setZoom(Math.min(this.width / (bottom.x + 100), this.height / (bottom.y + 100))); }
  draw() { if (!document.hidden && !this.frame) this.frame = requestAnimationFrame(() => { this.frame = null; this.render(); }); }
  hex(x, y, radius = RADIUS) {
    const c = this.ctx; c.beginPath();
    for (let i = 0; i < 6; i++) { const angle = (60 * i - 30) * Math.PI / 180; const px = x + Math.cos(angle) * radius, py = y + Math.sin(angle) * radius; if (i) c.lineTo(px, py); else c.moveTo(px, py); } c.closePath();
  }
  edge(p, i) {
    const c = this.ctx; c.beginPath();
    for (let j=0;j<2;j++) {const a=(60*(i+j)-30)*Math.PI/180; const x=p.x+Math.cos(a)*RADIUS,y=p.y+Math.sin(a)*RADIUS; if(j)c.lineTo(x,y);else c.moveTo(x,y);}
  }
  groundArt(c,t,x,y,coastMask=0) {
    c.save();this.hex(x,y,25.4);c.clip();
    if(!this.atlas?.grass){
      // Keep older clients and missing board textures playable.
      if(coastMask){
        this.art.ground(c,{...t,terrain:'water'},x,y);
        c.translate(x,y);c.clip(landClipPath(coastMask),'evenodd');c.translate(-x,-y);
      }
      this.art.ground(c,t,x,y);
      const texture=ART.terrain[t.terrain]?.[t.terrain==='water'?0:tileVariant(t)%6];
      if(!this.assets.draw(c,texture,x-25,y-25,50,50)&&this.zoom>.38&&!t.building)this.art.terrain(c,t,x,y);
      c.restore();return;
    }
    if(coastMask){
      this.atlas.ground(c,{terrain:'water',q:t.q,r:t.r},x,y,this.zoom);
      c.translate(x,y);c.clip(landClipPath(coastMask),'evenodd');c.translate(-x,-y);
    }
    this.atlas.ground(c,t,x,y,this.zoom);
    c.restore();
  }
  structureArt(c,url,x,y,w,h,color) {
    return this.assets.drawOutlined(c,url,x,y,w,h,color,this.zoom,this.dpr);
  }
  constructionArt(c,progress,color,size=27,motion) {
    const stage=Math.max(1,Math.min(3,Math.floor(progress*3)+1));
    if(this.atlas?.shipyard){
      this.atlas.works(c,stage-1,size,size*.19);
      if(!this.spriteReduced&&this.zoom>1){
        const dust=(ctx,now)=>{
          ctx.scale(size,size);
          for(let i=0;i<4;i++){
            const age=(now/1520+i*.17)%1;
            ctx.globalAlpha=.72*Math.sin(age*Math.PI);
            ctx.fillStyle=i%2?'#ffe9ad':'#ddbc86';ctx.beginPath();
            ctx.arc(.17+i*.033+age*.04,-.11-stage*.045-age*.21,.013+age*.021,0,Math.PI*2);ctx.fill();
          }
        };
        if(motion)motion.addParticles(c,dust);
        else{
          this.spriteScheduler.use(SPRITE_ANIMATIONS.construction[stage],'build',this.spriteNow);
          c.save();dust(c,this.spriteNow);c.restore();
        }
      }
      return;
    }
    if(this.spriteArt(c,SPRITE_ANIMATIONS.construction[stage],{action:'build',start:0},-size/2,-size*.69,size,size,color))return;
    if(this.structureArt(c,ART.construction[Math.max(0,Math.min(2,Math.floor(progress*3)))],-size/2,-size*.69,size,size,color))return;
    // Scaffolding is only a fallback when neither PNG nor bundled SVG is ready.
    const k=size/48;
    for(const x of [-13,13]){c.beginPath();c.moveTo(x*k,-13*k);c.lineTo(x*k,8*k);c.stroke();}
    c.beginPath();c.moveTo(-13*k,-12*k);c.lineTo(13*k,-12*k);
    c.lineTo(-13*k,7*k);c.lineTo(13*k,7*k);c.stroke();
  }
  spriteArt(c,spec,animation,x,y,w,h,color=null) {
    const elapsed=(this.spriteNow||0)-animation.start;
    if(!this.assets.drawSprite?.(c,spec,animation.action,elapsed,x,y,w,h,{color,zoom:this.zoom,dpr:this.dpr,reduced:this.spriteReduced}))return false;
    this.spriteScheduler?.use(spec,animation.action,elapsed);
    return true;
  }
  armyArt(c,units,x,y,color,sigil,phase=0,group=[]) {
    const dominant=leadUnit(units);
    const animation=this.spritePlayback?.resolve('army',group,this.spriteNow,dominant)||{action:'idle',start:0};
    if(this.spriteArt(c,SPRITE_ANIMATIONS.troops[dominant],animation,x-22,y-36,44,44,color))return;
    if(this.atlas?.army(c,UNITS[dominant]?.family,x,y,color,sigil))return;
    if(this.structureArt(c,ART.units[dominant],x-22,y-36+phase,44,44,color))return;
    this.art.formation(c,{levy:familyCount({units},'infantry'),archer:familyCount({units},'ranged'),cavalry:familyCount({units},'mounted'),siege:familyCount({units},'siege')},x,y+4,color,sigil,this.zoom>.65,phase);
  }
  render() {
    if (!this.width || !this.height) return;
    const c=this.ctx,s=this.getState(), now=performance.now();
    this.assets ||= new AssetCache(()=>this.draw());
    this.geography ||= new GeographyCache();this.geographyArt ||= new GeographyArt();
    const geography=this.geography.get(s.tiles);
    this.effects ||= new BattleEffects(); this.effects.ingest(s, now);
    const reduced = this.motion.matches || this.reducedEffects;
    this.spriteNow=now;this.spriteReduced=reduced;
    this.spritePlayback ||= new SpritePlayback();this.spritePlayback.ingest(s,now);
    this.spriteScheduler ||= new SpriteScheduler(()=>this.draw());this.spriteScheduler.begin(now,reduced,document.hidden);
    this.assets.spriteRetryAt=Infinity;
    const focus=`${s.seed}:${s.turn}:${this.selected}`;
    if(this.focus!==focus){this.focus=focus;this.pulseUntil=now+650;}
    c.setTransform(this.dpr,0,0,this.dpr,0,0);
    const sea=c.createLinearGradient(0,0,this.width,this.height);sea.addColorStop(0,'#193a4a');sea.addColorStop(1,'#0e222e');c.fillStyle=sea;c.fillRect(0,0,this.width,this.height);
    c.translate(this.width/2,this.height/2);c.scale(this.zoom,this.zoom*this.pitch);c.imageSmoothingEnabled=true;c.translate(-this.x,-this.y);
    const colors=Object.fromEntries(s.kingdoms.map(h=>[h.id,h.color]));
    const inView=p=>Math.abs(p.x-this.x)<this.width/this.zoom/2+90&&Math.abs(p.y-this.y)<this.height/(this.zoom*this.pitch)/2+150;
    const onScreen=Object.values(s.tiles).filter(t=>inView(hexPixel(t)));
    // A blank hex only needs the cloud layer. Keep the full perimeter for
    // off-board ocean clipping and skip the covered terrain and object passes.
    const uncharted=onScreen.filter(t=>t.fog==='unknown');
    const visible=uncharted.length?onScreen.filter(t=>t.fog!=='unknown'):onScreen;
    const foundingCapitals=s.phase==='founding'?foundedCapitals(s):[];
    // Separate ground and object passes keep roads, borders and taller sprites coherent.
    if(!this.atlas?.landscape?.(c,visible,geography,hexPixel)){
      for(const t of visible){const p=hexPixel(t),g=geography.get(t.id);this.groundArt(c,{...t,terrain:g.ground},p.x,p.y,g.coastMask);}
    }
    this.atlas?.sandMargins?.(c,visible,geography,hexPixel,this.zoom);
    if(this.zoom>.65)for(const t of visible){
      const p=hexPixel(t);this.hex(p.x,p.y);
      c.strokeStyle=t.terrain==='water'?'#f7f4c922':this.aiming||this.selectionOnly?'#332c19ac':'#30261369';c.lineWidth=Math.max(.25,.8/this.zoom);c.stroke();
    }
    this.shore?.prepare(onScreen,geography,hexPixel,s.tiles,this.atlas?.paint);
    this.shore?.margin(c,this.zoom);
    const placements=new Map();
    for(const t of visible){
      if(!t.building||t.knownCapital)continue;
      const p=hexPixel(t),mask=geography.get(t.id).coastMask;
      const offset=mask?inland(mask,7):{x:0,y:0};
      const spot={x:p.x+offset.x,y:p.y+offset.y};
      if(t.building!=='city'){
        if(mask)spot.size=24;
        // Separate the adjacent industries from the flanks and approach road.
        for(const [dq,dr] of DIRECTIONS){
          const city=s.tiles[tileId(t.q+dq,t.r+dr)];
          if(!city||city.building!=='city'||city.knownCapital)continue;
          const detail=Math.min(1,Math.max(0,(this.citySize-56)/45));
          const side=Math.sign(p.x-hexPixel(city).x);
          spot.x+=side*(dr===0?11:5)*detail*(mask ? .3 : 1);
          spot.y+=(dr===0?8:dr<0?9:-6)*detail*(mask ? .3 : 1);
          spot.size=Math.min(spot.size||33,33-9*detail);
          break;
        }
      }
      // Two rows behind a tall keep, a mine shaft otherwise appears to
      // be cut straight into the roof of the main tower.
      if(!mask&&t.building!=='city'&&this.citySize>69){
        const front=s.tiles[tileId(t.q-1,t.r+2)];
        if(front?.building==='city'&&!front.knownCapital&&buildingLevel(front,'city')>=3){
          const room=Math.min(1,(this.citySize-69)/29);
          spot.x-=15.4*room;spot.y-=13.4*room;spot.size=Math.min(spot.size||33,33-14*room);
        }
      }
      const site=t.building==='city'&&this.shore?.sea?this.shore.cityPlacement(c,spot,this.citySize,this.pitch):spot;
      // Keep tactical markers readable at small scales. At full detail the
      // silhouette and footprint grow together through all four city tiers.
      if(t.building==='city'&&this.citySize>60){
        const size=this.keepWidth(buildingLevel(t,'city'),site.size);
        placements.set(t.id,{...site,size});
      }else placements.set(t.id,site);
    }
    this.shore?.plan?.(s,visible,placements,hexPixel,this.zoom,this.pitch);
    const clearings=new Map();
    for(const [id,spot] of placements){
      const city=s.tiles[id];
      if(city.building!=='city'||spot.gate)continue;
      const width=spot.size||this.citySize;
      const terrace=buildingLevel(city,'city')===3&&cityStyle(s.tiles,city)==='lowland';
      const gate={x:spot.x-(terrace?.03:0)*width,y:spot.y+(17-.032*width)/this.pitch};
      spot.gate=gate;
      clearings.set(id,{...gate,width});
    }
    const approach=tile=>{
      const spot=placements.get(tile.id);
      if(!spot)return hexPixel(tile);
      if(spot.gate)return spot.gate;
      if(tile.building!=='city')return {x:spot.x,y:spot.y+5/this.pitch};
      return spot;
    };
    for(const t of visible){
      if(!t.owner&&s.phase!=='founding')continue;
      const p=hexPixel(t);
      c.save();
      const coastMask=geography.get(t.id).coastMask;
      if(coastMask){c.translate(p.x,p.y);c.clip(landClipPath(coastMask),'evenodd');c.translate(-p.x,-p.y);}
      this.hex(p.x,p.y);
      if(s.phase==='founding'&&foundingCapitals.some(cap=>hexDistance(cap,t)<capitalSeparation(s))){c.fillStyle='#b83e434a';c.fill();}
      if(t.owner){c.fillStyle=colors[t.owner]+(this.layer==='borders'?'88':'0b');c.fill();}
      DIRECTIONS.forEach(([dq,dr],i)=>{
        const n=s.tiles[tileId(t.q+dq,t.r+dr)];
        if(t.owner&&n?.owner!==t.owner){this.edge(p,i);const strong=this.layer==='borders'||this.aiming||this.selectionOnly;
          c.strokeStyle=strong?'#201d15a9':'#39210955';c.lineWidth=strong?2.05:1.18;c.stroke();
          c.strokeStyle=t.owner==='redharbor'?'#a1291f':colors[t.owner];c.lineWidth=strong?1.26:.79;c.stroke();}
      });
      c.restore();
    }
    this.shore?.materials?.(c);
    const network=roadNetwork(s.tiles,visible,approach,clearings);
    this.atlas?.foundations?.(c,clearings,this.pitch,this.zoom,network.verges);
    drawRoads(c,network.strokes,this.zoom,this.shore?.paints);
    for(const t of visible){
      const p=hexPixel(t),g=geography.get(t.id);
      if(this.shore?.art?.tide&&g.hasRiver&&(g.riverMask||this.shore.springs?.length))continue;
      this.geographyArt.draw(c,this.shore&&g.coastMask?{...g,coastMask:0,mouthMask:0}:g,p.x,p.y);
    }
    this.shore?.streamBanks?.(c,this.zoom,this.pitch,network.verges);
    // All ground surfaces must be finished before anything rises above them.
    const waterMotion=this.shore?.beginMotion?.(c,this.zoom,
      !reduced&&!document.hidden&&!this.selectionOnly&&!this.pointers?.size,
      this.zoom>1.3&&visible.some(t=>t.building==='farm'&&spriteVisible(t)&&buildingLevel(t,'farm')>=3));
    drawCrossings(c,s.tiles,geography,visible,hexPixel,network.roads,this.zoom,this.atlas?.paint,this.pitch);
    const project=ids=>routePoints(ids,s.tiles,network,approach);
    // Defer instructions until buildings are drawn. The physical roads stay on the ground.
    // Interleave upright sprites by their contact with the ground. A tree
    // behind a quarry cannot cover it, but a nearer crown can hide its base.
    const objects=[];
    for(const t of visible){
      const p=hexPixel(t),g=geography.get(t.id),spot=placements.get(t.id);
      if(this.atlas&&this.layer!=='borders'&&t.fog!=='unknown'&&!t.building&&!t.project){
        const lanes=network.byTile.get(t.id)||[];
        // Distant woodland uses one grove except where a road needs
        // the individual trunk and canopy clearance checks as well.
        const detailed=this.atlas.woodland&&(this.zoom>=1.12||g.ground==='forest'&&
          (g.hasRiver||lanes.length||network.verges.overlaps(p.x,p.y-5,27,31)));
        if(detailed&&(g.ground==='forest'||lanes.length||g.hasRiver)){
          const group=planting(t,p,g,lanes,this.pitch);
          for(let index=0;index<group.length;index+=this.zoom<.6?5:this.zoom<1.12?2:1){
            const tree=group[index];
            let blocks=false;
            for(const gate of clearings.values()){
              const x=Math.abs(tree.x-gate.x),y=(tree.depth-gate.y)*this.pitch;
              if(y< -5||y>27||x>gate.width*.5+5)continue;
              if(x<13&&y<tree.size+11){blocks=true;break;}
              if(y-tree.size<3-x*.32)tree.size*=.47;
            }
            if(blocks)continue;
            if(!network.verges.fits(tree,this.pitch)){
              tree.size*=.53;
              if(tree.size<4||!network.verges.fits(tree,this.pitch))continue;
            }
            objects.push({tree,bank:!!g.coastMask,depth:tree.depth});
          }
        }
        if((g.ground==='forest'&&!detailed)||g.ground==='hills'||g.ground==='mountain'){
          const rock=outcrop(t,p,g,lanes);
          objects.push({terrain:t,p,g,rock,depth:rock?.y??p.y+(g.coastMask?7:15)});
        }
      }
      if(t.building||t.project||t.resource||t.shipyard){
        const offset=t.building==='city'?14:spot?(spot.size||33)*.28:18;
        objects.push({tile:t,p,depth:(spot?.y??p.y)+offset/this.pitch});
      }
    }
    objects.sort((a,b)=>a.depth-b.depth);
    const shipbuilding=new Map();for(const queue of s.shipQueues||[])if(!shipbuilding.has(queue.tile))shipbuilding.set(queue.tile,queue);
    const raised=[];
    const renderObject=item=>{
      if(item.tree){paintTree(c,this.atlas.woodland,item.tree,this.pitch,this.atlas.paint);return;}
      if(item.terrain){this.atlas.terrain(c,item.terrain,item.p,this.zoom,this.pitch,item.g,item.rock);return;}
      const {tile:t,p}=item;
      if(t.building&&!t.knownCapital){
        const rendered=this.shore?.docks?.get(t.id)?.ready||this.atlas?.structure(c,s,t,p,s.kingdoms.find(h=>h.id===t.owner),this.citySize,this.pitch,placements.get(t.id),this.zoom>1.3&&spriteVisible(t)?waterMotion:null)||this.structureArt(c,ART.structures[t.building]?.[buildingLevel(t,t.building)],p.x-31,p.y-45,62,62,colors[t.owner]);
        if(!rendered)this.art.building(c,t,p.x,p.y,colors[t.owner]||'#d7d3b5');
        if(t.siege){c.fillStyle='#d58e63';c.font='bold 9px system-ui';c.fillText(t.walls+(t.fortIntegrity||0)>0?'SIEGE':'BREACH',p.x,p.y+28);}
      }
      if(t.resource&&!t.building&&(this.layer==='supply'||this.zoom>4.1&&this.aiming||s.phase==='founding'&&this.zoom>.8)&&(this.layer==='supply'||t.resource!=='wood')&&!this.assets.draw(c,ART.resources[t.resource],p.x-7,p.y+9,14,14)){
        c.fillStyle='#e7d9a5';c.strokeStyle='#243a3a';c.lineWidth=2;c.font='10px Georgia';c.textAlign='center';const label={iron:'⚒',stone:'◆',food:'ˇˇˇ'}[t.resource]||'';c.strokeText(label,p.x,p.y+17);c.fillText(label,p.x,p.y+17);
      }
      if(t.project && spriteVisible(t) && t.building!=='city'&&!this.shore?.docks?.get(t.id)?.ready){
        const site=placements.get(t.id),mask=geography.get(t.id).coastMask;
        const offset=mask?inland(mask,7):{x:0,y:0};
        const adjacent=DIRECTIONS.some(([q,r])=>s.tiles[tileId(t.q+q,t.r+r)]?.building==='city');
        const patch=t.building?14:mask?20:adjacent?23:t.project.type==='town'?32:27;
        const progress=1-t.project.remaining/Math.max(1,t.project.total);
        c.save();c.translate(site?.x??p.x+offset.x,site?.y??p.y+offset.y);c.scale(1,1/this.pitch);
        if(t.building)c.translate(-8,4);
        if(constructionStage(t.project))this.constructionArt(c,progress,colors[t.owner],patch,waterMotion);
        const width=Math.max(12,patch*.73),y=patch*.24;
        c.fillStyle='#132d31';c.beginPath();c.roundRect(-width/2-1,y,width+2,3.6,1.5);c.fill();
        c.fillStyle='#f4ca71';c.fillRect(-width/2,y+.82,width*Math.max(.06,progress),1.9);c.restore();
      }
      const queue=shipbuilding.get(t.id),stage=constructionStage(queue);
      if(!t.project && stage && !this.shore?.docks?.get(t.id)?.ready && spriteVisible(t) && buildingLevel(t,'shipyard'))this.spriteArt(c,SPRITE_ANIMATIONS.construction[stage],{action:'build',start:0},p.x+10,p.y-9,22,22,colors[t.owner]);
    };
    for(const item of objects){
      const t=item.tile;
      if(this.shore?.sea&&(item.bank||t&&(t.building||t.project)&&geography.get(t.id)?.coastMask)){
        raised.push({depth:item.depth,paint:()=>renderObject(item)});
      }else renderObject(item);
    }
    this.shore?.water(c,this.zoom,waterMotion);
    this.shore?.foreground?.(c,this.zoom,raised,!!(this.aiming||this.selectionOnly));
    // The fog is drawn over already-filtered objects. Unknown tiles contain no
    // structures/resources to expose through labels, hit tests or animation.
    for(const t of visible)if(t.fog==='explored'){
      const p=hexPixel(t);this.hex(p.x,p.y);c.fillStyle='rgba(31,49,50,.52)';c.fill();
    }
    if(uncharted.length){
      drawMist(c,this.atlas?.paint?.mist,uncharted,s.tiles,hexPixel,this.zoom);
      if((this.selectionOnly||this.aiming)&&this.zoom>.28)for(const t of uncharted){
        const p=hexPixel(t);
        this.hex(p.x,p.y);c.lineWidth=.5/this.zoom;c.strokeStyle='#d8c89930';c.stroke();
      }
    }
    for(const report of s.lastSeenArmies||[]){const t=s.tiles[report.tile],p=t&&hexPixel(t);if(!p||!inView(p))continue;
      c.save();c.translate(p.x,p.y+20);c.scale(Math.max(1,.6/this.zoom),Math.max(1,.6/this.zoom));c.globalAlpha=Math.max(.3,.75-(s.turn-report.turn)*.025);c.fillStyle='#a3b2bd';c.font='10px system-ui';c.textAlign='center';c.fillText(`⚑ Last seen T${report.turn}`,0,0);c.restore();
    }
    // Show orders over buildings, but never bury a nameplate, unit or arrival badge.
    const orders=drawLandOrders(c,s,project,this,hexPixel);
    this.hits=[];
    for(const t of uncharted)if(t.knownCapital){
      capitalStandard(this,c,t,hexPixel(t),s.kingdoms.find(h=>h.id===t.knownCapital));
    }
    // A river workshop can project into a neighbouring river hex. Allow
    // clicks on its roof, below every troop, fleet and order hit target.
    if(!this.selectionOnly&&!this.aiming)for(const d of this.shore?.fronts||[]){
      if(d.hit)this.hits.push(d.hit);
    }
    for(const envoy of (s.ambassadors||[]).filter(a=>a.status!=='dead')) {
      const tile=s.tiles[envoy.tile],p=tile&&hexPixel(tile);if(!p||!inView(p))continue;
      c.save();c.translate(p.x-23,p.y+3);c.scale(Math.max(1,.6/this.zoom),Math.max(1,.6/this.zoom));
      c.fillStyle='#122c39';c.strokeStyle=colors[envoy.owner];c.lineWidth=1.3;c.beginPath();c.roundRect(-9,-11,18,23,5);c.fill();c.stroke();
      c.fillStyle=colors[envoy.owner];c.font='bold 14px Georgia';c.textAlign='center';c.fillText(envoy.status==='detained'?'⊠':'⚜',0,5);c.restore();
      this.hits.push({tile:envoy.tile,left:p.x-34,right:p.x-12,top:p.y-12,bottom:p.y+17});
    }
    this.effects.drawWorld(c,s,hexPixel,inView,now,reduced,this.zoom);
    const occupied=new Set(s.armies.map(a=>a.tile)),inside=new Set();
    if(this.atlas?.nameplate&&this.zoom>1.25&&!this.selectionOnly)for(const t of visible){
      if(!t.river||!t.name||!t.road||t.building||t.fog==='unknown'||occupied.has(t.id))continue;
      const p=hexPixel(t);
      const targeted=t.id===(this.previewOrder?.to||this.selected);
      const below=targeted?25.3*this.pitch+Math.min(7,23/this.zoom):(this.zoom>5?11:16);
      this.atlas.nameplate(c,t.name,p.x,p.y+below/this.pitch,this.zoom,this.pitch,true);
    }
    for(const t of visible.filter(t=>['city','town'].includes(t.building))){
      if(this.zoom<.65&&!t.capital)continue;const p=placements.get(t.id)||hexPixel(t),label=(t.name||'Town')+(s.controllers&&isHumanHouse(s,t.owner)?' · HUMAN':'');
      if(this.atlas?.nameplate&&!t.knownCapital&&(this.zoom>=1.02||t.capital)){
        // On a phone's full map a nameplate could hide several neighboring
        // capitals. Mark the site with its colors and retain the troop count.
        if(this.zoom<.255){
          capitalStandard(this,c,t,p,s.kingdoms.find(h=>h.id===t.owner),true);
          continue;
        }
        const d=this.shore?.docks?.get(t.id),town=t.building==='town';
        const off=town?16:t.road?26+Math.min(9,17/this.zoom):21;
        const x=d?.ready?d.label.x:p.x;
        const y=this.zoom<1.02?p.y+Math.max(18/this.zoom,off)/this.pitch:
          d?.ready?d.label.y:p.y+off/this.pitch;
        const hold=!town?s.armies.filter(a=>a.tile===t.id&&a.owner===t.owner&&spriteVisible(t)):[];
        const garrison=hold.reduce((n,a)=>n+sizeOf(a),0);
        if(garrison)inside.add(t.id);
        const {width,height,x:labelX=x}=this.atlas.nameplate(c,label,x,y,this.zoom,this.pitch,town,colors[t.owner],garrison,this.selected===t.id);
        if(t.project&&spriteVisible(t)&&!town){
          const progress=Math.max(.02,1-t.project.remaining/Math.max(1,t.project.total));
          c.save();c.translate(labelX-width*.84,y+height);
          c.fillStyle='#0e2628';c.fillRect(0,0,width*1.68,4/this.zoom/this.pitch);
          c.fillStyle='#f4ca71';c.fillRect(0,0,width*1.68*progress,3/this.zoom/this.pitch);c.restore();
        }
        if(width&&!this.selectionOnly&&!this.aiming)this.hits.push({tile:t.id,left:labelX-width,right:labelX+width,top:y-height,bottom:y+height});
        continue;
      }
      if(t.building==='city'&&!t.knownCapital&&this.atlas?.atlas&&this.zoom>=1.1){
        const level=buildingLevel(t,'city'),size=p.size||this.citySize;
        const y=p.y+(17-size*(level===1 ? .385 : .44))/this.pitch,scale=size/122;
        c.save();c.translate(p.x,y);c.scale(scale,scale/this.pitch);
        const w=this.atlas.ribbon(c,label,colors[t.owner],level);c.restore();
        if(!this.selectionOnly&&!this.aiming)this.hits.push({tile:t.id,left:p.x-w*scale,right:p.x+w*scale,top:y-8*scale/this.pitch,bottom:y+8*scale/this.pitch});
        continue;
      }
      // Move a town's ribbon to the foot of the settlement if the rank
      // immediately behind it has a standard or a plinth in the way.
      const crowded=t.building==='town'&&(occupied.has(tileId(t.q,t.r-1))||occupied.has(tileId(t.q+1,t.r-1)));
      const labelY=p.y+(crowded?19:t.building==='city'?-35:-25);
      c.save();c.translate(p.x,labelY);const scale=Math.max(.78,.94/this.zoom);c.scale(scale,scale);
      c.font=t.capital?'bold 10px Georgia':'9px Georgia';c.textAlign='center';const w=c.measureText(label).width;
      if(!this.selectionOnly&&!this.aiming)this.hits.push({tile:t.id,left:p.x-(w/2+7)*scale,right:p.x+(w/2+7)*scale,top:labelY-10*scale,bottom:labelY+6*scale});
      c.fillStyle='#ffedbfdc';c.beginPath();c.roundRect(-w/2-7,-10,w+14,16,3);c.fill();c.strokeStyle='#614721';c.lineWidth=.8;c.stroke();c.fillStyle=colors[t.owner]||'#ae8841';c.fillRect(-w/2-3,5,w+6,1.5);c.fillStyle='#292216';c.fillText(label,0,1);c.restore();
    }
    if(!this.selectionOnly&&!this.aiming&&!this.previewOrder&&this.zoom>.49){
      const viewer=localHouseId(s),marked=new Map();
      for(const marker of strategicMarkers(s,viewer)){
        const t=s.tiles[marker.tileId],p=t&&(placements.get(t.id)||hexPixel(t));
        if(!p||!inView(p))continue;
        const owner=s.kingdoms.find(k=>k.id===(marker.house||viewer));
        const n=marked.get(t.id)||0;
        if(n>=2)continue;
        fieldMarker(this,c,marker,owner,t,p,n?-18:0,network.verges);
        marked.set(t.id,n+1);
      }
    }
    if(this.selectionOnly&&s.tiles[this.hovered]&&this.hovered!==this.selected){const p=hexPixel(s.tiles[this.hovered]);this.hex(p.x,p.y,24);c.strokeStyle='#e1d9b9';c.lineWidth=1.5;c.stroke();}
    // Final world passes: selection above buildings and labels, then troops.
    const selected=s.tiles[this.previewOrder?.to||this.selected];
    if(selected&&!(selected.building==='city'&&this.atlas?.atlas)){
      const p=hexPixel(selected),pulse=reduced?0:Math.max(0,(this.pulseUntil-now)/650);
      const accent=this.previewOrder?.order==='attack'?'#ff7851':'#ffcc43';
      const scale=Math.min(2,1/this.zoom);
      this.hex(p.x,p.y,23.7);c.lineWidth=6*scale;c.strokeStyle='#472b13cd';c.stroke();
      c.lineWidth=3.9*scale;c.strokeStyle=accent;c.stroke();
      c.lineWidth=1.5*scale;c.strokeStyle='#fff0b4';c.stroke();
      if(pulse){this.hex(p.x,p.y,24+(1-pulse)*12);c.globalAlpha=pulse*.55;c.stroke();c.globalAlpha=1;}
    }
    const grouped=new Map(),offsets=new Map(),troopBadges=[];
    for(const army of s.armies){const key=`${army.tile}:${army.owner}`;if(!grouped.has(key))grouped.set(key,[]);grouped.get(key).push(army);}
    const stackDepth=new Map();
    for(const [army] of grouped.values())stackDepth.set(army.tile,(stackDepth.get(army.tile)||0)+1);
    for(const group of [...grouped.values()].sort(([a],[b])=>s.tiles[a.tile]?.r-s.tiles[b.tile]?.r)){
      const army=group[0],tile=s.tiles[army.tile];if(!spriteVisible(tile))continue;const p=hexPixel(tile);if(!inView(p))continue;
      const row=offsets.get(army.tile)||0;offsets.set(army.tile,row+1);
      const selected=group.some(a=>a.id===this.armyId),total=group.reduce((n,a)=>n+sizeOf(a),0),color=colors[army.owner];
      const garrison=tile.building==='city'&&this.atlas?.atlas;
      if(garrison&&inside.has(tile.id)&&army.owner===tile.owner)continue;
      const coastal=geography.get(tile.id)?.coastMask;
      if(garrison&&placements.has(tile.id)){
        const spot=placements.get(tile.id);p.x=spot.x;p.y=spot.y;
      }else if(coastal){
        const shift=inland(coastal,1.15);
        p.x+=shift.x;p.y+=shift.y;
      }
      const badgeScale=Math.max(.43,.68/this.zoom), badgeY=p.y+(garrison?3:0)/this.pitch+row*11;
      const hit={tile:army.tile,left:p.x-19*badgeScale,right:p.x+19*badgeScale,top:badgeY-8*badgeScale/this.pitch,bottom:badgeY+12*badgeScale/this.pitch};
      const units=Object.fromEntries(Object.keys(UNITS).map(u=>[u,group.reduce((n,a)=>n+(a.units[u]||0),0)]));
      if(!garrison&&this.atlas?.miniatures){
        const house=s.kingdoms.find(h=>h.id===army.owner)||{color};
        const leader=leadUnit(units),animation=this.spritePlayback.resolve('army',group,now,leader);
        const elapsed=now-animation.start,depth=stackDepth.get(army.tile);
        const size=(coastal?32:36)/(depth===1?1:1.45);
        const x=p.x+(row-(depth-1)/2)*Math.min(21,40/depth);
        // The plinth centre, not the middle of the flag and rider, owns the hex.
        const base=p.y+size*.078/this.pitch;
        const plateY=base+size*.019/this.pitch;
        const scale=Math.min(152/this.zoom,Math.max(size,Math.min(66,41/this.zoom)))/100;
        const half=Math.max(size*.39,scale*markerWidth(total)/2);
        let wave=0;
        // A flourish on a new order should not keep rebuilding the whole
        // world throughout a multi-turn march.
        if(!reduced&&animation.action!=='idle'&&elapsed<1250&&this.zoom>.85){
          this.spriteScheduler.use(SPRITE_ANIMATIONS.troops[leader],animation.action,elapsed);
          wave=Math.sin(elapsed*.01)*(1-elapsed/1250)*(animation.action==='attack' ? .063 : .036);
        }
        c.save();c.translate(x,base);c.scale(size/100,size/100/this.pitch);
        const dye=drawMiniature(c,this.atlas.miniatures,leader,house,selected,wave,this.atlas.paint);c.restore();
        troopBadges.push(()=>{
          this.hits.push({tile:army.tile,left:x-half,right:x+half,top:base-size*.69/this.pitch,bottom:plateY+15*scale/this.pitch});
          c.save();c.translate(x,plateY);c.scale(scale,scale/this.pitch);
          drawPlaque(c,dye,total,selected);c.restore();
        });
        continue;
      }
      if(!garrison){
        c.save();
        if(this.shore?.sea&&tile.terrain!=='water')c.clip(this.shore.land,'evenodd');
        c.translate(p.x,p.y+row*23);c.scale(1,1/this.pitch);
        this.armyArt(c,units,0,0,color,s.kingdoms.find(h=>h.id===army.owner).sigil,0,group);c.restore();
      }
      troopBadges.push(() => {
        this.hits.push(hit);
        c.save();c.translate(p.x,badgeY);c.scale(badgeScale,badgeScale/this.pitch);
        c.fillStyle='#081c2999';c.beginPath();c.ellipse(2,7,22,7,0,0,Math.PI*2);c.fill();
        c.beginPath();c.roundRect(-19,-8,38,20,4);const plate=c.createLinearGradient(0,-8,0,12);plate.addColorStop(0,'#344b55');plate.addColorStop(1,'#102932');c.fillStyle=plate;c.fill();c.strokeStyle=selected?'#fff0b5':color;c.lineWidth=selected?2:1.3;c.stroke();
        c.fillStyle=color;c.beginPath();c.moveTo(-16,-5);c.lineTo(-8,-5);c.lineTo(-8,3);c.lineTo(-12,7);c.lineTo(-16,3);c.closePath();c.fill();
        c.fillStyle='#132936';c.font='bold 8px Georgia';c.textAlign='center';c.fillText(s.treaties?.some(t=>t.type==='vassalage'&&t.vassal===army.owner&&t.expires>s.turn)?'♛':group.some(a=>familyCount(a,'siege'))?'♜':group.some(a=>familyCount(a,'mounted'))?'♞':'⚔',-12,2);
        c.font='bold 11px system-ui';c.fillStyle='#fff1d0';c.fillText(total,5,6);c.restore();
      });
    }
    // Rest a surveyor's glass beside a discovered rich region. Leave the
    // road, troop totals and the intended destination clear during orders.
    if(!this.aiming&&!this.selectionOnly&&!this.previewOrder&&this.zoom>=.35){
      for(const marker of premiumMapMarkers(s)){
        const t=s.tiles[marker.tile],p=t&&(placements.get(t.id)||hexPixel(t));
        if(!p||!inView(p))continue;
        fieldMarker(this,c,{...marker,type:'survey'},null,t,p,0,network.verges);
      }
    }
    if(s.fleets?.length||s.lastSeenFleets?.length)drawFleets(this,c,s,hexPixel,inView,colors,waterMotion);
    if(!this.selectionOnly&&!this.aiming&&!this.previewOrder&&this.zoom>=.95&&s.intelligence?.letters?.length)
      this.mailPins(c,s,inView);
    drawOrderIndicators(this,c,s,hexPixel,inView,orders);
    // Troop counts are the final world overlay, above selections and area names.
    for(const drawBadge of troopBadges)drawBadge();
    c.setTransform(this.dpr,0,0,this.dpr,0,0);
    const vignette=c.createRadialGradient(this.width/2,this.height/2,this.height*.3,this.width/2,this.height/2,Math.max(this.width,this.height)*.7);vignette.addColorStop(0,'#061b2400');vignette.addColorStop(1,'#06111a33');c.fillStyle=vignette;c.fillRect(0,0,this.width,this.height);
    this.effects.drawResults(c,s,this.width,this.height,now);
    waterMotion?.finish();
    if(!document.hidden&&((!reduced&&now<this.pulseUntil)||this.effects.animating(now,reduced)))this.draw();
    this.spriteScheduler.defer(this.assets.spriteRetryAt-Date.now());this.spriteScheduler.end();
    // A single expiry timer clears a result without running idle animation.
    if(this.effects.results.length&&!this.resultTimer)this.resultTimer=setTimeout(()=>{this.resultTimer=null;this.draw();},5600);
  }
}
