import { drawSigns, hunterLabel } from './hunt-signs.mjs';
import * as T from './three.module.js';
import { ModelBatch } from './models.mjs';
import { generateWorld } from './worlds.mjs';
import { Props, terrain } from './renderer-land.mjs';
import { isWall, WALL_DIRECTIONS } from './walls.mjs';
import { TOWERS } from './battlefield.mjs';
import { roofHeight } from './climb-heights.mjs';

const {clamp,lerp}=T.MathUtils;
const tilt=.69, lift=Math.sqrt(1-tilt*tilt), tau=Math.PI*2;
const lights={ generator:'#ffb858',repair:'#99efb6',shield:'#8cd9ff',farm:'#ffbe66',rabbit:'#ffe2a8',drum:'#ff945c',watchtower:'#ffc376',decoy:'#ff9650' };
const glowColors={tesla:'#80e9ff',laser:'#ff6e64',web:'#b8edff',rocket:'#ffad40',heal:'#8affbb',shield:'#98dcff',slime:'#a4f236',repair:'#93fbd3',mend:'#a9ff85','stink-cloud':'#d4fb64'};
const palette=['#54d4cb','#ffa656','#bd96ff','#f8de7e'];
const canvasElement=()=>document.createElement('canvas');

function stage(canvas) {
  const gl=new T.WebGLRenderer({canvas,alpha:false,antialias:true,powerPreference:'high-performance'});
  const scene=new T.Scene();
  scene.background=new T.Color('#132733');
  const sun=new T.DirectionalLight('#ffe0b2',2.08);
  const sky=new T.HemisphereLight('#ddeafa','#93604d',1.73);
  sun.castShadow=true;
  sun.shadow.mapSize.set(1024,1024);
  Object.assign(sun.shadow.camera,{left:-14,right:14,bottom:-14,top:14,near:.5,far:75});
  sun.shadow.normalBias=.025;
  sun.shadow.bias=-.00032;
  gl.shadowMap.type=T.PCFSoftShadowMap;
  scene.add(sky,sun,sun.target);
  const models=new ModelBatch(scene), land=new Props(scene), animated=new Props(scene);
  const lamps=Array.from({length:3},()=>{
    const light=new T.PointLight('#ffba56',0,5,1.5);
    scene.add(light);
    return light;
  });
  return { gl,scene,models,land,animated,sun,sky,lamps,
    illuminate(x,z,active,time) {
      sun.position.set(x-11,17,z+5);
      sun.target.position.set(x,0,z);
      lamps.forEach((lamp,i)=>{
        const item=active[i];
        if(!item){ lamp.intensity=0; return; }
        lamp.position.set(item.x,item.y+.3,item.z);
        lamp.color.set(item.color);
        lamp.intensity=(item.strength || 3.1)*(1+.06*Math.sin(time*.007+i));
      });
    },
    dispose() {
      models.dispose();land.dispose();animated.dispose();
      sun.shadow.dispose();gl.dispose();
      // These offscreen and title canvases are retired, never rebound to another renderer.
      gl.forceContextLoss?.();
    },
  };
}

function resize(gl,width,height,low) {
  const pixelRatio=Math.min(window.devicePixelRatio||1,low?1:1.7,Math.sqrt((low?1100000:3000000)/(width*height)));
  const w=Math.round(width*pixelRatio),h=Math.round(height*pixelRatio);
  if(gl.domElement.width!==w||gl.domElement.height!==h) gl.setSize(w,h,false);
  return pixelRatio;
}

export class HuntBoard {
  constructor(canvas,minimap) {
    this.render=stage(canvasElement());
    this.canvas=canvas;
    this.ctx=canvas.getContext('2d',{alpha:false});
    this.minimap=minimap;
    this.mini=minimap.getContext('2d');
    this.camera={x:0,y:0,zoom:1,follow:true,rotation:0};
    this.lens=new T.OrthographicCamera(-1,1,1,-1,.1,300);
    this.abort=new AbortController();
    this.touches=new Map();
    this.bindGestures();
    this.rotate(0);
  }
  dispose() { this.abort.abort(); this.render.dispose(); }
  reset(mapId,seed,map) {
    this.map=map?.tiles?map:generateWorld(mapId,seed);
    const cave=this.map.theme==='underground', cold=this.map.theme==='winter';
    this.render.sky.color.set(cave ? '#94cbea' : '#dee9fe');
    this.render.sun.color.set(cave ? '#85c4ea' : cold ? '#f2efec' : '#ffdcac');
    this.state=null; this.previous=new Map(); this.facings=new Map(); this.fallen=[];
    this.effects=[];this.prints=[];this.stepCell=-1;this.eventId=0;
    this.lastFrame=0;this.lastMini=-Infinity;this.lastTerrain=-Infinity;
    this.performanceDebt=0;this.economy=false;
    this.touches.clear();
    this.tileX=0;
    this.terrainSignature='';
    Object.assign(this.camera,this.map.playerSpawns[0],{follow:true,rotation:0});
    this.rotate(0);
    this.atlas=canvasElement();
    this.atlas.width=this.atlas.height=this.map.size;
    this.ink=this.atlas.getContext('2d');
    this.pixels=this.ink.createImageData(this.map.size,this.map.size);
    this.mist=canvasElement();
    this.mist.width=this.mist.height=this.map.size;
    this.haze=this.mist.getContext('2d');
    this.mask=this.haze.createImageData(this.map.size,this.map.size);
    this.mask.data.fill(255);
  }
  rotate(steps) {
    this.camera.rotation=(this.camera.rotation+steps+4)%4;
    const angle=Math.PI/4+this.camera.rotation*Math.PI/2;
    this.cos=Math.cos(angle);this.sin=Math.sin(angle);
  }
  toWorld(dx,dy) {
    for(let i=0;i<this.camera.rotation;i++) [dx,dy]=[dy,-dx];
    return [dx,dy];
  }
  scale(direction) { this.camera.zoom=clamp(this.camera.zoom*(direction>0?1.16:1/1.16),.55,2.3); }
  ending(status){
    const player=this.state.players.find(p=>p.id===this.localId);
    const cat=this.fallen.find(f=>f.e.type==='cat')?.e;
    const focus=(status==='won'&&cat)||player;
    if(!focus)return;
    this.camera.follow=false;
    this.endingShot={start:performance.now(),x:this.camera.x,y:this.camera.y,zoom:this.camera.zoom,focus,won:status==='won'};
  }
  pan(x,y) {
    if(!this.map)return;
    Object.assign(this.camera,{x:clamp(x,0,this.map.size-1),y:clamp(y,0,this.map.size-1),follow:false});
  }
  bindGestures() {
    const touches=this.touches;
    const on=(name,cb)=>this.canvas.addEventListener(name,cb,{signal:this.abort.signal});
    const pair=()=>{
      const [a,b]=touches.values();
      return {x:(a.x+b.x)*.5,y:(a.y+b.y)*.5,d:Math.max(10,Math.hypot(a.x-b.x,a.y-b.y))};
    };
    on('pointerdown',e=>{
      if(e.pointerType==='touch' && this.touch!==false) touches.set(e.pointerId,{x:e.offsetX,y:e.offsetY});
    });
    on('pointermove',e=>{
      if(!touches.has(e.pointerId)) return;
      const old=touches.size===2 && this.tileX && pair();
      touches.set(e.pointerId,{x:e.offsetX,y:e.offsetY});
      if(!old)return;
      const current=pair();
      this.camera.zoom=clamp(this.camera.zoom*current.d/old.d,.55,2.3);
      const a=this.coordinates(old.x,old.y),b=this.coordinates(current.x,current.y);
      this.pan(this.camera.x+a.x-b.x,this.camera.y+a.y-b.y);
    });
    for(const name of ['pointerup','pointercancel','lostpointercapture']) on(name,e=>touches.delete(e.pointerId));
  }
  project(x,y,height=0) {
    height+=this.map.elevation(x,y);
    const dx=x-this.camera.x,dy=y-this.camera.y;
    return [this.width*.5+this.unit*(dx*this.cos-dy*this.sin),
      this.height*.5+this.unit*((dx*this.sin+dy*this.cos)*tilt-height*lift)];
  }
  coordinates(screenX,screenY) {
    const u=(screenX-this.width*.5)/this.unit, v=(screenY-this.height*.5)/(this.unit*tilt);
    const x=this.camera.x+u*this.cos+v*this.sin,y=this.camera.y-u*this.sin+v*this.cos;
    let h=0;
    for(let i=0;i<8;i++){
      const next=this.map.elevation(x+h*this.sin,y+h*this.cos)*lift/tilt;
      if(Math.abs(h-next)<1e-6)break;
      h=next;
    }
    return {x:x+h*this.sin,y:y+h*this.cos};
  }
  push(state,events,id) {
    const now=performance.now();
    if(this.state?.tick!==state.tick) {
      this.duration=this.state?clamp(now-this.received,45,150):50;
      this.received=now;
      this.previous.clear();
      for(const group of ['players','enemies','allies','projectiles'])
        for(const e of this.state?.[group]||[]) this.previous.set(e.id,e);
      for(const mouse of state.players) {
        const prev=this.previous.get(mouse.id);
        if(!prev?.hp||!mouse.hp||prev.climbPhase==='land')continue;
        if(mouse.climbPhase==='land'||(prev.climbPhase==='down'&&!mouse.climbPhase)) {
          this.effects.push({type:'landing',x:mouse.x,y:mouse.y,h:mouse.climbHeight||0,born:now+this.duration});
        }
      }
    }
    const player=state.players.find(p=>p.id===id);
    if(!this.state&&player) Object.assign(this.camera,{x:player.x,y:player.y});
    this.state=state; this.localId=id;
    const live=new Set([...(state.enemies||[]),...state.allies,...state.players].map(e=>e.id));
    for(const key of this.facings.keys())if(!live.has(key))this.facings.delete(key);
    if(player?.hp&&!player.climbHeight&&(!player.climbPhase||player.climbPhase==='land')){
      const x=Math.round(player.x),z=Math.round(player.y),cell=z*this.map.size+x;
      if(cell!==this.stepCell){
        this.stepCell=cell;
        const surface=this.map.surface(x,z);
        if(surface==='flour'||surface==='snow'){
          this.prints.push({x:player.x,z:player.y,angle:player.facing??0,at:state.time,life:surface==='snow'?18000:10500});
          if(this.prints.length>96)this.prints.shift();
        }
      }
    }
    const recent=[];
    for(const event of events||[]) {
      if(event.id<=this.eventId)continue;
      this.eventId=event.id;
      if(state.time-event.time>420||event.reason==='expired')continue;
      recent.push(event);
      if(event.type==='defeat') {
        const e=this.previous.get(event.entityId);
        if(e && event.kind!=='mouse') this.fallen.push({e,time:now,category:e.ownerId?'ally':'enemy'});
        this.facings.delete(event.entityId);
      }
      if(['impact','damage','attack','build','upgrade','heal','activation','collect','destroy','revive','shield-break'].includes(event.type)) {
        this.effects.push({...event,born:now});
      }
    }
    if(this.effects.length>96)this.effects.splice(0,this.effects.length-96);
    if(this.fallen.length>16)this.fallen.splice(0,this.fallen.length-16);
    return recent;
  }
  at(e) {
    const prev=this.previous.get(e.id);
    const t=this.fraction;
    if(!prev || t>=1 || Math.abs(e.x-prev.x)+Math.abs(e.y-prev.y)>4)return e;
    const p={x:lerp(prev.x,e.x,t),y:lerp(prev.y,e.y,t)};
    if(e.climbPhase||prev.climbPhase){
      p.climbHeight=lerp(prev.climbHeight||0,e.climbHeight||0,t);
      // Finish the pull-up or drop at the same instant the feet make contact.
      const finish=prev.climbPhase!==e.climbPhase && (prev.climbPhase==='up'||prev.climbPhase==='down'
        ||(prev.climbPhase==='land'&&!e.climbPhase));
      p.climbPhase=finish?prev.climbPhase:e.climbPhase;
      const start=p.climbPhase===prev.climbPhase?prev.climbProgress||0:0;
      p.climbProgress=lerp(start,finish?1:e.climbProgress||0,t);
    }
    return p;
  }
  seen(e) { return this.state.visible?.[Math.round(e.y)*this.map.size+Math.round(e.x)] ?? true; }
  setCamera(now,settings) {
    const {camera,lens,width,height}=this;
    this.touch=settings.touch;
    this.fraction=clamp((now-this.received)/this.duration,0,1);
    this.dt=Math.min(100,now-(this.lastFrame||now-16));
    this.lastFrame=now;
    this.player=this.state.players.find(p=>p.id===this.localId);
    if(this.endingShot){
      const s=this.endingShot, progress=clamp((now-s.start)/1450,0,1);
      const eased=1-(1-progress)**3;
      camera.x=lerp(s.x,s.focus.x,eased);
      camera.y=lerp(s.y,s.focus.y,eased);
      camera.zoom=lerp(s.zoom,s.won?1.7:.76,eased);
    }
    if(this.player&&camera.follow) {
      const target=this.at(this.player);
      const factor=settings.reduced ? 1 : 1-Math.exp(-this.dt/48);
      camera.x=lerp(camera.x,target.x,factor);
      camera.y=lerp(camera.y,target.y,factor);
    }
    const chase = !settings.reduced && camera.follow && this.player?.detection==='chased';
    this.pullback=lerp(this.pullback??1,chase ? .9 : 1,1-Math.exp(-this.dt/240));
    this.unit=Math.max(31,Math.min(66,Math.max(width/26,height/18)))*camera.zoom*this.pullback;
    this.tileX=this.unit*Math.SQRT1_2; this.tileY=this.tileX*tilt;
    lens.right=width/this.unit*.5; lens.left=-lens.right;
    lens.top=height/this.unit*.5; lens.bottom=-lens.top;
    lens.position.set(camera.x+this.sin*lift*100,tilt*100,camera.y+this.cos*lift*100);
    lens.lookAt(camera.x,0,camera.y);
    lens.updateProjectionMatrix();
    const radius=Math.ceil((lens.right+lens.top/tilt)*Math.SQRT1_2+4);
    const x=Math.round(camera.x),z=Math.round(camera.y);
    this.bounds={left:Math.max(0,x-radius),right:Math.min(this.map.size-1,x+radius),
      top:Math.max(0,z-radius),bottom:Math.min(this.map.size-1,z+radius)};
  }
  inView(p) {
    const {left,right,bottom,top}=this.bounds;
    return p.x>=left && p.x<=right && p.y>=top && p.y<=bottom;
  }
  landscape(now,low,reduced) {
    const {camera,bounds,state}=this;
    const {land,animated}=this.render;
    const key=[Math.round(camera.x),Math.round(camera.y),camera.rotation,bounds.left,bounds.right,low,this.tileX<18].join('/');
    if(this.terrainSignature!==key || (now-this.lastTerrain>=125 && this.landTick!==state.tick)) {
      // Vision can change while the camera is still, e.g. an ally opens a new room.
      // Cheap digest of just this view avoids rebuilding quiet terrain every frame.
      let digest=0;
      if(state.visible)for(let y=bounds.top;y<=bounds.bottom;y++){
        let i=y*this.map.size+bounds.left;
        for(let x=bounds.left;x<=bounds.right;x++,i++)
          digest=Math.imul(digest,31)+(state.visible[i]?2:state.explored?.[i]||0)|0;
      }
      if(this.terrainSignature!==key||this.digest!==digest) {
        terrain(land,this,bounds,low);
        this.shapeMist();
      }
      this.digest=digest;this.terrainSignature=key; this.lastTerrain=now; this.landTick=state.tick;
    }
    animated.begin();
    for(const f of state.finds||[]){
      if(!this.inView(f))continue;
      const color={crate:'#ffd788',blueprint:'#78e7fe',relic:'#89ffbb'}[f.kind];
      if(f.kind==='crate')animated.crate(f.x,0,f.y,.7);
      else {
        animated.item('drum',f.x,.16,f.y,.6,.32,.6,'#865037');
        animated.item('light',f.x,.65+(reduced?0:.1*Math.sin(now*.003)),f.y,.35,.35,.35,color,.78,reduced?0:now*.001,.78);
      }
    }
    for(const {x,y,z,side} of land.wheels) animated.wheel(x,y,z,.96,reduced?0:now*.0004,side);
    this.prints=this.prints.filter(p=>state.time-p.at<p.life);
    for(const p of this.prints) {
      if(!this.seen({x:p.x,y:p.z}))continue;
      for(const step of [-1,1]){
        const s=Math.sin(p.angle),c=Math.cos(p.angle);
        const f=.1*(1-(state.time-p.at)/p.life);
        animated.item('head',p.x+step*(c*.16-s*.085),this.map.elevation(p.x,p.z)+.016,p.z+step*(s*.16+c*.085),1.4*f,.015,f,'#8c7c6a',0,-p.angle);
      }
    }
    if(!low&&!reduced) {
      const snow=this.map.theme==='winter';
      for(const landing of this.effects) {
        if(landing.type!=='landing'||!this.inView(landing))continue;
        const age=(now-landing.born)/300;
        if(age<0||age>=1)continue;
        const {x,y,h}=landing, ground=this.map.elevation(x,y)+h;
        for(let i=0;i<7;i++) {
          const a=tau*i/7, distance=.1+age*(.42+.14*Math.sin(i*3.2)), size=.09*(1-age);
          animated.item('head',x+distance*Math.cos(a),ground+.035+.14*Math.sin(Math.PI*age),
            y+distance*Math.sin(a),size*1.4,size,size,snow?'#ebf8ff':'#f0d09f');
        }
      }
      for(let i=0;i<72;i++) {
        const x=Math.floor(camera.x)+(i*3.427)%22-11+.23*Math.sin(i+now*.001);
        const z=Math.floor(camera.y)+(i*7.761)%22-11;
        if(!this.seen({x,y:z})) continue;
        const h=3-((i*7.52+now*(snow?.0012:.0003))%3),s=snow?.036:.022;
        animated.item('light',x,h,z,s,s,s,snow?'#eefaff':'#f4dc9e');
      }
    }
    animated.end();
  }
  shapeMist() {
    const {bounds,map,state,mask}=this;
    const {size}=map;
    const d=mask.data;
    const ink=(x,z,i)=>{
      const seen=state.visible?.[i]??true;
      const explored=state.explored?.[i];
      const a=seen ? 0 : explored ? .38 : 1;
      const b=(Math.sin(x*.89+z*.48)+Math.sin(z*.63-x*.17)+2)*2.3;
      d[i*4]=12+b;d[i*4+1]=23+b*1.5;d[i*4+2]=33+b*1.7;
      // Feather just the perimeter. Never expose unseen geometry.
      const left=!state.explored?.[i-1],right=!state.explored?.[i+1];
      const up=!state.explored?.[i-size],down=!state.explored?.[i+size];
      const weight=map.tiles[z][x]==='#' ? 11 : 56;
      let opacity=255*a+(left+right+up+down)*weight;
      if(!seen && !explored) {
        // Rear wall furniture projects above its ground cell. Let the parapet
        // and millwork show through the mist, without drawing hidden cells.
        const u=Math.sign(this.sin),v=Math.sign(this.cos);
        const wall=(a,b)=>map.tiles[b]?.[a]==='#' && state.visible?.[b*size+a];
        if(wall(x+u,z)||wall(x,z+v)||wall(x+u,z+v)) opacity=50;
        else if(wall(x+2*u,z+v)||wall(x+u,z+2*v)||wall(x+2*u,z+2*v)) opacity=135;
      }
      d[i*4+3]=opacity;
    };
    for(let z=bounds.top;z<=bounds.bottom;z++)
      for(let x=bounds.left;x<=bounds.right;x++) ink(x,z,z*size+x);
    this.haze.putImageData(mask,0,0,bounds.left,bounds.top,bounds.right-bounds.left+1,bounds.bottom-bounds.top+1);
  }
  drawMist() {
    const {ctx,cos,sin,unit,bounds}=this;
    const [ox,oy]=this.project(-.5,-.5);
    const {left,top,right,bottom}=bounds;
    ctx.save();
    ctx.transform(cos*unit,sin*unit*tilt,-sin*unit,cos*unit*tilt,ox,oy);
    ctx.imageSmoothingEnabled=true;
    ctx.drawImage(this.mist,left,top,right-left+1,bottom-top+1,left,top,right-left+1,bottom-top+1);
    ctx.restore();
  }
  populate(now,low,reduced,target) {
    const {state,render}=this;
    const active=render.land.lamps.slice();
    const cells=new Set();
    const connects=e=>isWall(e.type)||e.type==='gate';
    for(const e of state.structures) if(connects(e))cells.add(e.y*this.map.size+e.x);
    if(target?.available&&connects(target)) cells.add(target.y*this.map.size+target.x);
    const links=e=>WALL_DIRECTIONS.filter(d=>cells.has((e.y+d.y)*this.map.size+e.x+d.x));
    const models=render.models;
    models.begin(state.time+this.fraction*50,reduced,low);
    this.labels=[];
    const colors=new Map(state.players.map((e,i)=>[e.id,palette[i%4]]));
    const local=this.player?.hp&&this.at(this.player);
    const draw=(e,category)=>{
      if(!this.inView(e))return;
      const p=this.at(e);
      const options={x:p.x,z:p.y,y:this.map.elevation(p.x,p.y)};
      if(category==='building') {
        if(connects(e)) options.links=links(e);
        if(lights[e.type]&&!(e.disabledUntil>state.time) && !(e.readyAt>state.time))
          active.push({x:e.x,z:e.y,y:.8,color:lights[e.type]});
        if(e.type==='gate')options.open=state.players.concat(state.allies).some(a=>Math.hypot(e.x-a.x,e.y-a.y)<.77);
        if(e.readyAt>state.time) options.ghost=true;
        else if(local&&!options.open){
          // Only fade a foreground face that crosses the mouse's torso in
          // screen space. Keep full-size rooftops and connected wall rails.
          const dx=e.x-local.x,dy=e.y-local.y;
          const front=dx*this.sin+dy*this.cos;
          if(front>.08&&front<2.5&&Math.abs(dx*this.cos-dy*this.sin)<.44) {
            const torso=this.map.elevation(local.x,local.y)+(local.climbHeight||0)+.4;
            options.occluded=options.y+roofHeight(e)>torso+Math.max(0,front-.28)*tilt/lift;
          }
        }
      } else if(category!=='cheese') {
        if(category==='mouse'&&p.climbPhase){
          options.y+=p.climbHeight||0;
          if(p!==e)e={...e,...p};
        }
        let angle=e.facing??0;
        if(e.windupUntil>state.time && Number.isFinite(e.attackX)) angle=Math.atan2(e.attackY-e.y,e.attackX-e.x);
        else if(Math.hypot(e.vx||0,e.vy||0)>.02)angle=Math.atan2(e.vy,e.vx);
        const last=this.facings.get(e.id)??angle;
        options.facing=reduced?angle:last+Math.atan2(Math.sin(angle-last),Math.cos(angle-last))*(1-Math.exp(-this.dt/65));
        this.facings.set(e.id,options.facing);
        if(category!=='enemy')options.color=colors.get(e.ownerId||e.id);
      }
      if (e.emergingUntil > state.time && !reduced) options.y -= (e.emergingUntil-state.time)/500;
      if (e.concealed) options.scale = .72;
      models.draw(e,category,options);
      if(category!=='cheese') this.labels.push({e,p,category});
    };
    for(const e of state.pickups) if(this.seen(e))draw(e,'cheese');
    for(const e of state.structures)draw(e,'building');
    if(target&&this.inView(target)&&this.seen(target))
      models.draw({...target,id:'planning',hp:1,maxHp:1},'building',{x:target.x,z:target.y,y:this.map.elevation(target.x,target.y),ghost:target.available||'invalid',links:connects(target)?links(target):[]});
    for(const e of state.enemies)if(this.seen(e))draw(e,'enemy');
    for(const e of state.allies)draw(e,'ally');
    for(const e of state.players)draw(e,'mouse');
    this.fallen=this.fallen.filter(({e,time,category})=>{
      const dead=Math.max(0,now-time)/(e.type==='cat'?1250:450);
      if(reduced||dead>=1)return false;
      if(this.inView(e)&&this.seen(e))models.draw(e,category,{x:e.x,z:e.y,y:this.map.elevation(e.x,e.y),dead});
      return true;
    });
    models.end();
    const {x,y}=this.camera;
    const dist=l=>(l.x-x)**2+(l.z-y)**2;
    active.sort((a,b)=>dist(a)-dist(b));
    render.illuminate(x,y,low?[]:active,reduced?0:now);
    this.lights=active;
  }
  draw(now,settings,target) {
    if(!this.state)return;
    const {canvas,ctx,render}=this;
    this.width=canvas.clientWidth;this.height=canvas.clientHeight;
    if(!this.width||!this.height)return;
    const frameTime=now-this.lastFrame;
    if(this.lastFrame&&frameTime<180) {
      this.performanceDebt=clamp(this.performanceDebt+(frameTime>39?3:-.4),0,150);
      if(this.performanceDebt>115)this.economy=true;
      if(this.performanceDebt<10)this.economy=false;
    }
    const reduced=settings.reduced,low=settings.quality==='low'||this.economy;
    const ratio=resize(render.gl,this.width,this.height,low);
    const image=render.gl.domElement;
    if(canvas.width!==image.width||canvas.height!==image.height){
      canvas.width=image.width;canvas.height=image.height;
    }
    this.setCamera(now,settings);
    this.landscape(now,low,reduced);
    this.populate(now,low,reduced,target);
    render.gl.shadowMap.enabled=!low&&this.width>=850;
    render.gl.render(render.scene,this.lens);
    ctx.setTransform(1,0,0,1,0,0);ctx.drawImage(image,0,0);
    ctx.setTransform(ratio,0,0,ratio,0,0);
    this.drawMist();
    this.indicators(now,reduced,target,low);
    if(this.endingShot){
      const age=Math.max(0,now-this.endingShot.start);
      ctx.save();
      if(this.endingShot.won){
        for(let i=0;i<65;i++){
          ctx.fillStyle=['#ffd870','#fff1c4','#6bdbac'][i%3];
          ctx.fillRect(this.width*((i*.618)%1)+Math.sin(i+age*.004)*24,this.height*(age*.001-i*.012),5,8);
        }
      }else{
        ctx.fillStyle='rgba(15,12,19,'+Math.min(.68,age/2000)+')';
        ctx.fillRect(0,0,this.width,this.height);
      }
      ctx.restore();
    }
    if(now-this.lastMini>=150){this.drawMinimap();this.lastMini=now;}
  }
  indicators(now,reduced,target,low) {
    const {ctx:c,state,unit,width,height}=this;
    c.save(); c.textAlign='center'; c.lineJoin=c.lineCap='round';
    c.font='bold 12px system-ui';
    const ring=(p,r,color,fill,front=false)=>{
      const [x,y]=this.project(p.x,p.y,p.climbHeight||0);
      c.beginPath();c.ellipse(x,y,unit*r,unit*r*tilt,0,front?-.16:0,front?Math.PI+.16:tau);
      c.strokeStyle=color;c.lineWidth=2;c.stroke();
      if(fill){c.fillStyle=fill;c.fill();}
    };
    const text=(s,x,y,color)=>{
      c.strokeStyle='#0d1821';c.lineWidth=4;c.strokeText(s,x,y);
      c.fillStyle=color;c.fillText(s,x,y);
    };
    const stroke=(a,b,color,size)=>{
      c.beginPath();c.moveTo(...a);c.lineTo(...b);c.lineWidth=size;c.strokeStyle=color;c.stroke();
    };
    for(const lamp of this.lights.slice(0,low?9:18)) {
      const [x,y]=this.project(lamp.x,lamp.z,lamp.y);
      const r=unit*1.27;
      const radial=c.createRadialGradient(x,y,0,x,y,r);
      radial.addColorStop(0,lamp.color+'aa');radial.addColorStop(.23,lamp.color+'43');radial.addColorStop(1,lamp.color+'00');
      c.fillStyle=radial;c.fillRect(x-r,y-r,r*2,r*2);
    }
    for(const f of state.finds||[]){
      if(!this.inView(f))continue;
      const [x,y]=this.project(f.x,f.y,1.2);
      text({crate:'Supply cache',blueprint:'Blueprint',relic:'Healing relic'}[f.kind],x,y,'#ffde92');
    }
    drawSigns(this,unit,reduced);
    for(const {e,p,category} of this.labels) {
      const cat=e.type==='cat',enemy=category==='enemy',mouse=category==='mouse',building=category==='building';
      const [x,y]=this.project(p.x,p.y,(cat?2:building?1.45:mouse?1.37:1.03)+(p.climbHeight||0));
      if(mouse || state.selectedAllies?.includes(e.id))
        ring(p,.52,mouse?(e.sneak?'#7be8c6':'#fff5bd'):'#98f9ff',null,mouse);
      if(e.shield>0||e.shieldHp>0)ring(p,.61,'#81daff88');
      if(e.trapUntil>state.time)ring(p,.44,'#a7e0ff','#75caff52');
      const cue = enemy && hunterLabel(e,state.time);
      if(cue)text(cue,x,y-12,e.suspicion>.6||e.signalUntil>state.time?'#ff9268':'#ffdb94');
      else if(mouse && e.concealed)text('Hidden',x,y-12,'#a4f1d2');
      else if(e.enraged)text('ENRAGED',x,y-12,'#ff6e58');
      else if(e.disabledUntil>state.time)text('×',x,y-7,'#d7bdf8');
      if(enemy&&e.windupUntil>state.time&&Number.isFinite(e.attackX)) {
        const point={x:e.attackX,y:e.attackY};
        const color=e.attackKind==='mend'?'#62ffaa':'#ff664c';
        if(e.attackKind==='cat-charge')stroke(this.project(p.x,p.y),this.project(point.x,point.y),color+'61',unit*1.6);
        if(cat)stroke(this.project(p.x,p.y),this.project(point.x,point.y),color,1.7);
        ring(point,Math.max(.38,e.attackRadius||0),color,color+'3a');
      }
      if(e.maxHp&&(e.hp<e.maxHp||mouse||cat)){
        const w=cat?56:mouse?33:22;
        c.fillStyle='#17222a'; c.fillRect(x-w/2-1,y-2,w+2,5);
        c.fillStyle=enemy?'#ff7c61':mouse?'#8ef1d9':building?'#ffcf75':'#88d4ab';
        c.fillRect(x-w/2,y-1,w*clamp(e.hp/e.maxHp,0,1),3);
      }
    }
    for(const e of state.projectiles) {
      if(!this.inView(e)||!this.seen(e))continue;
      const p=this.at(e), age=state.time-e.launchedAt;
      const h=e.kind==='acorn'?.68+Math.sin(Math.PI*clamp(age/1100,0,1))*1.13:.55;
      const a=this.project(p.x,p.y,h),b=this.project(p.x-(e.vx||0)*.024,p.y-(e.vy||0)*.024,h+.05);
      stroke(a,b,glowColors[e.kind]||'#f4c76a',e.kind==='rocket'?7:4);
      stroke(a,b,'#ffffce',1.5);
    }
    this.effects=this.effects.filter(e=>now-e.born<550);
    for(const e of this.effects) {
      if(e.type==='landing'||!this.inView(e)||!this.seen(e))continue;
      // RAF can be stamped before the simulation batch creating this effect.
      const t=clamp((now-e.born)/550,0,1);
      const color=glowColors[e.kind]||'#ffce76';
      c.globalAlpha=1-t;
      const [x,y]=this.project(e.x,e.y,.7);
      if(e.type==='attack'&&Number.isFinite(e.targetX)&&['laser','tesla'].includes(e.kind)) {
        const end=this.project(e.targetX,e.targetY,.45);
        stroke([x,y],end,color,5);stroke([x,y],end,'#fffbde',1.5);
      } else if(['collect','heal','damage'].includes(e.type)) {
        if(e.value && (!low||e.type==='collect') && (e.value>=4||e.type!=='damage'))
          text((e.type==='damage'?'−':'+')+Math.round(e.value),x,y-10-(reduced?0:t*23),e.type==='damage'?'#ff997b':e.type==='heal'?'#a6f69c':'#ffd26b');
      } else if(e.type!=='attack') {
        ring(e,(e.radius||.79)*(reduced?.67:.2+t),color);
        if(!low&&!reduced)for(let n=0;n<5;n++){
          const angle=tau*n/5+e.id;
          c.fillStyle=color;c.fillRect(x+Math.cos(angle)*unit*t,y+Math.sin(angle)*unit*t*.61-12*Math.sin(t*Math.PI),3,3);
        }
      }
    }
    c.globalAlpha=1;
    if(target) {
      const color=target.available?'#a6ffc1':'#ff8463';
      const points=[[-.5,-.5],[.5,-.5],[.5,.5],[-.5,.5]].map(([x,y])=>this.project(target.x+x,target.y+y));
      c.beginPath();points.forEach(([x,y])=>c.lineTo(x,y));c.closePath();
      c.strokeStyle=color;c.lineWidth=2;c.stroke();c.fillStyle=color+'40';c.fill();
      const range=TOWERS[target.type]?.range;
      if(range){c.setLineDash([5,4]);ring(target,range,color+'c4');c.setLineDash([]);}
      if(target.fixed){const [x,y]=this.project(target.x,target.y,1.8);text(target.available?'✓':'×',x,y,color);}
    }
    for(const marker of state.markers||[]){
      const [x,y]=this.project(marker.x,marker.y,1.4);
      text('◆ '+marker.label,x,y,'#ffda87');
    }
    const detected=['chased','tracked','suspected'].includes(this.player?.detection);
    const visibleCat=state.enemies.find(e=>e.type==='cat'&&this.seen(e));
    if(visibleCat && this.player?.hp){
      const [cx,cy]=this.project(visibleCat.x,visibleCat.y);
      const mouse=this.at(this.player);
      const [px,py]=this.project(mouse.x,mouse.y,mouse.climbHeight||0);
      const dx=cx-px,dy=cy-py;
      const along=Math.min(width*.5/(Math.abs(dx)||.001),height*.5/(Math.abs(dy)||.001));
      const ex=width*.5+dx*along,ey=height*.5+dy*along;
      const edge=c.createRadialGradient(ex,ey,0,ex,ey,Math.min(width,height)*.39);
      edge.addColorStop(0,'#ff542ead');edge.addColorStop(1,'#da362500');
      c.fillStyle=edge;c.fillRect(0,0,width,height);
    }
    const radius=Math.max(width,height)*.69;
    const v=c.createRadialGradient(width/2,height/2,radius*.27,width/2,height/2,radius);
    v.addColorStop(0,'#0b121800');
    v.addColorStop(1,detected?(this.player.detection==='chased'?'#db3827b8':'#ff963e72'):'#070f18a8');
    c.fillStyle=v;c.fillRect(0,0,width,height);
    c.restore();
  }
  drawMinimap() {
    const {mini:c,minimap,map,state,ink,pixels}=this;
    const s=map.size,w=minimap.width,h=minimap.height,scale=w/s;
    const paint=pixels.data;
    for(let y=0,k=0;y<s;y++)for(let x=0;x<s;x++,k++){
      const visible=state.visible?.[k]??true;
      const tile=map.tiles[y][x];
      const color=tile==='#'?0x37545a:tile==='~'?0x49a9cb:tile===':'?0xd6a26d:0xa6b698;
      const factor=visible?1:(state.explored?.[k] ? .51 : 0);
      paint[4*k]=(color>>16)*factor+7;
      paint[4*k+1]=((color>>8)&255)*factor+15;
      paint[4*k+2]=(color&255)*factor+19;
      paint[4*k+3]=255;
    }
    ink.putImageData(pixels,0,0);c.imageSmoothingEnabled=false;c.drawImage(this.atlas,0,0,w,h);
    const mark=(e,color,r)=>{ c.fillStyle=color;c.fillRect((e.x+.5)*scale-r,(e.y+.5)*scale-r,r*2,r*2); };
    for(const e of this.map.spawns)if(state.explored?.[e.y*this.map.size+e.x])mark(e,'#ed9963',2.3);
    for(const e of state.structures)mark(e,'#ffc66b',1);
    for(const e of state.pickups)if(this.seen(e))mark(e,'#ffe66f',.8);
    for(const e of state.markers||[])mark(e,'#fffcc1',2.5);
    if(state.lastCat){
      c.globalAlpha=clamp(1-(state.time-state.lastCat.time)/10000,0,1);
      mark(state.lastCat,'#ff6749',3);
      c.globalAlpha=1;
    }
    for(const e of state.enemies)if(this.seen(e))mark(e,'#ff6749',e.type==='cat'?3:1.4);
    for(const e of state.allies)mark(e,'#99d59f',1);
    for(const p of state.players)if(p.hp>0)mark(p,p.id===this.localId?'#8bffff':'#f1fff9',2.5);
    c.beginPath();
    for(const [u,v] of [[0,0],[1,0],[1,1],[0,1]]){
      const p=this.coordinates(u*this.width,v*this.height);
      c.lineTo((p.x+.5)*scale,(p.y+.5)*scale);
    }
    c.closePath();c.strokeStyle='#fff4cecc';c.stroke();
  }
}

function buildMill(b) {
  const timber='#815135',dark='#452c26',gold='#dd9a51',edge='#ae673b';
  b.begin();
  // The mill race sits under a trestle bridge and a suspended flour chute.
  b.box(0,-.29,-1,34,.57,22,dark);
  for(let z=-7;z<=3;z++) for(let x=-5;x<=5;x++) {
    b.item(x===-3?'water':'wood',x*2,0,z*2,2,1,2,x===-3?'#297284':z%2?'#965c3e':'#a46e46');
  }
  for(let x=-11;x<=11;x+=2) {
    b.box(x,3.9,-10,1.95,8,.63,timber);
    b.box(x-.84,4,-9.58,.25,8.2,.55,dark);
    for(let j=-1;j<=1;j++) b.item('light',x+j*.43,4.8,-9.64,.35,3.9,.1,'#8ed8ed');
    b.box(x,4.1,-9.48,2,.21,.12,dark);
  }
  for(const x of [-7.1,-1.6,4.8,8.5]) {
    b.box(x,3,-2,.46,8,.5,dark);
    b.box(x,3,-1.74,.25,8,.045,timber);
    for(const y of [.17,.51,3.4,4.15]) {
      b.box(x,y,-2,.53,.16,.56,'#33323a');
      b.item('head',x,y,-1.71,.088,.088,.088,gold);
    }
    b.lantern(x,1.61,-1.41,1.4);
    b.box(x,2.9,-1.42,.025,1.65,.025,dark);
    b.box(x+.78,3.11,-2,.24,2.24,.35,edge,0,0,-.82);
    b.box(x-.78,3.11,-2,.24,2.24,.35,edge,0,0,.82);
  }
  b.box(0,4,-2,23,.5,.6,timber);
  b.box(0,3.82,-1.673,23,.09,.04,gold);
  for(let x=-10;x<10;x++)b.box(x,4.29,-2,.965,.12,1.5,edge);
  for(let x=-4;x<=5;x+=1.5) {
    b.box(x,.44,-2.24,.12,.88,.12,edge);
    b.item('head',x,.96,-2.24,.18,.18,.18,gold);
  }
  b.box(.44,.79,-2.24,9.15,.1,.1,timber);
  for(const x of [-1.3,3.7]) b.pennant(x,.11,-.15,1.6,x<0?'#23766b':'#b53337');
  for(let i=0;i<12;i++) b.barrel(3.2+i%4,0,-1.32+Math.floor(i/4)*.88,.83);
  // Foreground lookout with planked flooring and riveted joists.
  for(let i=0;i<9;i++) {
    const x=-.55+i*.325;
    b.box(x,.157,1.66,.317,.31,1.72,i%3 ? edge : timber);
    for(const z of [.96,2.36]) b.item('drum',x,.315,z,.05,.023,.05,'#423433');
  }
  b.box(.75,.11,2.51,3.01,.17,.09,timber);
  for(const x of [-.68,2.15]) {
    b.box(x,.32,2.17,.2,.69,.2,timber);
    b.box(x,.55,2.17,.22,.085,.22,'#363335');
    b.lantern(x,.67,2.17,.94);
  }
  b.end();
}

// The same articulated rigs and instancing code run on the title and battlefield.
export function titleScene(canvas,settings={}) {
  const stage3d=stage(canvas);
  const {gl,scene,models,land,animated,sky,sun}=stage3d;
  const lens=new T.PerspectiveCamera(39,1,.1,80);
  scene.background=new T.Color('#183641');
  scene.fog=new T.FogExp2('#254858',.072);
  sky.color.set('#8fbadc'); sky.intensity=1.41;
  sun.color.set('#ffd5a1');sun.intensity=1.5;
  const rim=new T.DirectionalLight('#7bd5ff',2.1);
  rim.position.set(2,7,-8);scene.add(rim);
  buildMill(land);
  const low=settings.quality==='low',still=settings.reduced;
  gl.shadowMap.enabled=!low;
  const actors=[
    ['generator',-2.72,.35,1.8],['rabbit',2.07,-.52,1.7],['farm',-1.58,1.5,1.25],
    ['watchtower',3.13,1.68,1.85],['repair',-3.52,2.29,1.52],
  ];
  const fire=[
    {color:'#ffac45',strength:4.1,x:-.61,y:.93,z:2.18},
    {color:'#ff944d',strength:4.7,x:2.18,y:.93,z:2.17},
    {color:'#ffc770',strength:5.3,x:2.1,y:2.3,z:-3.5},
  ];
  let raf,last=-Infinity,width=0,height=0,done=false;
  const start=performance.now();
  function paint(now) {
    if(done)return;
    const w=canvas.clientWidth,h=canvas.clientHeight;
    if(!w||!h||document.hidden)return;
    if(w===width&&h===height&&(still||now-last<(low?52:32)))return;
    last=now;width=w;height=h;
    const t=still ? .6 : (now-start)*.001;
    resize(gl,w,h,low);
    lens.aspect=w/h;
    const focus=.7-Math.min(2.5,Math.max(0,(lens.aspect-.64)*1.25));
    const drift=.22*Math.sin(t*.22);
    lens.position.set(focus+drift,2.13+Math.cos(.24*t)*.1,6.2);
    lens.lookAt(focus,lens.aspect<.92?.42:1.16,0);
    lens.updateProjectionMatrix();
    animated.begin();
    animated.wheel(-4.82,2,-1.9,2.08,t*.14);
    animated.wheel(5.53,2.8,-4.8,2.41,-t*.16);
    for(let i=0;i<(low?42:160);i++) {
      const x=(i*2.931)%14-7+.27*Math.sin(i+t*.45);
      const y=(i*.393+t*.085)%5.5;
      const z=(i*7.31)%13-9;
      const d=.008+.006*Math.sin(i+t*.8);
      animated.item('light',x,y,z,d,d,d,i%3?'#ebcc83':'#d9f4f7');
    }
    animated.end();
    models.begin(t*1000,still,low);
    const place=(id,type,category,x,z,scale,facing,vx=0,y=0)=>{
      models.draw({id,type,x,y:z,hp:100,maxHp:100,readyAt:0,vx,vy:0},category,{x,z,y,scale,facing});
    };
    for(const [type,x,z,s] of actors)place(type,type,'building',x,z,s,0);
    const phase=.39*t;
    const narrow=lens.aspect<.92;
    const walk=narrow?.76:1.82;
    const catX=.74+Math.sin(phase)*walk;
    place('shadow','cat','enemy',catX,-5.2,narrow?2.16:2.25,Math.PI/2+.7*Math.sin(phase)-.12,.64*Math.cos(phase));
    for(let i=0;i<3;i++){
      const p=.97*t+Math.PI*2*i/3;
      place('guard'+i,'rabbit','ally',.72+Math.cos(p)*1.62,-.65+.65*Math.sin(p),1.1,Math.atan2(.65*Math.cos(p),-1.62*Math.sin(p)),1.14);
      place('rat'+i,i===1?'runner':'rat','enemy',-8+((t*.86+i*.9)%17),-2,.86,0,.8,4.35);
    }
    place('hero','mouse','mouse',.68,1.67,narrow?1.53:1.67,1.92+.24*Math.sin(t*.5)-.52*Math.pow(Math.max(0,Math.cos(phase)),12),0,.322);
    stage3d.illuminate(.67,0,fire,t*1000);
    gl.render(scene,lens);
  }
  function loop(now) {
    paint(now);
    if(!done)raf=requestAnimationFrame(loop);
  }
  loop(start);
  return ()=>{
    done=true;
    cancelAnimationFrame(raf);
    stage3d.dispose();
  };
}
