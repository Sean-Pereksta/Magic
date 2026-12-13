// Three draws the solid world. The accessible input canvas above it keeps the
// exact same projection for targeting, tactical warnings, names, fog and text.
import * as T from './three.mjs';
import { makeModel, animateModel } from './models3d.mjs';
import { buildTerrain } from './terrain3d.mjs';

const slope=.78, forward=Math.sqrt(1-slope*slope), pi=Math.PI;
const quality={low:.72,medium:1,high:1.3,ultra:1.75};
const hues=['#55dfff','#ff627b'];
const sizes={low:600000,medium:1300000,high:2400000,ultra:4200000};
const glow=new T.MeshBasicMaterial({transparent:true,blending:T.AdditiveBlending,opacity:.72,depthWrite:false,side:T.DoubleSide});
const shadow=new T.MeshBasicMaterial({transparent:true,opacity:.31,depthWrite:false});
const solid=new T.MeshBasicMaterial({side:T.DoubleSide});
const body=new T.MeshLambertMaterial({side:T.DoubleSide,flatShading:true});
const orb=new T.IcosahedronGeometry(1,0), shard=new T.OctahedronGeometry(1);
const peg=new T.CylinderGeometry(.82,1,1,6),cloth=new T.BoxGeometry(1,1,1);
function commandFlag(batch,x,z,color,t){
  batch.fx(peg,body,'#6e3625',x,34,z,2,68,2);
  batch.fx(shard,body,'#ffc553',x,70,z,4,8,4);
  // Segments curl with the same phase along the pennant's upper and lower edge.
  for(let i=0;i<6;i++){
    const wave=Math.sin(i*.89-t*4);
    batch.fx(cloth,body,i===1?'#ffe385':color,x+2+i*4,54+wave,z+wave*i*.76,5,20-i*2.6,2,-wave*.3);
  }
}
const disc=new T.CircleGeometry(1,18).rotateX(-pi/2);
const ring=new T.RingGeometry(.93,1,42).rotateX(-pi/2);
const slash=new T.RingGeometry(.87,1,24,1,-1,2).rotateX(-pi/2);
const temp=new T.Object3D(), tint=new T.Color(), highlight=new T.Color('#ffb171');
const seed=(a)=>Math.abs(Math.sin(a*78.233)*43758.55)%1;

// Articulated models are poses, not hundreds of separate draw calls. Reuse a
// single growing instance buffer for every identical geometry/material pair.
class Batches{
  constructor(scene){this.scene=scene;this.groups=new Map();}
  start(){for(const b of this.groups.values())b.count=0;}
  put(geo,mat,matrix,color){
    const key=geo.id*1000000+mat.id;
    let b=this.groups.get(key);
    if(!b||b.count>=b.instanceMatrix.count){
      const next=new T.InstancedMesh(geo,mat,b?b.count*2:64);
      next.frustumCulled=false;next.count=0;
      next.setColorAt(0,new T.Color(0xffffff));
      next.instanceMatrix.setUsage(T.DynamicDrawUsage);next.instanceColor.setUsage(T.DynamicDrawUsage);
      if(b){
        next.instanceMatrix.array.set(b.instanceMatrix.array);
        next.instanceColor.array.set(b.instanceColor.array);
        next.count=b.count;this.scene.remove(b);b.dispose();
      }
      this.scene.add(next);this.groups.set(key,next);b=next;
    }
    b.setMatrixAt(b.count,matrix);b.setColorAt(b.count++,color);
  }
  fx(geo,mat,color,x,y,z,w,h=w,d=w,turn=0,tilt=0){
    temp.position.set(x,y,z);temp.scale.set(w,h,d);temp.rotation.set(tilt,turn,0,'YXZ');temp.updateMatrix();
    this.put(geo,mat,temp.matrix,tint.set(color));
  }
  finish(){
    for(const b of this.groups.values()){
      b.visible=b.count>0;
      if(b.visible){b.instanceMatrix.needsUpdate=true;b.instanceColor.needsUpdate=true;}
    }
  }
}
export class Battlefield {
  constructor(canvas,context,preset){
    this.gl=new T.WebGLRenderer({canvas,context,alpha:false,antialias:true,powerPreference:'high-performance'});
    this.scene=new T.Scene();this.scene.background=new T.Color(0x304957);
    this.camera=new T.OrthographicCamera(-1,1,1,-1,1,4600);
    this.scene.add(new T.HemisphereLight(0xfff9ed,0x9db2c9,1.68));
    const sun=new T.DirectionalLight(0xffebcd,2.1);sun.position.set(-420,880,300);
    const rim=new T.DirectionalLight(0xb1eaff,.65);rim.position.set(280,150,-500);
    this.scene.add(sun,rim);
    this.terrain=buildTerrain(this.scene);
    this.batch=new Batches(this.scene);
    this.actors=new Map();this.setQuality(preset);
    this.slope=slope;
  }
  setQuality(preset){
    this.preset=preset;
    this.mode=Object.hasOwn(sizes,preset)?preset:matchMedia('(pointer:coarse)').matches?'medium':'high';
    this.samples=0;this.elapsed=0;
    if(this.width)this.resize(this.width,this.height);
  }
  resize(w,h){
    this.width=w;this.height=h;
    const ratio=Math.min(quality[this.mode],Math.sqrt(sizes[this.mode]/(w*h)));
    this.gl.setSize(Math.ceil(w*ratio),Math.ceil(h*ratio),false);
  }
  actor(u,g,t,dt,reduce){
    const b=this.batch;
    const signature=[u.kind,u.heroId,u.team,u.subtype,u.goblinRole,u.regiment,u.armored,u.cosmetics?.armorTint].join('/');
    let rec=this.actors.get(u.id);
    const angle=pi/2-(u.angle||0);
    if(!rec||rec.signature!==signature){
      rec={model:makeModel(u),signature,angle};
      this.actors.set(u.id,rec);
    }
    const m=rec.model;
    const diff=angle-rec.angle;
    rec.angle+=Math.atan2(Math.sin(diff),Math.cos(diff))*(1-Math.exp(-dt*18));
    rec.seen=t;
    const lifted=u.knockedUntil>t?28*Math.sin(Math.min(1,(u.knockedUntil-t)/.75)*pi):0;
    m.position.set(u.x,1+lifted,u.y);m.rotation.y=rec.angle;
    const leap=u.visualAction;
    if(!reduce&&leap?.abilityId==='kings-landing'&&leap.impactAt>t&&u.alive){
      const f=Math.max(0,1-(leap.impactAt-t)/Math.max(.01,leap.impactAt-leap.startedAt));
      m.position.set(leap.fromX+(u.x-leap.fromX)*f,1+75*Math.sin(pi*f),leap.fromY+(u.y-leap.fromY)*f);
    }
    if(u.alive&&u.frenzyUntil>t){
      const radius=u.goblinRole?12:27;
      b.fx(ring,glow,'#ff783e',u.x,4,u.y,radius,1,radius);
    }
    animateModel(m,u,t,g);
    if(u.heroId==='dragon'){
      const enlarged=u.attunement?.until>t;
      m.scale.setScalar(enlarged?1.25:1);
      if(enlarged)b.fx(ring,glow,'#ff751c',u.x,3,u.y,35,1,35);
    }
    m.updateMatrixWorld(true);
    const glint=!reduce&&t-u.visualHit?.at<.095;
    m.traverseVisible(o=>{
      if(!o.isMesh)return;
      const mat=o.material;
      const paint=mat.map||mat.vertexColors||mat.transparent?mat:mat.isMeshBasicMaterial?solid:body;
      const color=paint===mat?tint.set(0xffffff):glint?tint.copy(mat.color).lerp(highlight,.58):mat.color;
      b.put(o.geometry,paint,o.matrixWorld,color);
    });
    if(!u.alive)return;
    const hero=u.kind==='hero', boss=u.kind==='beast', player=u.id===g.playerId;
    const r=Math.max(10,(u.r||16)*(boss?1.35:hero?1.2:1.07));
    b.fx(disc,shadow,'#10202a',u.x+3,2,u.y+2,r*1.18,1,r);
    if(u.cosmetics?.trail&&u.moving&&!reduce){
      for(let i=1;i<=5;i++){
        const d=i*8;
        b.fx(shard,glow,u.cosmetics.trail,u.x-Math.sin(rec.angle)*d,3+Math.sin(t*4+i)*2,u.y-Math.cos(rec.angle)*d,4-i*.62);
      }
    }
    if(hero||boss||u.id===g.player.targetId){
      const col=player?'#d2ff6d':u.id===g.player.targetId?'#ff9b49':hues[u.team]||'#ffd164';
      b.fx(ring,solid,col,u.x,2.6,u.y,r+4,1,r+4);
      if(player)b.fx(ring,glow,col,u.x,2.8,u.y,r+6,1,r+6);
    }
    if((u.shield>0&&!u.goblinRole)||u.recallIn>0||u.status?.stun||u.status?.burn||u.status?.poison||u.blessing?.until>t){
      const col=u.recallIn>0?'#86eeff':u.status?.stun?'#ffe874':u.status?.burn?'#ff8a25':u.status?.poison?'#a0eb4e':u.blessing?.color||'#9bcaff';
      const n=u.goblinRole?2:u.shield>0?6:4;
      for(let i=0;i<n;i++){
        const a=i*2*pi/n+t*1.9;
        b.fx(shard,glow,col,u.x+Math.cos(a)*r,u.status?.stun?70:10+(t*1.2+i/n)%1*(hero?44:21),u.y+Math.sin(a)*r,2.6,6,2.6,a);
      }
    }
    const act=u.visualAction,phase=(t-act?.startedAt)/act?.duration;
    if(!reduce&&phase>=0&&phase<1&&(hero||boss||u.goblinRole)&&(!act||act.kind!=='attack'||u.range<=110)){
      const col=act.kind==='attack'?'#ffdfa2':hues[u.team]||'#ffd5a3';
      const s=(hero?42:boss?60:22)*Math.sin(phase*pi);
      b.fx(slash,glow,col,u.x,17+phase*12,u.y,s,1,s,rec.angle-pi/2+phase*2-1,.28);
    }
  }
  particles(e,t,amount){
    const b=this.batch;
    if(e.subtype==='goblin')return;
    if(!['combat-burst','explosion','flame','quake','frost','summon-arrive','beast-capture','structure-collapse','reward-level'].includes(e.type))return;
    const f=(t-e.createdAt)/(e.maxLife||.5);
    if(!(f>=0&&f<1))return;
    const heavy=e.type==='structure-collapse',frost=e.theme==='frost'||e.type==='frost',fire=e.theme==='fire'||e.type==='flame';
    const count=Math.ceil((heavy?38:e.type==='combat-burst'?6:13)*amount),r=Math.min(190,e.r||40);
    const c=e.color||'#ffd475';
    for(let i=0;i<count;i++){
      const a=seed((e.seed||e.x)+i)*pi*2,d=r*(.28+seed(i+e.y)*.8)*Math.sqrt(f);
      const height=heavy?130:fire?52:32;
      const y=fire?f*height:Math.sin(f*pi)*height*(.45+seed(i+4));
      const w=(heavy?12:fire?5:3)*(1-f);
      b.fx(heavy?orb:shard,heavy?body:glow,i%3?c:'#fff4ca',e.x+Math.sin(a)*d,4+y,e.y+Math.cos(a)*d,w,w*(frost?5:2),w,a,fire||frost?0:f*4);
    }
  }
  draw(g,cam,t,effects,visible,shown,reduce,dt){
    if(this.preset==='auto'&&dt>0&&!g.paused){
      this.elapsed+=dt;
      if(++this.samples===100){
        const modes=['low','medium','high'],level=modes.indexOf(this.mode);
        const next=this.elapsed>3.7?Math.max(0,level-1):this.elapsed<1.85?Math.min(2,level+1):level;
        if(next!==level){this.mode=modes[next];this.resize(this.width,this.height);}
        this.samples=this.elapsed=0;
      }
    }
    const x=cam.x+cam.width/2,z=cam.y+cam.height/2,eye=this.camera;
    eye.position.set(x,2100*slope,z+2100*forward);eye.lookAt(x,0,z);
    eye.left=-cam.width/2;eye.right=-eye.left;eye.top=cam.height*slope/2;eye.bottom=-eye.top;eye.updateProjectionMatrix();
    this.terrain(g,t);
    const b=this.batch;b.start();
    if(this.time>t||this.id!==g.matchId)this.actors.clear();
    this.time=t;this.id=g.matchId;
    for(const u of g.units){
      if(u.kind==='tower'||u.kind==='core'||!visible(u.x,u.y,145))continue;
      if(u.alive?!shown(u):!this.actors.has(u.id)||!u.visualDeath||t-u.visualDeath.at>.55||!g.pointVisible(g.player.team,u.x,u.y))continue;
      this.actor(u,g,t,dt||0,reduce);
    }
    for(const [id,actor] of this.actors)if(t-actor.seen>2)this.actors.delete(id);
    for(const p of g.projectiles)if(visible(p.x,p.y,70)&&g.pointVisible(g.player.team,p.x,p.y)){
      const a=p.angle??Math.atan2(p.vy,p.vx),col=p.color||hues[p.team]||'#ffdc94';
      const w=Math.min(12,Math.max(4,p.r||5)),dist=/arrow|shot/.test(p.type)?15:w*1.6;
      b.fx(shard,solid,col,p.x,22,p.y,w,w,dist,pi/2-a);
      for(let i=0;i<(reduce?1:5);i++){
        const d=i*dist*.8;
        b.fx(orb,glow,i?col:'#fffedb',p.x-d*Math.cos(a),22,p.y-d*Math.sin(a),w*(1-i*.18));
      }
    }
    if(!reduce)for(const e of effects.slice(-55))this.particles(e,t,this.mode==='low'?.4:1);
    const h=g.player.horde;
    if(h&&g.player.alive){
      if(h.order!=='follow'&&Number.isFinite(h.x)&&Number.isFinite(h.y)){
        const dest=g.units.find(u=>u.id===h.targetId&&u.alive&&shown(u));
        const x=dest?.x??h.x,z=dest?.y??h.y;
        const color=({attack:'#ff4948',protect:'#43f3c2',defend:'#ffbd42',charge:'#ff7631'})[h.order];
        b.fx(ring,solid,color,x,3,z,32,1,32);
        commandFlag(b,x+(dest?22:0),z-14,color,reduce?0:t);
      }
      if(h.camp&&h.ultimateUntil>t){
        const {x,y:z}=h.camp;
        b.fx(disc,body,'#803f2b',x,2,z,65,1,65);
        b.fx(ring,glow,'#f6ba55',x,3,z,68,1,68);
        for(let i=0;i<18;i++){
          if(i%6===0)continue;
          const a=2*pi*i/18,px=x+Math.cos(a)*56,pz=z+Math.sin(a)*56;
          b.fx(peg,body,i%2?'#934126':'#78402b',px,8,pz,5,16,5);
          b.fx(shard,body,'#ffd473',px,16,pz,5,8,5);
        }
        commandFlag(b,x,z-24,'#da3235',reduce?0:t);
      }
    }
    b.finish();
    this.gl.render(this.scene,eye);
  }
}

export function createStage(canvas,quality){
  const layer=document.createElement('canvas');
  layer.id='kingdoms';layer.setAttribute('aria-hidden','true');
  const context=layer.getContext('webgl2',{alpha:false,antialias:true,powerPreference:'high-performance'});
  if(!context)return null;
  const stage=new Battlefield(layer,context,quality);
  canvas.before(layer);
  return stage;
}
