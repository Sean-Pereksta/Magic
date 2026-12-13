// Shared by the live battlefield and Hero Hall. All positions use ground X/Z,
// Y points up and angles increase from +X toward +Z as in the simulation.
import * as T from './three.mjs';
import { Batches } from './batches.mjs';
import { HEROES } from './data.mjs';
import { spells as origin } from './spells-origin.mjs';
import { spells as warriors } from './spells-warriors.mjs';
import { spells as forge } from './spells-forge.mjs';
import { spells as mystic } from './spells-mystic.mjs';

export const spells=Object.freeze({...origin,...warriors,...forge,...mystic});
const abilities=new Map(Object.values(HEROES).flatMap(hero=>hero.abilities.map(a=>[a.id,a])));
const previewShots={
  'dragon-flight':'dragon','seraph-lance':'lance','venom-arrow':'poison','fan-arrows':'arrow','long-shot':'longshot',
  screwshot:'screwshot','split-shot':'silver-bullet','silver-volley':'silver-bullet',hourhand:'hourhand',
  'rail-spike':'rail-spike','piercing-note':'piercing-note','spore-dart':'bolt','returning-quill':'bolt','facet-bolt':'prism-shard'
};
const pi=Math.PI,up=new T.Vector3(0,1,0),dir=new T.Vector3(),beam=new T.Object3D(),tint=new T.Color();
const star=new T.Shape();
for(let i=0;i<8;i++){
  const r=i%2?.14:.5,a=i*pi/4;
  star[i?'lineTo':'moveTo'](r*Math.cos(a),r*Math.sin(a));
}
star.closePath();
const shapes={
  cone:new T.ConeGeometry(.5,1,8),rod:new T.CylinderGeometry(.5,.5,1,7),
  sphere:new T.SphereGeometry(.5,10,7),crystal:new T.OctahedronGeometry(.5),
  box:new T.BoxGeometry(1,1,1),star:new T.ShapeGeometry(star),
  disk:new T.CircleGeometry(.5,32).rotateX(-pi/2),
  ring:new T.RingGeometry(.457,.5,40).rotateX(-pi/2),
  arc:new T.RingGeometry(.427,.5,24,1,-pi/3,2*pi/3).rotateX(-pi/2),
  leaf:new T.LatheGeometry([[0,-.5],[.31,-.32],[.5,-.08],[.45,.18],[0,.5]].map(([x,y])=>new T.Vector2(x,y)),6)
};
const finishes={
  canopy:new T.MeshLambertMaterial({transparent:true,opacity:.26,depthWrite:false,flatShading:true}),
  lit:new T.MeshLambertMaterial({flatShading:true,side:T.DoubleSide}),
  solid:new T.MeshBasicMaterial({side:T.DoubleSide}),
  glow:new T.MeshBasicMaterial({transparent:true,opacity:.65,depthWrite:false,blending:T.AdditiveBlending,side:T.DoubleSide,forceSinglePass:true})
};

export class SpellDisplay {
  constructor(scene,batch=new Batches(scene)){
    this.batch=batch;
    this.scale=1;
  }
  clear(){this.batch.start();this.batch.finish();}
  mesh(shape,color,x,y,z,w,h=w,d=w,yaw=0,pitch=0,roll=0,finish='lit'){
    if(this.left<=0||Math.min(w,h,d)<=.001)return;
    const k=this.scale;
    this.batch.fx(shapes[shape],finishes[finish],color,k*x,k*y,k*z,k*w,k*h,k*d,yaw,pitch,roll);
    this.left--;
  }
  line(color,x,y,z,X,Y,Z,width,finish='glow'){
    if(this.left<=0||width<=.001)return;
    dir.set(X-x,Y-y,Z-z);
    const length=dir.length(),k=this.scale;
    if(length<=.001)return;
    beam.position.set(k*(X+x)/2,k*(Y+y)/2,k*(Z+z)/2);
    beam.quaternion.setFromUnitVectors(up,dir.normalize());
    beam.scale.set(k*width,k*length,k*width);beam.updateMatrix();
    this.batch.put(shapes.rod,finishes[finish],beam.matrix,tint.set(color));
    this.left--;
  }
  cast(game,unit,action,age,low=false,reduce=false){
    const a=abilities.get(action.abilityId);
    if(!a||age<0||age>=.9)return;
    this.unit=unit;this.game=game;this.action=action;
    this.x=action.fromX;this.z=action.fromY;this.tx=action.toX;this.tz=action.toY;
    this.angle=action.angle;this.color=a.color;this.r=action.radius??a.radius;
    this.reduce=!!reduce;this.low=!!low;
    this.age=age;this.p=age/.9;this.left=reduce?10:low?24:56;
    spells[a.id](this);
    this.unit=this.game=this.action=null;
  }
  preview(unit,a,age,angle){
    this.batch.start();
    this.left=0;
    // Keep the model at full size, scaling the whole spell as one object so
    // its beams, area and particles still meet on the small display plinth.
    const range=a.type==='self'?0:Math.min(90,a.range);
    this.scale=Math.min(.9,65/Math.max(1,range+a.radius*.82));
    const action={abilityId:a.id,kind:'cast',fromX:0,fromY:0,angle,startedAt:0,duration:.42,
      toX:range*Math.cos(angle),toY:range*Math.sin(angle)};
    this.cast({time:age,units:[unit],effects:[],scheduledImpacts:[]},unit,action,age);
    // Preview the shot as well as the release. Use the battle geometry, with
    // trajectories shortened to the plinth and no target or simulation state.
    const type=previewShots[a.id];
    if(type&&age>(a.id==='silver-volley'?.4:.1)&&age<.82){
      const count=type==='arrow'?5:a.id==='split-shot'?2:1;
      for(let i=0;i<count;i++){
        const theta=angle+(i-(count-1)*.5)*(count===2?.23:.19);
        const d=25+66*(age-.1)/.72;
        this.projectile({type,abilityId:a.id,x:d*Math.cos(theta),y:d*Math.sin(theta),angle:theta,color:a.color},age,false,false);
      }
    }
    this.scale=1;
    this.batch.finish();
  }
  battle(g,t,visible,shown,reduce,low){
    const team=g.player.team;
    for(const e of g.effects){
      // An active grove remains visible at its own location even when its
      // caster leaves. Reuse the growing mesh until the actual field expires.
      if(e.type==='tree'&&(e.abilityId==='bramble-bed'||e.abilityId==='healing-tree')){
        const time=t-e.createdAt,remaining=e.maxLife-time;
        if(time<0||remaining<=0||!visible(e.x,e.y,e.r+50)||!g.pointVisible(team,e.x,e.y))continue;
        const occupied=e.abilityId==='healing-tree'&&g.units.some(u=>u.kind==='hero'&&u.alive&&
          Math.abs(u.x-e.x)<58&&Math.abs(u.y-e.y+14)<62&&shown(u));
        const age=remaining<.32?.9-remaining:Math.min(.58,time);
        this.cast(g,null,{abilityId:e.abilityId,angle:0,fromX:e.x,fromY:e.y,toX:e.x,toY:e.y,
          radius:e.r,occupied,startedAt:e.createdAt},age,low,reduce);
        continue;
      }
      const a=e.cast;
      if(a?.abilityId==='bramble-bed'||a?.abilityId==='healing-tree')continue;
      if(!a||t-e.createdAt>=.9)continue;
      const margin=150+(a.radius||0);
      if(!visible(a.fromX,a.fromY,margin)&&!visible(a.toX,a.toY,margin))continue;
      const u=g.units.find(unit=>unit.id===e.visibilityId);
      if(!u?.alive||!shown(u)||!e.visibleTo?.includes(team))continue;
      if(u.team!==team&&(!g.pointVisible(team,a.fromX,a.fromY)||!g.pointVisible(team,a.toX,a.toY)))continue;
      this.cast(g,u,a,t-e.createdAt,low,reduce);
    }
    for(const p of g.projectiles){
      if(!visible(p.x,p.y,90)||!g.pointVisible(team,p.x,p.y))continue;
      this.left=reduce?5:low?9:20;
      this.projectile(p,t,low,reduce);
    }
  }
  impact(e,f,low){
    // Resolved hits, including those from ricochets, start here at the struck
    // unit. A directional spray keeps the victim's center and HP bar clear.
    const theme=e.theme,col=e.color||'#ffeeba',power=e.power||1;
    this.left=low?4:9;
    const angle=e.angle||0,fall=1-f,arc=Math.sin(pi*f);
    if(theme==='resonance'||theme==='time'||theme==='arcane'||theme==='tide'){
      const d=(14+f*60)*power;
      this.mesh('ring',col,e.x,7+f*16,e.y,d,1,d*.85,-angle,.35,0,'glow');
    }
    const n=low?3:7;
    for(let i=0;i<n;i++){
      const k=i/(n-1)-.5,a=angle+k*3.7;
      const reach=(7+Math.sqrt(f)*(17+11*Math.cos(i*7+(e.seed||0))))*power;
      const x=e.x+Math.cos(a)*reach,z=e.y+Math.sin(a)*reach;
      const y=15+arc*(12+8*Math.sin(i*5))*power;
      const w=(6+2*Math.cos(i*3))*fall;
      const color=i%3?col:'#fff6d9';
      switch(theme){
        case 'nature': case 'holy':
          this.mesh('leaf',color,x,y+8*f,z,w,w*2.3,w*.42,-a,f*3,.6,i%2?'glow':'lit');break;
        case 'poison': case 'tide':
          this.mesh('sphere',color,x,y+f*13,z,w*1.3,w*1.6,w*1.3,0,0,0,'glow');break;
        case 'fire':
          this.mesh('cone',i%2?'#ff521a':'#ffc63a',x,y+f*18,z,w*1.4,w*4,w*1.4,-a,0,-fall*.6,i%2?'lit':'glow');break;
        case 'frost': case 'violet':
          this.mesh('crystal',color,x,y,z,w,w*3.6,w,-a,0,-f*1.15,i%2?'lit':'glow');break;
        case 'copper': case 'stone':
          this.mesh('box',color,x,y,z,w,w,w,-a,f*5,f*3,i%2?'lit':'glow');break;
        case 'arcane': case 'resonance': case 'time':
          this.mesh('star',color,x,y,z,w*2,w*2,w,0,-.8,f*pi,'glow');break;
        default:
          this.mesh('crystal',theme==='magnet'&&i%2?'#ff5d75':color,x,y,z,w*3.7,w*.63,w*.63,-a,0,k,'glow');
      }
    }
  }
  projectile(p,t,low,reduce){
    const a=p.angle??Math.atan2(p.vy,p.vx),c=Math.cos(a),s=Math.sin(a);
    const col=p.color||(p.team?'#ff6a8f':'#80efff'),light='#fff6d8',spin=reduce?0:t*13;
    const part=(shape,color,forward,y,side,w,h,d,finish='lit',yaw=0,roll=0,pitch=0)=>
      this.mesh(shape,color,p.x+forward*c-side*s,y,p.y+forward*s+side*c,w,h,d,-a+yaw,pitch,roll,finish);
    const streak=(color,length,width,y=22,side=0)=>
      part('crystal',color,-length*.45,y,side,length,width,width,'glow');
    const type=p.type==='bolt'&&!p.basic?p.abilityId:p.type;
    switch(type){
      case 'dragon': {
        // The head is at the collision point. Wings and tail stream behind it.
        part('sphere','#e9461e',-6,24,0,37,23,25);
        part('box','#ff9330',8,22,0,17,11,18);
        for(const sign of [-1,1]){
          part('leaf','#ed411c',-25,23,sign*20,15,47,9,'lit',sign*.54,0,sign*(1.12+Math.sin(spin)*.56));
          part('crystal',light,2,32,sign*7,8,5,5,'solid');
          part('cone','#ffc44f',-14,37,sign*8,8,21,8,'lit',0,.8);
          streak('#ff6628',58,14,26,sign*10);
        }
        for(let i=0;i<(low?2:6);i++){
          const w=23-i*3;
          part('sphere',i%2?'#ffe16d':'#ff6b22',-26-8*i,22+6*Math.sin(spin-i*.7),6*Math.cos(spin-i),w,w,w,'glow');
        }
        break;
      }
      case 'arrow': case 'poison': case 'longshot': {
        const big=type==='longshot',venom=type==='poison',size=big?1.55:p.basic?.72:1;
        part('cone',venom?'#b7fa3a':light,3,22,0,11*size,17*size,11*size,'solid',0,-pi/2);
        part('box',big?'#ffc056':'#b6825a',-11*size,22,0,26*size,3,3);
        for(const sign of [-1,1])part('box',col,-22*size,22,sign*3*size,12*size,3,4*size,'solid',sign*.48);
        if(!reduce&&!p.basic)streak(col,big?95:43,big?11:6);
        if(venom&&!reduce)for(let i=0;i<5;i++)part('sphere','#c3f734',-10-i*9,22+6*Math.sin(spin+i),7*Math.cos(i+spin),6-i,6-i,6-i,'glow');
        break;
      }
      case 'lance':
        part('crystal',light,0,24,0,49,9,9,'solid');
        for(const sign of [-1,1]){
          part('leaf','#ff8bbb',-10,24,sign*12,10,32,7,'solid',sign*.82,0,sign*1.42);
          streak(col,68,9,24,sign*6);
        }
        break;
      case 'anchorline':
        part('box','#38405b',-10,21,0,34,8,7);
        part('ring',col,-28,22,0,16,1,16,'solid');
        for(const sign of [-1,1]){
          part('box','#87a5bf',5,22,sign*9,7,8,21,'lit',sign*.48);
          part('cone',light,-2,22,sign*18,10,13,10,'lit',0,pi/2);
        }
        streak('#60f9ff',47,7);
        break;
      case 'screwshot':
        part('cone','#ffaf3e',1,22,0,17,23,17,'lit',0,-pi/2);
        part('box','#8a5a46',-10,22,0,15,13,13,'lit',0,0,spin);
        for(let i=0;i<7;i++)part('sphere',i%2?light:col,-5-i*5,22+9*Math.sin(spin+i),9*Math.cos(spin+i),5,5,5,'glow');
        break;
      case 'hourhand':
        part('ring','#ffc553',-4,22,0,27,1,27,'solid');
        part('crystal',light,3,23,0,35,5,6,'solid');
        part('box','#e19549',-4+6*Math.cos(spin),24,6*Math.sin(spin),13,3,3,'lit',-spin);
        streak('#b098ff',43,9);
        break;
      case 'rail-spike':
        part('crystal','#506789',0,22,0,42,15,13);
        for(const sign of [-1,1]){
          const color=sign===1?'#ff4269':'#4cfeff';
          part('box',color,-6,23,sign*5,17,7,5,'solid');
          streak(color,69,5,23,sign*5);
        }
        break;
      case 'piercing-note':
        this.mesh('sphere',col,p.x,21,p.y,16,10,12,0,0,.32,'solid');
        this.line(light,p.x+5,21,p.y,p.x+5,40,p.y-7,3,'solid');
        this.mesh('leaf',col,p.x+10,39,p.y-6,10,15,5,0,0,.84,'solid');
        if(!reduce)for(let i=0;i<7;i++)part('sphere',i%2?'#ff8aca':'#79f7ff',-i*7,22+6*Math.sin(i+spin),5*Math.cos(i+spin),6-i*.64,5,5,'glow');
        break;
      case 'spore-dart':
        part('sphere','#ffc0df',2,22,0,17,15,15);
        for(let i=0;i<4;i++){
          const b=spin+i*pi/2;
          part('leaf',i%2?'#baed50':'#71cf66',-8,22+6*Math.sin(b),6*Math.cos(b),7,22,8,'lit',0,pi/2,b);
        }
        streak('#dcff62',42,10);
        break;
      case 'returning-quill':
        part('box',light,0,22,0,40,3,3,'solid');
        for(let i=0;i<4;i++)for(const sign of [-1,1])
          part('box',i%2?'#95fff0':'#20b9bf',6-7*i,22,sign*5,14,3,5,'solid',sign*.8);
        break;
      case 'prism-shard':
        part('crystal','#efe5ff',0,22,0,30,15,12,'solid',0,0,spin);
        for(const i of [-1,0,1])streak(['#ff71c5','#ffd76a','#62ffff'][i+1],43,6,22,6*i);
        break;
      case 'silver-bullet': case 'sentry-bolt':
        part('sphere',p.sixthRound?'#ff7f22':light,0,22,0,19,7,7,'solid');
        if(!reduce)streak(p.sixthRound?'#ff8622':col,p.abilityId==='silver-volley'?68:39,p.sixthRound?10:5);
        break;
      default:{
        const size=2.2*Math.max(4,p.r||4);
        part('sphere',col,0,22,0,size,size,size,'solid');
        if(!reduce)streak(col,size*2.8,size*.8);
      }
    }
  }
}
