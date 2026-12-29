import * as T from 'three'
import { Batches } from './batches.js'
import { Sculpt, TAU, crown, sides, heights } from './models.js'
import { fracture, disintegrate, splitAt } from './shatter.js'
import { setupStunts, drawStunt, victimStunt, stuntTimes } from './stunts.js'
import { setupMayhem, drawMayhem, victimMayhem, mayhemTimes } from './mayhem.js'
import { setupGrapples, drawGrapple, victimGrapple, grappleTimes } from './grapples.js'

const cap=n=>Math.min(1,Math.max(0,n))
const frac=n=>n-Math.floor(n)
const sparks=[0xff460d,0xffbf1c,0xfff354,0xfffff1,0xff276b]
const magic={p:0xffaa00,r:0xff492e,b:0xc94cff,n:0x62fdff,q:0xff70ee,k:0xffda29}
const ash=[0x36274f,0x59415f,0x846a84,0x9f7d86]
const smooth=x=>cap(x)**2*(3-2*cap(x))
const mix=(a,b,t)=>a+(b-a)*t
const times={0:2.15,1:3.12,2:.467,3:.029,...stuntTimes,...mayhemTimes,...grappleTimes}
export const hitTime=style=>times[style]??.301
export const victimPose=(e,t,angle)=>e.style<7?victimStunt(e,t,angle):e.style<9?victimMayhem(e,t,angle):victimGrapple(e,t,angle)
const flashColors={4:0xff364c,5:0x52ffbd,6:0xdf67ff,7:0x18cbff,8:0xff5279,9:0xb267ff,10:0x0ddfff}
export const approachDistance=style=>style===1?1.581:style===2?1.481:1.927

// For nearby captures, the performer sidesteps to the open side of the
// target. The body, hands and weapons share this camera-relative basis.
export function faceTarget(e,c,s) {
  if (!e.stageSide) return
  e.d=approachDistance(e.style)
  e.dx=c*e.stageSide
  e.dz=-s*e.stageSide
  e.a=Math.atan2(-e.dz,e.dx)
}

function machinePistol() {
  return new Sculpt()
    .box(0x18172d,.014,.024,0,.633,.192,.185)
    .box(0x5c6380,.054,.109,0,.517,.063,.191)
    .box(0x151123,-.104,-.149,0,.153,.297,.15,0,0,-.184)
    .box(0x374455,-.139,-.29,0,.157,.084,.15,0,0,-.184)
    .box(0x212038,.392,.053,0,.193,.094,.096)
    .box(0xffaf2c,.474,.053,0,.067,.115,.107)
    .box(0xd3e2ea,-.203,.169,0,.084,.062,.089)
    .box(0x19162f,.243,.166,0,.074,.054,.092)
    .box(0x18172d,.043,-.126,0,.211,.04,.041)
    .box(0x18172d,.139,-.094,0,.036,.08,.041)
    .box(0xffb636,.067,.019,0,.078,.063,.201)
    .finish()
}

function cleaver() {
  return new Sculpt()
    .box(0x532449,-.13,0,0,.416,.102,.122)
    .box(0xffb837,-.341,0,0,.058,.129,.157)
    .box(0xffb837,.071,0,0,.059,.273,.152)
    .box(0xaedaf0,.56,.013,0,.936,.173,.059)
    .box(0xffffff,.556,-.082,0,.932,.073,.068)
    .box(0xd6f2ff,.994,-.012,0,.201,.164,.061,0,0,.395)
    .box(0xfff9ec,1.055,-.035,0,.154,.06,.071,0,0,.734)
    .finish()
}

const ring=(width=.88)=>new T.RingGeometry(width,1,44).rotateX(-Math.PI/2)
const streak=new T.RingGeometry(.913,1.02,20,1,.041,TAU*.213)

export class Fireworks {
  constructor(scene,material) {
    this.jobs=[]
    this.shards=new Map()
    const b=this.batch=new Batches(scene)
    const glow=new T.MeshBasicMaterial({side:T.DoubleSide})
    const solid=new T.MeshLambertMaterial()
    b.add('burst',new T.OctahedronGeometry(),glow,512)
    b.add('beam',new T.BoxGeometry(),glow,256)
    b.add('block',new T.BoxGeometry(),solid,128)
    b.add('dust',new T.IcosahedronGeometry(),solid,256)
    b.add('shock',ring(),glow)
    b.add('trail',streak.clone(),glow)
    b.add('pistol',machinePistol().translate(.111,.133,0),material)
    b.add('machete',cleaver().translate(.121,0,0),material)
    b.add('arm',new T.CylinderGeometry(1,1,1,8).rotateZ(-Math.PI/2),solid)
    b.add('mitt',new T.SphereGeometry(1,8,6),solid)
    b.add('crown',crown(null),material)
    setupStunts(b,material)
    setupMayhem(b,material)
    setupGrapples(b,material)
  }
  clear() {
    this.jobs.length=0
    this.batch.begin();this.batch.end()
  }
  get active() {return this.jobs.length>0}
  start(x,z,type,side,style,time,origin,major,preview=false,victim=null) {
    const from=origin||{x:x-.9,y:z+1}
    const dx=x-from.x,dz=z-from.y,d=Math.hypot(dx,dz)||1
    const a=Math.atan2(-dz,dx)
    let shards=null
    if(victim&&major&&style<2) {
      const key=victim.type+victim.side
      if(!this.shards.has(key)) this.shards.set(key,fracture(this.batch,victim))
      shards=this.shards.get(key)
    }
    const job={x,z,type,side,style,time,major,a,d,dx:dx/d,dz:dz/d,preview,shards,victim}
    this.jobs.push(job)
    if(this.jobs.length>48) this.jobs.shift()
    return job
  }
  draw(time,lite,angle,view) {
    const b=this.batch
    b.begin()
    for(let i=this.jobs.length-1;i>=0;i--) {
      const e=this.jobs[i], t=time-e.time
      const delay=e.major?hitTime(e.style):.301
      if(t>delay+1.35) { this.jobs.splice(i,1); continue }
      if(view&&!view.visible(e.x,e.z,4.5)) continue
      if(e.major&&e.style>=4) {
        if(e.style<7) drawStunt(this,e,t,angle,lite)
        else if(e.style<9) drawMayhem(this,e,t,angle,lite)
        else drawGrapple(this,e,t,angle,lite)
      }
      if(e.major&&t<delay+.065) {
        if(e.style===2) this._special(e,t/delay)
        if(e.style===0||e.style===1) this._drawWeapon(e,t,angle)
      }
      if(e.shards&&t>=splitAt(e.style)&&t<delay+.15) disintegrate(b,e,t,angle,lite)
      if(t>=delay) this._impact(e,t-delay,lite)
    }
    b.end()
  }
  _segment(start,end,radius,color,key='arm') {
    const [x,y,z]=start
    const u=end[0]-x,v=end[1]-y,w=end[2]-z
    const d=Math.hypot(u,v,w), a=Math.atan2(-w,u)
    this.batch.put(key,x+u*.5,y+v*.5,z+w*.5,d,radius,radius,a,color,0,Math.atan2(v,Math.hypot(u,w)))
  }
  _drawWeapon(e,t,angle) {
    const b=this.batch,{x,z,type,style,side,a,dx,dz}=e
    const body=sides[side]
    const s=smooth((t-.107)/.138)*smooth((hitTime(style)+.065-t)/.099)
    if(s<.001) return
    const d=e.preview?e.d:mix(e.d,Math.min(e.d,approachDistance(style)),smooth(t/.175))
    const ux=x-dx*d,uz=z-dz*d
    // Local forward, height, and camera-facing side vectors stay attached
    // to the attacker no matter which direction it travels on the board.
    const direction=dx*Math.cos(angle)-dz*Math.sin(angle)>=0?1:-1
    const rx=-dz*direction,rz=dx*direction
    const at=(forward,y,lateral)=>[ux+forward*dx+lateral*rx,y,uz+forward*dz+lateral*rz]
    const reach=smooth((t-.206)/.271),draw=smooth((t-.482)/.363)
    const lift=Math.sin(draw*Math.PI)
    const ready=cap((t-.85)/(style===0?.9:2.1)),firing=ready>0&&ready<1
    const pulse=frac(ready*14),kick=firing&&style===0?(1-pulse)**2:0
    const phase=frac(ready*8.999)
    const chop=style===1&&firing
    const swing=chop?1.3-2.095*smooth(phase*1.74)+2.095*smooth((phase-.592)*2.45):1.18
    const bank=chop?(Math.floor(ready*9)%2?-.523:.523):0
    const shoulderH=.431+Math.max(0,heights[type]-.85)*.289
    const recoil=chop?Math.sin(swing)*.107:kick*.064
    const forward=.013-.463*reach+.762*draw-.092*kick+(chop?.165*Math.cos(swing):0)
    const py=shoulderH+.041-.129*reach+.206*draw+lift*.341+recoil
    const lateral=.381-.242*reach+.123*draw+lift*.282
    const grip=at(forward,py,lateral)
    const hold=smooth((t-.602)/.252)
    const hand2=at(.136+.39*hold*(style===0?1:.24)-kick*.083,shoulderH-.104+.212*hold+recoil, -.347+.523*hold)
    const weaponSize=smooth((t-.414)/.158)*s
    if(weaponSize>.001) {
      const pitch=mix(2.399,style===0?.14*kick:swing,draw)
      const scale=weaponSize*(style===0?1.067:1.155)
      b.put(style===0?'pistol':'machete',...grip,scale,scale,scale,a,null,bank,pitch)
    }
    const gleam=Math.sin(Math.PI*cap((t-.441)/.32))*.251
    if(gleam>.001) {
      b.put('burst',...grip,gleam*.38,gleam*1.56,gleam*.38,a,0xffffe4)
      b.put('burst',...grip,gleam*1.55,gleam*.38,gleam*.38,a,0xffde41)
    }
    for(const arm of [-1,1]) {
      const main=arm>0
      const shoulder=at(0,shoulderH,arm*.139)
      const elbow=main?at(forward*.46-.115,shoulderH-.108+lift*.156,.429+.055*reach):
        at(-.077+.273*hold,shoulderH-.163,-.371+.234*hold)
      const hand=main?grip:hand2
      const wrist=elbow.map((n,i)=>mix(n,hand[i],.682))
      this._segment(shoulder,elbow,.083*s,body.accent)
      b.put('mitt',...elbow,.091*s,.089*s,.091*s,a,body.dark)
      this._segment(elbow,hand,.076*s,body.dark)
      this._segment(wrist,hand,.101*s,body.metal)
      b.put('mitt',...hand,.131*s,.115*s,.129*s,a,body.body)
      b.put('mitt',hand[0]+.052*dx,hand[1]+.071,hand[2]+.052*dz,.073*s,.071*s,.066*s,a,body.shine)
    }
    if(!firing) return
    if(style===0) {
      // Fourteen kicks. Every tracer begins at the animated muzzle.
      const [mx,my,mz]=at(forward+.648,py+.187+kick*.072,lateral)
      const r=.123+.209*(1-pulse)
      b.put('burst',mx,my,mz,r*1.166,r*.77,r*.768,a,0xff7f24)
      b.put('burst',mx,my,mz,r*1.501,r*.463,r*.436,a,0xffff96)
      for(let j=0;j<3;j++) {
        const f=frac(pulse+j/3)
        const y=.842-.717*ready+Math.sin(t*47+j*6.62)*.105
        const bx=x-dx*.117,bz=z-dz*.117
        const delta=.058*Math.sin(j+t*32)
        const spot=q=>[mix(mx,bx,q)+rx*delta,mix(my,y,q),mix(mz,bz,q)+rz*delta]
        this._segment(spot(cap(f-.431)),spot(f),.037,j===0?0xffffff:0xffcd32,'beam')
        const pos=at(d-.125,y+f*.144,.068)
        b.put('burst',...pos,.094,.16*f,.071,a,0xffc425,0,t*31+j)
      }
      for(let i=0;i<6;i++) {
        const q=frac(ready*2.25+i/6)
        if(q>ready*4) continue
        const shell=at(.273-.784*q,.763+q*(2.338-3.16*q),.261+q*(.19+i*.091))
        b.put('block',...shell,.039,.055,.119,a+q*19,0xffb924,q*7)
      }
    } else {
      const r=1.37*Math.sin(Math.PI*phase)
      b.put('trail',...grip,r,r,r,a,0xe2fdff,bank,swing-.14)
      if(phase>.228&&phase<.693) {
        b.put('beam',x,.664,z,1.32*r,.092,.093,a,0x75ecff,bank,-1.03)
        b.put('beam',x,.664,z,1.25*r,.047,.049,a,0xffffff,-bank,1.097)
      }
    }
    // Chips of the defender's enamel tumble off before the finishing hit.
    for(let i=0;i<12;i++) {
      const q=frac(ready*2.531+frac(i*.617))
      if(q>ready*5) continue
      const phi=i*2.39996
      const scale=.074*(1-q)
      const color=i%3?sides[1-side].body:sides[1-side].metal
      b.put('block',x+q*Math.cos(phi)*.76,.58+q*(1.717-2.37*q),z+q*Math.sin(phi)*.768,scale,scale*1.261,scale,phi+q*7,color,q*8)
    }
  }
  _special(e,t) {
    const b=this.batch,{x,z,type,dx,dz}=e
    const d=e.preview?e.d:Math.min(1.481,e.d)*(1-cap((t-.77)/.3))
    const u=x-d*dx,v=z-d*dz,s=cap(t*8)*cap((1.13-t)*8)
    {
      const color=magic[type]
      const q=cap(t),y=.719+4*q*(1-q)*1.61
      if(type==='p') {
        const bx=u+(x-u)*q,bz=v+(z-v)*q
        b.put('dust',bx,y,bz,.29,.29,.29,3*t,0x312545)
        b.put('block',bx,y+.25,bz,.093,.19,.093,0,0xbe8940)
        b.put('burst',bx,y+.357,bz,.1,.124,.097,0,0xffc414)
      } else if(type==='r') {
        for(let i=0;i<3;i++) {
          const f=frac(t+i/3)
          b.put('block',x+(i-1)*.266,.49+(1-f)*2.34,z,.273,.367,.26,f*5,0xb54f32,f*7)
          b.put('burst',x+(i-1)*.266,.911+(1-f)*2.34,z,.113,.407,.133,0,color)
        }
      } else if(type==='n'||type==='b') {
        const n=type==='n'?5:9
        for(let i=0;i<n;i++) {
          const r=type==='n'?.71*(1-q):.53+Math.sin(t*6)*.15
          const phi=i*TAU/n+t*8
          b.put('burst',x+Math.cos(phi)*r,.71+(1-q)*1.94,z+Math.sin(phi)*r,.098,.523,.108,phi,color,t*5)
        }
        b.put('beam',x,2.04,z,q*.091,3.511,q*.091,t*7,0xfffbe3)
      } else {
        const r=2.77*(1-q*q)
        b.put('crown',x,.367+r,z,2.37*s,2.37*s,2.37*s,t*7)
        for(let i=0;i<4;i++) {
          const f=frac(q+i*.25)
          b.put('shock',x,.224+r+f,z,.853*f,1,.853*f,0,color)
        }
      }
    }
  }
  _impact(e,t,lite) {
    const {x,z,side,style,type,major}=e,b=this.batch
    const k=major?(style===3?1.24:1):.36
    const color=style===3?sides[side].glow:style===2?magic[type]:flashColors[style]??0xff5621
    const flash=cap(1-t*3.7)
    // Radial shock fronts with an expanding core.
    if(flash) {
      const radius=k*(.544+(1-flash)*1.071)*Math.sqrt(flash)
      b.put('burst',x,.53,z,1.45*radius,2.43*radius,1.45*radius,t*4,color)
      b.put('burst',x,.62,z,1.613*radius,1.8*radius,1.613*radius,t*4+.452,0xfff8ad)
    }
    for(let j=0;j<(major?3:1);j++) {
      const f=(t-j*.101)/.449
      if(f<=0||f>1) continue
      const r=k*(.2+2.321*(1-(1-f)**3))*(1-j*.141)
      b.put('shock',x,.142+f*.246,z,r,1,r,0,[color,0xfffcba,0xffb708][j])
    }
    const count=major?(lite?22:52):8
    for(let i=0;i<count;i++) {
      const phi=i*2.39996+e.x*1.13
      const rnd=frac(i*.731+e.z*.29)
      const f=t/(.437+(.341+rnd)*.584)
      if(f>=1) continue
      const r=k*(.16+(.669+frac(i*.281)*2.43)*(1-(1-f)**2))
      const px=x+Math.cos(phi)*r,pz=z+Math.sin(phi)*r
      const y=(1-f)*(.51+f*(.64+4.509*rnd)*k)+.1
      const h=k*(1-f)*(.062+rnd*.135)
      if(i%4===0) b.put('block',px,y,pz,h,h*1.2,h*1.3,phi+t*9,i%8?sides[1-side].body:0x513349,t*13,phi+t*5)
      else b.put('burst',px,y,pz,h*2.56,h*.494,h*.471,-phi,i%3?sparks[i%5]:color,0,.78-f*2)
    }
    if(major) for(let i=0;i<(lite?10:26);i++) {
      const phi=i*2.39996, f=(t-.022*frac(i*.314)*9)/1.06
      if(f<=0||f>=1) continue
      const r=(i%3===0?.119:.89)*Math.sqrt(f)
      const puff=(.294+frac(i*.736)*.36)*(1-f*f)*cap(f*6)*k
      const ink=f<.356?sparks[i%3]:f<.48?0xe75133:ash[i%4]
      const px=x+r*Math.cos(phi),pz=z+r*Math.sin(phi)
      b.put('dust',px,.136+f*(1.15+(i%3===0?2.1:.79))*k,pz,puff,puff*.888,puff,phi+t,ink,f*1.72)
    }
  }
}
