import * as T from 'three'
import { Sculpt, TAU, heights, sides } from './models.js'
import { fracture } from './shatter.js'

export const grappleTimes={9:2.65,10:2.95}
const limit=t=>Math.min(1,Math.max(0,t))
const lerp=(a,b,t)=>a+(b-a)*t
const ease=(t,a,b)=>{ const u=limit((t-a)/(b-a));return u*u*(3-2*u) }
const fraction=n=>n-Math.floor(n)
const ink=0x25183e,light=0xfffeed,sun=0xffdb2d,blue=0x57f3ff
const sprinkles=[0xff679d,blue,sun,light,0xa4ff46,0xc297fc]
const height={...heights,p:.902,n:1.09,k:1.378}

// The thumb and three curled fingers have their own knuckles and stitch lines.
// The handed meshes are mirrored at build time to preserve their face winding.
function mitten(sign) {
  const g=new Sculpt()
  g.ball(ink,sign*.045,0,0,.174,.18,.163,10)
   .ball(0xffc36b,sign*.054,0,.018,.174,.17,.158,10)
   .ball(light,sign*.052,.022,.026,.157,.154,.153,10)
  for(let i=0;i<3;i++){
    const y=(i-1)*.093, x=i===1?-.072:-.055
    g.ball(0x773c42,sign*x,y,.101,.126,.059,.078)
     .ball(0xffdf90,sign*(x-.018),y,.115,.109,.056,.084)
     .ball(light,sign*(x-.011),y+.009,.135,.11,.046,.069)
  }
  g.ball(0xfaa455,sign*.096,.146,.085,.094,.116,.094)
   .ball(light,sign*.085,.155,.099,.082,.113,.083)
  return g.finish()
}

const letters={
  P:['1110','1001','1110','1000','1000'],
  O:['0110','1001','1001','1001','0110'],
  R:['1110','1001','1110','1010','1001'],
  I:['111','010','010','010','111'],
  '!':['1','1','1','0','1'],
}
function caption(word,color) {
  const g=new Sculpt()
  let x=0
  for(const ch of word){
    const rows=letters[ch]
    rows.forEach((row,i)=>Array.from(row,(bit,j)=>{
      if(bit==='0')return
      const a=x+j+.243*(2-i),b=2-i
      g.box(ink,a,b-.19,0,1.82,2.03,.51)
       .box(i<2?light:color,a,b,.37,1.07,1.05,.341)
    }))
    x+=rows[0].length+1
  }
  return g.finish().translate(-(x-2)*.5,0,0).scale(.078,.078,.078)
}

export function setupGrapples(batch,material) {
  batch.add('gripLeft',mitten(-1),material,6)
  batch.add('gripRight',mitten(1),material,6)
  const paint=new T.MeshBasicMaterial({vertexColors:true})
  batch.add('gripPop',caption('POP!',sun),paint,5)
  batch.add('gripRip',caption('RIP!',blue),paint,5)
  const arc=new T.RingGeometry(.94,1,16,1,0,1.211).rotateX(-Math.PI*.5)
  batch.add('gripArc',arc,new T.MeshBasicMaterial({side:T.DoubleSide}),12)
}

// Camera-relative coordinates keep the attacker unobstructed on vertical files.
// Motion is analytic, so a paused game or a slow frame cannot lose the grip.
function pose(e,t,angle){
  const c=Math.cos(angle),s=Math.sin(angle),d=e.preview?e.d:Math.min(e.d,1.927)
  const ax=-d*(e.dx*c-e.dz*s),az=-d*(e.dx*s+e.dz*c)
  const dir=ax>0?-1:1
  const at=(u,y,v=0)=>[e.x+u*c+v*s,y,e.z-u*s+v*c]
  const h=height[e.victim?.type]||1
  const rip=e.style===10
  const close=ease(t,.481,.674),lift=ease(t,.621,.934)
  const shake=ease(t,.772,1.003)*(1-ease(t,rip?1.322:1.951,rip?1.584:2.126))
  const squeeze=(.5-.5*Math.cos((t-.917)*15.61))*shake
  const wind=ease(t,1.958,2.183)*(1-ease(t,2.183,2.288))
  const split=rip?ease(t,1.543,1.856):0
  const stretch=rip?(.27*squeeze+.249*ease(t,1.361,1.595))*(1-split):0
  const sy=rip?1+stretch:1-.26*squeeze-.312*wind
  const sx=rip?1-.419*stretch:1+.199*squeeze+.37*wind
  const lean=rip?0:.233*Math.sin(t*28.15)*shake
  const u=dir*Math.max(0,1.367-Math.abs(ax))*close+.081*Math.sin(t*34.27)*shake
  const mid=h*.5+.013+lift*(rip?.493:.358)+.078*Math.cos(t*24.32)*shake
  const gap=split*.292
  const offset=split*.19+ease(t,1.876,2.252)*.86
  const yaw=angle-dir*.208
  const pivot=mid-h*.5*sy*Math.cos(lean)
  return {at,ax,az,dir,h,close,lift,shake,squeeze,sy,sx,lean,u,mid,yaw,pivot,gap,offset,rip,split}
}

export function victimGrapple(e,t,angle){
  if(t>=(e.style===9?2.25:1.543))return null
  const p=pose(e,t,angle)
  const [x,y,z]=p.at(p.u+p.h*.5*p.sy*Math.sin(p.lean),p.pivot)
  return {x,y,z,sx:p.sx,sy:p.sy,sz:p.sx,ry:p.yaw,rx:0,rz:p.lean}
}

function hands(fx,e,p,t,angle){
  const {at,ax,az,dir,h,rip,mid,u,sy,sx,close,offset,gap}=p
  const b=fx.batch,body=sides[e.side]
  const stretch=ease(t,.253,.529)
  const retract=ease(t,rip?2.204:2.243,rip?2.589:2.547)
  const size=ease(t,.121,.309)*(1-retract)
  if(size<=.001)return
  const reach=stretch*(1-retract)
  const shoulder=.429+Math.max(0,heights[e.type]-.829)*.323
  for(const arm of [-1,1]){
    // Both arms bend *outside* the body. One hooks behind the target.
    const origin=at(ax+.169*dir,shoulder+arm*.041,az+arm*.124)
    const hook=!rip&&arm===dir
    const catchX=rip?u+arm*(.205+offset):u+arm*(.479-close*.219+(sx-1)*.118)
    const catchHeight=rip?mid+arm*(h*.274*sy+gap):mid+arm*.021-.019
    const wristX=lerp(ax+dir*.357,catchX,reach)
    const wristY=lerp(shoulder+arm*.234,catchHeight,reach)+.25*Math.sin(stretch*Math.PI)
    const wristZ=lerp(az+arm*.227,rip?.162:hook?.034:.113,reach)
    const elbowX=lerp(ax,wristX,.454)+.067*dir
    const bend=arm*(.224+.121*reach)
    const elbowY=Math.max(.159,lerp(shoulder,wristY,.493)+(hook?-.198:bend))
    const elbowZ=lerp(az,wristZ,.43)+(hook?-.556:arm*.205)
    const elbow=at(elbowX,elbowY,elbowZ)
    const palm=at(wristX,wristY,wristZ)
    const cuff=at(lerp(elbowX,wristX,.8),lerp(elbowY,wristY,.8),lerp(elbowZ,wristZ,.8))
    const edge=at(lerp(elbowX,wristX,.691),lerp(elbowY,wristY,.691),lerp(elbowZ,wristZ,.691))
    fx._segment(origin,elbow,.092*size,body.accent)
    b.put('mitt',...elbow,.117*size,.113*size,.113*size,angle,body.dark)
    fx._segment(elbow,cuff,.086*size,body.dark)
    fx._segment(cuff,palm,.134*size,body.accent)
    fx._segment(edge,cuff,.141*size,body.metal)
    const k=size*(1+.134*p.squeeze)
    b.put(arm===1?'gripRight':'gripLeft',...palm,k,k,k,angle,null,.059,arm*(rip?.374:.14))
  }
}

function dizzy(fx,e,p,t,angle,lite){
  const b=fx.batch
  const enter=ease(t,.763,1.046)*(1-ease(t,2.009,2.24))
  if(enter<.001)return
  const y=p.mid+.531*p.h*p.sy+.209
  const r=(.421+p.squeeze*.068)*enter
  for(let j=0;j<5;j++){
    const a=t*7.6+j*TAU/5
    b.put('gripArc',...p.at(p.u,y),r,.91,r,-a,j%2?blue:light,.167)
    const k=.114*enter
    b.put('stuntStar',...p.at(p.u+r*Math.cos(a),y+.077*Math.sin(a),r*Math.sin(a)),
      k,k,k,angle,j%2?0xff7043:sun,-.261,a+.371)
  }
  for(let i=0;i<(lite?5:10);i++){
    const f=fraction(t*3.492+i*.734),arm=i%2?1:-1
    const u=p.u+arm*(.29+.446*f),v=.113+.172*Math.sin(i)
    const scale=enter*.062*(1-f)
    b.put('burst',...p.at(u,y-.363+.249*f-.643*f*f,v),scale,scale*2.04,scale,angle,i%2?blue:0x1eb0ff,0,arm*(1.311-1.831*f))
  }
}

// The two painted halves stay in the gloves first. Each of the original
// model's 32 enamel wedges then spins independently under gravity.
function ripApart(fx,e,p,t,angle,lite){
  if(!e.victim||t<1.543||t>3.279)return
  const key=e.victim.type+e.victim.side,b=fx.batch
  if(!fx.shards.has(key))fx.shards.set(key,fracture(b,e.victim))
  for(const {i,n,mid,layer,key:chip} of fx.shards.get(key)){
    const half=i<4?-1:1,seed=fraction(layer*.731)
    const age=Math.max(0,t-2.119-.163*seed)
    const shrink=1-ease(age,.479,.987)
    if(shrink<=0)continue
    const a=layer*2.399963,fly=age*(.78+1.15*seed)
    const dx=p.u+half*p.offset+fly*(Math.cos(a)+half*.415)
    const dy=p.pivot+mid*p.sy+half*p.gap+age*(1.736+1.733*seed-6.39*age)
    const dist=Math.sin(a)*fly
    b.put(chip,...p.at(dx,Math.max(.053,dy),dist),p.sx*shrink,p.sy*shrink,p.sx*shrink,
      p.yaw+age*(n-1.5)*11,null,age*(seed+.55)*7,age*half*9)
  }
  if(t<2.035){
    const width=1-ease(t,1.827,2.035)
    for(let i=-2;i<=2;i++){
      const x=p.u+i*.067
      const bottom=p.at(x-p.offset,p.mid-p.gap-.015,.024)
      const top=p.at(x+p.offset,p.mid+p.gap+.015,.024)
      const crease=p.at(x+.041*Math.sin(i*17+t*41),p.mid,.083)
      fx._segment(bottom,crease,.019*width,i%2?sun:light,'beam')
      fx._segment(crease,top,.019*width,i%2?blue:light,'beam')
    }
  }
  if(t<1.883&&!lite){
    for(let j=0;j<15;j++){
      const a=j*2.4,r=p.split*(.322+.289*fraction(j*.28))
      b.put('burst',...p.at(p.u+r*Math.cos(a),p.mid+r*Math.sin(a),.348),
        .098*(1-p.split),.02,.021,angle,j%2?sun:light,0,a)
    }
  }
}

function pop(b,e,p,t,angle,lite){
  const dt=t-(p.rip?2.043:2.247)
  if(dt<0||dt>1.14)return
  const f=limit(dt/.618)
  const k=(.917+.289*Math.sin(f*Math.PI))*ease(f,0,.154)*(1-ease(f,.567,.951))
  if(k>.002){
    const y=p.mid+(p.rip?.58:.242)*f
    b.put(p.rip?'gripRip':'gripPop',...p.at(p.u,y,.581),k,k,k,angle,null,-.261,.113+f*.142)
  }
  const count=lite?18:45,foe=sides[1-e.side]
  for(let j=0;j<count;j++){
    const seed=fraction(j*.738),a=j*2.399963
    const age=limit(dt/(.531+.59*seed))
    if(age===1)continue
    const r=(1-(1-age)**2)*(.569+fraction(j*.328)*.932)
    const y=p.mid+r*Math.sin(a)+age*(1.442-2.067*age)
    const pt=p.at(p.u+r*Math.cos(a),Math.max(.071,y),Math.sin(j*7)*r*.674)
    const scale=(1-age)*(.05+.079*seed)
    if(j%4===0)b.put('stuntStar',...pt,scale,scale,scale,angle,sprinkles[j%6],-.249,age*9+j)
    else if(j%4===1)b.put('burst',...pt,scale*2.47,scale*.366,scale*.41,angle,sprinkles[j%6],0,a)
    else b.put('block',...pt,scale,scale*.68,scale*.9,angle+age*11,j%3?foe.body:foe.metal,age*8,j+age*15)
  }
}

export function drawGrapple(fx,e,t,angle,lite) {
  if(t<.117||t>3.42)return
  const p=pose(e,t,angle)
  hands(fx,e,p,t,angle)
  if(p.rip)ripApart(fx,e,p,t,angle,lite)
  else dizzy(fx,e,p,t,angle,lite)
  pop(fx.batch,e,p,t,angle,lite)
}
