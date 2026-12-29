import * as T from 'three'
import { Sculpt, TAU, heights, sides } from './models.js'

export const stuntTimes={4:2.04,5:2.5,6:2.02}
const clamp=x=>Math.max(0,Math.min(1,x))
const ease=x=>clamp(x)**2*(3-2*clamp(x))
const frac=x=>x-Math.floor(x)
const mix=(a,b,t)=>a+(b-a)*t
const lemon=0xffec45, cream=0xfff9cc, red=0xf42c43, mint=0x65ffcb, ink=0x18112e

function glove() {
  const a=new Sculpt()
  a.cone(0x871835,-.191,0,0,.21,.219,.231,10,0,0,-Math.PI/2)
   .cone(cream,-.224,0,0,.215,.215,.098,10,0,0,-Math.PI/2)
   .ball(0xbd1037,.103,.021,0,.351,.343,.321,12)
   .ball(red,.139,.094,0,.321,.306,.315,12)
   .ball(0xff695a,.183,.331,.072,.154,.072,.118)
   .ball(0xffb679,.232,.372,.092,.081,.043,.048)
  for(const s of [-1,1]) {
    a.ball(0xd42038,-.065,-.082,.202*s,.194,.156,.151,10)
     .box(ink,-.197,.002,.211*s,.071,.136,.014)
     .box(lemon,-.197,.002,.221*s,.041,.102,.017)
  }
  return a.finish()
}

function saucer() {
  const a=new Sculpt()
  a.spin([[-.209,0,mint],[-.209,.225,0x772feb],[-.136,.295,0x392769],
    [-.112,.537,0x9073f1],[-.018,.739,0x443067],[.088,.751,0xc7d5ef],
    [.149,.628,0x9f91e4],[.219,.341,0x412579],[.219,0]],18)
  for(let i=0;i<12;i++) {
    const p=i*TAU/12
    a.ball([0xffff80,0x69feff,0xff83be][i%3],.727*Math.cos(p),.034,.727*Math.sin(p),.057)
  }
  return a.finish()
}

function pilot() {
  const a=new Sculpt()
  a.ball(0x4ec795,0,.266,0,.22,.114,.16)
   .ball(0x9dff56,0,.403,0,.206,.153,.154,12)
   .cone(0x43d676,0,.578,0,.018,.011,.133,6)
   .gem(0xff5881,0,.657,0,.052)
  for(const s of [-1,1]) {
    a.ball(0x202044,.084*s,.419,.125,.049,.068,.029)
     .ball(0xffffff,.073*s,.452,.148,.018)
     .box(0xf88790,.134*s,.361,.101,.046,.018,.027)
     .ball(0x9dff56,.198*s,.262,.174,.052)
  }
  a.box(ink,0,.353,.148,.056,.014,.012)
  return a.finish()
}

function grandPiano() {
  const a=new Sculpt(),slate=0x372c4c,gold=0xffb636
  // Cantilevered lid, harp strings, caster wheels and brass foot pedals.
  a.box(ink,0,.44,.08,1.46,.261,.783)
   .box(slate,0,.57,.071,1.477,.064,.812)
   .box(gold,0,.327,.082,1.471,.039,.798)
   .box(ink,-.29,.458,-.36,.89,.276,.607)
   .cone(ink,-.286,.46,-.617,.442,.442,.285,16)
   .box(slate,0,.332,.587,1.482,.079,.341)
   .box(gold,0,.356,.758,1.461,.028,.031)
   .box(0x8a472c,-.014,.611,-.003,1.308,.042,.698)
   .box(ink,-.003,.967,-.136,1.571,.067,1.321,0,0,.474)
   .box(gold,-.003,.947,-.135,1.575,.022,1.336,0,0,.474)
   .box(gold,.467,.868,.273,.027,.578,.027,0,0,-.348)
   .box(ink,0,.678,.366,.665,.245,.045,-.218)
   .box(gold,0,.708,.386,.216,.044,.023,-.218)
  for(let i=0;i<13;i++) a.box(i%2?0xffdd85:gold,-.582+i*.096,.64,.001,.016,.015,.657)
  for(const [x,z] of [[-.651,.401],[.651,.401],[-.316,-.813]]) {
    a.cone(ink,x,.202,z,.054,.083,.339,8)
     .cone(gold,x,.078,z,.058,.06,.082,8)
     .ball(ink,x,.046,z,.062)
  }
  for(const sign of [-1,1]) {
    a.box(ink,.708*sign,.403,.604,.075,.143,.316)
     .box(gold,.056*sign,.131,.376,.039,.308,.039)
     .box(gold,.056*sign,.057,.441,.066,.036,.206)
  }
  return a.finish()
}

function star() {
  const path=new T.Shape()
  for(let i=0;i<10;i++) {
    const a=i*TAU/10,r=i%2?.433:1
    path[i?'lineTo':'moveTo'](Math.sin(a)*r,Math.cos(a)*r)
  }
  path.closePath()
  return new T.ShapeGeometry(path)
}

export function setupStunts(batch,material) {
  batch.add('boxing',glove(),material,4)
  batch.add('ufo',saucer(),material,4)
  batch.add('et',pilot(),material,4)
  batch.add('piano',grandPiano(),material,4)
  batch.add('stuntStar',star(),new T.MeshBasicMaterial({side:T.DoubleSide}))
  batch.add('glass',new T.SphereGeometry(.345,18,10,0,TAU,0,Math.PI/2),
    new T.MeshBasicMaterial({color:0x8dfaff,transparent:true,opacity:.24,depthWrite:false}),4,4)
  batch.add('tractor',new T.CylinderGeometry(.191,.66,1,24,1,true),
    new T.MeshBasicMaterial({color:mint,transparent:true,opacity:.167,side:T.DoubleSide,depthWrite:false}),4,3)
  batch.add('stuntShadow',new T.CircleGeometry(1,24).rotateX(-Math.PI/2),
    new T.MeshBasicMaterial({color:ink,transparent:true,opacity:.31,depthWrite:false}),8,2)
}

function ship(e,t,angle) {
  const enter=1-ease((t-.074)/.625),over=ease((t-1.84)/.457),crash=clamp((t-2.276)/.224)**2
  const jitter=Math.sin(65*t)*over*.063
  return {
    x:e.x+Math.cos(angle)*(2.55*enter+jitter),
    y:2.017+.044*Math.sin(11*t)+.161*over-1.814*crash,
    z:e.z-Math.sin(angle)*(2.55*enter+jitter),
    size:(1-enter)*(1+.15*over+.066*over*Math.sin(47*t)),
    bank:-.403*enter+.117*over*Math.sin(t*32)
  }
}

export function victimStunt(e,t,angle) {
  const {dx,dz,x,z,style}=e
  const facing=Math.atan2(-dx,-dz)
  const p={x,y:.011,z,sx:1,sy:1,sz:1,ry:facing-.39*Math.sin(facing-angle),rx:0,rz:0}
  if(style===4) {
    if(t>=1.895) return null
    const squash=ease((t-1.044)/.081)*(1-ease((t-1.147)/.051))
    const f=clamp((t-1.153)/.74)
    const scale=1-ease(f)
    p.sx=p.sz=scale*(1+.316*squash)
    p.sy=scale*(1-.53*squash)
    p.x+=dx*(.139*squash+f*.567)
    p.z+=dz*(.139*squash+f*.567)
    p.y+=f*(4.54-1.934*f)
    p.ry+=f*TAU*2.5;p.rz=f*TAU*1.51
  } else if(style===5) {
    if(t>=1.949) return null
    const f=clamp((t-.795)/1.15), shrink=1-ease((f-.239)/.749)
    p.sx=p.sz=shrink
    p.sy=shrink*(1+.084*Math.sin(f*37))
    p.x+=Math.sin(f*15)*.158*shrink
    p.z+=Math.sin(f*12)*.134*shrink
    p.y+=1.88*ease(f)
    p.ry+=TAU*f*f*2.8;p.rx=.36*Math.sin(f*17)
  } else if(style===6) {
    const impact=clamp((t-1.229)/.139)
    if(impact>=1) return null
    const shiver=ease((t-.684)/.465)
    p.x+=Math.sin(t*66)*.058*shiver
    p.rx=Math.sin(t*47)*.092*shiver
    p.sx=p.sz=1+.3*impact;p.sy=1-.966*impact
  }
  return p
}

function boxing(fx,e,t,angle,lite) {
  const b=fx.batch,{x,z,dx,dz,a,side,type}=e
  const d=Math.min(1.927,e.d),s=clamp(d/1.56)
  const ax=x-dx*d,az=z-dz*d
  const col=sides[side]
  const sign=dx*Math.cos(angle)-dz*Math.sin(angle)>=0?1:-1
  const at=(q,y,l)=>[ax+dx*q-dz*l*sign,y,az+dz*q+dx*l*sign]
  const show=ease((t-.157)/.282)*(1-ease((t-1.558)/.213))
  if(show>0) {
    const wind=ease((t-.489)/.406),punch=ease((t-.925)/.148)
    const hold=punch*(1-ease((t-1.247)/.249))
    const rebound=Math.sin(39*t)*.061*ease((t-1.19)/.1)
    const h=.492+(heights[type]-.8)*.131
    const elbow=at(-.072-.19*wind+.355*hold,h-.134,.351)
    const base=.219-.304*wind+.473*hold
    const hand=at(base,h,.263)
    fx._segment(at(0,h,.127),elbow,.093*show,col.accent)
    fx._segment(elbow,hand,.087*show,col.dark)
    b.put('mitt',...hand,.131*show,.139*show,.134*show,a,col.body)
    const size=(.77+.281*hold)*s*show
    const q=mix(base+(.77-.212*wind+rebound)*s,d-.219*s,hold)
    const y=h+.107+.209*hold+.072*Math.sin(t*33)*wind*(1-hold)
    const lat=.285*(1-hold)
    const n=lite?23:54
    let prev=hand
    for(let j=1;j<=n;j++) {
      const f=j/n,phi=TAU*6*f
      const point=at(mix(base,q-.214*size,f),mix(h,y,f)+.094*Math.cos(phi)*show,
        mix(.263,lat,f)+.094*Math.sin(phi)*show)
      fx._segment(prev,point,.026*show,j%4===0?0x94a8ca:0x4e4c6b)
      prev=point
    }
    b.put('boxing',...at(q,y,lat),size,size,size,a,null,.113*Math.sin(t*32),.048+.345*hold)
    if(hold>.29) for(let j=0;j<5;j++) {
      const pos=at(q-.515*s,y+(j-2)*.112,lat+.186)
      b.put('beam',...pos,(.372+.083*(j%2))*hold,.022,.018,a,j%2?lemon:cream,0,.193)
    }
  }
  if(t>1.047&&t<1.72) for(let i=0;i<13;i++) {
    const f=clamp((t-1.047)/.671),p=i*2.4,r=.384+f*.816,k=.139*(1-f)
    b.put('stuntStar',x+Math.cos(p)*r,.65+Math.sin(p)*r+f*.629,z+Math.cos(p*2)*r*.54,k,k,k,angle,[lemon,red,cream][i%3],-.414,f*7+i)
  }
  if(t>1.154&&t<2.042) {
    for(let j=1;j<10;j++) {
      const pos=victimStunt(e,t-j*.019,angle)
      if(!pos||pos.y<.19) continue
      const r=.097*(1-j*.09)
      b.put('burst',pos.x+Math.sin(j*2.4)*.154,pos.y,pos.z,r,r*2.31,r,0,j%2?lemon:cream)
    }
    const flash=Math.sin(clamp((t-1.734)/.305)*Math.PI)
    b.put('burst',x+dx*.529,2.547,z+dz*.529,.33*flash,.061*flash,.09,angle,cream)
    b.put('burst',x+dx*.529,2.547,z+dz*.529,.061*flash,.464*flash,.097,angle,lemon)
  }
}

function abduction(fx,e,t,angle,lite) {
  const {x,z}=e,b=fx.batch,p=ship(e,t,angle)
  const s=p.size
  if(t>2.5||s<.001) return
  b.put('ufo',p.x,p.y,p.z,s,s,s,angle+t*3+t*t,null,0,p.bank)
  b.put('et',p.x,p.y,p.z,s,s,s,angle+Math.sin(5*t)*.471,null,0,p.bank)
  b.put('glass',p.x,p.y+.215*s,p.z,s,s*1.164,s,angle,null,0,p.bank)
  b.put('stuntShadow',p.x,.025,p.z,s*.632,1,s*.53)
  const beam=ease((t-.617)/.216)*(1-ease((t-1.888)/.197))
  if(beam>0) {
    const h=(p.y-.19)*beam
    b.put('tractor',x,p.y-.182-h*.5,z,beam,h,beam)
    for(let i=0;i<6;i++) {
      const q=frac(t*1.112+i/6),r=(.223+q*.427)*beam
      b.put('shock',x,p.y-.19-h*q,z,r,1,r,0,i%2?mint:0xd8ff62)
    }
    const count=lite?11:32
    for(let i=0;i<count;i++) {
      const f=frac(i*.6679+t*1.324),a=i*2.394+t*2.31,r=(.641-.437*f)*beam
      b.put('burst',x+Math.cos(a)*r,.083+f*h,z+Math.sin(a)*r,.023,.053,.023,0,i%2?cream:mint)
    }
  }
  if(t>1.91) {
    const q=(t-1.91)/.59
    for(let i=0;i<8;i++) {
      const a=i*TAU/8+t*7,r=.812+Math.sin(q*24)*.128
      b.put('burst',p.x+r*Math.cos(a),p.y,p.z+r*Math.sin(a),.167*q,.217*q,.128*q,a,i%2?lemon:red)
    }
  }
}

function piano(fx,e,t,angle,lite) {
  const {x,z,dx,dz,a}=e,b=fx.batch,d=Math.min(1.927,e.d)
  const show=ease((t-.121)/.154)*(1-ease((t-1.263)/.24))
  if(show>.002) {
    const push=ease((t-.469)/.157),trigger=.19-.171*push
    const px=x-dx*(d-.474),pz=z-dz*(d-.474)
    b.put('block',px,.147,pz,.302*show,.264*show,.286*show,a,red)
    b.put('block',px,.266,pz,.324*show,.038*show,.297*show,a,lemon)
    b.put('block',px,.277+trigger*.5,pz,.055,trigger,.055,a,ink)
    b.put('block',px,.298+trigger,pz,.33*show,.061*show,.071*show,a,ink)
    const hand=[px,.379+trigger,pz],elbow=[px-.223*dx-.173*dz,.604,pz-.223*dz+.173*dx]
    fx._segment([x-dx*d,.431,z-dz*d],elbow,.081*show,sides[e.side].accent)
    fx._segment(elbow,hand,.069*show,sides[e.side].dark)
    b.put('mitt',...hand,.113*show,.111*show,.123*show,a,sides[e.side].body)
  }
  if(t>.56&&t<1.362) {
    const f=clamp((t-.56)/.81),r=.52+.61*(1-f)
    b.put('shock',x,.085,z,r,1,r,t*6,Math.sin(t*43)>0?red:lemon)
    b.put('stuntShadow',x,.033,z,.919*f,1,.79*f)
    for(let i=0;i<4;i++) {
      const a=i*TAU/4+t*3.3
      b.put('beam',x+Math.cos(a)*r,.089,z+Math.sin(a)*r,.254,.032,.054,-a,red)
    }
  }
  if(t<.715||t>2.881) return
  const f=clamp((t-.715)/.651),age=t-1.366
  const bounce=age>0?.212*Math.abs(Math.sin(age*17))*Math.exp(-age*4):0
  const y=3.981*(1-f*f)+bounce
  const size=1-ease((age-.554)/.138),scaleY=size*(1-.394*Math.exp(-Math.max(0,age)*8)*ease(age/.036))
  const yaw=angle-.268,c=Math.cos(yaw),s=Math.sin(yaw)
  if(size>.001) b.put('piano',x,y,z,size,scaleY,size,yaw,null,0,.175*(1-f)+bounce*.4)
  for(let i=0;i<23;i++) {
    const black=i>=14,j=black?i-14:i
    const offset=black?[0,1,3,4,5,7,8,10,11][j]+.5:j
    const u=(offset-6.5)*.094,v=black?.531:.598
    const dt=Math.max(0,age-.019*(i%7))
    const life=1-clamp(dt/1.301)
    if(!life) continue
    const phi=i*2.3999,distance=dt*(.541+frac(i*.472)*.91)
    const py=y+(black?.465:.427)*scaleY+Math.max(0,dt*(3.77+frac(i*.371)*1.615-4.72*dt))
    const scale=clamp(life*3)
    b.put('block',x+c*u+s*v+Math.cos(phi)*distance,py,z-s*u+c*v+Math.sin(phi)*distance,
      (black?.047:.088)*scale,.079*scale,(black?.181:.273)*scale,yaw+dt*8,black?ink:0xfff7d7,dt*(8+i*.72),dt*7)
  }
  if(age<=0||age>.619||lite) return
  for(let i=0;i<9;i++) {
    const p=i*2.4,r=.659+age*1.636,s=.118*(1-age/.619)
    b.put('stuntStar',x+r*Math.cos(p),.339+age*(1.79+Math.sin(p)),z+r*Math.sin(p),s,s,s,angle,i%2?lemon:red,-.43,age*7)
  }
}

export function drawStunt(fx,e,t,angle,lite) {
  if(e.style===4) boxing(fx,e,t,angle,lite)
  if(e.style===5) abduction(fx,e,t,angle,lite)
  if(e.style===6) piano(fx,e,t,angle,lite)
}
