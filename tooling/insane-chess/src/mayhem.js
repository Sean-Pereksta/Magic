import * as T from 'three'
import { Sculpt, sides, heights, TAU } from './models.js'

export const mayhemTimes={7:2.2,8:2.35}
const clip=t=>Math.min(1,Math.max(0,t))
const ease=t=>clip(t)**2*(3-2*clip(t))
const mix=(a,b,t)=>a+(b-a)*t
const frac=t=>t-Math.floor(t)
const wave=(t,a,b)=>ease((t-a)/(b-a))
const sky=0x3fbcff,sea=0x1576c2,foam=0xeaffff,navy=0x142349
const cherry=0xf62f56,gold=0xffc21e,red=0xb71c42
const colors=[0xff4075,0xffd934,0x44ffff,0xfc84ff,0xb3ff44]

// Separate upper and lower jaws expose the enamel teeth as the fish breaches.
function jaws(top) {
  const h=new Sculpt()
  const sign=top?1:-1
  h.ball(top?sky:foam,0,sign*.185,0,.671,top?.406:.277,.684,14)
    .ball(top?foam:0x9ee9ff,0,sign*.081,.253,.666,.179,.551,14)
    .ball(0xea4f72,0,-sign*.008,.341,.593,.101,.428,12)
  for(let i=-4;i<=4;i++){
    const x=i*.126,z=.752-.187*(i/4)**2
    const length=(i%2?.18:.232)*(top?1:.73)
    h.cone(foam,x,-sign*(.041+length*.5),z,top?.004:.075,top?.076:.004,length,5)
  }
  if(top) {
    for(const s of [-1,1]){
      h.ball(navy,s*.36,.383,.338,.226,.249,.211,12)
       .ball(0xffffff,s*.366,.397,.387,.215,.228,.213,12)
       .ball(navy,s*.336,.379,.574,.118,.132,.055,10)
       .ball(0xffffff,s*.298,.425,.623,.041)
       .ball(0x185795,s*.157,.185,.688,.055,.032,.039)
       .box(navy,s*.365,.614,.458,.321,.064,.078,0,0,s*.279)
    }
    h.cone(sea,0,.648,-.392,.284,.014,.761,4,-.36)
  }
  return h.finish()
}

function rocket() {
  const g=new Sculpt()
  g.spin([[0,.203,navy],[.092,.198,0x8c9bb5],[.154,.164,navy],[.245,.18,cherry],
    [.296,.242,0xffead0],[.391,.242,0x1665d1],[.928,.242,foam],[1.003,.242,cherry],
    [1.128,.242,foam],[1.228,.242,navy],[1.228,.318,red],[1.29,.318,cherry],
    [1.713,.035,gold],[1.753,0]],14)
  for(const s of [-1,1]){
    g.box(red,s*.257,.279,0,.19,.439,.129,0,0,s*.53)
      .box(cherry,s*.355,.185,0,.147,.277,.153,0,0,s*.12)
      .box(gold,s*.36,.088,0,.148,.067,.163)
  }
  g.ball(gold,0,.687,.231,.178,.178,.047,12)
    .ball(navy,0,.687,.258,.137,.137,.038,12)
    .ball(0x42e4ff,0,.687,.271,.104,.104,.039,12)
    .ball(foam,-.029,.732,.305,.039)
    .ball(gold,0,1.733,0,.064)
  return g.finish()
}

export function setupMayhem(b,material) {
  const add=(key,mesh)=>b.add('mh'+key,mesh,material,6)
  add('snout',jaws(true))
  add('chin',jaws(false))
  add('body',new Sculpt().ball(sea,0,-.043,-.324,.658,.927,.579,12)
    .cone(sea,0,-1.049,-.375,.115,.526,1.25,9,.251)
    .cone(sea,-.729,-.407,-.319,.016,.265,.865,4,0,0,-1.072)
    .cone(sea,.729,-.407,-.319,.016,.265,.865,4,0,0,1.072)
    .finish())
  add('mouth',new Sculpt().ball(0x331336,0,0,.295,.624,.53,.124,14)
    .ball(0x9b2159,0,-.102,.378,.471,.319,.10,12)
    .ball(0xff5e85,0,-.279,.463,.318,.137,.047,12).finish())
  add('fin',new Sculpt().cone(0x2282c6,0,.176,0,.214,.005,.494,4,0,0,-.429).finish())
  add('bait',new Sculpt().ball(0xff751d,0,0,0,.204,.118,.108)
    .cone(cherry,-.2,0,0,.141,0,.177,4,0,0,-Math.PI/2)
    .box(0xffffff,-.017,0,0,.047,.227,.207)
    .ball(navy,.114,.033,.077,.026).finish())
  add('rocket',rocket())
  add('switch',new Sculpt().box(navy,0,0,0,.371,.262,.286)
    .box(0xf8b117,0,.016,0,.38,.146,.297)
    .box(0x33ffdb,.08,.028,.153,.078,.057,.021)
    .cone(navy,-.135,.236,0,.023,.012,.212,5)
    .ball(cherry,-.135,.344,0,.032).finish())
  const light=new T.MeshBasicMaterial({side:T.DoubleSide})
  b.add('mhpool',new T.CircleGeometry(1,32).rotateX(-Math.PI/2),light)
  b.add('mhcrest',new T.RingGeometry(.82,1,17,1,0,2.243).rotateX(-Math.PI/2),light)
  b.add('mhbelt',new T.TorusGeometry(1,.121,6,24).rotateX(-Math.PI/2),new T.MeshLambertMaterial())
}

// Place the prop beside its rider in camera space, including on a flipped board.
function space(e,angle) {
  const c=Math.cos(angle),s=Math.sin(angle)
  const dx=e.dx??(e.x-e.from.x),dz=e.dz??(e.y-e.from.y)
  const side=dx*c-dz*s<0?-1:1
  const pos=(u,h,v=0)=>[e.x+c*u+s*v,h,(e.z??e.y)-s*u+c*v]
  return {side,pos}
}

function sharkState(t){
  const rise=wave(t,.914,1.311),sink=wave(t,1.715,2.095)
  const bite=wave(t,1.364,1.577)
  const y=-1.209+2.352*rise-2.59*sink+.108*Math.sin(Math.PI*bite)
  const gape=.055+.391*rise*(1-bite)+.045*Math.sin(16*t)*bite
  return {rise,sink,bite,y,gape}
}

function flight(t){
  const launch=clip((t-1.396)/.691)
  const brace=wave(t,.27,.67)
  const wobble=wave(t,.92,1.306)*(1-launch)
  const y=.025+3.385*launch**2+wobble*(.045+.04*Math.sin(t*44))
  const sway=Math.sin(t*56)*.036*wobble+launch**2*.37
  return {launch,brace,wobble,y,sway}
}

export function victimMayhem(e,t,angle) {
  const {side,pos}=space(e,angle)
  let at,size=1,rx=0,rz=0
  if(e.style===7){
    if(t>=1.531)return null
    const {rise,bite}=sharkState(t)
    const panic=wave(t,.326,.832)*(1-rise)
    const jump=wave(t,.739,1.195)
    size=1-.43*jump-.57*wave(t,1.331,1.531)
    at=pos(.066*Math.sin(t*17)*panic,.016+.063*panic+.853*jump+.292*bite,.57*rise)
    rx=.147*panic*Math.sin(t*21)
    rz=.28*panic*Math.sin(t*15)-.53*jump
  }else{
    if(t>=2.086)return null
    const {brace,wobble,y,sway,launch}=flight(t)
    size=1-.119*brace-.727*launch**3
    const k=brace*(1-.823*launch**3)
    at=pos(side*(-.172*k+sway),y+.265*k,.104*k)
    rz=-.077*wobble*Math.sin(t*33)
  }
  return {x:at[0],y:at[1],z:at[2],sx:size,sy:size,sz:size,ry:angle-.327*side,rx,rz}
}

// The attacker casts a bait fish or presses a bright red remote button.
function trigger(fx,e,t,angle) {
  const fish=e.style===7,end=fish?.73:1.37
  if(t<.153||t>end)return
  const b=fx.batch,k=wave(t,.153,.286)*(1-wave(t,end-.144,end))
  const dir=e.dx*Math.cos(angle)-e.dz*Math.sin(angle)>=0?1:-1
  const d=e.preview?e.d:Math.min(1.927,e.d)
  const body=sides[e.side],h=.42+Math.max(0,heights[e.type]-.84)*.279
  const at=(f,y,r)=>[e.x+(f-d)*e.dx-e.dz*dir*r,y,e.z+(f-d)*e.dz+e.dx*dir*r]
  const cast=wave(t,.28,.469),press=wave(t,.628,.76)*(1-wave(t,.89,1.08))
  const hand=fish?at(-.22+.709*cast,h+.167+Math.sin(Math.PI*cast)*.339,.271):at(.255,h-.055,.334)
  const finger=at(.31,h+.374-.162*press,.379)
  for(let i=0;i<(fish?1:2);i++){
    const elbow=at(i?.103:-.086,i?h+.195:h-.099,i?-.201:.357)
    const palm=i?finger:hand
    fx._segment(at(0,h,i?-.115:.115),elbow,.077*k,body.accent)
    fx._segment(elbow,palm,.071*k,body.dark)
    b.put('mitt',...palm,.129*k,.133*k,.119*k,angle,body.body)
    b.put('mitt',palm[0],palm[1]+.077,palm[2],.066*k,.086*k,.062*k,angle,body.metal)
  }
  if(fish){
    const q=clip((t-.407)/.323)
    b.put('mhbait',mix(hand[0],e.x,q),mix(hand[1]+.17,.087,q)+q*(1-q)*2.14,
      mix(hand[2],e.z,q),k,k,k,e.a,null,0,q*5)
  }else{
    const loc=at(.306,h+.038,.33)
    b.put('mhswitch',...loc,k,k,k,angle)
    b.put('mitt',loc[0],loc[1]+(.194-.074*press)*k,loc[2],.109*k,.091*k,.11*k,angle,cherry)
  }
}

function shark(b,e,t,angle,lite) {
  if(t<.203||t>2.373)return
  const {pos,side}=space(e,angle)
  const {rise,bite,y,gape}=sharkState(t)
  const pool=wave(t,.203,.713)*(1-wave(t,1.96,2.373))
  // Concentric foam crescents spiral toward the dark center.
  for(let j=0;j<3;j++){
    const r=(1.074-.253*j)*pool
    b.put('mhpool',e.x,.033+.003*j,e.z,r,1,r,0,[0x38e2ff,0x0076d8,0x171a61][j])
  }
  for(let j=0;j<10;j++){
    const f=frac(t*1.595+j/10),r=(1.125-f*.785)*pool
    b.put('mhcrest',e.x,.046+.004*j,e.z,r,1,r,3*j+t*6, j%3===0?foam:0x58e4ff)
  }
  const fin=pool*(1-rise)
  if(fin>.02)b.put('mhfin',...pos(.829*fin*Math.cos(t*9),.067,.834*fin*Math.sin(t*9)),fin,fin,fin,angle-t*9)
  if(t>.934&&t<2.098){
    const yaw=angle-side*.233
    b.put('mhbody',...pos(0,y),1,1,1,yaw)
    b.put('mhmouth',...pos(0,y),1,2.06*gape,1,yaw)
    b.put('mhsnout',...pos(0,y+gape),1,1,1,yaw)
    b.put('mhchin',...pos(0,y-gape),1,1,1,yaw)
    const flash=Math.sin(bite*Math.PI)
    if(flash>0)for(let j=0;j<9;j++){
      const p=j*TAU/9
      b.put('burst',...pos(.816*Math.cos(p),y+.396*Math.sin(p),.59),.267*flash,.047,.044,angle,0xffde34,0,p)
    }
  }
  for(let i=0;i<(lite?18:41);i++){
    const q=clip((t-(i%2?.922:1.81)-frac(i*.131)*.18)/.62)
    if(!q||q===1)continue
    const a=i*2.3999,r=.523+q*(.54+frac(i*.741))
    const h=.047+q*(1-q)*(1.83+frac(i*.723)*5.12),s=.106*(1-q)
    b.put('dust',...pos(r*Math.cos(a),h,r*Math.sin(a)),s,s*1.8,s,a,i%3?sky:foam,0,q*4)
  }
}

function rocketRide(fx,e,t,angle,lite) {
  if(t<.237)return
  const b=fx.batch,{pos,side}=space(e,angle)
  const {launch,brace,y,sway}=flight(t)
  const k=brace*(1-.823*launch**3)
  if(t<2.086){
    const dx=side*(sway+.302*k)
    b.put('mhrocket',...pos(dx,y,-.034*k),k,k,k,angle)
    for(let i=0;i<2;i++){
      const q=wave(t,.52+i*.115,.744+i*.115)
      const beltY=y+(.476+i*.37)*k
      b.put('mhbelt',...pos(side*(sway+.046*k),beltY,.056*k),.533*k,.531*k*q,.34*k,angle,navy)
      b.put('block',...pos(side*(sway-.133*k),beltY,.389*k),.136*k,.105*k*q,.052*k,angle,gold)
    }
    if(t<1.385){
      const burn=wave(t,.745,1.385)
      const knot=f=>pos(dx-side*1.159*f*k,y+.18+.226*Math.sin(1.28*f*Math.PI)+f*.458,.21+.303*wave(f,0,.274))
      for(let i=0;i<12;i++) {
        if(i/12>1-burn)break
        fx._segment(knot(i/12),knot(Math.min(1-burn,(i+1)/12)),.027*k,navy)
      }
      if(burn>0){
        const [x,h,z]=knot(1-burn)
        for(let j=0;j<7;j++){
          const a=t*32+j*TAU/7
          b.put('burst',x+.073*Math.cos(a),h+.111*Math.sin(a),z,.125,.025,.027,angle,j%2?0xffffbe:0xff5a16,0,a)
        }
      }
    }
    const thrust=wave(t,1.17,1.586)
    if(thrust){
      const flame=thrust*(.8+.176*Math.sin(t*66))
      b.put('burst',...pos(dx,y-.431*flame),.196,.738*flame,.183,t*12,0xff5311)
      b.put('burst',...pos(dx,y-.241*flame,.113),.098,.427*flame,.077,t*17,0xfffc68)
    }
  }
  for(let i=0;i<(lite?12:28);i++){
    const q=clip((t-1.197-i*.022)/.842)
    if(!q||q===1)continue
    const a=i*2.3999,r=q*(.413+frac(i*.719))
    const s=.316*(1-q)*wave(q,0,.11)
    b.put('dust',...pos(.302*side+r*Math.cos(a),.126+q*.41,r*Math.sin(a)),s,s,s,a,i%3?0xe2f4ff:0x7887bc,q*4)
  }
  // Delayed starbursts cascade above the board while the landing blast fires.
  for(let j=0;j<3;j++){
    const q=clip((t-1.992-j*.158)/.819)
    if(!q||q===1)continue
    const n=lite?11:23
    for(let i=0;i<n;i++){
      const a=i*TAU/n+j*.294,r=(1-(1-q)**3)*(i%2?.737:1.244)
      const h=2.01-.336*j+r*Math.sin(a)-q*q*.784
      const x=side*(j===0?.23:j===1?-.74:1.02)+r*Math.cos(a)
      b.put('burst',...pos(x,h,.128*Math.cos(i)),.236*(1-q),.046*(1-q),.043,angle,colors[(i+j)%5],0,a-q*.58)
    }
  }
}

export function drawMayhem(fx,e,t,angle,lite) {
  trigger(fx,e,t,angle)
  if(e.style===7)shark(fx.batch,e,t,angle,lite)
  if(e.style===8)rocketRide(fx,e,t,angle,lite)
}
