import * as T from 'three'

export const TAU = Math.PI * 2
export const sides = [
  { body:0xfff3cc, shadow:0xd89b61, shine:0xffffff, dark:0x402748, metal:0xffb427, accent:0x0077dc, glow:0x57ffff, banner:'#0077e9' },
  { body:0x41345e, shadow:0x241735, shine:0x786691, dark:0x150d29, metal:0xff535b, accent:0xd81d46, glow:0xffb03d, banner:'#e02a48' }
]

// Build one flat-shaded, vertex-colored geometry per model. All copies of
// a model share one draw call, including the eyes, trim and tiny gemstones.
export class Sculpt {
  constructor() { this.pos=[]; this.rgb=[] }
  add(g,color,x,y,z,rx=0,ry=0,rz=0) {
    if(rx||ry||rz) g.rotateZ(rz).rotateX(rx).rotateY(ry)
    const p=g.attributes.position, indices=g.index?.array
    const c=new T.Color(color)
    for(let i=0,n=indices?.length??p.count;i<n;i++) {
      const j=indices?indices[i]:i
      this.pos.push(p.getX(j)+x,p.getY(j)+y,p.getZ(j)+z)
      this.rgb.push(c.r,c.g,c.b)
    }
    g.dispose()
    return this
  }
  box(c,x,y,z,w,h,d,rx=0,ry=0,rz=0) {
    return this.add(new T.BoxGeometry(w,h,d),c,x,y,z,rx,ry,rz)
  }
  cone(c,x,y,z,b,t,h,n=10,rx=0,ry=0,rz=0) {
    return this.add(new T.CylinderGeometry(t,b,h,n),c,x,y,z,rx,ry,rz)
  }
  ball(c,x,y,z,w,h=w,d=w,n=8) {
    return this.add(new T.SphereGeometry(1,n,Math.max(4,n>>1)).scale(w,h,d),c,x,y,z)
  }
  gem(c,x,y,z,w,h=w,d=w) {
    return this.add(new T.OctahedronGeometry(1).scale(w,h,d),c,x,y,z)
  }
  // Rotational profile, rows given as [height, radius, color of strip above]
  spin(rows,n=12) {
    for(let i=1;i<rows.length;i++) {
      const [y,b,c]=rows[i-1], [Y,t]=rows[i]
      this.add(new T.CylinderGeometry(t,b,Y-y,n,1,true),c,0,(y+Y)*.5,0)
    }
    return this
  }
  finish() {
    const g=new T.BufferGeometry()
    g.setAttribute('position',new T.Float32BufferAttribute(this.pos,3))
    g.setAttribute('color',new T.Float32BufferAttribute(this.rgb,3))
    g.computeVertexNormals()
    return g
  }
}

export const heights={p:.81,r:1,n:1.05,b:1.17,q:1.2,k:1.3}
export function soldier(type,side,lod=false) {
  const a=new Sculpt(), {body,shadow,shine,dark,metal,accent,glow}=sides[side]
  if(lod) {
    const h=heights[type]
    a.spin([[0,.37,dark],[.1,.37,metal],[.17,.34,body],[.37,.18,body],[h-.22,.29,body],[h-.07,.25,type==='p'?body:metal],[h,0]],6)
    if(type==='k') a.box(metal,0,h,0,.46,.14,.14).box(metal,0,h+.05,0,.14,.44,.14)
    return a.finish()
  }
  a.spin([[.012,.31,dark],[.048,.36,shadow],[.11,.36,body],[.143,.32,metal],[.187,.32,shadow],[.19,.265,body],
      [.235,.264,body],[.266,.218,body],[.42,.147,shadow],[.45,.164,accent],[.45,0]])
  // Enamel sigil, inset in the face of every plinth.
  for(const s of [-1,1]) {
    a.gem(dark,0,.214,s*.261,.075,.085,.031)
    a.gem(accent,0,.217,s*.283,.053,.059,.026)
  }
  if(type==='p') {
    a.cone(metal,0,.425,0,.22,.22,.072,12)
      .ball(body,0,.647,0,.257,.247,.257,12)
      .cone(shadow,0,.678,0,.268,.265,.038,12)
      .cone(body,0,.715,0,.277,.235,.045,12)
      .cone(metal,0,.869,0,.074,.05,.065,8)
    for(const s of [-1,1]) {
      a.box(dark,0,.625,s*.233,.29,.115,.05)
      for(const e of [-1,1]) a.box(glow,e*.067,.628,s*.266,.034,.064,.017)
    }
  } else if(type==='r') {
    a.spin([[.225,.23,body],[.635,.239,shadow],[.691,.31,metal],[.749,.31,body],[.82,.31,shadow],[.83,.22,dark],[.83,0]],10)
    for(let i=0;i<6;i++) {
      const t=i*TAU/6
      a.box(body,.241*Math.sin(t),.896,.241*Math.cos(t),.156,.19,.135,0,t)
    }
    for(let i=0;i<4;i++) {
      const t=i*TAU/4
      a.box(dark,.233*Math.sin(t),.512,.233*Math.cos(t),.089,.192,.028,0,t)
      a.box(glow,.248*Math.sin(t),.53,.248*Math.cos(t),.031,.096,.016,0,t)
    }
  } else if(type==='n') {
    // Shielded warhorse in profile, with a stepped ornamental mane.
    a.cone(metal,0,.351,0,.219,.228,.072,10)
     .box(body,-.068,.574,0,.32,.445,.306,0,0,-.28)
     .box(body,.049,.803,0,.414,.263,.305,0,0,-.21)
     .box(body,.217,.715,0,.229,.221,.279,0,0,-.44)
     .box(shadow,.293,.676,0,.089,.20,.265,0,0,-.44)
     .box(metal,.182,.719,0,.044,.238,.297,0,0,-.44)
    for(let i=0;i<4;i++) a.box(i%2?metal:accent,-.25+i*.023,.5+.125*i,0,.19,.14,.221,0,0,.15)
    a.box(accent,-.071,.952,0,.224,.121,.194,0,0,-.07)
     .box(metal,.118,.915,0,.057,.046,.316,0,0,-.22)
    for(const s of [-1,1]) {
      a.cone(body,.027,.992,.093*s,.086,.012,.196,4,0,0,-.12)
       .box(dark,.089,.835,s*.155,.082,.083,.03)
       .box(glow,.095,.836,s*.173,.041,.045,.015)
       .box(dark,.317,.689,.129*s,.04,.037,.015)
       .gem(metal,-.041,.489,.151*s,.079,.102,.038)
    }
  } else {
    a.spin([[.291,.202,body],[.58,.129,shadow],[.62,.218,body],[.668,.218,metal],[.71,.205,shadow],[.73,0]])
    if(type==='b') {
      a.spin([[.68,.112,body],[.78,.204,body],[.889,.194,body],[1.087,.047,metal],[1.094,0]],10)
      a.ball(metal,0,1.116,0,.073)
      for(const s of [-1,1]) {
        a.box(accent,.004,.913,.151*s,.054,.247,.081,0,0,-.55)
        a.gem(glow,0,.629,.217*s,.054,.081,.039)
      }
    } else if(type==='q') {
      a.cone(body,0,.772,0,.18,.246,.17,10)
       .cone(metal,0,.862,0,.256,.265,.081,10)
       .ball(accent,0,.941,0,.169,.15,.169)
       .ball(shine,0,1.093,0,.068)
      for(let i=0;i<7;i++) {
        const t=i*TAU/7
        a.cone(metal,.254*Math.sin(t),.987,.254*Math.cos(t),.092,.021,.235,5,0,t,-.17)
         .gem(shine,.275*Math.sin(t),1.117,.275*Math.cos(t),.042,.059,.042)
      }
    } else {
      a.spin([[.68,.157,body],[.79,.235,metal],[.84,.261,body],[.887,.27,accent],[.974,.169,metal],[.986,0]],10)
      a.box(dark,0,1.143,0,.148,.443,.142).box(dark,0,1.179,0,.411,.153,.156)
      const trim=side?0xffdf76:0xffbf3e
      a.box(trim,0,1.143,0,.103,.467,.161).box(trim,0,1.18,0,.442,.112,.164)
      for(const s of [-1,1]) {
        a.gem(accent,0,1.173,.086*s,.072,.073,.032)
         .gem(accent,0,.809,.261*s,.071,.082,.041)
      }
    }
  }
  return a.finish()
}

export function castle(side,grand=false) {
  const {body,shadow,dark,metal,accent,glow}=sides[side], a=new Sculpt()
  const roof=side?0xc92e50:0x1779dd
  const stone=side?0x967f9f:0xffdfac
  function spire(x,y,z,r,h) {
    a.cone(shadow,x,y+.03*h,z,r*1.12,r,.07*h,8)
      .cone(stone,x,y+h*.48,z,r,r*.87,h*.91,8)
      .cone(body,x,y+h*.9,z,r*.9,r*1.1,h*.12,8)
      .cone(metal,x,y+h*.96,z,r*1.12,r*1.12,h*.05,8)
      .cone(roof,x,y+h*1.21,z,r*1.27,.02,h*.49,8)
      .gem(0xffcd46,x,y+h*1.46,z,r*.214,r*.34,r*.214)
    for(let j=0;j<4;j++) {
      const t=j*TAU/4, dx=Math.sin(t)*r,dz=Math.cos(t)*r
      a.box(dark,x+.911*dx,y+.69*h,z+.911*dz,r*.38,h*.269,r*.09,0,t)
      a.box(glow,x+.973*dx,y+.709*h,z+.973*dz,r*.19,h*.181,r*.05,0,t)
    }
  }
  a.box(shadow,0,.071,0,.953,.145,.953).box(stone,0,.269,0,.781,.402,.742)
  for(const s of [1,-1]) {
    a.box(dark,0,.255,s*.376,.25,.331,.041).box(accent,0,.27,s*.399,.17,.277,.027)
    for(const t of [1,-1]) spire(s*.363,.073,.352*t,.139,grand?.92:.645)
  }
  const h=grand?1.986:.831
  spire(0,.409,0,.294,h)
  const y=h*1.46+.47
  a.cone(metal,0,y+.198,0,.017,.017,.448,6)
  a.box(accent,.195,y+.302,0,.381,.2,.025)
  a.box(metal,.166,y+.302,0,.084,.084,.034,0,0,Math.PI*.25)
  a.box(accent,.399,y+.353,0,.084,.094,.027)
  return a.finish()
}

export function crown(side) {
  const a=new Sculpt(), gold=0xffb624
  a.cone(gold,0,.042,0,.23,.259,.093,10)
   .cone(side==null?0xfa8f21:sides[side].accent,0,.103,0,.254,.253,.047,10)
   .cone(gold,0,.153,0,.257,.266,.049,10)
   .ball(0xfff7ab,0,.186,0,.116)
  for(let i=0;i<6;i++) {
    const t=TAU*i/6
    a.cone(gold,.244*Math.sin(t),.245,.244*Math.cos(t),.092,.016,.232,5)
     .gem(0xfff7ae,.244*Math.sin(t),.364,.244*Math.cos(t),.044)
  }
  return a.finish()
}

export function pine(winter=false) {
  const a=new Sculpt()
  a.cone(0x6c393b,0,.21,0,.099,.078,.423,6)
  for(let i=0;i<3;i++) {
    a.cone((winter?[0x3d8192,0x60adc1,0xc4fdff]:[0x135c67,0x20977a,0x5bc167])[i],0,.5+i*.237,0,.395-i*.068,.01,.62,6)
  }
  return a.finish()
}
