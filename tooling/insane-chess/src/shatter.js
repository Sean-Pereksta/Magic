import * as T from 'three'
import { soldier, sides } from './models.js'

// Cut the actual painted model into eight bands and four sectors. The bands
// separate first, then the sectors rotate independently after the next cuts.
// Cache these small meshes and reuse them across simultaneous captures.
const clamp=x=>Math.max(0,Math.min(1,x))
const smooth=x=>clamp(x)**2*(3-2*clamp(x))
const frac=n=>n-Math.floor(n)
const material=new T.MeshLambertMaterial({vertexColors:true,side:T.DoubleSide})
const bands=8
function clip(vertices,axis,plane,sign) {
  if(!vertices.length) return vertices
  const out=[]
  let a=vertices.at(-1)
  for(const b of vertices) {
    const d=(a[axis]-plane)*sign,e=(b[axis]-plane)*sign
    if(d*e<0) {
      const t=d/(d-e)
      out.push([a[0]+(b[0]-a[0])*t,a[1]+(b[1]-a[1])*t,a[2]+(b[2]-a[2])*t])
    }
    if(e>=0) out.push(b)
    a=b
  }
  return out
}

export function fracture(batch,piece) {
  const name='chips'+piece.type+piece.side
  const model=soldier(piece.type,piece.side)
  model.computeBoundingBox()
  const H=model.boundingBox.max.y,step=H/bands
  const xyz=model.attributes.position.array,rgb=model.attributes.color.array
  const pieces=[]
  for(let i=0;i<bands;i++) {
    const lo=i*step,hi=lo+step,mid=(lo+hi)/2
    const cuts=Array.from({length:4},()=>({position:[],color:[]}))
    for(let j=0;j<xyz.length;j+=9) {
      if(Math.max(xyz[j+1],xyz[j+4],xyz[j+7])<=lo||Math.min(xyz[j+1],xyz[j+4],xyz[j+7])>hi) continue
      let polygon=[]
      for(let k=j;k<j+9;k+=3) polygon.push([xyz[k],xyz[k+1],xyz[k+2]])
      polygon=clip(clip(polygon,1,lo,1),1,hi,-1)
      if(polygon.length<3) continue
      for(let n=0;n<4;n++) {
        const part=clip(clip(polygon,0,0,n&1?1:-1),2,0,n&2?1:-1)
        if(part.length<3) continue
        const cut=cuts[n]
        function put(p,light=1) {
          cut.position.push(p[0],p[1]-mid,p[2])
          cut.color.push(rgb[j]*light,rgb[j+1]*light,rgb[j+2]*light)
        }
        for(let k=2;k<part.length;k++) {
          put(part[0]);put(part[k-1]);put(part[k])
        }
        // Close the horizontal slices with freshly exposed gold-edged enamel.
        for(let k=0;k<part.length;k++) {
          const a=part[k],b=part[(k+1)%part.length]
          if(Math.abs(a[1]-b[1])>1e-6) continue
          if(Math.abs(a[1]-lo)>1e-6&&Math.abs(a[1]-hi)>1e-6) continue
          put(a,1.3);put(b,1.3);put([0,a[1],0],.61)
        }
      }
    }
    for(let n=0;n<4;n++) {
      const cut=cuts[n]
      if(!cut.position.length) continue
      const g=new T.BufferGeometry()
      g.setAttribute('position',new T.Float32BufferAttribute(cut.position,3))
      g.setAttribute('color',new T.Float32BufferAttribute(cut.color,3))
      g.computeVertexNormals()
      const key=name+'-'+i+'-'+n
      batch.add(key,g,material,4)
      pieces.push({key,i,n,mid,layer:i*4+n})
    }
  }
  model.dispose()
  return pieces
}

export const splitAt=style=>style===0?.891:.934

export function disintegrate(batch,e,t,angle,lite) {
  const {x,z,side,style,dx,dz}=e,smg=style===0
  const foe=sides[1-side], facing=Math.atan2(-dx,-dz)
  const yaw=facing-.388*Math.sin(facing-angle)
  const chips=smg?(lite?6:16):(lite?4:9)
  const cut=(t-.934)*9/2.1
  const swing=frac(Math.max(0,cut)),bounce=Math.sin(swing*Math.PI)
  const split=smooth((cut-2)*2.3)
  const quarter=smooth((cut-3)*2.3)
  const scatter=smooth((cut-4)*.54)
  for(const {key,i,n,mid,layer} of e.shards) {
    const rand=frac(layer*.731)
    const half=i<4?-1:1
    const alt=i%4<2?-1:1
    const sx=n&1?1:-1,sz=n&2?1:-1
    // The muzzle walks down the victim, chewing a new strip into dust on
    // each kick. The blade cleaves it into halves, rings and tumbling wedges.
    const release=smg?.892+(7-i)*.107+rand*.071:1.976+rand*.55
    const age=t-release, life=1-smooth(age/(smg?.139:.224))
    let bx=x,by=mid,bz=z,spin=yaw,lean=0,roll=0
    if(smg) {
      const shift=clamp(age*7)
      const jitter=.065*Math.abs(Math.cos(t*48.86))
      bx+=dx*(jitter+shift*.341);bz+=dz*(jitter+shift*.341)
      by+=shift*(.14+rand*.149)
      roll=shift*rand*2.1
    } else {
      const burst=.054+.161*bounce
      const push=half*.091+alt*.064*smooth(cut-1)
      const free=half*smooth(cut*5)
      bx+=dx*(push+free*burst)+sx*.177*split+(.109+rand*.194)*Math.sin(layer*4.37)*scatter
      bz+=dz*(push+free*burst)+sz*.202*quarter+Math.cos(layer*3.41)*.227*scatter
      by=Math.max(.052,by+(i/7)*(.171+.24*bounce)+bounce*(.089+rand*.342*split)-.354*scatter)
      spin+=free*cut*.26+sx*split*cut*.22
      lean=alt*.112*smooth(cut-1)+sz*quarter*(.071+cut*.242)
      roll=-half*burst+sx*.481*split+scatter*layer
    }
    if(life>.002) batch.put(key,bx,by,bz,life,life,life,spin,null,lean,roll)
    if(age<=0) continue
    for(let j=0;j<chips;j++) {
      const id=layer*19+j,phi=id*2.399963
      const seed=frac(id*.618034)
      const f=clamp(age/(smg?.671+.442*seed:.692+.55*seed))
      if(f>=1) continue
      const radial=(1-(1-f)**2)*(.137+frac(id*.731)*.979)
      const sweep=smg?f*(.33+seed*.949):bounce*.169
      const px=bx+Math.cos(phi)*radial+dx*sweep
      const pz=bz+Math.sin(phi)*radial+dz*sweep
      const py=Math.max(.027,by*(1-f)+f*(1-f)*(.431+seed*2.572))
      const color=[foe.body,foe.metal,foe.shadow,foe.shine,foe.body,foe.dark][id%6]
      const size=(smg?.053:.109)*(.443+seed*.83)*(1-f**1.2)
      batch.put('block',px,py,pz,size,size*(smg?.81:1.31),size,phi+f*8,color,f*16)
    }
  }
}
