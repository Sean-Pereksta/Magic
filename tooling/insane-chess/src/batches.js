import * as T from 'three'
import { sides } from './models.js'
import { insignia } from './insignia.js'

const pose=new T.Object3D()
const ink=new T.Color()
// Typed arrays grow only when a view needs more copies than its previous peak.
export class Batches {
  constructor(parent) {
    this.group=new T.Group()
    parent.add(this.group)
    this.data=new Map()
  }
  add(key,geo,material,capacity=32,order=0) {
    const mesh=new T.InstancedMesh(geo,material,capacity)
    mesh.instanceMatrix.setUsage(T.DynamicDrawUsage)
    mesh.count=0
    mesh.frustumCulled=false
    mesh.renderOrder=order
    this.group.add(mesh)
    this.data.set(key,mesh)
    return mesh
  }
  begin() { for(const mesh of this.data.values()) mesh.count=0 }
  put(key,x,y,z,sx=1,sy=sx,sz=sx,ry=0,color=null,rx=0,rz=0) {
    let obj=this.data.get(key)
    if(obj.count===obj.instanceMatrix.count) {
      const old=obj
      obj=this.add(key,old.geometry,old.material,old.count*2,old.renderOrder)
      obj.count=old.count
      obj.instanceMatrix.array.set(old.instanceMatrix.array)
      if(old.instanceColor) {
        obj.setColorAt(0,ink)
        obj.instanceColor.array.set(old.instanceColor.array)
      }
      this.group.remove(old)
      old.dispose()
    }
    pose.position.set(x,y,z)
    pose.scale.set(sx,sy,sz)
    pose.rotation.set(rx,ry,rz,'YXZ')
    pose.updateMatrix()
    const i=obj.count++
    obj.setMatrixAt(i,pose.matrix)
    if(color!=null) obj.setColorAt(i,ink.set(color))
    return i
  }
  end() {
    for(const obj of this.data.values()) {
      obj.visible=obj.count>0
      if(!obj.visible) continue
      for(const attr of [obj.instanceMatrix,obj.instanceColor]) if(attr) {
        attr.clearUpdateRanges()
        attr.addUpdateRange(0,attr.itemSize*obj.count)
        attr.needsUpdate=true
      }
    }
  }
}

export function disposeTree(root,keep) {
  const objects=new Set()
  root.traverse(obj=>{
    if(obj.isInstancedMesh) objects.add(obj)
    if(obj.geometry) objects.add(obj.geometry)
    const m=obj.material
    if(m&&m!==keep) {
      objects.add(m)
      if(m.map) objects.add(m.map)
      for(const u of Object.values(m.uniforms||{})) if(u.value?.isTexture) objects.add(u.value)
    }
  })
  for(const obj of objects) obj.dispose()
  root.removeFromParent()
}

function drawTexture(width,height,draw) {
  const c=document.createElement('canvas')
  c.width=width;c.height=height
  draw(c.getContext('2d'),width,height)
  const map=new T.CanvasTexture(c)
  map.colorSpace=T.SRGBColorSpace
  return map
}

export function shadowMaterial() {
  const map=drawTexture(128,128,(ctx,w,h)=>{
    const g=ctx.createRadialGradient(64,64,0,64,64,64)
    g.addColorStop(0,'rgba(23,14,53,.52)')
    g.addColorStop(.55,'rgba(23,14,53,.42)')
    g.addColorStop(.84,'rgba(34,10,48,.22)')
    g.addColorStop(1,'rgba(23,14,53,0)')
    ctx.fillStyle=g;ctx.fillRect(0,0,w,h)
  })
  return new T.MeshBasicMaterial({map,transparent:true,depthWrite:false})
}

// 200 embroidered badges in one atlas. The pole, forked tail, squad number
// and side color are one screen-facing, alpha-tested quad per piece.
export function pennants(batch) {
  const map=drawTexture(1400,1440,ctx=>{
    ctx.lineJoin='round'
    ctx.font='900 44px Arial, sans-serif'
    ctx.textAlign='center';ctx.textBaseline='middle'
    for(let side=0;side<2;side++) for(let i=0;i<100;i++) {
      ctx.save();ctx.translate(i%10*140,(side*10+Math.floor(i/10))*72)
      ctx.beginPath();ctx.moveTo(4,4);ctx.lineTo(135,4);ctx.lineTo(123,34)
      ctx.lineTo(135,66);ctx.lineTo(4,66);ctx.closePath()
      ctx.fillStyle=sides[side].banner;ctx.fill()
      ctx.lineWidth=5;ctx.strokeStyle=side?'#491530':'#09335a';ctx.stroke()
      ctx.fillStyle=side?'#ffa454':'#66ecff';ctx.fillRect(6,7,122,5)
      const {color,rows}=insignia(i)
      ctx.fillStyle='#1f163c';ctx.fillRect(10,14,48,48)
      ctx.fillStyle=color
      for(let y=0;y<7;y++) for(let x=0;x<7;x++) if(rows[y]&(64>>x)) ctx.fillRect(13+x*6,17+y*6,6,6)
      ctx.fillStyle='#fff9dc'
      ctx.fillText(String(i+1),90,38,56)
      ctx.restore()
    }
  })
  const material=new T.ShaderMaterial({
    uniforms:{atlas:{value:map}},
    side:T.DoubleSide,
    vertexShader:`
      varying vec2 v;
      attribute float badge;
      void main() {
        v=vec2((mod(badge,10.)+uv.x)/10.,(19.-floor(badge/10.)+uv.y)/20.);
        gl_Position=projectionMatrix*modelViewMatrix*instanceMatrix*vec4(position,1.);
      }`,
    fragmentShader:`
      varying vec2 v;
      uniform sampler2D atlas;
      void main() {
        vec4 c=texture2D(atlas,v);
        if(c.a<.46) discard;
        gl_FragColor=c;
        #include <colorspace_fragment>
      }`
  })
  const geo=new T.PlaneGeometry(1,1)
  const badges=new T.InstancedBufferAttribute(new Float32Array(8192),1)
  geo.setAttribute('badge',badges)
  batch.add('flag',geo,material,256)
  batch.add('pole',new T.BoxGeometry(),new T.MeshBasicMaterial({color:0x423048}),256)
  batch.add('tip',new T.OctahedronGeometry(),new T.MeshBasicMaterial({color:0xffda58}),256)
  return badges
}
