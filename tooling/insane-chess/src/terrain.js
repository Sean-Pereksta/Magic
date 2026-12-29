import * as T from 'three'
import { Sculpt, TAU, castle, pine } from './models.js'

export const palettes={
  meadow:[0xb8d977,0x64ad79],forest:[0x79c592,0x388774],
  coast:[0x86e4d6,0x42a7b7],marsh:[0xa2ca77,0x65907a],
  twilight:[0xcaafe3,0x8d81c1],desert:[0xfbd884,0xdf9860],
  glacier:[0xc9eff9,0x7cbadf],volcanic:[0xb18a94,0x765a78],
  classic:[0xffdeac,0x549788]
}
const random=i=>{const f=Math.sin(i*19.311)*34298.614; return f-Math.floor(f)}

// One texel per cell records its biome's color and outline. The bevels stay
// crisp on zoom, fading to the two board colors as cells reach pixel size.
function board(game) {
  const n=game.size, data=new Uint8Array(n*n*4)
  for(const r of game.regions?.length?game.regions:[{x:0,y:0,w:n,h:n,biome:'classic'}]) {
    for(let y=r.y;y<r.y+r.h;y++) for(let x=r.x;x<r.x+r.w;x++) {
      const rgb=(palettes[r.biome]||palettes.meadow)[(x+y)&1], i=4*(x+y*n)
      const grain=game.size===8?0:Math.floor(random(i)*15)-7
      data[i]=Math.min(255,(rgb>>16)+grain)
      data[i+1]=Math.min(255,((rgb>>8)&255)+grain)
      data[i+2]=Math.min(255,(rgb&255)+grain)
      data[i+3]=(x===r.x&&x?1:0)+(y===r.y&&y?2:0)
    }
  }
  const atlas=new T.DataTexture(data,n,n)
  atlas.needsUpdate=true
  const mat=new T.ShaderMaterial({
    uniforms:{atlas:{value:atlas},size:{value:n}},
    vertexShader:`
      varying vec2 v;
      void main() {
        v=vec2(uv.x,1.-uv.y);
        gl_Position=projectionMatrix*modelViewMatrix*vec4(position,1.);
      }`,
    fragmentShader:`
      varying vec2 v;
      uniform sampler2D atlas;
      uniform float size;
      void main() {
        vec2 grid=size*v;
        vec2 cell=fract(grid);
        float pixel=max(fwidth(grid.x),fwidth(grid.y));
        vec4 color=texture2D(atlas,v);
        vec2 edge=min(cell,1.-cell);
        float dist=min(edge.x,edge.y);
        float bevel=1.-smoothstep(.012,.041,dist);
        float seam=1.-smoothstep(.003,.014,dist);
        float light=mix(.74,1.18,step(min(cell.x,cell.y),min(1.-cell.x,1.-cell.y)));
        vec3 rgb=color.rgb*(1.+(.5-cell.y)*.079);
        float detail=1.-smoothstep(.025,.12,pixel);
        rgb*=mix(1.,light,bevel*detail);
        rgb=mix(rgb,vec3(.12,.14,.21),.57*seam*detail);
        if(size>8.) {
          float border=floor(color.a*255.+.5);
          if((mod(border,2.)>0.&&cell.x<.045)||(border>1.&&cell.y<.045)) {
            float f=cell.x<.045?cell.y:cell.x;
            rgb=mix(rgb,vec3(1.,.9,.56),step(.27,fract(f*2.))*.86);
          }
          // Tiny pixel flecks in the turf, always snapped to the same cells.
          vec2 pt=floor(grid*14.);
          float r=fract(sin(dot(pt,vec2(12.37,20.31)))*729.313);
          rgb+=(step(.978,r)-step(r,.018))*.066*detail;
          float clouds=sin(grid.x*.51+sin(grid.y*.73))*cos(grid.y*.57);
          rgb*=1.+.054*clouds;
        }
        gl_FragColor=vec4(rgb,1.);
      }`
  })
  const mesh=new T.Mesh(new T.PlaneGeometry(n,n).rotateX(-Math.PI/2),mat)
  mesh.position.set((n-1)/2,0,(n-1)/2)
  return mesh
}

function labels(group,n) {
  const c=document.createElement('canvas')
  c.width=1536;c.height=96
  const ctx=c.getContext('2d')
  ctx.textAlign='center';ctx.textBaseline='middle';ctx.fillStyle='#ffeab4'
  ctx.font='bold 64px monospace'
  const geom=new T.BufferGeometry()
  const points=[],uv=[]
  for(let i=0;i<n*2;i++) {
    ctx.fillText('ABCDEFGH87654321'[i],i*96+48,49)
    for(const edge of [-.719,n-.281]) {
      const x=i<n?i:edge,z=i<n?edge:i-n
      for(const [u,v] of [[0,0],[1,0],[1,1],[0,0],[1,1],[0,1]]) {
        points.push([x,z,(u-.5)*.365,(.5-v)*.365])
        uv.push((i+u)/16,v)
      }
    }
  }
  const pos=new T.BufferAttribute(new Float32Array(points.length*3),3)
  geom.setAttribute('position',pos)
  geom.setAttribute('uv',new T.Float32BufferAttribute(uv,2))
  const map=new T.CanvasTexture(c)
  map.colorSpace=T.SRGBColorSpace
  const obj=new T.Mesh(geom,new T.MeshBasicMaterial({map,transparent:true,depthWrite:false}))
  let last=null
  group.userData.orientLabels=(angle)=>{
    if(last===angle) return
    last=angle
    const s=Math.sin(angle),c=Math.cos(angle)
    points.forEach(([x,z,u,v],i)=>pos.setXYZ(i,x+u*c+v*s,.032,z-u*s+v*c))
    pos.needsUpdate=true
  }
  group.add(obj)
}

function geometryBatch(group,geom,mat,items) {
  if(!items.length) {geom.dispose();return}
  const obj=new T.InstancedMesh(geom,mat,items.length), pivot=new T.Object3D()
  for(let i=0;i<items.length;i++) {
    const [x,y,z,k,ry=0,sx=1,sy=1,sz=1]=items[i]
    pivot.position.set(x,y,z);pivot.scale.set(k*sx,k*sy,k*sz)
    pivot.rotation.y=ry;pivot.updateMatrix()
    obj.setMatrixAt(i,pivot.matrix)
  }
  group.add(obj)
  // Keep source transforms for compacting the visible subset on camera moves.
  obj.userData.slots=obj.instanceMatrix.array.slice()
  obj.userData.centers=items
  obj.frustumCulled=false
  return obj
}

export function cullLandscape(group,world) {
  group.userData.orientLabels?.(world.eye.angle)
  for(const obj of group.children) {
    const {centers,slots}=obj.userData
    if(!slots) continue
    const detail=group.userData.detail.includes(obj)
    obj.visible=!detail||(world.ppu>=22&&!world.lite)
    if(!obj.visible) continue
    const pad=detail?1.5:13
    const dst=obj.instanceMatrix.array
    let count=0
    for(let i=0;i<centers.length;i++) {
      const item=centers[i]
      if(!world.visible(item[0],item[2],pad)) continue
      const offset=count++*16
      for(let j=0;j<16;j++) dst[offset+j]=slots[i*16+j]
    }
    obj.count=count
    obj.visible=count>0
    if(count) {
      obj.instanceMatrix.clearUpdateRanges()
      obj.instanceMatrix.addUpdateRange(0,count*16)
      obj.instanceMatrix.needsUpdate=true
    }
  }
}

function edge(group,game,material) {
  const n=game.size, classic=n===8, m=(n-1)*.5, d=n/2
  const a=new Sculpt()
  a.box(0x2d2445,m,-.48,m,n+.92,.82,n+.92)
   .box(0xe29642,m,-.208,m,n+.926,.071,n+.926)
   .box(0x6b3c42,m,-.122,m,n+.92,.172,n+.92)
   .box(0x273341,m,-.04,m,n,.077,n)
   .box(0x1a263f,m,-.91,m,n+.79,.153,n+.79)
  for(const s of [-1,1]) for(const t of [0,1]) {
    for(const [offset,width,height,color] of [[.229,.448,-.018,0x773f3c],[.419,.073,.019,0xf3ac4e],[.035,.052,.013,0xe99746]]) {
      a.box(color,m+(t?s*(d+offset):0),height-.051,m+(t?0:s*(d+offset)),t?width:n+.807,.102,t?n+.807:width)
    }
    const x=m+s*(d+.211),z=m+(t?1:-1)*(d+.211)
    a.box(0xffbe56,x,.031,z,.426,.091,.426).gem(0x32e3d1,x,.113,z,.173,.136,.173)
  }
  group.add(new T.Mesh(a.finish(),material))
  if(classic) labels(group,n)
  // The high keep overlooks the far rank, clear of playable cells.
  const keepX=classic?m+6.155:m, keepZ=classic?m+1.213:-2.74
  const mountain=[],tree=[],winter=[],islets=[],clouds=[]
  const island=new Sculpt().spin([[-2.5,.042,0x3a4062],[-1.56,.591,0x54466a],[-.58,.91,0x71596a],[-.127,1.03,0x3a866f],[0,1,0x85c968],[0,0]],8).finish()
  const peak=new Sculpt().spin([[0,.75,0x344177],[1,.69,0x416e93],[1.71,.43,0x70a7bf],[2.351,.273,0xd2f9ff],[3.28,.031,0xffffff],[3.29,0]],7).finish()
  const cloud=new Sculpt().box(0xf9fbff,0,0,0,1.6,.522,.82).box(0xf9fbff,-.16,.343,0,.75,.34,.69)
    .box(0xd1e7f9,.051,-.251,.046,1.37,.157,.8).box(0xffffff,.708,-.026,.095,.658,.367,.622).finish()
  const w=classic?1.057:2.33
  islets.push([keepX,-.35,keepZ,w*1.112])
  geometryBatch(group,castle(1,true),material,[[keepX,-.35,keepZ,w]])
  for(let j=0;j<7;j++) {
    const phi=TAU*j/7
    tree.push([keepX+Math.cos(phi)*w*.854,-.36,keepZ+Math.sin(phi)*w*.86,w*(.25+random(j)*.224)])
  }
  for(let j=0;j<4;j++) {
    const phi=TAU*j/4,s=Math.sin(phi),c=Math.cos(phi)
    const loc=(p,q)=>[m+p*c+q*s,m-p*s+q*c]
    for(let i=0;i<Math.ceil(n/4)+4;i++) {
      const u=i*4-d-5, a=j*73+i+92
      const [x,z]=loc(u+random(a)*1.2,d+8+random(a+1)*5)
      if(!classic) mountain.push([x,-7-random(a+2)*3,z,2.4+random(a+4)*2.2,a,1.52,1,1.52])
      const [cx,cz]=loc(u-2,d+4+random(a+3)*8)
      if(!classic) clouds.push([cx,-2-random(a+5)*2,cz,1.17+random(a+3),0])
      const [px,pz]=loc(u+.662,d+2.85+random(a+11)*2.8)
      if(classic||Math.hypot(px-keepX,pz-keepZ)<4.4) continue
      const y=-1.63+random(a+6)*1.5, scale=.91+random(a+7)*.892
      islets.push([px,y,pz,scale,a])
      for(let k=0;k<4;k++) {
        const phi=a+k*1.62, b=scale*.55*Math.min(1,k)
        ;(random(a+3)<.22?winter:tree).push([px+b*Math.sin(phi),y,pz+b*Math.cos(phi),scale*(k?.38+random(a+k+5)*.473:1.03),phi])
      }
    }
  }
  if(classic) {
    for(const [dx,dz,r] of [[-6.15,-1.12,1.19],[-5.76,3.19,.715],[5.98,-3.81,.79],[-6.64,-4.44,.67],[6.687,4.223,.671]]) {
      const px=m+dx,pz=m+dz
      islets.push([px,-.462,pz,r])
      for(let i=0;i<4;i++) {
        const phi=i*2.2
        ;(dz<0?tree:winter).push([px+.523*r*Math.sin(phi),-.462,pz+.536*r*Math.cos(phi),r*(.492+.438*random(31+i)),phi])
      }
    }
    for(const [dx,dz,r] of [[-5.492,.623,.782],[6,-2.7,.721],[-5,-5.328,.622],[4.514,-5.236,.513],[-2,-6.436,.698],[1.42,-6.184,.796],[-6,3.26,.572],[5.774,2.652,.734]]) {
      clouds.push([m+dx,-2,m+dz,r])
    }
    // The tall portrait viewport reveals the two outlying fortress islands.
    for(const sign of [-1,1]) {
      const px=m-2.371*sign,pz=m+sign*9.05
      islets.push([px,-.511,pz,1.338])
      geometryBatch(group,castle(sign<0?1:0,true),material,[[px,-.511,pz,.834]])
      for(let i=0;i<5;i++) {
        const phi=i*2.71
        tree.push([px+.865*Math.cos(phi),-.51,pz+.865*Math.sin(phi),.315+random(i+19)*.257,phi])
      }
      const tx=m+2.81*sign,tz=m+7.73*sign
      islets.push([tx,-.312,tz,.914])
      winter.push([tx,-.312,tz,.838],[tx-.399,-.312,tz+.241,.511],[tx+.41,-.312,tz-.199,.632])
      clouds.push([m-.318,-1.14,m+sign*8.043,.71],[m+sign*2.219,-2,m+10.963*sign,.859])
    }
    for(let i=0;i<10;i++) mountain.push([m+i*2.266-10.11,-6,-5.96,1.68+.316*Math.sin(i),i,1.393,.652,1])
  }
  geometryBatch(group,peak,material,mountain)
  geometryBatch(group,island,material,islets)
  geometryBatch(group,pine(),material,tree)
  geometryBatch(group,pine(true),material,winter)
  geometryBatch(group,cloud,material,clouds)
}

function details(group,game,mat) {
  const tufts=[[],[],[]], n=game.size
  for(const region of game.regions||[]) {
    const kind=['glacier','twilight','volcanic','coast'].includes(region.biome)?2:region.biome==='desert'?1:0
    for(let i=0;i<region.w*region.h/6;i++) {
      const seed=region.y*n+region.x+i*291
      const x=Math.floor(random(seed+31)*region.w)+region.x-.396
      const z=Math.floor(random(seed+55)*region.h)+region.y-.396
      tufts[kind].push([x,.004,z,.82+.776*random(seed+17),seed])
    }
  }
  const grass=new Sculpt().box(0x31835b,-.039,.057,0,.033,.13,.032,0,0,.28)
    .box(0x459d59,.014,.042,.022,.037,.084,.037).box(0xfff196,-.052,.113,0,.061,.057,.053)
    .box(0x3b9254,.101,.071,.011,.041,.133,.044,0,0,-.38).box(0xd1ee82,.078,.064,.03,.043,.091,.039)
  const stone=new Sculpt().gem(0xdf8652,0,.014,0,.069,.069,.073).gem(0xffe7aa,.062,.012,-.059,.053,.053,.052)
  const gem=new Sculpt().gem(0x5cf9fa,0,.055,0,.068,.145,.068).gem(0x9099ff,.07,.033,.035,.045,.061,.037)
  return [grass,stone,gem].map((item,i)=>geometryBatch(group,item.finish(),mat,tufts[i])).filter(Boolean)
}

export function landscape(game,material) {
  const group=new T.Group()
  group.add(board(game))
  edge(group,game,material)
  group.userData.detail=details(group,game,material)
  return group
}

export function sky() {
  const c=document.createElement('canvas')
  c.width=4;c.height=512
  const ctx=c.getContext('2d'),gradient=ctx.createLinearGradient(0,0,0,512)
  gradient.addColorStop(0,'#56c6f9')
  gradient.addColorStop(.4,'#adecf7')
  gradient.addColorStop(.69,'#7abddb')
  gradient.addColorStop(1,'#617bbd')
  ctx.fillStyle=gradient;ctx.fillRect(0,0,4,512)
  const tex=new T.CanvasTexture(c)
  tex.colorSpace=T.SRGBColorSpace
  return tex
}
