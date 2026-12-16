import * as T from './three.module.js';
import {buildSentinel} from './sentinels.js';
import {buildBrood} from './brood.js';

// A shared, deterministically baked material library. RGB normal, sRGB
// albedo, and linear (emission mask, roughness, metalness) in three atlases.
// All seven finishes share a draw call per articulated rigid part.
const finishes=['metal','cloth','leather','stone','chitin','glow','crystal'];
const N=256, W=N*4, H=N*2;
let maps;
function bake(){
  let seed=31;
  const rng=()=>((seed=Math.imul(seed,1664525)+1013904223>>>0)/4294967296);
  const albedo=new Uint8Array(W*H*4),orm=new Uint8Array(W*H*4),normal=new Uint8Array(W*H*4);
  const ix=(x,y)=>(x&255)+(y&255)*N;
  const noise=Float32Array.from({length:N*N},()=>rng()-.5);
  function cloud(x,y,p){
    const a=x%p/p,b=y%p/p,l=x-x%p,t=y-y%p;
    return (1-b)*((1-a)*noise[ix(l,t)]+a*noise[ix(l+p,t)])+b*((1-a)*noise[ix(l,t+p)]+a*noise[ix(l+p,t+p)]);
  }
  const byte=n=>Math.round(Math.max(0,Math.min(255,n)));
  finishes.forEach((finish,k)=>{
    const height=new Float32Array(N*N),cuts=new Float32Array(N*N);
    // Etched hairline wear with a bright lip on polished metal.
    for(let j=0;j<150;j++){
      const x=rng()*N,y=rng()*N,ang=rng()*6.28,len=2+rng()**3*72;
      for(let t=0;t<len;t++){
        const u=x+Math.cos(ang)*t,v=y+Math.sin(ang)*t;
        cuts[ix(u,v)]=-Math.sin(Math.PI*t/len);
        cuts[ix(u+1,v+1)]=.38;
      }
    }
    for(let y=0;y<N;y++)for(let x=0;x<N;x++){
      const i=ix(x,y),a=noise[i],b=cloud(x,y,4),c=cloud(x,y,16),d=cloud(x,y,64);
      const vein=Math.sin(.14726*y+5*c+7*d), grain=noise[ix(0,y)];
      const weave=Math.sin(x*Math.PI/2)*Math.cos(y*Math.PI/2);
      const relief=[
        a*.1+grain*.09+cuts[i]*.55+b*.08,
        weave*.32+a*.18+b*.07,
        a*.21+b*.48+c*.13,
        a*.18+b*.43+c*.52+d*.45,
        a*.09+b*.12+c*.24+vein*.065,
        0,vein*.03+c*.04
      ][k];
      height[i]=relief;
      const tint=[.89+relief*.48+c*.14+d*.18,.84+relief*.34+c*.23,.83+relief*.44+d*.26,.82+relief*.36,.9+relief*.42+vein*.06,1,.94+vein*.07][k];
      const rough=[.35,.83,.62,.84,.32,.26,.2][k]+relief*.24+b*.11;
      const o=4*(x+(k%4)*N+(y+(k>>2)*N)*W);
      albedo[o]=byte(255*tint);albedo[o+1]=byte(255*tint);albedo[o+2]=byte(256*tint);
      orm[o]=[0,0,0,0,0,255,60][k];orm[o+1]=byte(255*rough);orm[o+2]=[146,0,12,0,48,9,36][k];
      normal[o+3]=orm[o+3]=albedo[o+3]=255;
    }
    for(let y=0;y<N;y++)for(let x=0;x<N;x++){
      const dx=height[ix(x-1,y)]-height[ix(x+1,y)],dy=height[ix(x,y-1)]-height[ix(x,y+1)];
      const o=4*(x+(k%4)*N+(y+(k>>2)*N)*W),s=127/Math.hypot(dx,dy,1);
      normal[o]=byte(128+dx*s);normal[o+1]=byte(128+dy*s);normal[o+2]=byte(128+s);
    }
  });
  return [albedo,orm,normal].map((data,i)=>{
    const tex=new T.DataTexture(data,W,H);
    tex.generateMipmaps=true;tex.minFilter=T.LinearMipmapLinearFilter;tex.magFilter=T.LinearFilter;
    tex.anisotropy=4;
    if(i===0)tex.colorSpace=T.SRGBColorSpace;
    tex.needsUpdate=true;return tex;
  });
}
function finishMaterial(){
  const [map,orm,normalMap]=maps??=bake();
  const material=new T.MeshStandardMaterial({map,normalMap,normalScale:new T.Vector2(.74,.74),
    metalnessMap:orm,metalness:1,roughnessMap:orm,roughness:1,vertexColors:true,side:T.DoubleSide});
  material.onBeforeCompile=shader=>{
    shader.fragmentShader=shader.fragmentShader.replace('#include <metalnessmap_fragment>',
      '#include <metalnessmap_fragment>\n totalEmissiveRadiance += diffuseColor.rgb * texture2D(metalnessMap,vMetalnessMapUv).r * 2.15;');
  };
  return material;
}

// Collapse static details into one indexed mesh per joint. Normals follow
// non-uniform scales and generated UVs cover sculpted parts without UVs.
function mergeJoint(node){
  const parts=node.children.filter(c=>c.isMesh);
  if(!parts.length)return null;
  const size=parts.reduce((n,m)=>n+m.geometry.attributes.position.count,0);
  const pos=new Float32Array(3*size), normals=new Float32Array(3*size), uv=new Float32Array(2*size),
        colors=new Float32Array(3*size),indices=[];
  let count=0;
  const p=new T.Vector3(),n=new T.Vector3(),matrix=new T.Matrix3(),tint=new T.Color();
  for(const part of parts){
    const geom=part.geometry,attr=geom.attributes,mat=part.material;
    part.updateMatrix();matrix.getNormalMatrix(part.matrix);
    if(!attr.normal)geom.computeVertexNormals();
    const k=Math.max(0,finishes.indexOf(mat.surface));
    tint.set(mat.color??0xffffff);
    if(geom.index){for(const index of geom.index.array)indices.push(index+count);}
    else for(let i=0;i<attr.position.count;i++)indices.push(count+i);
    for(let j=0;j<attr.position.count;j++,count++){
      p.fromBufferAttribute(attr.position,j);
      n.fromBufferAttribute(attr.normal,j).applyNormalMatrix(matrix);
      const u=attr.uv?attr.uv.getX(j):.5+p.x*.82+p.z*.24;
      const v=attr.uv?attr.uv.getY(j):.5+p.y*.82+p.z*.35;
      uv[count*2]=((k%4)+.055+.89*T.MathUtils.clamp(u,0,1))/4;
      uv[count*2+1]=((k>>2)+.055+.89*T.MathUtils.clamp(v,0,1))/2;
      p.applyMatrix4(part.matrix).toArray(pos,count*3);
      n.toArray(normals,count*3);tint.toArray(colors,count*3);
    }
    node.remove(part);
  }
  const g=new T.BufferGeometry();
  for(const [key,values,stride] of [['position',pos,3],['normal',normals,3],['uv',uv,2],['color',colors,3]]){
    g.setAttribute(key,new T.BufferAttribute(values,stride));
  }
  g.setIndex(indices);
  return g;
}

function sculpt(type,tier,brood){
  const root=new T.Group(),joints=[root];
  const b={root,
    joint(parent,x=0,y=0,z=0){
      const node=new T.Group();node.position.set(x,y,z);parent.add(node);joints.push(node);return node;
    },
    add(parent,geometry,material,x=0,y=0,z=0,rx=0,ry=0,rz=0,sx=1,sy=1,sz=1){
      const mesh=new T.Mesh(geometry,material);
      mesh.position.set(x,y,z);mesh.rotation.set(rx,ry,rz);mesh.scale.set(sx,sy,sz);parent.add(mesh);
      return mesh;
    }
  };
  const pose=(brood?buildBrood:buildSentinel)(T,b,type,tier);
  const bones=joints.map(node=>({node,geometry:mergeJoint(node)})).filter(bone=>bone.geometry);
  // Both sculpts start with their central body joint, including the flyers.
  return {root,torso:joints[1],bones,pose};
}

// The same rig can be posed many times in one frame. Only the final joint
// matrices are uploaded. No per-troop copy of a texture or triangle buffer.
export function createArmies(scene,troops){
  const material=finishMaterial(),rigs=new Map(),transform=new T.Matrix4(),matrix=new T.Matrix4();
  function resize(rig,capacity){
    for(const bone of rig.bones){
      const batch=new T.InstancedMesh(bone.geometry,material,capacity);
      batch.instanceMatrix.setUsage(T.DynamicDrawUsage);batch.frustumCulled=false;
      batch.castShadow=true;batch.receiveShadow=true;
      if(bone.batch){
        for(let i=0;i<rig.count;i++){
          bone.batch.getMatrixAt(i,matrix);batch.setMatrixAt(i,matrix);
          bone.batch.getColorAt(i,paint);batch.setColorAt(i,paint);
        }
        scene.remove(bone.batch);bone.batch.dispose();
      }
      bone.batch=batch;scene.add(batch);
    }
    rig.capacity=capacity;
  }
  const paint=new T.Color();
  function draw(type,tier,state,placement,tint){
    const key=type+'/'+tier;
    let rig=rigs.get(key);
    if(!rig){
      rig=sculpt(type,tier,troops[type]?.faction==='Helions');rig.count=0;rig.age=0;
      rigs.set(key,rig);resize(rig,2);
    }
    if(rig.count>=rig.capacity)resize(rig,rig.capacity*2);
    rig.pose(state);rig.root.updateMatrixWorld(true);
    placement.updateMatrix();transform.copy(placement.matrix);
    for(const bone of rig.bones){
      bone.batch.setMatrixAt(rig.count,matrix.multiplyMatrices(transform,bone.node.matrixWorld));
      bone.batch.setColorAt(rig.count,tint);
    }
    rig.count++;
    // The pose is shared. Consume this transform before drawing another instance.
    return rig.torso.matrixWorld;
  }
  function release(rig){
    for(const {batch,geometry} of rig.bones){scene.remove(batch);batch.dispose();geometry.dispose();}
  }
  function flush(){
    for(const [key,rig] of rigs){
      if(rig.count)rig.age=0;
      else if(++rig.age>90){release(rig);rigs.delete(key);continue;}
      for(const {batch} of rig.bones){
        batch.visible=rig.count>0;batch.count=rig.count;
        if(batch.visible){batch.instanceMatrix.needsUpdate=true;batch.instanceColor.needsUpdate=true;}
      }
      rig.count=0;
    }
  }
  return {draw,flush,dispose(){for(const rig of rigs.values())release(rig);rigs.clear();material.dispose();}};
}

export function illuminate(scene){
  const sun=new T.DirectionalLight(0xffebcf,2.55),rim=new T.DirectionalLight(0xa3d9ff,2.1);
  rim.position.set(2,4,-6);sun.position.set(-4,7,4);
  scene.add(sun,sun.target,rim,new T.HemisphereLight(0xe3f3ff,0xffc19e,1.85));
  return sun;
}
