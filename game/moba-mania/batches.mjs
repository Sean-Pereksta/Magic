import * as T from './three.mjs';
const temp=new T.Object3D(),tint=new T.Color();

// Articulated models are poses, not hundreds of separate draw calls. Reuse a
// single growing instance buffer for every identical geometry/material pair.
export class Batches{
  constructor(scene){this.scene=scene;this.groups=new Map();}
  start(){for(const b of this.groups.values())b.count=0;}
  put(geo,mat,matrix,color){
    const key=geo.id*1000000+mat.id;
    let b=this.groups.get(key);
    if(!b||b.count>=b.instanceMatrix.count){
      const next=new T.InstancedMesh(geo,mat,b?b.count*2:64);
      next.frustumCulled=false;next.count=0;
      next.setColorAt(0,new T.Color(0xffffff));
      next.instanceMatrix.setUsage(T.DynamicDrawUsage);next.instanceColor.setUsage(T.DynamicDrawUsage);
      if(b){
        next.instanceMatrix.array.set(b.instanceMatrix.array);
        next.instanceColor.array.set(b.instanceColor.array);
        next.count=b.count;this.scene.remove(b);b.dispose();
      }
      this.scene.add(next);this.groups.set(key,next);b=next;
    }
    b.setMatrixAt(b.count,matrix);b.setColorAt(b.count++,color);
  }
  fx(geo,mat,color,x,y,z,w,h=w,d=w,turn=0,tilt=0,roll=0){
    temp.position.set(x,y,z);temp.scale.set(w,h,d);temp.rotation.set(tilt,turn,roll,'YXZ');temp.updateMatrix();
    this.put(geo,mat,temp.matrix,tint.set(color));
  }
  finish(){
    for(const b of this.groups.values()){
      b.visible=b.count>0;
      if(b.visible){b.instanceMatrix.needsUpdate=true;b.instanceColor.needsUpdate=true;}
    }
  }
}
