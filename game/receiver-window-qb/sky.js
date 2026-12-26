/* A single sky dome. Clouds are baked once and recolored only on weather changes. */
(function(root){
'use strict';
const width=1536,height=384,pixels=width*height;
const palettes={
  Day:[[201,229,247],[63,149,218],[20,68,151],[255,255,251],[156,186,212],.52,.49],
  Sunset:[[255,181,109],[180,109,136],[40,49,111],[255,202,142],[110,87,125],.48,.115],
  Night:[[66,89,132],[18,32,71],[6,10,25],[72,83,120],[36,48,82],.55,.51],
  Overcast:[[204,213,217],[136,161,183],[76,105,134],[236,240,242],[125,143,163],.33,-1],
  'Light Rain':[[157,178,194],[103,128,151],[67,85,113],[166,183,193],[85,104,125],.3,-1],
  Windy:[[226,233,234],[103,169,215],[41,83,146],[252,251,246],[138,164,187],.49,.45],
  Cold:[[221,235,245],[95,161,220],[48,79,151],[247,252,255],[169,189,217],.56,.28]
};
const clamp=x=>x<0?0:x>1?1:x;
function smooth(x){x=clamp(x);return x*x*(3-2*x);}
function field(){
  // Layer periodic value noise with finer wisps at the horizon.
  let seed=428091;
  const random=()=>((seed=Math.imul(1664525,seed)+1013904223>>>0)/4294967296);
  const data=new Float32Array(pixels);
  for(let k=0;k<7;k++){
    const cols=14<<k,rows=6<<k,grid=new Float32Array(cols*(rows+1));
    for(let i=0;i<grid.length;i++)grid[i]=random();
    const weight=.456*Math.pow(.55,k);
    for(let y=0;y<height;y++){
      const h=y/height,g=(h*.49+h*h*.51)*rows,lo=(g|0)*cols,t=smooth(g%1);
      for(let x=0;x<width;x++){
        const u=x*cols/width,i=lo+(u|0),j=i+1===lo+cols?lo:i+1,f=smooth(u%1);
        const a=grid[i]+(grid[j]-grid[i])*f,b=grid[i+cols]+(grid[j+cols]-grid[i+cols])*f;
        data[y*width+x]+=(a+(b-a)*t)*weight;
      }
    }
  }
  return data;
}
function create(T,scene){
  const noise=field(),bytes=new Uint8ClampedArray(pixels*4);
  const map=new T.DataTexture(new Uint8Array(bytes.buffer),width,height);
  map.colorSpace=T.SRGBColorSpace;map.magFilter=map.minFilter=T.LinearFilter;map.wrapS=T.RepeatWrapping;
  const dome=new T.Mesh(new T.SphereGeometry(190,48,24,0,Math.PI*2,0,Math.PI*.56),
    new T.MeshBasicMaterial({map,side:T.BackSide,depthWrite:false,fog:false,toneMapped:false}));
  dome.renderOrder=999;dome.frustumCulled=false;scene.add(dome);
  let current='';
  function theme(name){
    if(current===name)return;
    current=name;
    const [horizon,mid,top,lit,shade,threshold,sun]=palettes[name]||palettes.Day;
    const night=name==='Night',evening=name==='Sunset',sky=[0,0,0];
    const glowColor=evening?[255,123,34]:[205,209,219];
    for(let y=0;y<height;y++){
      const h=y/height,alt=(h-.10714)*1.759;
      const fade=smooth(alt/.095)*(1-smooth((alt-.89)/.55));
      const low=clamp(alt/.48),high=smooth((alt-.48)/1.08);
      for(let c=0;c<3;c++)sky[c]=(horizon[c]+(mid[c]-horizon[c])*low)*(1-high)+top[c]*high;
      for(let x=0;x<width;x++){
        const i=y*width+x,n=noise[i],cover=fade*smooth((n-threshold+.032)*12);
        const light=clamp(.88-(n-threshold)*2.1+(n-noise[Math.max(0,i-4*width)])*2.5);
        const dx=(x/width-.692)*6.283,dy=alt-sun,r2=dx*dx+dy*dy;
        const halo=sun<0?0:(night?.14:1)*(.45/(1+r2*20)+.57/(1+r2*680));
        const disc=sun<0?0:1-smooth((r2-.00035)/.00013);
        const star=night&&alt>.08&&((Math.imul(i^i>>>4,1103515245)>>>0)%1399===0)?108:0;
        for(let c=0;c<3;c++){
          const cloud=shade[c]+(lit[c]-shade[c])*light;
          const glow=glowColor[c];
          const base=sky[c]+halo*glow+star;
          const value=base+(cloud-base)*cover;
          bytes[4*i+c]=value+(255-value)*disc*(1-.95*cover);
        }
        bytes[4*i+3]=255;
      }
    }
    map.needsUpdate=true;
  }
  // Shared masts and banks of bulbs keep every venue down to two light-rig draws.
  const poles=new T.InstancedMesh(new T.BoxGeometry(),new T.MeshLambertMaterial({color:0x435062}),12);
  const lamps=new T.InstancedMesh(new T.BoxGeometry(.62,.55,.2),new T.MeshBasicMaterial({color:0xfffbe8,toneMapped:false}),144);
  const dummy=new T.Object3D();
  for(let i=0;i<6;i++){
    const side=i%2?1:-1,z=-61+Math.floor(i/2)*50;
    dummy.rotation.y=-side*.92;dummy.position.set(side*36,9.5,z);
    dummy.scale.set(.26,19,.34);dummy.updateMatrix();poles.setMatrixAt(i,dummy.matrix);
    dummy.position.y=19;dummy.scale.set(6.8,2.55,.36);dummy.updateMatrix();poles.setMatrixAt(i+6,dummy.matrix);
    dummy.scale.setScalar(1);
    for(let j=0;j<24;j++){
      dummy.position.set((j%8-3.5)*.82,18.23+Math.floor(j/8)*.78,.23).applyQuaternion(dummy.quaternion);
      dummy.position.x+=side*36;dummy.position.z+=z;dummy.updateMatrix();lamps.setMatrixAt(i*24+j,dummy.matrix);
    }
  }
  scene.add(poles,lamps);
  return {theme,follow(camera){dome.position.copy(camera.position);}};
}
root.QBSky={create};
})(globalThis);
