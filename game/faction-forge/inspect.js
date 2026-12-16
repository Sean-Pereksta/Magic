import * as T from './three.module.js';
import {illuminate,createArmies} from './foundry.js';
import {createBattleEffects} from './effects.js';
import {createVolley} from './volley.js';
import {createRegalia} from './regalia.js';

export function inspect(stage,troops,{compact=false}={}){
  const renderer=new T.WebGLRenderer({alpha:true,antialias:true}),canvas=renderer.domElement;
  canvas.setAttribute('aria-label','Rotate miniature with the arrow keys or drag');
  canvas.tabIndex=0;
  const scene=new T.Scene(),camera=new T.OrthographicCamera(-1,1,1,-1,.01,12);
  const sun=illuminate(scene),art=createArmies(scene,troops);
  const ornaments=createRegalia(T,scene);
  let appearance;
  sun.position.set(-2,4,3);
  const warm=new T.DirectionalLight(0xff9e50,2.3);warm.position.set(-3,1,-2);scene.add(warm);
  const stand=new T.Group();
  for(const [y,r,h,color] of [[-.09,.57,.15,0x222e37],[-.14,.61,.045,0x97734a],[-.045,.587,.018,0xd1a767],[-.02,.56,.03,0x42505a]]){
    const drum=new T.Mesh(new T.CylinderGeometry(r,r+.008,h,64),new T.MeshStandardMaterial({color,roughness:.4,metalness:.53}));
    drum.position.y=y;stand.add(drum);
  }
  scene.add(stand);
  for(const radius of [.43,.51]){
    const band=new T.Mesh(new T.RingGeometry(radius,radius+.004,96),new T.MeshBasicMaterial({color:0xd6af6e}));
    band.rotation.x=-Math.PI/2;band.position.y=-.003;stand.add(band);
  }
  const notches=new T.InstancedMesh(new T.BoxGeometry(.008,.004,.033),new T.MeshBasicMaterial({color:0xd6af6e}),48);
  const mark=new T.Object3D();
  for(let i=0;i<48;i++){
    mark.rotation.y=i*Math.PI/24;mark.position.set(.47*Math.sin(mark.rotation.y),-.002,.47*Math.cos(mark.rotation.y));
    mark.scale.z=i%4===0?1.8:1;mark.updateMatrix();notches.setMatrixAt(i,mark.matrix);
  }
  stand.add(notches);
  renderer.shadowMap.enabled=true;renderer.shadowMap.type=T.PCFSoftShadowMap;
  sun.castShadow=true;sun.shadow.mapSize.set(1024,1024);sun.shadow.normalBias=.003;
  Object.assign(sun.shadow.camera,{left:-1,right:1,top:1,bottom:-1,near:1,far:9});sun.shadow.camera.updateProjectionMatrix();
  stand.children.forEach(child=>child.receiveShadow=true);
  const transform=new T.Object3D(),tint=new T.Color(0xffffff);
  camera.position.set(0,1.18,3.6);camera.lookAt(0,.49,0);
  let reduce=matchMedia('(prefers-reduced-motion: reduce)').matches;
  let options={};
  try{options=JSON.parse(localStorage.getItem('ff.battleEffects'))||{};}catch{}
  reduce=!!(reduce||options.reducedMotion);
  // A private, silent copy of the battle effect pool for the current pose.
  const volley=createVolley(T,scene);
  let clock=0;
  const cues=createBattleEffects({now:()=>clock,reducedMotion:reduce,screenFlash:!!options.screenFlash,intensity:options.intensity});
  const point=(x,y,h=0)=>new T.Vector3((x-32)/68,h,(y-32)/68);
  let key,tier,w,h,yaw=-.54,drag,action=-1,frame,last=0,redraw=true,cued=false;
  stage.prepend(canvas);
  canvas.onpointerdown=e=>{
    canvas.setPointerCapture(e.pointerId);drag={x:e.clientX,yaw};
  };
  canvas.onpointermove=e=>{
    if(!drag)return;
    yaw=drag.yaw+(e.clientX-drag.x)*.012;redraw=true;
  };
  canvas.onkeydown=e=>{
    if(['ArrowLeft','ArrowRight'].includes(e.key)){yaw+=e.key==='ArrowRight'?.2:-.2;e.preventDefault();redraw=true;}
  };
  canvas.onlostpointercapture=()=>{drag=null;};
  function draw(now){
    frame=requestAnimationFrame(draw);
    if(docHidden()||!key||now-last<30)return;
    if(stage.clientWidth!==w||stage.clientHeight!==h){
      w=stage.clientWidth;h=stage.clientHeight;
      if(!w||!h){w=h=0;return;}
      renderer.setPixelRatio(Math.min(2,devicePixelRatio));renderer.setSize(w,h,false);
      const zoom=compact?Math.min(w/1.62,h/1.64):Math.min(w/1.76,Math.max(160,h-157)/1.52);
      camera.right=w/(2*zoom);camera.left=-camera.right;camera.top=h/(2*zoom);camera.bottom=-camera.top;
      camera.updateProjectionMatrix();redraw=true;
    }
    if(!redraw&&reduce&&action<0&&!cues.stats.active)return;
    last=now;redraw=false;
    const attack=action>0?Math.min(1,Math.max(0,now-action)/740):0;
    if(attack>=1)action=-1;
    transform.rotation.y=yaw+(reduce||drag?0:Math.sin(now*.00053)*.13);
    clock=now*.65;
    if(!cued&&attack>.12){
      cued=true;
      const support=['medic','wardmaker','architect','miragewarden','chronoweaver','shieldcap','matron','hiveherald'].includes(key);
      const radius=support?0:.73;
      cues.event({type:'combat',unitType:key,kind:support?'ability':'attack',rank:tier,x:0,y:0,
        targetX:radius*Math.sin(transform.rotation.y),targetY:radius*Math.cos(transform.rotation.y),radius:.4});
    }
    cues.step(clock,false);
    volley.update(cues.visibleEffects(clock),clock,cues.settings,cues.quality,point);
    const pose={time:now/1000,phase:.2,attack,cast:attack,move:0,hit:0,death:0,reduce};
    const torso=art.draw(key,tier,pose,transform,tint);
    ornaments.begin(now/1000,reduce);
    if(appearance)ornaments.draw(appearance,transform,{...pose,torso});
    ornaments.flush();
    art.flush();renderer.render(scene,camera);
  }
  function docHidden(){return stage.ownerDocument.hidden||!stage.isConnected;}
  frame=requestAnimationFrame(draw);
  return {
    choose(id,rank,unit){if(key!==id||appearance!==unit){if(key!==id)yaw=-.54;action=-1;cues.clear();}key=id;tier=rank;appearance=unit;redraw=true;},
    perform(){cues.clear();cued=false;action=performance.now();},
    dispose(){
      cancelAnimationFrame(frame);cues.destroy();volley.dispose();ornaments.dispose();art.dispose();sun.shadow.dispose();notches.dispose();
      for(const obj of stand.children){obj.geometry.dispose();obj.material.dispose();}
      canvas.remove();renderer.dispose();renderer.forceContextLoss();
    }
  };
}
