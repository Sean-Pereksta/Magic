import {HEROES} from './data.mjs';
import * as T from './three.mjs';
import {makeModel, animateModel} from './models3d.mjs';
import {dusk} from './kingdom.mjs';

// A single WebGL context photographs the cast into tiny portrait canvases
// during the first visit. Later visits reuse both models and portraits.
const portraits=new Map();
export function paintPortrait(canvas,heroId){
  const source=portraits.get(heroId);
  if(!source)return false;
  const ctx=canvas.getContext('2d');
  ctx.clearRect(0,0,canvas.width,canvas.height);ctx.imageSmoothingEnabled=true;
  ctx.drawImage(source,0,0,canvas.width,canvas.height);
  return true;
}

let viewer;
export function previewCast(ability){viewer?.cast?.(ability);}

export function showcase(heroId,cosmetics){
  if(viewer===false)return;
  if(!viewer){
    dusk(document.getElementById('kingdom'));
    const canvas=document.getElementById('hall-model');
    try{viewer=makeHall(canvas);}catch(error){
      console.warn('Using the illustrated roster on this device.',error);
      canvas.hidden=true;document.getElementById('turn-hint').hidden=true;viewer=false;return;
    }
  }
  viewer(heroId,cosmetics);
}

function makeHall(canvas){
  const menu=document.getElementById('menu-screen'),hint=document.getElementById('turn-hint');
  const context=canvas.getContext('webgl2',{alpha:true,antialias:true,powerPreference:'low-power'});
  if(!context){
    canvas.hidden=true;hint.hidden=true;
    return ()=>{};
  }
  const draw=new T.WebGLRenderer({canvas,context,alpha:true,antialias:true});
  draw.setClearColor(0,0);
  const stage=new T.Scene(),camera=new T.PerspectiveCamera(28,1,2,620);
  const studio=new T.Scene(),lens=new T.OrthographicCamera(-27,27,27,-27,1,350);
  const models=new Map();
  function actor(id,cosmetics={}){
    const key=id+':'+(cosmetics.armorTint||'');
    if(!models.has(key)){
      const unit={id:1,kind:'hero',heroId:id,team:0,talents:{},hp:100,maxHp:100,status:{},alive:true,level:1,cosmetics,
        moving:false,attackAnim:0,cooldowns:[0,0,0,0],x:0,y:0,angle:0};
      models.set(key,{unit,mesh:makeModel(unit)});
    }
    return models.get(key);
  }
  for(const room of [studio,stage]){
    room.add(new T.HemisphereLight(0xe8f5ff,0xc79bc3,1.65));
    const sunlight=new T.DirectionalLight(0xffe9ca,2.2);
    sunlight.position.set(-15,23,20);
    const rim=new T.DirectionalLight(0x9cdfff,2.6);
    rim.position.set(10,12,-17);
    room.add(sunlight,rim);
  }
  const plinth=new T.Group(),trail=new T.Group();
  stage.add(plinth,trail);
  const runes=new T.MeshBasicMaterial({color:0x74ffff});
  const gold=new T.MeshStandardMaterial({color:0xeab456,metalness:.25,roughness:.45});
  const slate=new T.MeshLambertMaterial({color:0x375576});
  const dark=new T.MeshLambertMaterial({color:0x171835});
  function add(parent,g,m,y){
    const part=new T.Mesh(g,m);part.position.y=y;parent.add(part);return part;
  }
  const base=(r,r2,h,y,m)=>add(plinth,new T.CylinderGeometry(r,r2,h,32),m,y);
  base(41,37,5,-9,dark);base(42,40,1,-6,gold);base(41,43,4,-3.5,slate);
  base(43.5,43,.65,-1.2,gold);base(42,42,1,-.55,dark);
  base(39,39,.4,-.2,slate);
  const ring=(r,w,y,m)=>add(plinth,new T.RingGeometry(r,r+w,64),m,y).rotation.x=-Math.PI/2;
  ring(23,1,.05,gold);ring(35,.55,.03,runes);ring(37,.35,.04,gold);
  const jewel=new T.OctahedronGeometry(1),bars=new T.BoxGeometry(1,1,1);
  for(let i=0;i<24;i++){
    const a=i/24*Math.PI*2;
    const mark=add(plinth,bars,i%3?gold:runes,.15);
    mark.scale.set(.75,.24,i%3?3:8);
    mark.position.set(Math.sin(a)*30,.15,Math.cos(a)*30);mark.rotation.y=a;
    if(i%3===0){
      const stone=add(plinth,jewel,runes,-3.6);
      stone.position.set(Math.sin(a)*42,-3.6,Math.cos(a)*42);stone.scale.set(1.7,2.8,1.7);
    }
    const speck=add(trail,jewel,i%5?runes:gold,i*4);
    speck.scale.setScalar(.24+(i%4)*.11);
  }
  const glow=new T.PointLight(0x87ebff,670,115,1.8);glow.position.set(0,12,7);stage.add(glow);
  const texture=document.createElement('canvas');texture.width=texture.height=128;
  const ctx=texture.getContext('2d'),shade=ctx.createRadialGradient(64,64,0,64,64,64);
  shade.addColorStop(0,'#05081bfa');shade.addColorStop(.45,'#05081b90');shade.addColorStop(1,'#05081b00');
  ctx.fillStyle=shade;ctx.fillRect(0,0,128,128);
  const contact=add(plinth,new T.PlaneGeometry(50,31),new T.MeshBasicMaterial({map:new T.CanvasTexture(texture),transparent:true,depthWrite:false}),.28);
  contact.rotation.x=-Math.PI/2;
  lens.position.set(0,56,170);lens.lookAt(0,50,0);

  const queue=Object.keys(HEROES);
  for(const portrait of document.querySelectorAll('#hero-grid canvas'))portrait.classList.add('developing');
  const reduce=matchMedia('(prefers-reduced-motion: reduce)');
  let hero,angle=-.28,drag,enter=0,last=0,request=0;
  const clock={time:0,units:[]};
  function photograph(id){
    const {mesh,unit}=actor(id);
    const oldRotation=mesh.rotation.y;
    studio.add(mesh);mesh.rotation.y=-.24;
    animateModel(mesh,unit,.3,{time:.3,units:[unit]});
    const face=document.createElement('canvas');
    face.width=face.height=144;
    const w=canvas.width,h=canvas.height;
    // A small scissored pass avoids resizing the drawing buffer for every card.
    draw.setScissorTest(true);draw.setScissor(0,0,144,144);draw.setViewport(0,0,144,144);
    draw.render(studio,lens);
    face.getContext('2d').drawImage(canvas,0,h-144,144,144,0,0,144,144);
    draw.setScissorTest(false);draw.setViewport(0,0,w,h);
    portraits.set(id,face);studio.remove(mesh);
    mesh.rotation.y=oldRotation;
    if(hero.mesh===mesh)stage.add(mesh);
    const portrait=document.querySelector('#hero-grid [data-hero="'+id+'"] canvas');
    if(portrait){paintPortrait(portrait,id);portrait.classList.remove('developing');}
  }
  function schedule(){
    if(!request&&!menu.hidden&&!document.hidden)request=requestAnimationFrame(render);
  }
  function render(now){
    request=0;
    if(menu.hidden||document.hidden)return;
    const width=canvas.clientWidth,height=canvas.clientHeight;
    if(!width||!height)return;
    const elapsed=now-last;
    if(elapsed<(drag?12:32)){schedule();return;}
    last=now;
    const ratio=Math.min(window.devicePixelRatio||1,1.7,Math.sqrt(640000/(width*height)));
    const w=Math.max(144,Math.round(width*ratio)),h=Math.max(144,Math.round(height*ratio));
    if(w!==canvas.width||h!==canvas.height){
      draw.setSize(w,h,false);camera.aspect=width/height;
      const distance=Math.max(228,215/camera.aspect);
      camera.position.set(0,35+distance*.22,distance);camera.lookAt(0,35,0);
      camera.updateProjectionMatrix();
    }
    for(let i=0;i<3&&queue.length;i++)photograph(queue.shift());
    const time=clock.time=reduce.matches ? .25 : now*.001;
    const cast=hero.unit.visualAction;
    const burst=cast?Math.sin(Math.PI*Math.min(1,Math.max(0,(time-cast.startedAt)/cast.duration))):0;
    glow.intensity=670+burst*4500;
    trail.scale.setScalar(1+burst*.34);
    const entry=reduce.matches?0:Math.pow(1-Math.min(1,(now-enter)/520),3);
    hero.mesh.rotation.y=angle+entry*.98+Math.sin(time*.56)*.08;
    hero.mesh.position.y=entry*5;
    animateModel(hero.mesh,hero.unit,time,clock);
    for(let i=0;i<trail.children.length;i++){
      const a=i*2.4+time*.27;
      const orb=trail.children[i];orb.position.set(Math.sin(a)*34,(i*7+time*9)%78,Math.cos(a)*26-8);
    }
    draw.render(stage,camera);
    document.getElementById('hall-fallback').hidden=true;
    if(queue.length||!reduce.matches||drag)schedule();
  }
  canvas.onpointerdown=e=>{canvas.setPointerCapture(e.pointerId);drag={x:e.clientX,angle};hint.hidden=true;};
  canvas.onpointermove=e=>{if(drag){angle=drag.angle+(e.clientX-drag.x)*.017;schedule();}};
  canvas.onlostpointercapture=()=>{drag=null;};
  canvas.onkeydown=e=>{if(e.key==='ArrowLeft'||e.key==='ArrowRight'){e.preventDefault();angle+=e.key==='ArrowLeft'?-.3:.3;schedule();}};
  document.addEventListener('visibilitychange',schedule);
  canvas.addEventListener('webglcontextrestored',schedule);
  new ResizeObserver(schedule).observe(canvas);
  new MutationObserver(schedule).observe(menu,{attributeFilter:['hidden']});
  const choose=(id,cosmetics)=>{
    if(hero)stage.remove(hero.mesh);
    const pending=queue.indexOf(id);
    if(pending>0){queue.splice(pending,1);queue.unshift(id);}
    hero=actor(id,cosmetics);stage.add(hero.mesh);clock.units=[hero.unit];
    enter=performance.now();angle=-.28;
    glow.color.set(HEROES[id].color);runes.color.set(HEROES[id].color).multiplyScalar(1.55);
    schedule();
  };
  choose.cast=ability=>{
    if(reduce.matches||!hero)return;
    hero.unit.visualAction={kind:'cast',startedAt:performance.now()*.001,duration:.8,abilityId:ability.id};
    glow.color.set(ability.color||HEROES[hero.unit.heroId].color);
    schedule();
  };
  return choose;
}
