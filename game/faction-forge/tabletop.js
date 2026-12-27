import * as T from './three.module.js';
import {createArmies,illuminate} from './foundry.js';
import {buildArena} from './arena.js';
import {createVolley} from './volley.js';
import {createRegalia} from './regalia.js';

const clamp=T.MathUtils.clamp;
const colors=['#ff6559','#44dcff'];
const ivory=new T.Color(0xffffff);
function phaseOf(id){
  let seed=97;
  for(const c of String(id))seed=(seed*31+c.charCodeAt(0))>>>0;
  return (seed%997)*Math.PI*2/997;
}

function groundMarks(scene){
  const ring=new T.RingGeometry(.347,.382,40),shadow=new T.PlaneGeometry(1.15,1.15);
  ring.rotateX(-Math.PI/2);shadow.rotateX(-Math.PI/2);
  const pixels=new Uint8Array(64*64*4);
  for(let y=0;y<64;y++)for(let x=0;x<64;x++){
    const o=(x+y*64)*4,r=Math.hypot(x-31.5,y-31.5)/32;
    pixels[o+3]=Math.max(0,Math.min(220,340*(1-r)**2*(r<1)));
  }
  const map=new T.DataTexture(pixels,64,64);map.magFilter=T.LinearFilter;map.needsUpdate=true;
  const materials=[new T.MeshBasicMaterial({map,transparent:true,depthWrite:false}),
    new T.MeshBasicMaterial({transparent:true,opacity:.92,depthWrite:false})];
  const matrix=new T.Matrix4(),tint=new T.Color();
  let layers=[],count=0,capacity=0;
  function begin(n){
    count=0;
    if(n<=capacity)return;
    for(const layer of layers){scene.remove(layer);layer.dispose();}
    capacity=Math.max(32,n*2);
    layers=[shadow,ring].map((geo,i)=>{
      const layer=new T.InstancedMesh(geo,materials[i],capacity);layer.frustumCulled=false;
      layer.renderOrder=i-3;scene.add(layer);return layer;
    });
  }
  function add(pos,size,side){
    tint.set(colors[side]);
    matrix.makeScale(size,size,size).setPosition(pos.x,.018,pos.z);
    layers[0].setMatrixAt(count,matrix);
    matrix.elements[13]=.024;layers[1].setMatrixAt(count,matrix);layers[1].setColorAt(count++,tint);
  }
  function flush(){
    for(const layer of layers){
      layer.count=count;layer.instanceMatrix.needsUpdate=true;
      if(layer.instanceColor)layer.instanceColor.needsUpdate=true;
    }
  }
  return {begin,add,flush,dispose(){for(const layer of layers)layer.dispose();for(const m of materials)m.dispose();map.dispose();shadow.dispose();ring.dispose();}};
}

export function createTabletop(viewport,troops,cell,gap,onFailure){
  const doc=viewport.ownerDocument;
  const canvas=doc.createElement('canvas'),hud=doc.createElement('canvas');
  canvas.className='ff-tabletop';hud.className='ff-nameplates';
  const ctx=hud.getContext('2d');
  if(!ctx)throw Error('No 2D overlay available');
  const renderer=new T.WebGLRenderer({canvas,alpha:true,antialias:true,powerPreference:'high-performance'});
  const lost=()=>onFailure(Error('Graphics context lost'));
  canvas.addEventListener('webglcontextlost',lost);
  const scene=new T.Scene(),camera=new T.OrthographicCamera(-1,1,1,-1,.1,240);
  const sun=illuminate(scene),troopArt=createArmies(scene,troops),marks=groundMarks(scene),volley=createVolley(T,scene);
  const regalia=createRegalia(T,scene);
  renderer.shadowMap.type=T.PCFSoftShadowMap;
  sun.shadow.mapSize.set(1024,1024);sun.shadow.normalBias=.015;sun.shadow.bias=-.00025;
  const controls=doc.createElement('div');
  controls.className='ff-camera';
  const zoom=doc.createElement('button');
  zoom.type='button';zoom.textContent='Zoom in';zoom.setAttribute('aria-pressed','false');
  controls.appendChild(zoom);
  const frame=doc.createElement('div');frame.className='ff-world';frame.hidden=true;
  canvas.setAttribute('aria-hidden','true');hud.setAttribute('aria-hidden','true');
  const surface=viewport.querySelector('#boardSurface')||viewport;
  frame.append(canvas,hud,controls);surface.prepend(frame);
  let arena,signature='',wide=false,cols,rows,w,h,ppu,angle,center,focus=false,follow=false,drag=null,offsetX=0,offsetZ=0,last=0,pixelRatio=1;
  function resetZoom(){
    zoom.setAttribute('aria-pressed',String(focus));zoom.textContent=focus?'Fit board':'Zoom in';
    canvas.classList.toggle('ff-can-pan',focus);offsetX=offsetZ=0;drag=null;follow=focus;
  }
  zoom.onclick=()=>{focus=!focus;resetZoom();};
  canvas.onpointerdown=e=>{
    if(!focus)return;
    follow=false;
    canvas.setPointerCapture(e.pointerId);
    drag={x:e.clientX,y:e.clientY,id:e.pointerId,ox:offsetX,oz:offsetZ};
  };
  canvas.onpointermove=e=>{
    if(!drag||drag.id!==e.pointerId)return;
    offsetX=clamp(drag.ox-(e.clientX-drag.x)/ppu,-cols*.28,cols*.28);
    offsetZ=clamp(drag.oz-(e.clientY-drag.y)/(ppu*Math.sin(angle)),-rows*.31,rows*.31);
  };
  canvas.onlostpointercapture=()=>{drag=null;};
  const place=new T.Object3D(),ink=new T.Color(),projected=new T.Vector3();
  const world=(x,y,height=0)=>wide?new T.Vector3(cols-y,height,x):new T.Vector3(x,height,y);
  const point=(x,y,height=0)=>world((x+gap*.5)/(cell+gap),(y+gap*.5)/(cell+gap),height);
  function fit(field,theme,detail,records,dt){
    const width=field.width||8,height=field.height||width*2;
    const vw=surface.clientWidth,vh=surface.clientHeight;
    if(!vw||!vh)return false;
    const ratio=Math.max(.55,Math.min(detail?1.8:1,devicePixelRatio||1,Math.sqrt((detail?2650000:1050000)/(vw*vh))));
    if(vw!==w||vh!==h||ratio!==pixelRatio){
      w=vw;h=vh;pixelRatio=ratio;
      renderer.setPixelRatio(pixelRatio);renderer.setSize(w,h,false);
      hud.width=canvas.width;hud.height=canvas.height;ctx.setTransform(ratio,0,0,ratio,0,0);
    }
    wide=w/h>1.17;cols=wide?height:width;rows=wide?width:height;
    const key=[cols,rows,theme].join('/');
    if(signature!==key){
      if(arena){scene.remove(arena.root);arena.dispose();}
      arena=buildArena(T,cols,rows,theme,detail);scene.add(arena.root);signature=key;
      focus=false;resetZoom();
      sun.position.set(cols/2-8,14,rows/2+6);sun.target.position.set(cols/2,0,rows/2);
      const extent=Math.hypot(cols,rows)/2+.9;
      Object.assign(sun.shadow.camera,{left:-extent,right:extent,top:extent,bottom:-extent,near:.1,far:extent+40});
      sun.shadow.camera.updateProjectionMatrix();
    }
    if(detail!==renderer.shadowMap.enabled){
      renderer.shadowMap.enabled=sun.castShadow=detail;
      renderer.shadowMap.needsUpdate=true;
    }
    angle=(wide?clamp(75-17*w/h,34,51):clamp(75-31*w/h,43,61))*Math.PI/180;
    const spanZ=rows*Math.sin(angle)+2.16;
    ppu=Math.min(w/(cols+2.07),h/spanZ)*(focus?1.8:1);
    if(follow){
      let count=0,cx=0,cz=0;
      for(const {unit,burrow} of records.values()){
        if(unit.removing||unit.hp<=0||burrow?.hidden)continue;
        const middle=(unit.size||1)/2,location=world((burrow?.x??unit.x)+middle,(burrow?.y??unit.y)+middle);
        const weight=unit.actionClass?2:1;
        cx+=location.x*weight;cz+=location.z*weight;count+=weight;
      }
      if(count){
        const ease=follow===true?1:1-Math.exp(-dt*3.5);
        offsetX+=(clamp(cx/count-cols/2,-cols*.27,cols*.27)-offsetX)*ease;
        offsetZ+=(clamp(cz/count-rows/2,-rows*.29,rows*.29)-offsetZ)*ease;
        follow='tracking';
      }
    }
    center=new T.Vector3(cols/2+offsetX,.39,rows/2+offsetZ);
    camera.position.copy(center);camera.position.z+=100*Math.cos(angle);camera.position.y+=100*Math.sin(angle);
    camera.lookAt(center);
    camera.right=w/(2*ppu);camera.left=-camera.right;camera.top=h/(2*ppu);camera.bottom=-camera.top;
    camera.updateProjectionMatrix();camera.updateMatrixWorld();
    return true;
  }

  // Keep the board clear of long evolution names. The entire list (including
  // multi-combo enhancements) remains available by pointing at a miniature.
  const hints=[];
  frame.onpointermove=e=>{
    if(drag||e.target===zoom){frame.removeAttribute('title');return;}
    const rect=frame.getBoundingClientRect(),x=e.clientX-rect.left,y=e.clientY-rect.top;
    let match,distance=Infinity;
    for(const h of hints){
      const d=Math.hypot(h.x-x,h.y-y);
      if(d<h.radius&&d<distance){match=h;distance=d;}
    }
    if(!match){frame.removeAttribute('title');return;}
    const {type,gear}=match;
    frame.title=[troops[type]?.name||type,gear.name,...gear.combos.map(c=>c.name)].filter(Boolean).join(' · ');
  };
  function label(u,pos,size,death,gear){
    if(death>0||u.hp<=0)return;
    projected.copy(pos);projected.y=size*.97;projected.project(camera);
    const x=Math.round((projected.x+1)*w/2),y=Math.round((1-projected.y)*h/2-.12*ppu);
    const bw=clamp(ppu*.55*size,11,68),bh=clamp(Math.round(ppu*.055),2,5),left=Math.round(x-bw/2);
    const team=colors[u.p],tier=gear?.rank||1;
    ctx.fillStyle='#040a12ee';ctx.fillRect(left-1,y-1,bw+2,bh+2);
    ctx.fillStyle=team;ctx.fillRect(left,y,bw*clamp(u.hp/Math.max(1,u.maxhp||u.hp),0,1),bh);
    if(tier>1){
      ctx.fillStyle=tier>=3?'#ffd375':'#e9efff';
      for(let j=0;j<tier;j++)ctx.fillRect(left+j*5,y-4,4,2);
    }
    const sizePx=clamp(Math.round(ppu*.18),9,13);
    if(u.statusIcons?.length||u.markedUntil>Date.now()){
      ctx.font='bold '+sizePx+'px system-ui';ctx.textAlign='center';ctx.fillStyle='#ffe09f';
      ctx.fillText((u.markedUntil>Date.now()?'◎':'')+(u.statusIcons||[]).join(''),x,y-6);
    }
    if(gear){
      const radius=ppu*size*.43;
      hints.push({x,y:y+radius,radius,type:u.type,gear});
      if(ppu>32){
        ctx.fillStyle=gear.accent;
        ctx.fillRect(left+bw-4,y-4,4,2);
      }
    }
  }
  function draw(field,theme,records,reactions,effects,now){
    if(doc.hidden||doc.querySelector('.ff-expansion:not([hidden])'))return;
    const settings=effects.settings,reduce=settings.reducedMotion,quality=effects.quality;
    const detail=quality!=='low'&&records.size<65;
    const dt=clamp((now-last)/1000,.001,.12);last=now;
    if(!fit(field,theme,detail,records,dt))return;
    if(reduce)follow=false;
    ctx.clearRect(0,0,w,h);
    arena.update(now/1000,reduce);
    marks.begin(records.size);
    regalia.begin(now/1000,reduce);hints.length=0;
    const wall=Date.now();
    for(const entry of records.values()){
      const u=entry.unit,size=u.size===2?2:1,id=entry.id,r=reactions.get(id)||{};
      const burrow=entry.burrow;
      // Omit every layer while below ground, including rings, seals and HP.
      if(burrow?.hidden)continue;
      const pos=world((burrow?.x??u.x)+size*.5,(burrow?.y??u.y)+size*.5);
      const s=entry.figure??={phase:phaseOf(id),move:0};
      const waiting=now<effects.impactDeadline(id);
      s.fallen=(u.removing||u.hp<=0)&&!waiting?s.fallen||now:0;
      const death=s.fallen?clamp((now-s.fallen)/595,0,1):0;
      if(death>=1)continue;
      if(s.lastAction!==u.animUntil){
        s.lastAction=u.animUntil;
        if(u.animUntil>wall)s[u.animType==='cast'?'castEnd':'attackEnd']=now+470;
      }
      const progress=(end,ms)=>end>now?clamp(1-(end-now)/ms,.001,1):0;
      const hit=waiting?0:progress(Math.max(r.hitUntil||0,now+(entry.hitUntil||0)-wall),230);
      const attack=!reduce&&r.attackStart>now?0:progress(Math.max(r.attackUntil||0,s.attackEnd||0),480);
      const cast=burrow?0:progress(Math.max(r.castUntil||0,s.castEnd||0),500);
      let dx=0,dy=u.p===0?-1:1;
      if(r.faceUntil>now){dx=r.dx;dy=r.dy;}
      else if(entry.moving&&Math.hypot(u.targetX-u.x,u.targetY-u.y)>.01){dx=u.targetX-u.x;dy=u.targetY-u.y;}
      const target=wide?Math.atan2(-dy,dx):Math.atan2(dx,dy);
      let yaw=s.wide===wide?s.yaw:target;s.wide=wide;
      const delta=target-yaw;
      yaw+=Math.atan2(Math.sin(delta),Math.cos(delta))*(reduce?1:1-Math.exp(-dt*15));
      s.yaw=yaw;
      s.move=burrow?0:s.move+(Number(!!entry.moving)-s.move)*(1-Math.exp(-dt*16));
      const depth=burrow?.depth||0;
      const stride=reduce?0:Math.sin(attack*Math.PI)*.115*(1-depth)-(burrow?0:Math.sin(hit*Math.PI)*.085);
      const sink=depth*1.16;
      const scale=(size===2?1.64:1.02)*(1-death**3*.76)*(r.swellingUntil>now&&!reduce?1.1:1);
      place.position.copy(pos);place.position.y=.026-sink-.25*death**2;
      place.position.x+=stride*Math.sin(yaw);place.position.z+=stride*Math.cos(yaw);
      place.rotation.set(-death*.76,yaw,death*.65,'YXZ');place.scale.setScalar(scale);
      marks.add(pos,size===2?1.75:1,u.p);
      ink.copy(ivory);
      if(u.illusion)ink.setRGB(.45,.69,1.55);
      // Binding also disables attacks, but its rune light remains violet.
      const bound=u.bindUntil>wall;
      if(bound)ink.setRGB(1.72,.36,2.27);
      else if(u.statusShockUntil>wall||u.shockUntil>wall)ink.setRGB(.34,1,1.8);
      if(hit&&settings.screenFlash&&!reduce){
        if(bound)ink.multiplyScalar(1+Math.sin(Math.PI*hit)*.65);
        else ink.setRGB(1+Math.sin(Math.PI*hit)*2,.9,.82);
      }
      const pose={time:now/1000,phase:s.phase,move:s.move,attack,cast,hit,death,reduce};
      pose.torso=troopArt.draw(entry.type,entry.tier,pose,place,ink);
      label(u,pos,scale,death,regalia.draw(u,place,pose));
    }
    marks.flush();troopArt.flush();regalia.flush();
    volley.update(effects.visibleEffects(now),now,settings,quality,point);
    renderer.render(scene,camera);
    if(frame.hidden){
      frame.hidden=false;viewport.classList.add('ff-in-3d');
    }
  }
  function hide(){
    if(!frame.hidden){focus=false;resetZoom();frame.hidden=true;viewport.classList.remove('ff-in-3d');}
  }
  function dispose(){
    hide();canvas.removeEventListener('webglcontextlost',lost);
    arena?.dispose();marks.dispose();troopArt.dispose();regalia.dispose();volley.dispose();
    sun.shadow.dispose();renderer.dispose();frame.remove();
  }
  return {draw,hide,dispose,get visible(){return !frame.hidden;}};
}
