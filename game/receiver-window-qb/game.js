
(()=>{
'use strict';
let gameTime=performance.now();
let qualityMode='auto',qualityLevel=2,slowFrames=0,qualityFrames=0,qualityReady=false;
let pendingCatch=null,contactStep=1/120,ballTumble=0,ballSpin=0,receiverDrop=false;
const previousBallAxis=new THREE.Vector3(0,0,1);
const P=QBProgression,V=QBVariety,F=QBFranchise,R=globalThis.QBPresentation,T=V.tactics;
const PLAYER_SCALE=globalThis.QBPlayerScale?.actorScale||1,QB_EYE_HEIGHT=globalThis.QBPlayerScale?.eyeHeight||2.25;
let studio=null,stadiumDetails=null,playLog=null,previewPlayIndex=null;
let footballExperience=null,modeUI=null,developmentUI=null,graphicsResumePending=false;
let modeRuntime=null,modeConfig=null,fieldPersonnel=[],fieldGraphics=null;
let flightCameraState=null,flightCameraOrigin=null;
let metricsElapsed=0,metricsFrames=0;
const D=globalThis.QBDevelopment,M=globalThis.QBModes;
let snapDefense=null,snapMemory=V.tendencies([]),attemptPending=false,throwBobbles=0,releaseTiming=[];
let menuOpen=true,saveOpen=false,cloudBusy=false,activeSlot=0,transition=null,replay=null,replayFrames=[],replayEligible=false,replayRecording=false,replaySample=0,throwDown=1,replayPool=[],replayInterval=1/30;
const SLOT_KEY='receiverWindowQB_slots_v2';
let slots=[];
try{slots=JSON.parse(localStorage.getItem(SLOT_KEY)||'[]');if(!Array.isArray(slots))slots=[];}catch{}
slots=slots.slice(0,3);
try{activeSlot=Math.max(0,Math.min(2,Number(localStorage.getItem('receiverWindowQB_activeSlot'))||0))}catch{}
const escapeHTML=value=>String(value).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const $=id=>document.getElementById(id);
const canvas=$('game');
let renderer;try{renderer=new THREE.WebGLRenderer({canvas,antialias:true,powerPreference:'high-performance'})}catch{ $('startCard').querySelector('p').textContent='3D graphics could not start. Enable hardware acceleration or open this game in a WebGL-capable browser.';return;}
renderer.setPixelRatio(Math.min(devicePixelRatio||1,1.7));renderer.shadowMap.enabled=true;renderer.shadowMap.type=THREE.PCFSoftShadowMap;renderer.outputColorSpace=THREE.SRGBColorSpace;renderer.toneMapping=THREE.ACESFilmicToneMapping;renderer.toneMappingExposure=1.04;
const scene=new THREE.Scene();scene.background=new THREE.Color(0x7fb7d6);scene.fog=new THREE.Fog(0x7fb7d6,78,155);
const camera=new THREE.PerspectiveCamera(67,innerWidth/innerHeight,.08,220);camera.position.set(0,QB_EYE_HEIGHT,44);let yaw=0,pitch=-.08;
function applyCamera(){camera.rotation.order='YXZ';camera.rotation.y=yaw;camera.rotation.x=pitch;camera.rotation.z=0}applyCamera();
const ambient=new THREE.HemisphereLight(0xe8f6ff,0x31542a,2.15);scene.add(ambient);const sun=new THREE.DirectionalLight(0xffffff,2.2);sun.position.set(-35,55,25);sun.castShadow=true;sun.shadow.mapSize.set(1024,1024);sun.shadow.camera.left=-65;sun.shadow.camera.right=65;sun.shadow.camera.top=90;sun.shadow.camera.bottom=-25;scene.add(sun);

// Field — exactly 50 yards from midfield (z=40) to the goal line (z=-60).
const FIELD_START_Z=40,GOAL_LINE_Z=-60,ENDZONE_BACK_Z=-70,WORLD_PER_YARD=2;
const turf=new THREE.Mesh(new THREE.PlaneGeometry(54,130),new THREE.MeshStandardMaterial({color:0x24723c,roughness:.95}));turf.rotation.x=-Math.PI/2;turf.position.z=-5;turf.receiveShadow=true;scene.add(turf);
const endzone=new THREE.Mesh(new THREE.PlaneGeometry(54,10),new THREE.MeshStandardMaterial({color:0x163f7a,roughness:.9}));endzone.rotation.x=-Math.PI/2;endzone.position.set(0,.006,-65);scene.add(endzone);
const lineMat=new THREE.MeshBasicMaterial({color:0xffffff,transparent:true,opacity:.72});for(let z=FIELD_START_Z;z>=GOAL_LINE_Z;z-=10){const line=new THREE.Mesh(new THREE.PlaneGeometry(52,.12),lineMat);line.rotation.x=-Math.PI/2;line.position.set(0,.014,z);scene.add(line)}for(const x of[-26,26]){const s=new THREE.Mesh(new THREE.PlaneGeometry(.14,120),lineMat);s.rotation.x=-Math.PI/2;s.position.set(x,.014,-10);scene.add(s)}for(let z=35;z>=-55;z-=10){for(const x of[-9,9]){const h=new THREE.Mesh(new THREE.PlaneGeometry(.9,.09),lineMat);h.rotation.x=-Math.PI/2;h.position.set(x,.015,z);scene.add(h)}}
// Recess the back wall behind the tiers so spectators remain visible.
const standMat=new THREE.MeshStandardMaterial({color:0x36465b,roughness:1});
for(const side of [-1,1]){
  const stand=new THREE.Mesh(new THREE.BoxGeometry(4,8.1,112),standMat);
  stand.position.set(side*39,4,-10);scene.add(stand);
}
const apron=new THREE.Mesh(new THREE.PlaneGeometry(98,158),new THREE.MeshStandardMaterial({color:0x253749}));
apron.rotation.x=-Math.PI/2;apron.position.set(0,-.08,-10);scene.add(apron);
const losLine=new THREE.Mesh(new THREE.PlaneGeometry(52,.20),new THREE.MeshBasicMaterial({color:0x45b9ff,transparent:true,opacity:.92}));losLine.rotation.x=-Math.PI/2;losLine.position.y=.026;scene.add(losLine);
const gainLine=new THREE.Mesh(new THREE.PlaneGeometry(52,.20),new THREE.MeshBasicMaterial({color:0xffd34f,transparent:true,opacity:.96}));gainLine.rotation.x=-Math.PI/2;gainLine.position.y=.028;scene.add(gainLine);

// Materials and player models. Feet are separate visual/physical cues for plant direction.
const offenseMat=new THREE.MeshStandardMaterial({color:0xf2f4f7,roughness:.5}), offenseAccent=new THREE.MeshStandardMaterial({color:0x1767c7,roughness:.45}), defenseMat=new THREE.MeshStandardMaterial({color:0xa8162b,roughness:.5}), skinMat=new THREE.MeshStandardMaterial({color:0x80563d,roughness:.65}), blackMat=new THREE.MeshStandardMaterial({color:0x17191b,roughness:.72}), whiteMat=new THREE.MeshStandardMaterial({color:0xf4f4f4,roughness:.6}), ballMat=new THREE.MeshStandardMaterial({color:0x6c331d,roughness:.46}), laceMat=new THREE.MeshStandardMaterial({color:0xf3eee7,roughness:.5}), shadowMat=new THREE.MeshBasicMaterial({color:0x000000,transparent:true,opacity:.18,depthWrite:false});
const playerGeometryCache=new Map();
function playerGeometry(key,create){
  if(!playerGeometryCache.has(key)){const geometry=create();geometry.userData.sharedPlayer=true;playerGeometryCache.set(key,geometry);}
  return playerGeometryCache.get(key);
}
function makePlayer(offense=true,appearance=null){
  const look={...appearance,...normalizeAppearance(appearance,offense)},root=new THREE.Group();
  const jerseyMat=(offense?offenseMat:defenseMat).clone();jerseyMat.color.set(look.jerseyPrimary);
  const accentMat=(offense?offenseAccent:blackMat).clone();accentMat.color.set(look.jerseyAccent);
  const headMat=skinMat.clone();headMat.color.set(look.skinColor);
  const helmetMat=(offense?offenseAccent:whiteMat).clone();helmetMat.color.set(look.helmetColor);
  const cleatMat=blackMat.clone();cleatMat.color.set(look.cleatColor);
  // Cross sections in local Y, radius space. Keep the shoulder and hip anchors
  // fixed for the contact rig while shaping the pads, ribcage and belt line.
  function profile(key,rows,depth,segments=16){
    return playerGeometry(key,()=>new THREE.LatheGeometry(rows.map(([y,r])=>new THREE.Vector2(r,y)),segments).scale(1,1,depth));
  }
  const body=new THREE.Mesh(profile('body',[[-.37,0],[-.36,.25],[-.25,.27],[-.11,.30],[.02,.36],[.18,.41],[.30,.39],[.36,.31],[.39,.17],[.38,0]],.65),jerseyMat);
  body.position.y=1.24;body.castShadow=true;root.add(body);
  const collar=new THREE.Mesh(profile('collar',[[.34,.18],[.38,.21],[.40,.19],[.40,.13]],.89),accentMat);body.add(collar);
  const belt=new THREE.Mesh(profile('belt',[[-.33,.27],[-.26,.28]],.77),cleatMat);body.add(belt);
  const head=new THREE.Mesh(profile('head',[[-.38,.14],[-.20,.14],[-.17,.19],[-.04,.22],[.1,.21],[.2,0]],1.08),headMat);head.position.y=1.88;head.castShadow=true;root.add(head);
  helmetMat.roughness=.24;helmetMat.metalness=.13;
  const helmet=new THREE.Mesh(profile('helmet',[[-.078,.255],[-.058,.274],[.04,.27],[.12,.25],[.2,.19],[.25,.11],[.26,0]],1.08,20),helmetMat);helmet.position.y=2.01;helmet.castShadow=true;root.add(helmet);
  const stripe=new THREE.Mesh(playerGeometry('crown-stripe',()=>{
    const arc=[[-.302,.0],[-.291,.125],[-.215,.208],[-.114,.26],[0,.266],[.114,.26],[.215,.208],[.291,.125],[.302,.0]];
    const g=new THREE.PlaneGeometry(.067,1,1,arc.length-1),v=g.attributes.position;
    arc.forEach(([z,y],i)=>{for(const side of [0,1])v.setXYZ(i*2+side,side?.033:-.033,y,z);});
    g.computeVertexNormals();return g;
  }),accentMat);helmet.add(stripe);
  // Shared, low-poly jointed limbs; rendered capsules are also the contact shapes.
  const arms=[],forearms=[],hands=[],legs=[],shins=[],feet=[];
  function limb(radius,length,material){
    const part=new THREE.Mesh(playerGeometry(`limb-${radius}-${length}`,()=>new THREE.CapsuleGeometry(radius,length-2*radius,3,6)),material);
    part.userData.contactRadius=radius;part.userData.boneLength=length;part.castShadow=true;root.add(part);return part;
  }
  for(const side of [-1,1]){
    const shoulder=new THREE.Mesh(profile('shoulder',[[-.145,.13],[-.11,.175],[0,.194],[.08,.18],[.13,.135],[.15,0]],1.12,16),jerseyMat);
    shoulder.position.set(side*.382,.24,0);shoulder.rotation.z=-side*.20;body.add(shoulder);
    const cuff=new THREE.Mesh(profile('cuff',[[-.12,.177],[-.078,.189]],1.12,16),accentMat);shoulder.add(cuff);
    arms.push(limb(.085,.44,jerseyMat));forearms.push(limb(.075,.46,headMat));
    const hand=new THREE.Mesh(playerGeometry('hand',()=>new THREE.SphereGeometry(.105,12,8)),whiteMat);
    hand.position.set(side*.53,.86,.02);hand.userData.contactRadius=.105;hand.userData.boneLength=.21;
    hand.castShadow=true;root.add(hand);hands.push(hand);
    legs.push(limb(.155,.49,jerseyMat));shins.push(limb(.103,.48,accentMat));
    const foot=new THREE.Mesh(profile('foot',[[-.18,0],[-.16,.092],[-.05,.106],[.11,.108],[.19,.087],[.238,0]],.8,10),cleatMat);
    const sole=new THREE.Mesh(playerGeometry('sole',()=>new THREE.SphereGeometry(1,10,6).scale(.108,.225,.032)),accentMat);
    sole.position.set(0,.025,.067);foot.add(sole);
    foot.rotation.x=Math.PI/2;foot.position.set(side*.22,.12,.08);root.add(foot);feet.push(foot);
  }
  const hips=new THREE.Mesh(profile('hips',[[-.14,.18],[-.08,.315],[0,.32],[.07,.285],[.09,.25]],.68),jerseyMat);
  hips.position.y=.88;root.add(hips);
  const faceguard=new THREE.Mesh(playerGeometry('faceguard',()=>{
    const cage=new THREE.BufferGeometry(),vertices=[],indices=[];
    function bar(points){
      const path=new THREE.CatmullRomCurve3(points.map(p=>new THREE.Vector3(...p)));
      const tube=new THREE.TubeGeometry(path,points.length*2,.013,5,false),offset=vertices.length/3;
      for(const v of tube.attributes.position.array)vertices.push(v);
      for(const v of tube.index.array)indices.push(offset+v);
    }
    for(const y of [.004,-.08])bar([[-.253,y+.04,.08],[-.2,y,.274],[0,y,.335],[.2,y,.274],[.253,y+.04,.08]]);
    for(const s of [-1,1])bar([[s*.205,.08,.212],[s*.167,-.02,.305],[s*.143,-.116,.31]]);
    cage.setAttribute('position',new THREE.Float32BufferAttribute(vertices,3));cage.setIndex(indices);cage.computeVertexNormals();return cage;
  }),blackMat);
  faceguard.position.set(0,1.82,0);root.add(faceguard);
  R?.dress(root,look,{body,head,helmet,faceguard,hands,arms,forearms,legs,shins,hips});
  const visualRig=new THREE.Group();
  for(const part of [...root.children])visualRig.add(part);
  root.add(visualRig);root.userData.visualRig=visualRig;
  root.scale.set(look.scaleX*PLAYER_SCALE,look.scaleY*PLAYER_SCALE,look.scaleZ*PLAYER_SCALE);
  const shadow=new THREE.Mesh(playerGeometry('shadow',()=>new THREE.CircleGeometry(.5,14)),shadowMat);shadow.rotation.x=-Math.PI/2;shadow.position.y=.016;shadow.scale.set(Math.max(.86,look.scaleX*.98),1,Math.max(.86,look.scaleZ*.98));root.add(shadow);let trackRing=null;if(offense){trackRing=new THREE.Mesh(playerGeometry('ring',()=>new THREE.RingGeometry(.62,.82,24)),new THREE.MeshBasicMaterial({color:0x62ff9c,transparent:true,opacity:.82,side:THREE.DoubleSide,depthWrite:false}));trackRing.rotation.x=-Math.PI/2;trackRing.position.y=.025;trackRing.visible=false;root.add(trackRing)}root.userData.arms=arms;root.userData.forearms=forearms;root.userData.shins=shins;root.userData.hands=hands;root.userData.feet=feet;root.userData.legs=legs;root.userData.body=body;root.userData.trackRing=trackRing;root.userData.appearance=look;return root;
}
function makeBall(){
  const root=new THREE.Group(),spin=new THREE.Group();
  const g=new THREE.SphereGeometry(.19,28,18);g.scale(1,1,1.75);
  const m=new THREE.Mesh(g,ballMat);m.castShadow=true;spin.add(m);
  // The visible ellipsoid still matches the swept contact shape.
  const trim=new THREE.Group();spin.add(trim);
  for(const side of [-1,1]){
    const stripe=new THREE.Mesh(new THREE.TorusGeometry(.146,.011,6,28),laceMat);
    stripe.position.z=side*.217;trim.add(stripe);
  }
  const seam=new THREE.Mesh(new THREE.BoxGeometry(.017,.014,.245),laceMat);
  seam.position.y=.188;trim.add(seam);
  const stitch=new THREE.BoxGeometry(.072,.015,.012);
  for(let i=-3;i<=3;i++){
    const lace=new THREE.Mesh(stitch,laceMat);
    lace.position.set(0,.194-.0013*i*i,i*.034);trim.add(lace);
  }
  root.add(spin);root.visible=false;scene.add(root);
  root.userData.mesh=m;root.userData.spin=spin;return root;
}
const ball=makeBall();
const pocket=globalThis.QBPocket;
const firstPerson=pocket?.createView(camera,ball.userData.spin);
if(firstPerson)scene.add(camera);
const effects=pocket?.createEffects($('effectsBtn'));
let delivery=null,releaseAt=null;

function setupQuarterback(losZ){
  delivery=null;releaseAt=null;
  const profile=D?.unitPlayer(franchise,'QB')||{...franchise.team[0],id:'mode_QB',position:'QB',modelId:'qb_field_general'};
  const mesh=makePlayer(true,{...playerLook(profile),number:7});
  scene.add(mesh);
  if(!pocket){
    mesh.position.set(0,0,losZ+10.6);mesh.rotation.y=Math.PI;
    globalThis.QBGraphics?.attach?.(mesh,profile,{offense:modeConfig?.userOnOffense!==false,quality:qualityMode});
    fieldPersonnel.push({mesh});return;
  }
  // A common articulated rig works with either graphics setting and in role modes.
  mesh.scale.set(PLAYER_SCALE,PLAYER_SCALE*1.08,PLAYER_SCALE);
  const qb=pocket.createQuarterback(mesh,ball.userData.spin,bendJoint,poseBone);
  fieldPersonnel.push(qb);
  poseQuarterback();
}
function poseQuarterback(){
  const qb=fieldPersonnel[0];if(!qb?.pose)return;
  if(releaseAt==null){
    const auto=modeConfig?.autoQB;
    const relative=auto&&playState==='live'?modeRuntime.timeToRelease():-1;
    const held=auto?Math.max(0,.61+relative):charging?currentHeld():0;
    const pump=Math.sin(Math.PI*THREE.MathUtils.clamp((gameTime-pumpReadyAt+1100)/440,0,1));
    delivery={yaw:auto?0:yaw,origin:auto?modeRuntime.passOrigin():pocket.releasePoint(camera),held,relative,pump:pumpReadyAt?pump:0};
  }else{
    if(delivery.relative>.83)return;
    delivery={...delivery,relative:(gameTime-releaseAt)/1000};
  }
  qb.pose(delivery);
}
function releaseQuarterback(origin,held){
  releaseAt=gameTime;
  const qb=fieldPersonnel[0];if(!qb?.pose)return;
  delivery={yaw:modeConfig?.autoQB?0:yaw,origin:origin.clone(),held,relative:0,pump:0};
  qb.completeFilm(replayFrames,gameTime/1000);
  qb.pose(delivery);captureReplay(true);effects?.play('release');
}
function renderPocket(){
  skyDome?.follow(camera);
  if(!firstPerson)return;
  const external=replay?replay.angle!=='qb':!!modeConfig?.autoQB;
  if(external)camera.layers.enable(1);else camera.layers.disable(1);
  const visible=!external&&!replay&&!menuOpen&&!!delivery&&(playState==='live'||playState==='thrown');
  firstPerson.update(visible,delivery?.held,delivery?.relative,delivery?.pump,fieldPersonnel[0]?.mesh.userData.appearance);
}

// Pre-snap route art stays on the field until the snap.
const routeVisuals=new THREE.Group();scene.add(routeVisuals);const routeColors=[0x62d9ff,0xffd166,0x7cffae,0xff82c6,0xc7a4ff,0xffa56b];
function clearRouteVisuals(){while(routeVisuals.children.length){const o=routeVisuals.children[0];o.geometry?.dispose();o.material?.dispose();routeVisuals.remove(o)}}
function drawRouteVisuals(){
  clearRouteVisuals();
  const read=audibleReceiverIndex??F.primary(plays[selectedPlay]);
  receivers.forEach((r,i)=>{
    const motion=V.motions(plays[selectedPlay],formationMotion).find(m=>m.slot===i),end=motion?V.motionSample(motion,r.start,1):null;
    const path=end?pathFor(r.route,new THREE.Vector3(end.x,0,end.z)):r.path;
    const pts=routeShape(path).samples,color=routeColors[i%routeColors.length],primary=i===read;
    // A turf ribbon stays visible at QB height. One mesh per route includes its arrowhead.
    const vertices=[],width=primary?.17:.10,height=.063+i*.002;
    const triangle=(a,b,c)=>vertices.push(a.x,height,a.z,b.x,height,b.z,c.x,height,c.z);
    let left,right;
    for(let j=0;j<pts.length&&pts.length>1;j++){
      const p=pts[j],dir=pts[Math.min(j+1,pts.length-1)].clone().sub(pts[Math.max(0,j-1)]).normalize();
      const side=new THREE.Vector3(-dir.z,0,dir.x),a=p.clone().addScaledVector(side,width),b=p.clone().addScaledVector(side,-width);
      if(j){triangle(left,right,a);triangle(a,right,b);}
      left=a;right=b;
      if(j===pts.length-1){
        const base=p.clone().addScaledVector(dir,-.95);
        triangle(base.clone().addScaledVector(side,.49),base.addScaledVector(side,-.49),p);
      }
    }
    if(vertices.length){
      const geo=new THREE.BufferGeometry();
      geo.setAttribute('position',new THREE.Float32BufferAttribute(vertices,3));
      routeVisuals.add(new THREE.Mesh(geo,new THREE.MeshBasicMaterial({color,transparent:true,opacity:primary?.96:.68,side:THREE.DoubleSide,depthWrite:false})));
    }
    if(motion){const points=V.motionPath(motion,r.start).map(p=>new THREE.Vector3(p.x,.06,p.z)),line=new THREE.Line(new THREE.BufferGeometry().setFromPoints(points),new THREE.LineDashedMaterial({color:0xffffff,transparent:true,opacity:.75,dashSize:.65,gapSize:.45}));line.computeLineDistances();routeVisuals.add(line);}
  });routeVisuals.visible=true;
}

// Green trajectory preview.
const arcMat=new THREE.LineBasicMaterial({color:0x62ff9c,transparent:true,opacity:.9});const arcGeo=new THREE.BufferGeometry();const arcPositions=new Float32Array(64*3);arcGeo.setAttribute('position',new THREE.BufferAttribute(arcPositions,3).setUsage(THREE.DynamicDrawUsage));const arcLine=new THREE.Line(arcGeo,arcMat);arcLine.visible=false;scene.add(arcLine);
const landRing=new THREE.Mesh(new THREE.RingGeometry(.45,.66,28),new THREE.MeshBasicMaterial({color:0x62ff9c,transparent:true,opacity:.8,side:THREE.DoubleSide}));landRing.rotation.x=-Math.PI/2;landRing.visible=false;scene.add(landRing);
const academyTarget=new THREE.Mesh(new THREE.SphereGeometry(.42,16,10),new THREE.MeshBasicMaterial({color:0xffd45c,wireframe:true,transparent:true,opacity:.8}));academyTarget.visible=false;scene.add(academyTarget);

const routeOptions=[
  {name:'Go',key:'G'},{name:'Slant',key:'S'},{name:'Out',key:'O'},{name:'Post',key:'P'},{name:'Corner',key:'C'},
  {name:'Drag',key:'D'},{name:'Dig',key:'I'},{name:'Comeback',key:'B'},{name:'Flat',key:'F'},{name:'Wheel',key:'W'},{name:'Fade',key:'A'},{name:'Curl',key:'U'},{name:'Double Move',key:'M'},{name:'Stick',key:'T'},{name:'Bubble',key:'E'},{name:'Tunnel',key:'N'},{name:'Lead',key:'L'},{name:'Whip',key:'V'},{name:'Pivot',key:'J'},{name:'Choice',key:'R'},{name:'Seam Read',key:'Q'},{name:'Screen Choice',key:'K'}
];
const routePool=routeOptions.map(r=>r.name);
const routeByKey=Object.fromEntries(routeOptions.map(r=>[r.key,r.name]));
const receiverByKey={X:0,H:1,Y:2,Z:3};
const plays=[
  {name:'Four Verticals',routes:['Go','Go','Go','Go']},
  {name:'Mesh',routes:['Drag','Post','Corner','Drag']},
  {name:'Levels',routes:['Dig','Drag','Dig','Go']},
  {name:'Smash',routes:['Curl','Corner','Corner','Curl']},
  {name:'Dagger',routes:['Double Move','Dig','Post','Go']},
  {name:'Drive',routes:['Dig','Drag','Post','Out']},
  {name:'Crossfire',routes:['Post','Slant','Slant','Corner']},
  {name:'Sideline',routes:['Fade','Wheel','Wheel','Fade']}
];
plays.push(...V.concepts);
let selectedPlay=0,playCategory='Suggested',pumpReadyAt=0,formationMotion=null,motionDuration=2200;
plays.slice(0,8).forEach((p,i)=>p.category=[0,4,7].includes(i)?'Deep Shots':'Intermediate');
const defenses=[
  {id:'off',name:'OFF MAN',desc:'Cushion at the snap; attack the space before corners close.',corner:'off',safety:'patient'},
  {id:'underzone',name:'UNDERNEATH ZONE',desc:'Corners guard short lanes and pass crossing receivers between zones.',corner:'zone',safety:'patient'},
  {id:'deep',name:'DEEP ZONE',desc:'Deep landmarks protect vertical throws; underneath space is available.',corner:'deepzone',safety:'patient'},
  {id:'bracket',name:'SAFETY HELP',desc:'A safety shades the featured receiver while corners play man.',corner:'off',safety:'bracket'},
  {id:'disguise',name:'ROTATING ZONE',desc:'A two-high shell rotates gradually after the snap.',corner:'zone',safety:'rotate'},
  {id:'press',name:'PRESS MAN',desc:'Corners crowd releases. One wrong hip turn can open a sharp cut.',corner:'press',safety:'single'},
  {id:'twohigh',name:'TWO-HIGH PATIENT',desc:'Safeties stay square and protect depth until the ball declares itself.',corner:'under',safety:'patient'},
  {id:'robber',name:'ROBBER',desc:'A middle safety reads your eyes while corners trail routes.',corner:'trail',safety:'robber'},
  {id:'match',name:'MATCH ZONE',desc:'DBs pattern-match only after routes enter their vision and leverage.',corner:'match',safety:'match'},
  {id:'pressure',name:'PRESSURE MAN',desc:'Aggressive man coverage with a fast single-high safety hunting deep throws.',corner:'allout',safety:'aggressive'}
];
const baseOpponents=[
  {name:'Rookie Secondary',skill:0.00,schemes:['twohigh']},
  {name:'Saturday Ballhawks',skill:.13,schemes:['twohigh','press']},
  {name:'Red Zone Raiders',skill:.25,schemes:['press','twohigh','robber']},
  {name:'Route Jumpers',skill:.38,schemes:['press','robber','match']},
  {name:'Coverage Lab',skill:.50,schemes:['twohigh','robber','match']},
  {name:'No-Fly Unit',skill:.64,schemes:['press','match','pressure']},
  {name:'All-Pro DBs',skill:.80,schemes:['robber','match','pressure']},
  {name:'Championship Defense',skill:.92,schemes:['press','twohigh','robber','match','pressure']}
];
const endlessAdjectives=['Iron','Night','Storm','Prime','Viper','Titan','Phantom','Cobalt','Crimson','Onyx','Apex','Metro','Crown','Blitz','Steel','Summit','Arctic','Solar','Copper','Royal','Wild','Silver','Golden','Scarlet','Coastal','Granite','Midnight','Thunder','Emerald','Frost','Desert','Obsidian'];
const endlessNouns=['Ballhawks','Shadows','Sentinels','Lockdown','Wardens','Jackals','Falcons','Guard','Hunters','Legion','Cyclones','Reapers','Stalkers','Titans','Rangers','Dragons'];
function opponentForRound(round){
  if(round<=baseOpponents.length)return baseOpponents[round-1];
  const i=round-baseOpponents.length-1,count=endlessAdjectives.length*endlessNouns.length,season=Math.floor(i/count),name=`${endlessAdjectives[i%endlessAdjectives.length]} ${endlessNouns[Math.floor(i/endlessAdjectives.length)%endlessNouns.length]}${season?' · League '+(season+1):''}`;
  const skill=Math.min(.98,.86+(round-baseOpponents.length)*.012);
  const schemeSets=[['press','robber','match'],['twohigh','match','pressure'],['press','twohigh','pressure'],['robber','match','pressure'],['press','twohigh','robber','match','pressure']];
  return{name,skill,schemes:schemeSets[i%schemeSets.length]};
}
const SAVE_KEY='receiverWindowQB_franchise_v1';
const skinTones=[{name:'Deep',color:'#4d2f22'},{name:'Rich',color:'#6a432d'},{name:'Warm Brown',color:'#87583e'},{name:'Golden Brown',color:'#a36d4b'},{name:'Tan',color:'#c28a66'},{name:'Light',color:'#deb394'}];
const cleatThemes=[{name:'Black',color:'#181b20'},{name:'White',color:'#f1f4f7'},{name:'Lime',color:'#b4ff4b'},{name:'Gold',color:'#ffc547'},{name:'Red',color:'#df5d5d'},{name:'Ice',color:'#6de5ff'}];
const sizeProfiles=[{name:'Compact',sx:.93,sy:.95,sz:.93},{name:'Balanced',sx:1,sy:1,sz:1},{name:'Tall',sx:.96,sy:1.08,sz:.96},{name:'Big',sx:1.08,sy:1.03,sz:1.06},{name:'Lean',sx:.90,sy:1.05,sz:.90}];
const offenseBlueThemes=[{name:'Royal Blue',primary:'#1759cf',accent:'#f5fbff',helmet:'#0f3f97'},{name:'Navy Ice',primary:'#173b83',accent:'#6ad8ff',helmet:'#eef7ff'},{name:'Powder Blue',primary:'#4b8fdd',accent:'#f6fbff',helmet:'#1f58a8'},{name:'Midnight Blue',primary:'#142a60',accent:'#9ae7ff',helmet:'#eef4ff'},{name:'Electric Blue',primary:'#1d79de',accent:'#dff7ff',helmet:'#0f4e94'}];
const opponentUniformThemes=[{name:'Crimson Gold',primary:'#a71f31',accent:'#f1c76a',helmet:'#231316'},{name:'Emerald Black',primary:'#12724e',accent:'#d7ffe7',helmet:'#101716'},{name:'Purple Storm',primary:'#5d39a4',accent:'#d1c7ff',helmet:'#181520'},{name:'Orange Night',primary:'#cf6b14',accent:'#fff0cf',helmet:'#20140c'},{name:'Steel Red',primary:'#6f7d92',accent:'#f35f67',helmet:'#1c232a'},{name:'Onyx Teal',primary:'#21252e',accent:'#4be2d5',helmet:'#0b0e12'},{name:'Sunset Maroon',primary:'#7e2136',accent:'#ff9966',helmet:'#2a1217'},{name:'Volt Green',primary:'#315f22',accent:'#c9ff58',helmet:'#141910'}];
function choice(arr){return arr[randInt(0,arr.length-1)]}
function buildReceiverAppearance(){const skin=choice(skinTones),cleat=choice(cleatThemes),size=choice(sizeProfiles),jersey=choice(offenseBlueThemes);return{skinColor:skin.color,skinName:skin.name,cleatColor:cleat.color,cleatName:cleat.name,sizeName:size.name,scaleX:size.sx,scaleY:size.sy,scaleZ:size.sz,jerseyPrimary:jersey.primary,jerseyAccent:jersey.accent,helmetColor:jersey.helmet,jerseyName:jersey.name}}
function opponentUniformForRound(round){const u=F.opponent(round);return {...u,accent:u.secondary,helmet:u.helmet,name:opponentForRound(round).name};}
function buildDefenderAppearance(round){const skin=choice(skinTones),cleat=choice(cleatThemes),size=choice(sizeProfiles),jersey=opponentUniformForRound(round);return{skinColor:skin.color,skinName:skin.name,cleatColor:jersey.shoes,cleatName:'Team',sizeName:size.name,scaleX:size.sx,scaleY:size.sy,scaleZ:size.sz,jerseyPrimary:jersey.primary,jerseyAccent:jersey.secondary,helmetColor:jersey.helmet,jerseyName:jersey.name,pantsColor:jersey.pants,sockColor:jersey.socks,numberColor:jersey.number,accentColor:jersey.accent,secondaryColor:jersey.secondary,logo:jersey.logo,number:20+(defenders.length||0),identityId:'defender-'+round+'-'+defenders.length}}
function normalizeAppearance(a,offense=true){if(!a||typeof a!=='object')return offense?buildReceiverAppearance():buildDefenderAppearance(1);const color=v=>typeof v==='string'&&/^#[0-9a-f]{6}$/i.test(v)?v:null; a={...a}; for(const k of ['skinColor','cleatColor','jerseyPrimary','jerseyAccent','helmetColor'])a[k]=color(a[k]);for(const k of ['skinName','cleatName','sizeName','jerseyName'])a[k]=escapeHTML(String(a[k]||'').slice(0,30));return{skinColor:a.skinColor||choice(skinTones).color,skinName:a.skinName||'Balanced',cleatColor:a.cleatColor||choice(cleatThemes).color,cleatName:a.cleatName||'Black',sizeName:a.sizeName||'Balanced',scaleX:Number.isFinite(Number(a.scaleX))?THREE.MathUtils.clamp(Number(a.scaleX),.85,1.16):1,scaleY:Number.isFinite(Number(a.scaleY))?THREE.MathUtils.clamp(Number(a.scaleY),.85,1.16):1,scaleZ:Number.isFinite(Number(a.scaleZ))?THREE.MathUtils.clamp(Number(a.scaleZ),.85,1.16):1,jerseyPrimary:a.jerseyPrimary||((offense?choice(offenseBlueThemes):choice(opponentUniformThemes)).primary),jerseyAccent:a.jerseyAccent||((offense?choice(offenseBlueThemes):choice(opponentUniformThemes)).accent),helmetColor:a.helmetColor||((offense?choice(offenseBlueThemes):choice(opponentUniformThemes)).helmet),jerseyName:a.jerseyName||(offense?'Blue Kit':'Road Kit')}}
const firstNames=['Jalen','Marcus','Darius','Tyrell','Devin','Malik','Tre','Andre','Jordan','Cameron','Nico','Xavier','Bryce','Kendrick','Zay','Keon','Jaylen','Trey','Calvin','Miles','Roman','Isaiah','Chris','Avery','Quentin','Darnell','Rashad','Elijah','Micah','Troy','Marvin','Donovan','Cedric','Terrance','Demarcus','Lance','Cole','Khalil','Tavian','Amari','Jaxon','Noah','Corey','Brandon','Desmond','Sterling','Jamal','Dante','Marlon','Reggie'];
const lastNames=['Banks','Mercer','Coleman','Vaughn','Price','Holloway','Sims','Maddox','Bennett','Cross','Hayes','Rowe','McCall','Jefferson','Foster','Reed','Brooks','Knight','Wells','Parker','Grant','Ellis','Rhodes','Pierce','Hampton','Carter','Bishop','Stone','Fleming','Moss','Rivers','Daniels','Turner','Cobb','Murray','Fields','Dawson','Wallace','Sharp','Harris','Monroe','Burke','Gaines','Lewis','Watkins','Dean','Riley','Owens','Ford','Marshall'];
const archetypes=[
  {name:'Blocking',b:{speed:61,cutting:72,turning:68,evasion:55,catching:68,strength:93}},
  {name:'Burner',b:{speed:86,cutting:64,turning:58,evasion:66,catching:61,strength:46}},
  {name:'Route Tech',b:{speed:67,cutting:86,turning:84,evasion:67,catching:72,strength:54}},
  {name:'Possession',b:{speed:58,cutting:70,turning:74,evasion:62,catching:89,strength:86}},
  {name:'Open-Field',b:{speed:75,cutting:76,turning:78,evasion:88,catching:61,strength:55}},
  {name:'Balanced',b:{speed:73,cutting:73,turning:73,evasion:73,catching:73,strength:72}},
  {name:'Comeback Artist',b:{speed:63,cutting:72,turning:91,evasion:64,catching:78,strength:63}},
  {name:'Raw Athlete',b:{speed:88,cutting:54,turning:55,evasion:79,catching:50,strength:82}},
  {name:'Sure Hands',b:{speed:64,cutting:65,turning:68,evasion:58,catching:94,strength:69}},
  {name:'Power Slot',b:{speed:62,cutting:66,turning:69,evasion:58,catching:83,strength:94}}
];
function randInt(a,b){return Math.floor(a+Math.random()*(b-a+1))}
function clampRating(v){return P.rating(v)}
function playerOverall(p){return Math.round(P.stats.reduce((n,k)=>n+(p[k]||50),0)/P.stats.length)}
function newReceiver(market=false){
  const a=archetypes[randInt(0,archetypes.length-1)],j=market?15:13,p={id:`wr_${Date.now().toString(36)}_${Math.random().toString(36).slice(2,8)}`,name:`${firstNames[randInt(0,firstNames.length-1)]} ${lastNames[randInt(0,lastNames.length-1)]}`,archetype:a.name,trainings:0};
  for(const k of ['speed','cutting','turning','evasion','catching','strength'])p[k]=clampRating(a.b[k]+randInt(-j,j));
  p.appearance=buildReceiverAppearance();p.chemistry={xp:0,concepts:Object.create(null)};P.migratePlayer(p);
  const buildStrength={Big:7,Tall:2,Balanced:0,Compact:-3,Lean:-4}[p.appearance.sizeName]||0;p.strength=clampRating(p.strength+buildStrength);
  if(market)return P.recruit(p);
  p.price=Math.max(140,Math.round((145+Math.max(0,playerOverall(p)-48)*12+randInt(-35,55))/10)*10);return p;
}
function freshMarket(){return Array.from({length:5},()=>newReceiver(true))}
function defaultFranchise(){return{cash:250,round:1,wins:0,team:Array.from({length:4},()=>newReceiver(false)),market:freshMarket()}}
function fallbackReceiverStrength(p){const arch=archetypes.find(a=>a.name===p?.archetype),sizeBonus={Big:7,Tall:2,Balanced:0,Compact:-3,Lean:-4}[p?.appearance?.sizeName]||0,catchInfluence=((Number(p?.catching)||50)-50)*.08;return clampRating((arch?.b?.strength||65)+sizeBonus+catchInfluence)}
function normalizeReceiver(p){if(!p||typeof p!=='object')return newReceiver(false);for(const k of ['speed','cutting','turning','evasion','catching'])p[k]=clampRating(Number(p[k])||50);p.strength=Number.isFinite(Number(p.strength))?clampRating(Number(p.strength)):fallbackReceiverStrength(p);p.trainings=Math.max(0,Number(p.trainings)||0);p.name=String(p.name||'').slice(0,80)||`${firstNames[randInt(0,firstNames.length-1)]} ${lastNames[randInt(0,lastNames.length-1)]}`;p.archetype=String(p.archetype||'Prospect').slice(0,40);p.id=p.id||`wr_${Date.now().toString(36)}_${Math.random().toString(36).slice(2,8)}`;p.price=Math.max(100,Number(p.price)||200);p.appearance=normalizeAppearance(p.appearance,true);P.migratePlayer(p);return p}
let localSaveAvailable=true;
// Reprice saved listings without rerolling recruits or raising legacy bargain prices.
function normalizeMarketReceiver(p){p=normalizeReceiver(p);p.price=Math.min(p.price,P.signingPrice(playerOverall(p)));return p}
function loadFranchise(){try{const raw=localStorage.getItem(SAVE_KEY);if(!raw)return defaultFranchise();const f=JSON.parse(raw);f.cash=Math.max(0,Number(f.cash)||0);f.round=Math.max(1,Number(f.round)||1);f.wins=Math.max(0,Number(f.wins)||0);f.team=(Array.isArray(f.team)?f.team:[]).slice(0,4).map(normalizeReceiver);while(f.team.length<4)f.team.push(newReceiver(false));f.market=(Array.isArray(f.market)?f.market:[]).slice(0,D?D.LIMITS.market:5).map(normalizeMarketReceiver);while(f.market.length<5)f.market.push(newReceiver(true));return f}catch(err){localSaveAvailable=false;return defaultFranchise()}}
let franchise;
try{franchise=slots[activeSlot]?P.validateSave(slots[activeSlot].data):loadFranchise()}catch{franchise=loadFranchise()}
P.normalizeCompetition(franchise);F.normalize(franchise);D?.normalize(franchise);
franchise.team.forEach(normalizeReceiver);franchise.market.forEach(normalizeMarketReceiver);
function saveFranchise(){
  const stamp=Date.now();franchise.updatedAt=stamp;
  slots[activeSlot]={name:slots[activeSlot]?.name||`Franchise ${activeSlot+1}`,updatedAt:stamp,data:JSON.parse(JSON.stringify(franchise))};
  try{localStorage.setItem(SLOT_KEY,JSON.stringify(slots));localStorage.setItem('receiverWindowQB_activeSlot',String(activeSlot));localSaveAvailable=true}catch{localSaveAvailable=false}
  updateSavePill();renderMenu();
}
function updateSavePill(){const el=$('savePill');if(el){el.textContent=localSaveAvailable?'LOCAL SAVE ✓':'LOCAL SAVE FAILED';el.style.color=localSaveAvailable?'#bdf8d2':'#ff8c91'}}
franchise.scouting=V.cleanHistory(franchise.scouting);
let currentDefense=defenses[0],currentOpponentUniform=opponentUniformForRound(activeRound()),receivers=[],defenders=[];
let tournamentStage=franchise.round-1,seriesOffense=0,seriesDefense=0,playNumber=1,score=0,catches=0,drops=0,ints=0,playState='dead';
let browsedOpponent=1;
function activeRound(){return P.matchRound(franchise)}
let selectedRosterIndex=0,managerLocked=false,audibleReceiverIndex=null;
let ballVel=new THREE.Vector3(),ballPrev=new THREE.Vector3(),ballLive=false,throwTime=0,spiralQuality=1,duckPhase=0,lastTime=performance.now(),snapTime=0,nextCount=0,charging=false,chargeStart=0,chargePower=0,messageTimer=0,resultFlashTimer=0;
let throwClock=8,loftBias=0,keyLoft=false,keyBullet=false;
const predictedLanding=new THREE.Vector3();let predictedFlightTime=0;
let ballSpotYards=0,down=1,lineToGainYards=25,snapSpotYards=0,ballCarrier=null,tackler=null,tackleTimer=0,tackleSpotYards=0;
function worldZForYards(yards){return FIELD_START_Z-THREE.MathUtils.clamp(yards,0,50)*WORLD_PER_YARD}
function yardsForWorldZ(z){return THREE.MathUtils.clamp((FIELD_START_Z-z)/WORLD_PER_YARD,0,50)}
function downLabel(){return down===1?'1st':down===2?'2nd':down===3?'3rd':'4th'}

function playerLook(p){if(D)D.refreshPhysical(p,franchise.development?.heightMode);const dimensions=D?.physique(p),shape=dimensions?{x:dimensions.scaleX,y:dimensions.scaleY,z:dimensions.scaleZ}:V.physique(p),id=franchise.identity,u=id[id.active],index=franchise.team.indexOf(p);return {...p.appearance,scaleX:shape.x,scaleY:shape.y,scaleZ:shape.z,sizeName:p.size>=75?'Powerful':p.size<45?'Compact':'Balanced',jerseyPrimary:u.jersey,jerseyAccent:u.secondary,helmetColor:u.helmet,cleatColor:u.shoes,pantsColor:u.pants,sockColor:u.socks,numberColor:u.number,accentColor:u.accent,secondaryColor:u.secondary,logo:id.logo,number:index>=0?11+index*7:10+F.hash(p.id)%80,identityId:p.id,strength:Math.min(140,p.strength)};}

function playerTier(p){const n=playerOverall(p);return n>=97?'generational':n>=90?'elite':n>=80?'star':'prospect';}
function statLabel(k){return({speed:'SPD',cutting:'CUT',turning:'TRN',evasion:'EVA',catching:'CAT',strength:'STR',athleticism:'ATH',size:'SIZE',tricks:'TRICK'})[k]}
function previewFigureHTML(a){return globalThis.QBFranchiseUI?QBFranchiseUI.uniformSVG({name:'Receiver',logo:a.logo||'🏈'},{helmet:a.helmetColor,jersey:a.jerseyPrimary,secondary:a.jerseyAccent,pants:a.pantsColor||a.jerseyPrimary,socks:a.sockColor||a.jerseyAccent,shoes:a.cleatColor,number:a.numberColor||'#ffffff',accent:a.accentColor||a.jerseyAccent},a.number||11):'';}

function lookSummary(p){const a=playerLook(p),physical=D?.physicalProfile(p);const inches=Math.round(physical?physical.heightM/.0254:69+(a.scaleY-.9)*35);return `${Math.floor(inches/12)}′${inches%12}″${physical?' · '+Math.round(physical.weightKg)+' kg':''} · ${a.sizeName} build · IQ ${F.awareness(p)} · Chemistry ${F.chemistryLevel(p)}`}
function swatchLineHTML(a){return `<div class="swatchLine"><span class="swatchGroup"><span class="swatch" style="background:${a.jerseyPrimary}"></span>Jersey</span><span class="swatchGroup"><span class="swatch" style="background:${a.jerseyAccent}"></span>Accent</span><span class="swatchGroup"><span class="swatch" style="background:${a.helmetColor}"></span>Helmet</span><span class="swatchGroup"><span class="swatch" style="background:${a.cleatColor}"></span>Cleats</span></div>`}
function trainingCost(p){return 90+p.trainings*55}
function rosterCardHTML(p,i){const cost=trainingCost(p),max=p.trainings>=5,a=playerLook(p);return `<div data-tier="${playerTier(p)}" class="playerCard ${i===selectedRosterIndex?'selected':''}" data-roster="${i}" tabindex="0" role="button" aria-label="Select ${escapeHTML(p.name)} as replacement slot"><div class="playerHeader">${previewFigureHTML(a)}<div class="playerIdentity"><div class="playerName">${['X','H','Y','Z'][i]} · ${escapeHTML(p.name)}</div><div class="playerSub">${escapeHTML(V.playstyle(p))}${V.signature(p)?' · '+V.signature(p):''} · OVR ${playerOverall(p)} · ${Object.values(p.trainingByStat).reduce((a,b)=>a+b,0)} sessions</div><div class="lookLine">${lookSummary(p)}</div><div class="traitBadges">${studio?.traits(p)||''}</div></div></div><div class="statRow"><span>Speed</span><b>${p.speed}</b><span>Cutting</span><b>${p.cutting}</b><span>Turning</span><b>${p.turning}</b><span>Evasion</span><b>${p.evasion}</b><span>Catch</span><b>${p.catching}</b><span>Strength</span><b>${p.strength}</b><span>Athleticism</span><b>${p.athleticism}</b><span>Size</span><b>${p.size}</b><span>Tricks</span><b>${p.tricks}</b></div><button data-player-stats="${escapeHTML(p.id)}" class="ghost">CAREER & CHEMISTRY</button><div class="trainGrid">${P.stats.map(k=>`<button data-train-slot="${i}" data-stat="${k}" ${p.trainingByStat[k]>=5?'disabled':''} title="$${90+p.trainingByStat[k]*55} · ${p.trainingByStat[k]}/5 sessions">+ ${statLabel(k)}</button>`).join('')}</div><div class="costLine">Training $90–310 per attribute · 5 sessions each · Prestige ${p.prestige||0}</div><button data-prestige="${i}" ${P.stats.some(k=>p.trainingByStat[k]>=5)?'':'disabled'}>PRESTIGE · ${P.prestigeCost(p).toLocaleString()}</button><div class="costLine">Keep ratings. Renew five sessions per attribute. Next prestige costs more.</div></div>`}
function marketCardHTML(p,i){const a=playerLook(p);return `<div data-tier="${playerTier(p)}" class="playerCard"><div class="playerHeader">${previewFigureHTML(a)}<div class="playerIdentity"><div class="playerName">${escapeHTML(p.name)}</div><div class="playerSub">${escapeHTML(V.playstyle(p))}${V.signature(p)?' · '+V.signature(p):''} · OVR ${playerOverall(p)}</div><div class="lookLine">${lookSummary(p)}</div>${swatchLineHTML(a)}</div></div><div class="statRow"><span>Speed</span><b>${p.speed}</b><span>Cutting</span><b>${p.cutting}</b><span>Turning</span><b>${p.turning}</b><span>Evasion</span><b>${p.evasion}</b><span>Catch</span><b>${p.catching}</b><span>Strength</span><b>${p.strength}</b><span>Athleticism</span><b>${p.athleticism}</b><span>Size</span><b>${p.size}</b><span>Tricks</span><b>${p.tricks}</b></div><div class="costLine">${escapeHTML(p.rarity||'Prospect')} · Signing cost: ${p.price}</div><button class="signBtn" data-sign="${i}">SIGN · REPLACE ${['X','H','Y','Z'][selectedRosterIndex]}</button></div>`}
function renderManager(){renderOpponentBrowser();$('cashPill').textContent=`$${franchise.cash}`;$('roundPill').textContent=`Round ${franchise.round} · ${franchise.wins} wins`;$('rosterGrid').innerHTML=franchise.team.map(rosterCardHTML).join('');$('marketGrid').innerHTML=franchise.market.map(marketCardHTML).join('');$('managerStatus').dataset.uniform=`Next opponent uniform: ${opponentUniformForRound(activeRound()).name}`;updateSavePill();document.querySelectorAll('[data-player-stats]').forEach(btn=>btn.onclick=e=>{e.stopPropagation();studio?.player(btn.dataset.playerStats);});document.querySelectorAll('[data-roster]').forEach(el=>el.addEventListener('click',()=>{selectedRosterIndex=Number(el.dataset.roster);renderManager()}));document.querySelectorAll('[data-train-slot]').forEach(btn=>btn.addEventListener('click',e=>{e.stopPropagation();trainReceiver(Number(btn.dataset.trainSlot),btn.dataset.stat)}));document.querySelectorAll('[data-prestige]').forEach(btn=>btn.addEventListener('click',e=>{e.stopPropagation();prestigeReceiver(Number(btn.dataset.prestige))}));document.querySelectorAll('[data-sign]').forEach(btn=>btn.addEventListener('click',()=>signReceiver(Number(btn.dataset.sign))))}
function prestigeReceiver(slot){const p=franchise.team[slot];if(!p)return;const result=P.prestige(p,franchise.cash);if(!result.ok){$('managerStatus').textContent=result.reason;return}franchise.cash=result.cash;$('managerStatus').textContent=`${p.name} prestiged! Five sessions per attribute renewed; ratings retained.`;saveFranchise();renderManager()}
function trainReceiver(slot,stat){const p=franchise.team[slot];if(!p)return;const result=P.train(p,stat,franchise.cash,randInt(4,8));if(!result.ok){$('managerStatus').textContent=result.reason;return}franchise.cash=result.cash;$('managerStatus').textContent=`${p.name}: ${statLabel(stat)} +${result.gain}.`;saveFranchise();renderManager()}
function signReceiver(index){const p=franchise.market[index];if(!p)return;if(D){const result=D.sign(franchise,p.id,{starterSlot:selectedRosterIndex,betweenDrives:canManageDevelopment()});$('managerStatus').textContent=result.ok?'Signed '+p.name+'. The replaced athlete moves to bench depth.':result.reason;saveFranchise();renderManager();return;}if(franchise.cash<p.price){$('managerStatus').textContent=`You need $${p.price-franchise.cash} more to sign ${escapeHTML(p.name)}.`;return}const old=franchise.team[selectedRosterIndex];franchise.cash-=p.price;franchise.team[selectedRosterIndex]=p;franchise.market[index]=newReceiver(true);$('managerStatus').textContent=`Signed ${escapeHTML(p.name)} to ${['X','H','Y','Z'][selectedRosterIndex]}, replacing ${old.name}.`;saveFranchise();renderManager()}
function openManager(status='Manage your four starters before the next matchup.',locked=false){managerLocked=locked;browsedOpponent=activeRound();playState=locked?'manager':playState;document.exitPointerLock?.();$('managerStatus').textContent=status;$('managerLayer').style.display='flex';$('continueBtn').textContent=locked?'CONTINUE TO NEXT MATCHUP':'RETURN TO FIELD';renderManager()}
function closeManager(){$('cloudOffer').hidden=true;if(managerLocked){managerLocked=false;playState='dead';$('managerLayer').style.display='none';resetDrive();setupPlay(true)}else {$('managerLayer').style.display='none';if(!menuOpen)setupPlay(false)}}
function canSelectOpponent(){return !transition&&!replay&&!cloudBusy&&!saveOpen&&(managerLocked||(!franchise.matchInProgress&&seriesOffense===0&&seriesDefense===0&&down===1&&ballSpotYards===0));}
function renderOpponentBrowser(){
  browsedOpponent=THREE.MathUtils.clamp(browsedOpponent,1,franchise.round);
  const round=browsedOpponent,opp=opponentForRound(round),record=franchise.opponentResults[round],beaten=round<franchise.round;
  const wins=record?.wins??(beaten?1:0),losses=record?.losses||0;
  studio?.manager(round);
  $('opponentName').textContent=`${F.opponent(round).logo} ${round}. ${opp.name}`;
  $('opponentRecord').textContent=`${beaten?'DEFEATED':franchise.matchInProgress&&round===activeRound()?'IN PROGRESS':'CAMPAIGN OPPONENT'} · ${wins}W / ${losses}L · ${V.identity(round).name}`;
  const reward=P.payout(true,round,3),cash=beaten?Math.floor(reward/5):reward;
  $('opponentPrize').textContent=`Win prize: $${cash.toLocaleString()}${beaten?' · 1/5 cash (20%), including scoring bonus':' · Full cash'} · 520 distinct teams, then new leagues`;
  $('selectOpponent').textContent=round===activeRound()?'SELECTED':beaten?'PLAY REMATCH':'CONTINUE CAMPAIGN';
  $('selectOpponent').disabled=!canSelectOpponent()||round===activeRound();
  $('opponentPrevious').disabled=franchise.round<=1;$('opponentNext').disabled=franchise.round<=1;
  $('opponentSelectionNote').textContent=canSelectOpponent()?`Campaign progress: Round ${franchise.round}. Rematches preserve progression and use the original opponent difficulty.`:'Finish this matchup before changing opponents.';
}
function browseOpponent(step){browsedOpponent=((browsedOpponent-1+step+franchise.round)%franchise.round)+1;renderOpponentBrowser();}
function selectOpponent(){
  if(!canSelectOpponent()||!Number.isInteger(browsedOpponent)||browsedOpponent<1||browsedOpponent>franchise.round)return;
  franchise.rematchRound=browsedOpponent<franchise.round?browsedOpponent:null;
  franchise.matchInProgress=false;franchise.scouting=[];franchise.pumpMemory=[];franchise.conceptMemory=[];franchise.matchWeather=null;franchise.lastCoverage=null;snapDefense=null;
  seriesOffense=0;seriesDefense=0;resetDrive();setupPlay(true);renderOpponentBrowser();
  $('managerStatus').textContent=`Selected ${opponentForRound(activeRound()).name}. Continue to the field to start.`;
}
$('opponentPrevious').onclick=()=>browseOpponent(-1);$('opponentNext').onclick=()=>browseOpponent(1);$('selectOpponent').onclick=selectOpponent;
function endMatchup(won){
  const playedRound=activeRound(),rematch=playedRound<franchise.round;
  const firstMatch=!franchise.wins&&!franchise.losses&&franchise.round===1;
  const offerCloud=firstMatch&&!franchise.cloudSaveOffered;
  const opp=opponentForRound(playedRound),payout=P.matchPayout(franchise,won,seriesOffense);
  F.finishGame(franchise,{won,opponent:opp.name,round:playedRound,score:[seriesOffense,seriesDefense]});
  franchise.cash+=payout;
  const record=franchise.opponentResults[playedRound]||(franchise.opponentResults[playedRound]={wins:rematch?1:0,losses:0});
  record[won?'wins':'losses']++;
  if(won){franchise.wins++;if(!rematch)franchise.round++;}else franchise.losses=(franchise.losses||0)+1;
  franchise.rematchRound=null;franchise.matchInProgress=false;
  franchise.scouting=[];franchise.pumpMemory=[];franchise.conceptMemory=[];franchise.matchWeather=null;franchise.lastCoverage=null;
  tournamentStage=franchise.round-1;
  const status=`MATCHUP ${won?'WON':'LOST'} vs ${opp.name} · +$${payout}${won?' victory':' participation'} & scoring payout. ${rematch?'Rematch paid 20%. Campaign remains at':won?'Next':'Retry'} Round ${franchise.round}.`;
  seriesOffense=0;seriesDefense=0;resetDrive();if(D)D.refreshMarket(franchise,{charge:false});else franchise.market=freshMarket();checkpoint();
  scheduleResult(()=>{
    openManager(status,true);
    if(offerCloud){franchise.cloudSaveOffered=true;saveFranchise();$('cloudOffer').hidden=false;}
  },1400);
}

function resetDrive(){ballSpotYards=0;down=1;lineToGainYards=25;snapSpotYards=0;ballCarrier=null;tackler=null;tackleTimer=0;tackleSpotYards=0}
function updateFieldMarkers(){stadiumDetails?.updateMarkers(worldZForYards(ballSpotYards),worldZForYards(lineToGainYards));losLine.position.z=worldZForYards(ballSpotYards);gainLine.position.z=worldZForYards(lineToGainYards);gainLine.visible=lineToGainYards<50;}


function pathFor(type,start){
  const points=rawPathFor(type,start);
  // Stop an out or flat where it meets the sideline. Clamping each waypoint
  // independently would accidentally turn the last segment into a wheel.
  if(['Out','Flat','Whip','Comeback'].includes(type)){
    const i=points.findIndex((p,j)=>j>0&&Math.abs(p.x)>=24.7);
    if(i>0){
      const a=points[i-1],b=points[i],dx=b.x-a.x;
      if(Math.abs(dx)>.001)points[i]=a.clone().lerp(b,THREE.MathUtils.clamp((Math.sign(b.x)*24.7-a.x)/dx,0,1));
      points.length=i+1;
    }
  }
  return points.map(p=>p.set(THREE.MathUtils.clamp(p.x,-24.7,24.7),0,Math.max(ENDZONE_BACK_Z+1,p.z)));
}
function rawPathFor(type,start){const x=start.x,z=start.z;switch(type){
case'Choice':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-10)];
case'Seam Read':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-18)];
case'Screen Choice':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z+2.7)];
case'Whip':{const side=Math.sign(x)||1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x-side*3.5,0,z-4),new THREE.Vector3(x+side*4,0,z-5),new THREE.Vector3(x+side*9,0,z-7)];}
case'Pivot':{const side=Math.sign(x)||1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+side*3,0,z-4),new THREE.Vector3(x-side*5,0,z-6),new THREE.Vector3(x-side*11,0,z-7)];}
case'Option':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-10)];
case'Bubble Left':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x-5,0,z+2.5),new THREE.Vector3(x-6,0,z+3)];
case'Slip':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+2,0,z-2),new THREE.Vector3(x+3,0,z+2)];
case'Bubble Wheel':{const side=x>=0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+side*5,0,z+2),new THREE.Vector3(x+side*7,0,z-5),new THREE.Vector3(x+side*7,0,z-42)];}
case'Tunnel Go':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-3),new THREE.Vector3(x-Math.sign(x)*5,0,z+1),new THREE.Vector3(x-Math.sign(x)*6,0,z-40)];
case'Return':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+5,0,z-3),new THREE.Vector3(-16,0,z-6),new THREE.Vector3(-20,0,z-25)];
case'Bubble':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+5,0,z+2.5),new THREE.Vector3(x+6,0,z+3)];
case'Tunnel':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-2),new THREE.Vector3(x-Math.sign(x)*6,0,z+2)];
case'Lead':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-3),new THREE.Vector3(x,0,z-5)];
case'Stick':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-9),new THREE.Vector3(x+Math.sign(x)*2,0,z-9)];
case'Fade':{const side=x>=0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+side*2,0,z-7),new THREE.Vector3(x+side*5,0,z-24),new THREE.Vector3(x+side*6,0,z-48)]}
case'Curl':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-17),new THREE.Vector3(x*.92,0,z-14)];
case'Double Move':{const side=x>=0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-9),new THREE.Vector3(x-side*3.8,0,z-12),new THREE.Vector3(x,0,z-20),new THREE.Vector3(x+side*2,0,z-45)]}
case'Go':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+(x>0?1.4:-1.4),0,z-20),new THREE.Vector3(x+(x>0?2.8:-2.8),0,z-50)];
case'Slant':{const inside=x<0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-4),new THREE.Vector3(x+inside*12,0,z-16),new THREE.Vector3(x+inside*24,0,z-30)];}
case'Out':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-10),new THREE.Vector3(x+(x>0?10:-10),0,z-14),new THREE.Vector3(x+(x>0?15:-15),0,z-21)];
case'Post':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x*.92,0,z-13),new THREE.Vector3(x*.35,0,z-30),new THREE.Vector3(0,0,z-49)];
case'Corner':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x*.94,0,z-13),new THREE.Vector3(x+(x>0?8:-8),0,z-31),new THREE.Vector3(x+(x>0?14:-14),0,z-47)];
case'Drag':return[new THREE.Vector3(x,0,z),new THREE.Vector3(x*.65,0,z-4),new THREE.Vector3(-x*.45,0,z-8),new THREE.Vector3(-x,0,z-12)];
case'Dig':{const inside=x<0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-14),new THREE.Vector3(x+inside*14,0,z-15),new THREE.Vector3(x+inside*28,0,z-15)];}
case'Comeback':{const side=x>=0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+side*.7,0,z-17),new THREE.Vector3(x+side*1.5,0,z-25),new THREE.Vector3(x+side*6.8,0,z-19),new THREE.Vector3(x+side*12,0,z-13)]}
case'Flat':{const side=x>=0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+side*5.5,0,z-2.5),new THREE.Vector3(x+side*12,0,z-5),new THREE.Vector3(x+side*18,0,z-8)]}
case'Wheel':{const side=x>=0?1:-1;return[new THREE.Vector3(x,0,z),new THREE.Vector3(x+side*6.5,0,z-3.5),new THREE.Vector3(x+side*10,0,z-9),new THREE.Vector3(x+side*10.8,0,z-28),new THREE.Vector3(x+side*11.5,0,z-48)]}
default:return[new THREE.Vector3(x,0,z),new THREE.Vector3(x,0,z-18),new THREE.Vector3(x,0,z-40)];}}
// Paths are replaced (never edited) on motion, option reads and audibles. Keep
// the original landmarks for release timing, and share one arc-length table
// between field art, route prediction and the runner's steering.
const routeShapes=new WeakMap();
function routeShape(points){
  if(routeShapes.has(points))return routeShapes.get(points);
  const samples=[],distances=[],cuts=[];
  let length=0;
  function append(p){
    const step=samples.length?p.distanceTo(samples.at(-1)):0;
    if(samples.length&&step<.0001)return;
    length+=step;samples.push(p);distances.push(length);
  }
  const nodes=points.filter((p,i)=>!i||p.distanceTo(points[i-1])>.0001);
  if(!nodes.length)nodes.push(new THREE.Vector3());
  append(nodes[0]);
  for(let i=1;i<nodes.length-1;i++){
    const p=nodes[i],incoming=p.clone().sub(nodes[i-1]),outgoing=nodes[i+1].clone().sub(p);
    const room=.35*Math.min(incoming.length(),outgoing.length());
    incoming.normalize();outgoing.normalize();
    const angle=Math.acos(THREE.MathUtils.clamp(incoming.dot(outgoing),-1,1));
    if(angle<.12){append(p);continue;}
    // A speed cut bends over a wider arc. Reversals have a tighter plant.
    const radius=Math.min(room,THREE.MathUtils.clamp(2.1-angle*.61,.46,1.9));
    const entry=p.clone().addScaledVector(incoming,-radius),exit=p.clone().addScaledVector(outgoing,radius);
    append(entry);
    for(let j=1;j<=8;j++){
      const t=j/8;
      append(entry.clone().lerp(p,t).lerp(p.clone().lerp(exit,t),t));
      if(j===4)cuts.push({distance:length,angle,side:Math.sign(incoming.x*outgoing.z-incoming.z*outgoing.x)||1});
    }
  }
  append(nodes.at(-1));
  const forward=samples.length>1?samples.at(-1).clone().sub(samples.at(-2)).normalize():new THREE.Vector3();
  const shape={samples,distances,cuts,length,forward};
  routeShapes.set(points,shape);return shape;
}
function routePosition(points,distance){
  const {samples,distances,length,forward}=routeShape(points);
  if(distance>=length){
    const p=samples.at(-1).clone().addScaledVector(forward,distance-length);
    return p.set(THREE.MathUtils.clamp(p.x,-24.7,24.7),0,Math.max(ENDZONE_BACK_Z+1,p.z));
  }
  for(let i=1;i<samples.length;i++){
    if(distance<=distances[i])return samples[i-1].clone().lerp(samples[i],(distance-distances[i-1])/(distances[i]-distances[i-1]));
  }
  return samples[0].clone();
}
function clearPlayers(){replayObjects=null;for(const a of [...receivers,...defenders,...fieldPersonnel]){scene.remove(a.mesh);globalThis.QBGraphics?.release?.(a.mesh);R?.release(a.mesh);const geos=new Set(),mats=new Set();a.mesh.traverse(o=>{if(o.geometry&&!o.geometry.userData.sharedPlayer)geos.add(o.geometry);if(o.material&&o.material!==shadowMat)mats.add(o.material)});geos.forEach(g=>g.dispose());mats.forEach(m=>m.dispose())}receivers=[];defenders=[];fieldPersonnel=[]}
function currentSkill(){return modeRuntime?.active?modeRuntime.config().difficulty:opponentForRound(activeRound()).skill}
function chooseDefense(){
  if(modeConfig){currentDefense=defenses.find(d=>d.id===({man:'off',zone:'underzone',bracket:'bracket'}[modeConfig.coverage]||'off'));snapDefense=currentDefense;currentOpponentUniform=opponentUniformForRound(activeRound());$('defenseName').textContent=modeConfig.name;$('defenseDesc').textContent=currentDefense.name+' · '+matchWeather().name;return;}
  const opp=opponentForRound(activeRound()),identity=V.identity(activeRound());
  if(!snapDefense){
    snapMemory=V.tendencies(franchise.scouting);
    const id=V.chooseCoverage(identity,snapMemory,franchise.lastCoverage);
    snapDefense=defenses.find(d=>d.id===id);franchise.lastCoverage=id;
  }
  currentDefense=snapDefense;currentOpponentUniform=opponentUniformForRound(activeRound());
  $('defenseName').textContent=`R${activeRound()}${franchise.rematchRound?" REMATCH":""} · ${opp.name} · ${identity.name}`;
  $('defenseDesc').textContent=`${currentDefense.id==='disguise'?'Two-high shell — read the rotation.':currentDefense.name} · ${matchWeather().name}`;
}
function recordAttempt(receiver=null){
  if(!attemptPending)return;attemptPending=false;
  const nearest=receiver||receivers.reduce((best,r)=>!best||r.mesh.position.distanceToSquared(ball.position)<best.mesh.position.distanceToSquared(ball.position)?r:best,null);
  if(!nearest)return;
  if(playLog)playLog.target=nearest.profile.id;
  franchise.scouting=V.remember(franchise.scouting,{depth:(worldZForYards(snapSpotYards)-ball.position.z)/WORLD_PER_YARD,target:receivers.indexOf(nearest),route:nearest.route});
}

function resetAim(){flightCameraState=null;flightCameraOrigin=null;yaw=0;pitch=-.08;camera.position.set(0,QB_EYE_HEIGHT,worldZForYards(ballSpotYards)+(modeRuntime?.active?10:14));applyCamera()}
function seedFlightCamera(origin){
  const direction=new THREE.Vector3();camera.getWorldDirection(direction);
  flightCameraOrigin=origin.clone();
  flightCameraState={position:camera.position.clone(),lookAt:camera.position.clone().addScaledVector(direction,12),direction};
}
function updateFollowingCamera(dt){
  const follow=globalThis.QBCameraFollow;if(!follow||replay)return;
  const field={minX:-26,maxX:26,minZ:ENDZONE_BACK_Z,maxZ:FIELD_START_Z+18,groundY:0,margin:1};
  if(ballLive&&playState==='thrown')flightCameraState=follow.flightCamera({ball:ball.position,velocity:ballVel,origin:flightCameraOrigin,elapsed:throwTime,previous:flightCameraState,dt,field});
  else if(ballCarrier&&['run','tackle','divecatch','sidelinecatch'].includes(playState)){
    const focus=ballCarrier.mesh.position.clone();focus.y+=(PLAYER_SCALE-1)*1.35;
    flightCameraState=follow.carrierCamera({carrier:focus,velocity:ballCarrier.velocity,previous:flightCameraState,dt,field});
  }else return;
  const pose=flightCameraState;camera.position.set(pose.position.x,pose.position.y,pose.position.z);camera.lookAt(pose.lookAt.x,pose.lookAt.y,pose.lookAt.z);
}
// Team audibles retain the actors and coverage. Only observed movement informs defense.
let queuedSnap=false,audibleQuickSnap=false;
function sampleAlignment(now){
  for(const r of receivers)if(!r.history.length||now-r.history[r.history.length-1].t>=30){
    const sample=r.history.length>=32?r.history.shift():{p:new THREE.Vector3(),v:new THREE.Vector3()};
    sample.t=now;sample.p.copy(r.mesh.position);sample.v.copy(r.velocity);r.history.push(sample);
  }
}
function watchFormation(){
  sampleAlignment(gameTime);
  for(const d of defenders){
    d.homeSet=d.homeSet||{x:d.zoneX,z:d.mesh.position.z};
    d.setLandmark=d.setLandmark||d.mesh.position.clone();
    d.setRead=T.reaction({now:gameTime,reaction:d.reaction,discipline:V.identity(activeRound()).discipline??.5,random:Math.random(),previous:d.setRead});
  }
}
function callPlay(index){
  if(inputBlocked()||playState!=='call'||queuedSnap||!Number.isInteger(index)||!plays[index])return false;
  if(!receivers.length){selectedPlay=index;setupPlay(false);return true;}
  const targets=T.formation(plays[index],worldZForYards(ballSpotYards));
  const changed=targets.some((p,i)=>receivers[i]&&Math.hypot(p.x-receivers[i].start.x,p.z-receivers[i].start.z)>.05);
  if(changed)watchFormation();
  selectedPlay=index;playCategory=V.category(plays[index]);formationMotion=null;audibleQuickSnap=true;closeAudible(true);
  targets.forEach((p,i)=>{
    const r=receivers[i];if(!r)return;r.start.set(p.x,0,p.z);r.setTarget=r.mesh.position.distanceTo(r.start)>.05?r.start.clone():null;
    r.route=p.route;r.path=pathFor(r.route,r.start);r.distance=0;r.screenTarget=p.screenTarget;
    r.optionRead=!V.isOption(r.route);r.screenOutlet=null;r.audibled=true;
  });
  drawRouteVisuals();renderRoutes();updatePlayButtons();checkpoint();
  showMessage('TEAM AUDIBLE',plays[index].name+' — players move to the set; defense must read and adjust.',1200);return true;
}
function updateFormationShift(dt,now){
  for(const r of receivers){
    if(r.setTarget){
      const done=T.advance(r,r.setTarget,dt,Math.min(6,r.maxSpeed*.8));
      r.mesh.rotation.y=Math.atan2(r.heading.x,r.heading.z);
      r.runIntensity=Math.min(1,r.velocity.length()/5);r.runPhase+=dt*r.velocity.length()*2.3;
      if(done){r.setTarget=null;r.path=pathFor(r.route,r.start);r.distance=0;r.heading.set(0,0,-1);r.mesh.rotation.y=Math.PI;r.velocity.set(0,0,0);r.runIntensity=0;}
      animatePlayerContact(r,dt);
    }
  }
  sampleAlignment(now);
  if(queuedSnap&&!receivers.some(r=>r.setTarget))beginCountdown();
}
function updatePreSnapDefense(dt,now){
  for(const d of defenders){
    const read=d.setRead;if(!read)continue;
    if(now>=read.readyAt&&now>=read.nextReadAt){
      const observed=receivers.map(r=>observedReceiver(r,d.reaction*1000,now).p);
      const p=T.defensiveLandmark({kind:d.kind,mode:currentDefense.corner,target:d.target??0,zoneX:d.homeSet.x,homeZ:d.homeSet.z,observed,error:read.error});
      d.setLandmark.set(p.x,0,Math.max(ENDZONE_BACK_Z+1,p.z));read.nextReadAt=now+180+d.reaction*450;
    }
    if(now<read.readyAt)continue;
    T.advance(d,d.setLandmark,dt,Math.min(5.8,d.maxSpeed*.68));
    d.mesh.rotation.y=Math.atan2(d.heading.x,d.heading.z);d.runIntensity=Math.min(1,d.velocity.length()/5);d.runPhase+=dt*d.velocity.length()*2.3;
    if(d.kind==='corner'&&['zone','deepzone'].includes(currentDefense.corner))d.zoneX=d.mesh.position.x;
    animatePlayerContact(d,dt);
  }
}
function setupPlay(increment=false){
  modeConfig=modeRuntime?.active?modeRuntime.setup():null;
  if(modeConfig){ballSpotYards=modeConfig.spot;down=modeConfig.down;lineToGainYards=modeConfig.marker;}
  queuedSnap=false;audibleQuickSnap=false;
  formationMotion=null;pumpReadyAt=0;playLog=null;
  pendingCatch=null;ballTumble=0;ballSpin=0;receiverDrop=false;ball.userData.spin.rotation.set(0,0,0);
  if(increment){playNumber++;snapDefense=null;}attemptPending=false;throwBobbles=0;transition=null;replayFrames=[];replayPool=[];replayInterval=1/30;replayRecording=false;replayEligible=false;applyFieldTheme();clearPlayers();clearRouteVisuals();ball.visible=false;ballLive=false;ballCarrier=null;tackler=null;tackleTimer=0;arcLine.visible=false;landRing.visible=false;charging=false;chargePower=0;loftBias=0;throwClock=8;predictedFlightTime=0;updateCharge();updateThrowClock();resetAim();chooseDefense();updateFieldMarkers();
  const play=plays[selectedPlay],xs=play.xs||[-18,-6,6,18],skill=currentSkill(),losZ=worldZForYards(ballSpotYards);
  const eligible=modeConfig?modeConfig.offense.filter(a=>a.eligible):Array.from({length:4},(_,i)=>({id:['X','H','Y','Z'][i],startX:xs[i],depth:play.depths?.[i]??(i%2)*.35,route:play.routes[i]}));
  for(let i=0;i<eligible.length;i++){
    const assignment={...eligible[i]};if(modeConfig&&eligible.length>=4&&i<4)assignment.route=play.routes[i];let profile=i<4?franchise.team[i]:{...franchise.team[i%4],id:'mode_'+i,position:assignment.position};
    const trainee=modeRuntime?.profile.active?.traineeId;if(modeConfig&&i===0&&trainee)profile=D?.findPlayer(franchise,trainee)||profile;
    if(modeConfig&&i>=4){const position=i===4?'RB':'TE',depth=franchise.bench?.filter(p=>p.position===position).sort((a,b)=>playerOverall(b)-playerOverall(a))[0];profile=depth||{...profile,position,modelId:i===4?'rb_power':'te_receiving'};}
    const start=new THREE.Vector3(assignment.startX,0,losZ-.9+assignment.depth),mesh=makePlayer(true,playerLook(profile));mesh.position.copy(start);scene.add(mesh);
    globalThis.QBGraphics?.attach?.(mesh,profile,{offense:modeConfig?.userOnOffense!==false,quality:qualityMode});
    const speed=V.movement(profile).speed*(V.signature(profile)==='Deep Threat'?1.015:1),catchReach=THREE.MathUtils.lerp(.94,1.08,P.effective(profile.catching)/100);
    receivers.push({mesh,label:assignment.id,profile,style:V.playstyle(profile),screenTarget:!modeConfig&&play.screen===i,route:assignment.route,path:pathFor(assignment.route,start),speed,maxSpeed:speed,catchReach,signature:V.signature(profile),distance:0,start,velocity:new THREE.Vector3(0,0,-speed*.15),impactVel:new THREE.Vector3(),heading:new THREE.Vector3(0,0,-1),history:[],shoveCooldown:0,shoveSlow:0,stagger:0,shoveAnim:0,jumpY:0,jumpVel:0,jumpCooldown:0,trackingBall:false,burst:0,catchPose:0,plantPose:0,comebackActive:false,comebackPlant:0,underthrowDifficulty:0,runPhase:Math.random()*Math.PI*2,runIntensity:0,hasBall:false});
  }
  if(modeConfig){
    for(const [index,assignment] of modeConfig.defense.entries()){const target=receivers[assignment.target??0],owned=!modeConfig.userOnOffense?D?.unitPlayer(franchise,['CB1','CB2','CB1','CB2','LB','S','S'][index]):null,m=makePlayer(false,owned?playerLook(owned):buildDefenderAppearance(activeRound()));m.position.set(assignment.target==null?assignment.zoneX:target.start.x,0,losZ-assignment.zoneDepth*2);scene.add(m);const d=makeDefender(m,assignment.target==null?'safety':'corner',assignment.target,skill);d.assignment=assignment.assignment;
      if(owned){d.strength=owned.strength;d.maxSpeed=V.movement(owned).speed;d.reaction=Math.max(.08,.36-(owned.specialties.coverage||65)*.0024);d.jumpVelocity=P.traits(owned).jumpVelocity;d.hands=(owned.specialties.interception||65)*.0015;}
      globalThis.QBGraphics?.attach?.(m,owned||{position:assignment.position,strength:d.strength,heightM:1.83,size:65},{offense:!modeConfig.userOnOffense,quality:qualityMode});defenders.push(d);}

  }else{
  receivers.forEach((r,i)=>{
    const m=makePlayer(false,buildDefenderAppearance(activeRound()));scene.add(m);let start;if(currentDefense.corner==='press'||currentDefense.corner==='allout')start=new THREE.Vector3(r.start.x+(Math.random()-.5)*.8,0,r.start.z-1.6);else start=new THREE.Vector3(r.start.x+(Math.random()-.5)*1.6,0,r.start.z-5.5-Math.random()*1.7);m.position.copy(start);
    const d=makeDefender(m,'corner',i,skill);globalThis.QBGraphics?.attach?.(m,{position:'CB',strength:d.strength,size:60},{offense:false,quality:qualityMode});defenders.push(d);
  });
  let sets;
  if(currentDefense.safety==='robber')sets=[[0,losZ-18,'robber'],[-14,losZ-29,'safety']];
  else if(currentDefense.safety==='single')sets=[[0,losZ-30,'safety']];
  else if(currentDefense.safety==='aggressive')sets=[[0,losZ-24,'safety']];
  else sets=[[-12,losZ-28,'safety'],[12,losZ-28,'safety']];
  for(const [x,z,kind] of sets){const m=makePlayer(false,buildDefenderAppearance(activeRound()));m.position.set(x,0,Math.max(ENDZONE_BACK_Z+2,z-snapMemory.depth-V.identity(activeRound()).depth));scene.add(m);const d=makeDefender(m,kind,null,skill);globalThis.QBGraphics?.attach?.(m,{position:'S',strength:d.strength,size:65},{offense:false,quality:qualityMode});defenders.push(d)}
  }
  if(pocket||modeConfig)setupQuarterback(losZ);
  for(const a of [...receivers,...defenders])animatePlayerContact(a,0);footballExperience?.refreshTargets();
  snapSpotYards=ballSpotYards;playState='call';snapTime=0;nextCount=0;audibleReceiverIndex=null;$('audiblePanel').style.display='none';drawRouteVisuals();$('headline').textContent='CALL THE PLAY';$('detail').textContent=`${downLabel()} & ${Math.ceil(lineToGainYards-ballSpotYards)} from the ${Math.round(50-ballSpotYards)}. Selected: ${plays[selectedPlay].name}. Tap a receiver or press X / H / Y / Z to audible.`;$('playCallPanel').style.display='block';$('snapBtn').disabled=false;renderRoutes();updateScore();updatePlayButtons();checkpoint();
}
function beginCountdown(){
  if(inputBlocked()||playState!=='call')return;
  if(receivers.some(r=>r.setTarget)){
    queuedSnap=true;closeAudible(true);$('playCallPanel').style.display='none';$('snapBtn').disabled=true;
    showMessage('GETTING SET','Start queued — the offense finishes moving before the snap.',900);return;
  }
  queuedSnap=false;
  if(V.motions(plays[selectedPlay],formationMotion).length)watchFormation();
  playLog=F.newPlay(plays[selectedPlay].name);franchise.matchInProgress=true;checkpoint();closeAudible(true);$('playCallPanel').style.display='none';playState='countdown';motionDuration=audibleQuickSnap?450:2200;audibleQuickSnap=false;for(const m of V.motions(plays[selectedPlay],formationMotion)){const r=receivers[m.slot],points=V.motionPath(m,r.start);let length=0;for(let i=1;i<points.length;i++)length+=Math.hypot(points[i].x-points[i-1].x,points[i].z-points[i-1].z);motionDuration=Math.max(motionDuration,length/(r.maxSpeed*1.15)*1500/Math.max(.1,(m.end??1)-(m.start||0)));}snapTime=gameTime+motionDuration;nextCount=Math.ceil(motionDuration/1000);$('snapBtn').disabled=true;showMessage('READY',`${plays[selectedPlay].name} locked in — routes stay drawn until the snap.`,650);
}
function makeDefender(mesh,kind,target,skill){
  const growth=P.defenseProgress(activeRound()),identity=V.identity(activeRound());
  const reaction=THREE.MathUtils.lerp(.34,.085,skill)+(Math.random()*.06-.03);const turnRate=THREE.MathUtils.lerp(3.7,7.3,skill);const accel=THREE.MathUtils.lerp(13,24,skill);const maxSpeed=THREE.MathUtils.lerp(7.4,9.05,skill)+(kind==='safety'?.15:0);
  const sizeName=mesh.userData?.appearance?.sizeName||'Balanced',sizeStrength={Big:8,Tall:3,Balanced:0,Compact:-3,Lean:-4}[sizeName]||0,strength=clampRating(50+skill*37+randInt(-9,9)+sizeStrength+(kind==='safety'?2:0));
  return{mesh,kind,target,zoneX:mesh.position.x,pursuitRole:0,tackleCooldown:0,diveTime:0,diveRecovery:0,technique:V.tackleTechnique(activeRound(),skill),strength:(strength+identity.strength)*V.weather(matchWeather().name).contact,fakeUntil:0,velocity:new THREE.Vector3(),impactVel:new THREE.Vector3(),heading:new THREE.Vector3(0,0,-1),reaction:Math.max(.06,reaction),turnRate:turnRate+growth.turn,accel:accel+growth.accel,maxSpeed:maxSpeed+growth.speed+identity.speed,jumpVelocity:growth.jump,depth: growth.depth,smartDeep:Math.random()<growth.smartChance,hands:growth.hands+identity.hands,commit:0,lastDesired:new THREE.Vector3(),shoveCooldown:0,shoveSlow:0,stagger:0,shoveAnim:0,jumpY:0,jumpVel:0,jumpCooldown:0,swatPose:0,ballSeen:false,plantPose:0,runPhase:Math.random()*Math.PI*2,runIntensity:0};
}
function renderRoutes(){
  $('routes').innerHTML=`<div id="playName">${plays[selectedPlay].name} · AUDIBLES ON</div>`+receivers.map((r,i)=>`<div class="routeRow audibleTap" data-audible-receiver="${i}"><span class="routeName">${r.label} · ${escapeHTML(r.profile.name.split(' ')[0])}</span><span class="routeType">${r.route}${r.audibled?' *':''} · ${escapeHTML(r.style||V.playstyle(r.profile))}</span></div>`).join('');
  document.querySelectorAll('[data-audible-receiver]').forEach(el=>el.addEventListener('pointerdown',e=>{e.stopPropagation();if(playState==='call')openAudible(Number(el.dataset.audibleReceiver))}));
}
function setAudibleRing(){receivers.forEach((r,i)=>{const ring=r.mesh.userData.trackRing;if(ring)ring.visible=playState==='call'&&i===audibleReceiverIndex})}
function renderAudiblePanel(){
  if(audibleReceiverIndex==null||!receivers[audibleReceiverIndex])return;const selected=receivers[audibleReceiverIndex];
  $('audibleTitle').textContent=`AUDIBLE · ${selected.label} · ${selected.profile.name}`;
  $('audibleReceivers').innerHTML=receivers.map((r,i)=>`<button class="audibleReceiverBtn ${i===audibleReceiverIndex?'selected':''}" data-audible-slot="${i}">${r.label}<br>${r.route}</button>`).join('');
  $('audibleRouteGrid').innerHTML=routeOptions.map(opt=>`<button class="audibleRouteBtn ${selected.route===opt.name?'current':''}" data-audible-route="${opt.name}"><span class="key">${opt.key}</span><span>${opt.name}</span></button>`).join('');
  document.querySelectorAll('[data-audible-slot]').forEach(btn=>btn.addEventListener('click',e=>{e.stopPropagation();openAudible(Number(btn.dataset.audibleSlot))}));
  document.querySelectorAll('[data-audible-route]').forEach(btn=>btn.addEventListener('click',e=>{e.stopPropagation();assignAudibleRoute(btn.dataset.audibleRoute)}));
}
function openAudible(index){
  if(playState!=='call'||queuedSnap||!receivers[index])return;audibleReceiverIndex=index;$('audiblePanel').style.display='block';setAudibleRing();renderAudiblePanel();
  showMessage('AUDIBLE READY',`${receivers[index].label} · ${receivers[index].profile.name.split(' ')[0]} selected. Choose any route or press its letter.`,900);
}
function closeAudible(clearSelection=true){if(clearSelection)audibleReceiverIndex=null;$('audiblePanel').style.display='none';setAudibleRing()}
function assignAudibleRoute(route){
  if(playState!=='call'||queuedSnap||audibleReceiverIndex==null||!routePool.includes(route))return;const r=receivers[audibleReceiverIndex],slot=audibleReceiverIndex;r.route=route;r.screenTarget=false;r.optionRead=!V.isOption(route);r.path=pathFor(route,r.start);r.audibled=true;drawRouteVisuals();renderRoutes();
  showMessage('AUDIBLE SET',`${r.label} · ${r.profile.name.split(' ')[0]} → ${route}.`,900);closeAudible(true);
}
// Decisions occur only on explicitly designated option routes, before the throw.
function readOptionRoute(r){
  if(!V.isOption(r.route)||r.optionRead||ballLive||playState!=='live')return;
  const skill=Math.min(1,(P.effective(r.profile.cutting)+P.effective(r.profile.turning))/200),iq=F.awareness(r.profile),kind=r.route;
  const depth=kind==='Screen Choice'?1.2+(1-skill)*1.4:V.optionDepths[kind]-1+(1-skill)*5;
  if(r.distance<depth*(1-F.chemistry(r.profile,plays[selectedPlay].name))+(1-iq/100)*.3)return;
  const pos=r.mesh.position,visible=defenders.filter(d=>d.mesh.position.distanceTo(pos)<32&&(kind!=='Option'||d.kind==='corner'));
  if(!visible.length&&kind==='Option')return;
  let route=V.optionDecision({kind,x:pos.x,z:pos.z,awareness:iq,toGo:lineToGainYards-ballSpotYards,defenders:visible.map(d=>({x:d.mesh.position.x,z:d.mesh.position.z}))});
  // Lower ratings can settle early; a screen read always remains a short outlet.
  if(kind!=='Screen Choice'&&Math.random()>skill*.8+.18)route='Curl';
  r.optionRead=true;r.route=route;r.path=pathFor(route,pos);r.distance=0;r.screenOutlet=null;
  const side=Math.sign(pos.x)||1,point=(x,z)=>new THREE.Vector3(THREE.MathUtils.clamp(x,-24.7,24.7),0,Math.max(ENDZONE_BACK_Z+1,z));
  // The stem was already run. Make the break here instead of running it again.
  if(['Curl','Stick'].includes(route))r.path=[pos.clone(),point(pos.x,pos.z-2),point(pos.x+side*(route==='Stick'?1.5:0),pos.z-1)];
  if(route==='Out')r.path=[pos.clone(),point(pos.x+side*7,pos.z-1),point(pos.x+side*12,pos.z-3)];
  if(route==='Dig')r.path=[pos.clone(),point(pos.x-side*7,pos.z-1),point(pos.x-side*16,pos.z-2)];
  if(route==='Post')r.path=[pos.clone(),point(pos.x*.35,pos.z-12),point(0,pos.z-28)];
  showMessage('OPTION READ',`${r.label}: ${route.toUpperCase()}`,600);renderRoutes();
}
function adjustFormation(kind){
  if(inputBlocked()||playState!=='call'||queuedSnap||audibleReceiverIndex==null)return;
  const r=receivers[audibleReceiverIndex],side=Math.sign(r.start.x)||1,base=plays[selectedPlay].xs?.[audibleReceiverIndex]??[-18,-6,6,18][audibleReceiverIndex];
  if(kind==='motion'){
    if(!['Motion','Bunch / Stack','Trick Plays'].includes(V.category(plays[selectedPlay]))){showMessage('FIXED RELEASE','Motion is available in Motion, Bunch / Stack and Trick Plays.',900);return;}
    formationMotion={slot:audibleReceiverIndex,to:THREE.MathUtils.clamp(-r.start.x*.55,-12,12)};drawRouteVisuals();showMessage('MOTION SET',`${r.label} crosses before the snap.`,700);return;
  }
  const next=THREE.MathUtils.clamp(r.start.x+side*(kind==='wide'?2:-2),Math.max(-23,base-4),Math.min(23,base+4));
  if(receivers.some(a=>a!==r&&Math.abs(a.start.x-next)<1.3&&Math.abs(a.start.z-r.start.z)<1.3))return;
  watchFormation();r.start.x=next;r.setTarget=r.start.clone();r.path=pathFor(r.route,r.start);r.distance=0;
  drawRouteVisuals();showMessage('ALIGNMENT SET',`${r.label}: ${kind==='wide'?'wider release':'tighter release'}`,650);
}
function pumpFake(){
  if(inputBlocked()||playState!=='live'||ballLive||gameTime<pumpReadyAt)return false;
  const aim=new THREE.Vector3();camera.getWorldDirection(aim);
  const target=receivers.reduce((best,r)=>{const direction=r.mesh.position.clone().add(new THREE.Vector3(0,1.5,0)).sub(camera.position).normalize();const score=direction.dot(aim);return !best||score>best.score?{r,score}:best;},null);
  if(!target)return false;
  const slot=receivers.indexOf(target.r),concept=plays[selectedPlay].name,memory=(Array.isArray(franchise.pumpMemory)?franchise.pumpMemory:[]).slice(-64),identity=V.identity(activeRound());
  const repetitions=(franchise.conceptMemory||[]).filter(x=>x===concept).length;
  const chance=V.pumpChance(memory,slot,concept,identity.discipline??.5)*Math.exp(-Math.max(0,repetitions-1)*.15);
  franchise.pumpMemory=[...memory,{target:slot,concept}].slice(-64);pumpReadyAt=gameTime+1100;
  // Never freeze a defender. At most one nearby DB takes a short false step.
  const d=defenders.filter(d=>d.mesh.position.distanceTo(target.r.mesh.position)<18&&d.fakeUntil<=gameTime).sort((a,b)=>a.mesh.position.distanceToSquared(target.r.mesh.position)-b.mesh.position.distanceToSquared(target.r.mesh.position))[0];
  let bite=false;
  if(d&&Math.random()<chance){d.fakeTarget=target.r.mesh.position.clone().addScaledVector(target.r.velocity,.16);d.fakeUntil=gameTime+220+chance*200;d.plantPose=.5;bite=true;}
  flashResult(bite?'PUMP — DEFENDER BIT':'PUMP — COVERAGE HELD',bite,550);checkpoint();return true;
}
$('pumpBtn').onclick=pumpFake;
for(const kind of ['wide','tight','motion'])$('formation'+kind).onclick=()=>adjustFormation(kind);
function findReceiverAtScreen(clientX,clientY){
  if(playState!=='call'||!receivers.length)return-1;let best=-1,bestDist=Infinity;for(let i=0;i<receivers.length;i++){const p=receivers[i].mesh.position.clone();p.y+=1.15*receivers[i].mesh.scale.y;p.project(camera);if(p.z<-1||p.z>1)continue;const sx=(p.x*.5+.5)*innerWidth,sy=(-p.y*.5+.5)*innerHeight,dist=Math.hypot(clientX-sx,clientY-sy);if(dist<bestDist){bestDist=dist;best=i}}const radius=matchMedia('(pointer:coarse)').matches?76:50;return bestDist<=radius?best:-1;
}
function updateThrowClock(){const el=$('throwClock');el.textContent=`THROW CLOCK · ${throwClock.toFixed(1)}`;el.classList.toggle('urgent',throwClock<=2.25&&playState==='live')}
function updateScore(){const team=franchise.identity;stadiumDetails?.score(team,{...F.opponent(activeRound()),name:opponentForRound(activeRound()).name},seriesOffense,seriesDefense,activeRound());const toGo=Math.max(0,Math.ceil(lineToGainYards-ballSpotYards)),opp=opponentForRound(activeRound());$('score').textContent=`${team.logo} ${seriesOffense}–${seriesDefense} ${F.opponent(activeRound()).logo}`;$('tournamentLine').textContent=`Round ${activeRound()}${franchise.rematchRound?" REMATCH · 20% CASH":""} · Best of 5 · ${opp.name} · $${franchise.cash}`;$('subscore').textContent=`${downLabel()} & ${toGo} · Ball: ${Math.round(50-ballSpotYards)} yd line · Drive ${Math.round(ballSpotYards)}/50 · ${catches} catches · ${ints} INT`}
function showMessage(head,detail,ms=1300){$('headline').textContent=head;$('detail').textContent=detail||'';messageTimer=gameTime+ms}
function flashResult(text,good=true,ms=900){const el=$('resultFlash');el.textContent=text;el.className=`${good?'good':'bad'} show`;resultFlashTimer=gameTime+ms}
function suggestedPlays(){return plays.map((p,i)=>({i,...F.suggestion(p,{down,toGo:lineToGainYards-ballSpotYards,spot:ballSpotYards})})).sort((a,b)=>b.score-a.score).slice(0,6).map(p=>p.i);}
function diagramPaths(p){return p.routes.map((route,i)=>{const start=new THREE.Vector3((p.xs||[-18,-6,6,18])[i],0,30+(p.depths?.[i]??(i%2)*.35)),motion=V.motions(p).find(m=>m.slot===i);if(motion){const end=V.motionSample(motion,start,1);start.set(end.x,0,end.z);}return routeShape(pathFor(route,start)).samples;});}
function updatePlayButtons(){
  const p=plays[selectedPlay],suggested=suggestedPlays();$('schemeHint').textContent=playCategory==='Suggested'?F.suggestion(p,{down,toGo:lineToGainYards-ballSpotYards,spot:ballSpotYards}).reason:p.hint||'Balanced spacing. Audible individual receivers to suit the coverage.';
  document.querySelectorAll('.playBtn[data-play]').forEach(b=>{b.classList.toggle('selected',Number(b.dataset.play)===selectedPlay);b.hidden=playCategory==='Suggested'?!suggested.includes(Number(b.dataset.play)):V.category(plays[Number(b.dataset.play)])!==playCategory;});
  document.querySelectorAll('[data-category]').forEach(b=>{b.classList.toggle('selected',b.dataset.category===playCategory);b.setAttribute('aria-selected',String(b.dataset.category===playCategory));});
  if(studio)$('selectedPlayDetail').innerHTML=studio.detail(p,selectedPlay);
}
function buildPlayButtons(){
  ['Suggested',...V.categories].forEach(category=>{const b=document.createElement('button');b.textContent=category;b.dataset.category=category;b.setAttribute('role','tab');b.onclick=()=>{if(playState!=='call')return;playCategory=category;updatePlayButtons();};$('playTabs').appendChild(b);});
  plays.forEach((p,i)=>{const b=document.createElement('button');b.className='playBtn';b.dataset.play=i;b.innerHTML=`${globalThis.QBFranchiseUI?QBFranchiseUI.diagram(p,i,diagramPaths(p)):''}<span>${escapeHTML(p.name)}</span><small>${V.category(p)}</small>`;b.title=p.hint||'Choose a concept, then adjust individual routes.';b.addEventListener('click',e=>{e.stopPropagation();if(playState!=='call')return;callPlay(i)});$('playGrid').appendChild(b)});updatePlayButtons();
}

buildPlayButtons();

// Receivers run with real velocity/acceleration, so contact changes their path and momentum instead of being erased next frame.
function getBallLanding(pos=ball.position,vel=ballVel){
  if(!ballLive)return null;const y=Math.max(.02,pos.y);const disc=vel.y*vel.y+2*9.81*y;const t=(vel.y+Math.sqrt(Math.max(0,disc)))/9.81;if(!isFinite(t)||t<=0)return null;return{point:new THREE.Vector3(pos.x+vel.x*t,.02,pos.z+vel.z*t),time:t};
}
function updateJump(a,dt,shouldJump=false){
  a.landingPose=Math.max(0,(a.landingPose||0)-dt*4);
  a.jumpCooldown=Math.max(0,(a.jumpCooldown||0)-dt);
  if(shouldJump&&(a.jumpY||0)<.03&&a.jumpCooldown<=0){
    a.jumpVel=a.profile?P.traits(a.profile).jumpVelocity:(a.jumpVelocity||3.25);
    a.jumpCooldown=a.jumpVel/9.81*2+.16;a.takeoffPose=1;
  }
  a.takeoffPose=Math.max(0,(a.takeoffPose||0)-dt*7);
  if(a.jumpY>0||a.jumpVel>0){
    a.jumpY=Math.max(0,(a.jumpY||0)+a.jumpVel*dt-4.905*dt*dt);a.jumpVel-=9.81*dt;
    if(a.jumpY<=0){a.jumpY=0;a.jumpVel=0;a.landingPose=1;}
  }
  a.mesh.position.y=a.jumpY||0;
}
// Start the jump before arrival, so the hands meet a high pass near the apex.
function wantsHighPoint(a){
  if(!ballLive||!(a.profile?a.trackingBall:a.ballSeen)||a.jumpY>.03||a.jumpCooldown>0)return false;
  const jump=a.profile?P.traits(a.profile).jumpVelocity:(a.jumpVelocity||3.25),apex=jump/9.81;
  const standing=2.22*a.mesh.scale.y,peak=standing+jump*jump/19.62;
  const athletic=a.profile?Math.min(1,P.effective(a.profile.athleticism)/100):currentSkill();
  const time=apex*(.88+athletic*.12),point=ball.position.clone().addScaledVector(ballVel,time);
  point.y-=4.905*time*time;
  const future=a.mesh.position.clone().addScaledVector(a.velocity,time);
  const gap=Math.hypot(point.x-future.x,point.z-future.z);
  return point.y>standing-.12&&point.y<=peak+.12&&gap<.65+athletic*.4;
}

function ballApproach(point,maxTime=1.15){
  if(!ballLive||ballVel.lengthSq()<.01)return null;const rel=point.clone().sub(ball.position),t=THREE.MathUtils.clamp(rel.dot(ballVel)/ballVel.lengthSq(),0,maxTime);const p=ball.position.clone().addScaledVector(ballVel,t);p.y-=.5*9.81*t*t;return{time:t,dist:p.distanceTo(point),point:p};
}

// Receiver awareness: look for the FIRST catchable point on the actual flight, not just where the ball hits the turf.
// This keeps normal route running intact until a pass enters a reasonable route/receiver neighborhood, then lets the
// receiver attack the catch window. Underthrows can be pursued backward, but the plant/turn cost below still matters.
function receiverBallPlan(r){
  if(!ballLive||ballVel.lengthSq()<.01)return null;
  const landing=getBallLanding(),maxT=Math.min(3.25,landing?landing.time:3.25);
  const jump=P.traits(r.profile).jumpVelocity,highReach=2.4*r.mesh.scale.y+jump*jump/19.62;
  let best=null,inStride=null;
  for(let t=.01;t<=maxT;t+=.04){
    const p=ball.position.clone().addScaledVector(ballVel,t);p.y-=.5*9.81*t*t;
    if(p.y<.24||p.y>highReach)continue;
    const dx=p.x-r.mesh.position.x,dz=p.z-r.mesh.position.z,flatDist=Math.hypot(dx,dz);
    const toPoint=new THREE.Vector3(dx,0,dz),facing=toPoint.lengthSq()>.001?r.heading.dot(toPoint.clone().normalize()):1;

    // Check a route corridor that includes several yards behind the receiver as well as where his route is headed.
    // That is what makes a sensible comeback possible without making unrelated cross-field throws magnetize everyone.
    let routeGap=Infinity;
    const lookAhead=r.maxSpeed*Math.min(t,2.15);
    for(const off of[-8,-4,0,lookAhead*.45,lookAhead]){
      const rp=routePosition(r.path,Math.max(0,r.distance+off));
      routeGap=Math.min(routeGap,Math.hypot(p.x-rp.x,p.z-rp.z));
    }
    const futureRoute=routePosition(r.path,r.distance+lookAhead),futureGap=Math.hypot(p.x-futureRoute.x,p.z-futureRoute.z);
    const inReceiverNeighborhood=routeGap<(r.style==='Deep Threat'?13:11.8)||futureGap<(r.style==='Deep Threat'?16:14.8)||(flatDist<7.0&&routeGap<16.5);
    // Once acquired, route progress must not veto a physically reachable pass.
    if(!inReceiverNeighborhood&&!r.ballPursuit)continue;

    // A hard 180 still costs time. Forward/side pursuit gets a little more usable burst than a full comeback.
    const turnSkill=P.effective((r.profile?.turning||50))/100,turnFactorBase=facing<-.60?.72:facing<-.15?.82:facing<.35?.92:1,turnFactor=THREE.MathUtils.clamp(turnFactorBase+((turnSkill-.5)*.12)*(facing<.35?1:.25),.64,1.04);
    const usableReach=(r.maxSpeed*(P.traits(r.profile).pursuitBurst+.02)*t+1.02)*turnFactor;
    if(flatDist>usableReach)continue;

    const difficulty=(flatDist/Math.max(.01,usableReach))*1.15+routeGap*.035+Math.max(0,-facing)*.16+t*.035;
    const plan={point:p,time:t,routeGap,facing,flatDist,difficulty};
    const strideGap=Math.hypot(dx-r.velocity.x*t,dz-r.velocity.z*t);
    // A catchable ball already meeting his momentum needs no braking, burst or comeback.
    if(r.velocity.length()>r.maxSpeed*.35&&facing>0&&p.y>=1.0&&strideGap<.55){
      if(!inStride||strideGap<inStride.strideGap)inStride={...plan,strideGap,strideSpeed:r.velocity.length(),strideHeading:r.velocity.clone().setY(0).normalize()};
    }
    // Earliest reachable window is preferred; among near-identical windows prefer the cleaner route fit.
    if(!best||t<best.time-.055||(Math.abs(t-best.time)<=.055&&difficulty<best.difficulty))best=plan;
  }
  const plan=inStride||best;
  if(plan){r.ballPursuit={...plan,expires:throwTime+plan.time};return plan;}
  // Bridge brief sampling/reachability gaps, but never chase an expired catch window.
  const previous=r.ballPursuit;
  if(previous&&previous.expires>throwTime){
    const time=previous.expires-throwTime,point=ball.position.clone().addScaledVector(ballVel,time);
    point.y-=.5*9.81*time*time;
    if(point.y>=.1&&point.y<=highReach){
      const to=point.clone().sub(r.mesh.position).setY(0),flatDist=to.length();
      return {point,time,flatDist,routeGap:previous.routeGap,facing:flatDist>.001?r.heading.dot(to.normalize()):1};
    }
  }
  r.ballPursuit=null;
  return null;
}
function defenderSeesBall(d){
  if(throwTime<d.reaction)return false;
  if(!ballLive)return false;const eye=d.mesh.position.clone().add(new THREE.Vector3(0,1.72*d.mesh.scale.y,0)),to=ball.position.clone().sub(eye),dist=to.length();if(dist<.01)return true;const flat=to.clone().setY(0);if(flat.lengthSq()<.01)return true;flat.normalize();const facing=d.readingField?Math.sin(d.mesh.rotation.y)*flat.x+Math.cos(d.mesh.rotation.y)*flat.z:d.heading.dot(flat),skill=currentSkill();return facing>THREE.MathUtils.lerp(.18,-.12,skill)||(dist<THREE.MathUtils.lerp(3.0,5.8,skill)&&throwTime>d.reaction*.55);
}
// Predict a nearby intercept, not the eventual ground landing. The receiver's
// physical pursuit remains authoritative; this only aims bounded arms/hands.
function receiverHandTarget(a){
  if(!ballLive||!(a.profile?receiverCatchAware(a):a.ballSeen)||a.hasBall)return null;
  const chest=a.mesh.position.clone().add(new THREE.Vector3(0,1.35*a.mesh.scale.y,0));
  let best=null,bestDistance=Infinity;
  for(let t=0;t<=.2401;t+=.04){
    const point=ball.position.clone().addScaledVector(ballVel,t);point.y-=4.905*t*t;
    const future=chest.clone().addScaledVector(a.velocity,t);
    const distance=point.distanceToSquared(future);
    if(distance<bestDistance){bestDistance=distance;best=point;}
  }
  if(bestDistance>9)return null;
  const space=a.mesh.userData.visualRig||a.mesh;
  a.mesh.updateMatrixWorld(true);
  return space.worldToLocal(best);
}
function trackReceiverHands(a,dt){
  const hands=a.mesh.userData.hands||[],arms=a.mesh.userData.arms||[];
  const target=receiverHandTarget(a);
  if(!target){a.handTargets=null;return;}
  a.catchPose=Math.max(a.catchPose||0,.7);
  if(!a.handTargets)a.handTargets=hands.map(h=>h.position.clone());
  for(let i=0;i<hands.length;i++){
    const side=i===0?-1:1,shoulder=new THREE.Vector3(side*.48,1.48,.02);
    const wanted=target.clone();
    // Spread the palms to receive the nose, then close around it at contact.
    const incoming=ball.position.distanceTo(a.mesh.position);
    wanted.x+=side*(.095+.055*THREE.MathUtils.clamp((incoming-2.5)/3,0,1));
    const offset=wanted.clone().sub(shoulder),maxReach=.89;
    if(offset.length()>maxReach)offset.setLength(maxReach);
    wanted.copy(shoulder).add(offset);
    const delta=wanted.clone().sub(a.handTargets[i]),step=Math.max(0,dt)*(a.profile?7.5+Math.min(1,P.effective(a.profile.athleticism)/100)*3.5:5+currentSkill()*3);
    if(delta.length()>step)delta.setLength(step);
    a.handTargets[i].add(delta);hands[i].position.copy(a.handTargets[i]);
    // Orient the existing capsule along shoulder-to-hand, without stretching it.
    if(arms[i]){
      const direction=hands[i].position.clone().sub(shoulder);
      arms[i].position.copy(shoulder).addScaledVector(direction,.5);
      if(direction.lengthSq()>.0001)arms[i].quaternion.setFromUnitVectors(new THREE.Vector3(0,1,0),direction.normalize());
    }
  }
}
function animatePlayerContact(a,dt){
  if(a.profile&&!a.hasBall&&!a.trackingBall&&a.blockTarget&&a.blockAim&&a.mesh.position.distanceTo(a.blockTarget.mesh.position)<2.4)faceBlock(a,a.blockTarget,dt);
  if(a.finishPose){poseFinishPlayer(a);a.mesh.userData.assetController?.pose(a,dt);return;}
  a.shoveAnim=Math.max(0,(a.shoveAnim||0)-dt);const arms=a.mesh.userData.arms||[],hands=a.mesh.userData.hands||[],feet=a.mesh.userData.feet||[],legs=a.mesh.userData.legs||[];const shove=a.shoveAnim>0?Math.sin((1-a.shoveAnim/.34)*Math.PI):0,reach=THREE.MathUtils.clamp(Math.max(a.catchPose||0,a.swatPose||0),0,1),plant=THREE.MathUtils.clamp(a.plantPose||0,0,1),run=THREE.MathUtils.clamp(a.runIntensity||0,0,1),stride=Math.sin(a.runPhase||0)*.70*run;
  for(let i=0;i<arms.length;i++){const side=i===0?-1:1,armRun=reach>.05?0:(i===0?stride:-stride)*.58;arms[i].rotation.y=0;arms[i].rotation.x=shove*1.18-reach*.72+armRun;arms[i].rotation.z=side*.08*(1-shove*.5)+side*reach*.19;arms[i].position.set(side*(.53-reach*.11),1.22+reach*.44,shove*.27+reach*.22)}
  for(let i=0;i<hands.length;i++){const side=i===0?-1:1;hands[i].position.set(side*(.53-reach*.23*(a.catchReach||1)),.86+reach*1.18*(a.catchReach||1),reach*.44*(a.catchReach||1)+shove*.18)}
  for(let i=0;i<legs.length;i++){legs[i].rotation.x=(i===0?stride:-stride);legs[i].position.z=(i===0?stride:-stride)*.10}
  for(let i=0;i<feet.length;i++){const side=i===0?-1:1,step=(i===0?stride:-stride);feet[i].rotation.x=step*.48;feet[i].rotation.y=side*plant*.58;feet[i].position.z=-.11+plant*(i===0?.10:-.08)+step*.18;feet[i].position.y=.16+Math.max(0,-step)*.05*run}
  const body=a.mesh.userData.body;
  const move=a.jukeAnim>0?Math.sin(Math.PI*(1-a.jukeAnim/(a.jukeDuration||.56))):0,side=a.jukeSide||1;
  const airborne=Math.min(1,(a.jumpY||0)*2),swat=(a.swatPose||0)>.2;
  if(body){body.rotation.x=shove*.12-plant*.16-run*.06-airborne*.16;
    body.rotation.z=plant*.035+move*side*.48;
    body.rotation.y=0;
    body.position.y=1.24-move*.10;}
  for(let i=0;i<legs.length;i++){legs[i].rotation.z=move*(i===0?-.35:.35);legs[i].rotation.x-=airborne*.55;}
  for(let i=0;i<feet.length;i++)feet[i].position.x=(i===0?-1:1)*(.22+move*.18);
  for(let i=0;i<arms.length;i++){
    arms[i].rotation.z+=move*side*.55;
    if(airborne>0&&reach>.2){arms[i].position.y+=airborne*.14;arms[i].rotation.x-=airborne*.28;}
    if(swat){arms[i].rotation.x-=i===0?.6:.15;arms[i].rotation.z+=i===0?-.35:.25;}
  }
  const rig=a.mesh.userData.visualRig;
  if(rig){
    const progress=a.jukeAnim>0?1-a.jukeAnim/(a.jukeDuration||.56):0;
    const fooled=!a.profile&&a.fakeUntil>gameTime;
    const stumble=fooled?Math.sin(Math.min(1,(a.fakeUntil-gameTime)/650)*Math.PI):0;
    rig.rotation.y=a.jukeMove==='SPIN'&&a.jukeAnim>0?side*progress*Math.PI*2:side*move*.35;
    rig.rotation.y+=Math.sin(a.runPhase||0)*run*.055;
    const stumbleRun=(a.stumbleTime||0)/.48;
    rig.rotation.y+=(a.stumbleSide||1)*Math.sin(stumbleRun*Math.PI)*.12;
    rig.rotation.z=(a.stumbleSide||1)*Math.sin(stumbleRun*Math.PI)*.23+side*move*.16+(a.fakeSide||1)*stumble*.25;
    rig.position.y=-move*.12-stumble*.10-(a.landingPose||0)*.15-(a.takeoffPose||0)*.06;
    if(fooled){for(let i=0;i<arms.length;i++)arms[i].rotation.z+=(i===0?-1:1)*stumble*.7;}
  }
  // Distinct one-arm swat, two-hand high point, and secured-ball tuck.
  for(let i=0;i<hands.length;i++){
    if(swat){hands[i].position.y+=i===0?.22:-.14;hands[i].position.x+=i===0?-.14:.18;}
    if(a.hasBall){hands[i].position.set(i===0?.12:.42,1.18,.32);if(a.securedHands)hands[i].position.lerp(a.securedHands[i],Math.max(0,(a.catchStyleTime||0)/.6));arms[i].rotation.x=-.75;arms[i].position.y=1.18;}
  }
  if(a.hasBall&&a.catchStyleTime>0){
    a.catchStyleTime=Math.max(0,a.catchStyleTime-dt);const pose=Math.sin(Math.PI*a.catchStyleTime/.6);
    if(rig){rig.rotation.x=a.catchStyle==='LOW CATCH'?pose*.35:a.catchStyle==='HIGH POINT'?-pose*.18:0;
      if(a.catchStyle==='BACK SHOULDER'||a.catchStyle==='CATCH AND TURN')rig.rotation.y+=pose*.5;
      if(a.catchStyle==='OVER THE SHOULDER')rig.rotation.y-=pose*.3;}
    if(a.catchStyle==='TOE TAP')for(const foot of feet){foot.position.z=-.1;foot.rotation.x=pose*.55;}
  }else if(rig)rig.rotation.x=(a.landingPose||0)*.16-airborne*.10+Math.sin((a.stumbleTime||0)/.48*Math.PI)*.32;
  if(a.catchDive){
    a.catchDive.time+=dt;const t=Math.min(1,a.catchDive.time/.22);
    if(rig){rig.rotation.x=t*1.12;rig.position.y=-t*.16;}
    a.catchPose=1;
  }
  R?.animate(a,dt,ball);
  trackReceiverHands(a,dt);
  // Cushion the catch before bringing both hands to the ribs. Blend from the
  // actual contact pose even when the selected celebration has a different reach.
  if(a.hasBall&&a.securedHands&&a.catchStyleTime>0){
    const elapsed=.6-a.catchStyleTime;
    const t=THREE.MathUtils.smoothstep(elapsed,.018,a.catchOneHand?.31:.245);
    for(let i=0;i<hands.length;i++){
      const start=a.securedHands[i];
      const end=new THREE.Vector3(i?.415:.125,1.19,.315);
      const wrist=hands[i].position;
      wrist.lerpVectors(start,end,t);
      wrist.z+=Math.sin(t*Math.PI)*.07;
      wrist.y-=Math.sin(t*Math.PI)*.065;
    }
  }
  if(a.stiffArmTime>0&&a.stiffTarget&&a.hasBall){
    a.mesh.updateMatrixWorld(true);const local=(rig||a.mesh).worldToLocal(a.stiffTarget.mesh.position.clone().add(new THREE.Vector3(0,1.35,0)));
    hands[0].position.lerp(local,Math.sin(Math.min(1,a.stiffArmTime/.42)*Math.PI)*.85);
  }
  poseJointedLimbs(a);
  a.mesh.userData.assetController?.pose(a,dt);
}

// Two-bone IK keeps elbows/knees bent and every hand attached to a real arm.
function poseBone(mesh,start,end){
  mesh.position.copy(start).add(end).multiplyScalar(.5);
  const direction=end.clone().sub(start).normalize();
  mesh.quaternion.setFromUnitVectors(new THREE.Vector3(0,1,0),direction);
}
function bendJoint(start,end,upper,lower,bend){
  const delta=end.clone().sub(start),distance=THREE.MathUtils.clamp(delta.length(),.02,upper+lower-.001);
  delta.normalize();end.copy(start).addScaledVector(delta,distance);
  const along=(upper*upper-lower*lower+distance*distance)/(2*distance);
  bend.addScaledVector(delta,-bend.dot(delta));
  if(bend.lengthSq()<.001)bend.set(0,0,1).addScaledVector(delta,-delta.z);
  return start.clone().addScaledVector(delta,along).addScaledVector(bend.normalize(),Math.sqrt(Math.max(0,upper*upper-along*along)));
}
function poseJointedLimbs(a){
  const {hands,arms,forearms,legs,shins,feet}=a.mesh.userData;
  if(!forearms||!shins)return;
  const run=a.runIntensity||0,air=Math.min(1,(a.jumpY||0)*3),land=a.landingPose||0;
  const plant=THREE.MathUtils.clamp(a.plantPose||0,0,1),pedal=!!a.backpedal;
  for(let i=0;i<2;i++){
    const side=i?1:-1,shoulder=new THREE.Vector3(side*.48,1.48,.02),hand=hands[i].position;
    const phase=(a.runPhase||0)+i*Math.PI,stride=Math.sin(phase)*run*(pedal?.68:1);
    // Opposite arm leads the knee. Stop overriding hands as soon as the player
    // presents them for the ball, a block, or a defensive play.
    if(!a.handTargets&&!a.hasBall&&!a.catchDive){
      if(a.blockPose>0)hand.set(side*.32,1.35,.65);
      else if((a.catchPose||a.swatPose||0)<.2)hand.set(side*(.49+.07*stride),.97+.20*run-.225*stride,.17-.40*stride);
    }
    const elbow=bendJoint(shoulder,hand,.44,.46,new THREE.Vector3(side*.34,-.74,-.76));
    poseBone(arms[i],shoulder,elbow);poseBone(forearms[i],elbow,hand);
    hands[i].quaternion.setFromUnitVectors(new THREE.Vector3(0,1,0),elbow.clone().sub(hand).normalize());
    // The stance foot sweeps along the ground for one half-cycle, and the
    // recovering heel lifts as it passes the planted leg. Pin the outside foot
    // through a cut instead of rotating it in mid-air.
    const brace=i===(a.visualCutSide>0?1:0)?plant*(1-air):0;
    const recovery=Math.max(0,Math.cos(phase))*run*(1-air)*(1-brace);
    const hip=new THREE.Vector3(side*.19,.94,0),ankle=new THREE.Vector3(
      side*(.20+(a.jukeAnim>0?.08:0)+brace*.14),
      .12+recovery*(pedal?.15:.31)+air*(i?.15:.26)+land*.10,
      stride*.37*(1-air)*(1-brace*.83)-air*.16);
    if(a.hurdleTime>0&&air>0){const tuck=Math.min(1,(a.jumpY||0)*2.2);ankle.y+=tuck*(i?.22:.40);ankle.z+=tuck*(i?-.16:.25);}
    const knee=bendJoint(hip,ankle,.45,.45,new THREE.Vector3(side*.06,0,1));
    poseBone(legs[i],hip,knee);poseBone(shins[i],knee,ankle);
    feet[i].position.copy(ankle);feet[i].position.z+=.07;
    feet[i].rotation.x=Math.PI/2+recovery*(pedal?-.20:.58)+air*.3;
    feet[i].rotation.y=side*(.045+.46*brace);
  }
}

function actorStrength(a){return THREE.MathUtils.clamp(a?.profile?(P.effective(a.profile.strength)||50)/100+P.traits(a.profile).bodyBonus+(a.signature==='Contact Balance'?.025:0)+(a.style==='Power Receiver'?.025:0):(a?.strength||50)/100,.01,1)}
function nearestCornerContact(r,maxDist=1.24){let best=null,bestDist=maxDist;for(const d of defenders){if(d.kind!=='corner')continue;const dist=Math.hypot(d.mesh.position.x-r.mesh.position.x,d.mesh.position.z-r.mesh.position.z);if(dist<bestDist){best=d;bestDist=dist}}return best?{player:best,dist:bestDist}:null}
function receiverContactFactors(r){const hit=nearestCornerContact(r);if(!hit)return{speed:1,accel:1,edge:0};const edge=actorStrength(r)-actorStrength(hit.player);return{speed:THREE.MathUtils.clamp(.92+edge*.42,.66,1.03),accel:THREE.MathUtils.clamp(.82+edge*.42,.54,1.04),edge}}
function contestedStrengthBonus(receiver,defender,distance){if(!receiver||!defender||distance>=1.45)return 0;const rs=actorStrength(receiver),ds=actorStrength(defender),closeness=distance<.85?1:.62;return THREE.MathUtils.clamp(((rs-ds)*.24+(rs-.5)*.06+(receiver.profile?Math.max(0,P.effective(receiver.profile.size)-50)*.001:0))*closeness,-.11,.10)}

function updateReceiver(r,dt,now){
  if(r.blockEngagement){
    const approach=ballLive?ballApproach(r.mesh.position.clone().add(new THREE.Vector3(0,1.6,0)),.32):null;
    if(approach&&approach.time<.32&&approach.dist<1.5)releaseBlock(r.blockEngagement);else return;
  }
  readOptionRoute(r);
  updateTricks(r,dt,false);
  r.shoveCooldown=Math.max(0,r.shoveCooldown-dt);r.shoveSlow=Math.max(0,r.shoveSlow-dt);r.stagger=Math.max(0,r.stagger-dt);r.burst=Math.max(0,(r.burst||0)-dt);r.catchPose=Math.max(0,(r.catchPose||0)-dt*4.8);r.comebackPlant=Math.max(0,(r.comebackPlant||0)-dt);r.plantPose=r.comebackPlant>0?Math.min(1,r.comebackPlant/.18):Math.max(0,(r.plantPose||0)-dt*5.5);
  if(!ballLive){r.ballPursuit=null;r.comebackActive=false;r.comebackPlant=0;r.underthrowDifficulty=0}
  // Footfall phase follows ground covered. A receiver waiting in a window
  // does not keep running in place. Approach hard cuts with a shorter stride.
  const speed=r.velocity.length(),step=speed*dt;
  r.distance+=step;
  r.runPhase=(r.runPhase||0)+step*2.1;
  r.runIntensity=THREE.MathUtils.lerp(r.runIntensity||0,Math.min(1,speed/r.maxSpeed),1-Math.exp(-dt*12));
  const shape=r.path.length>1?routeShape(r.path):null;
  let target=routePosition(r.path,r.distance+THREE.MathUtils.clamp(.84+speed*.115,.84,1.95));
  let settle=1;
  const hold=['Curl','Stick','Bubble','Bubble Left','Tunnel','Slip','Lead','Out','Flat','Comeback','Whip'].includes(r.route);
  if(shape&&hold&&r.distance>shape.length-2){
    target.copy(r.path.at(-1));settle=THREE.MathUtils.clamp(r.mesh.position.distanceTo(target)/1.8,0,1);
  }
  if(shape&&!ballLive&&!V.isOption(r.route)&&(Math.abs(target.x)>24.69||target.z<=ENDZONE_BACK_Z+1)){
    // Throttle down only where the route actually stops at the boundary.
    const ahead=routePosition(r.path,r.distance+3);
    if(ahead.distanceToSquared(target)<.01)settle=Math.min(settle,r.mesh.position.distanceTo(target)/2.25);
  }
  if(r.screenTarget&&!ballLive&&!V.isOption(r.route)){
    const anchor=r.path[r.path.length-1];
    if(r.mesh.position.distanceTo(anchor)<4||r.screenOutlet){
      if(!r.screenOutlet||now>=(r.screenReadAt||0)){r.screenOutlet=V.screenOutlet({anchor,losZ:worldZForYards(ballSpotYards),awareness:F.awareness(r.profile),defenders:defenders.map(d=>({x:d.mesh.position.x,z:d.mesh.position.z}))});r.screenReadAt=now+240;}
      target.set(r.screenOutlet.x,0,r.screenOutlet.z);settle=THREE.MathUtils.clamp(target.distanceTo(r.mesh.position)/1.8,0,1);
    }
  }
  r.trackingBall=false;let stridePlan=null;
  if(ballLive){
    // A lead stays with its seal unless the ball is coming directly to its hands.
    const blockPass=r.route==='Lead'&&r.blockAim?ballApproach(r.mesh.position.clone().add(new THREE.Vector3(0,1.6,0)),.32):null;
    const stayBlocking=r.route==='Lead'&&r.blockAim&&!(blockPass&&blockPass.time<.32&&blockPass.dist<1.5);
    const plan=stayBlocking?null:receiverBallPlan(r);
    if(plan){
      settle=1;
      r.trackingBall=true;r.catchTrackingUntil=throwTime+.16;r.burst=Math.max(r.burst,.38);predictedLanding.copy(plan.point);predictedFlightTime=plan.time;
      stridePlan=plan.strideHeading?plan:null;
      const underthrown=!stridePlan&&plan.facing<-.10;
      if(underthrown&&!r.comebackActive){
        r.comebackActive=true;
        const turnSkill=P.effective((r.profile?.turning||50))/100;r.comebackPlant=THREE.MathUtils.clamp((.14+r.velocity.length()*.012+(-plan.facing)*.075)*THREE.MathUtils.lerp(1.16,.78,turnSkill),.12,.34);
        r.underthrowDifficulty=THREE.MathUtils.clamp(.06+(-plan.facing)*.16+plan.routeGap*.010,.06,.30);
      }else if(!underthrown&&r.comebackActive&&r.comebackPlant<=0){
        r.comebackActive=false;r.underthrowDifficulty=0;
      }
      // During the plant he has to gather himself; immediately afterward he attacks the earliest reachable catch point.
      if(stridePlan){r.comebackActive=false;r.comebackPlant=0;r.underthrowDifficulty=0;target.copy(r.mesh.position).add(stridePlan.strideHeading);}
      else if(r.comebackActive&&r.comebackPlant>0)target.copy(r.mesh.position).addScaledVector(r.heading,.38);else target.copy(plan.point);
    }
  }
  if(r.blockAim&&!r.trackingBall&&(playState==='run'||r.route==='Lead')){target.copy(r.blockAim);settle=THREE.MathUtils.clamp(target.distanceTo(r.mesh.position)/1.2,0,1);}
  if(!ballLive&&!r.blockAim&&['Route Technician','Possession Receiver'].includes(r.style)&&['Curl','Stick','Option'].includes(r.route)&&settle<1){
    const near=defenders.find(d=>d.mesh.position.distanceTo(target)<3);if(near)target.x=THREE.MathUtils.clamp(target.x+Math.sign(target.x-near.mesh.position.x||1)*(1+F.awareness(r.profile)*.006),-24,24);
  }
  const desired=target.clone().sub(r.mesh.position);desired.y=0;if(desired.lengthSq()>.0001)desired.normalize();else desired.copy(r.heading);
  const current=r.heading.clone().normalize(),angle=Math.acos(THREE.MathUtils.clamp(current.dot(desired),-1,1)),cross=current.x*desired.z-current.z*desired.x,sign=cross<0?-1:1,turnRating=P.effective((r.profile?.turning||50))/100,turnRateBase=r.comebackPlant>0?2.25:r.comebackActive?8.8:(r.trackingBall?12.6:(r.profile?3.8+6*turnRating:7.7)),turnRate=turnRateBase*V.weather(matchWeather().name).cut*THREE.MathUtils.lerp(.76,1.22,turnRating)*(r.signature==='Route Artist'?1.04:1),turn=Math.min(angle,turnRate*dt)*sign,c=Math.cos(turn),ss=Math.sin(turn);r.heading.set(current.x*c-current.z*ss,0,current.x*ss+current.z*c).normalize();
  if(angle>.45&&!r.trackingBall){r.plantPose=Math.max(r.plantPose,Math.min(1,angle/1.8));r.visualCutSide=sign;}
  const familiarity=F.chemistry(r.profile,plays[selectedPlay].name),release=r.style==='Deep Threat'&&r.distance<8?1.035:1;
  const contact=receiverContactFactors(r),cutPenalty=THREE.MathUtils.clamp(angle/(Math.PI*.7),0,1),cutRating=P.effective((r.profile?.cutting||50))/100;
  const slow=(r.shoveSlow>0?.68:1)*(r.stagger>0?.78:1),burst=r.trackingBall?P.traits(r.profile).pursuitBurst*(1+familiarity):1;
  const speedCutLoss=THREE.MathUtils.lerp(.48,.19,cutRating),accelCutLoss=THREE.MathUtils.lerp(.40,.16,cutRating);
  let pace=r.comebackPlant>0?.27:1;
  if(shape&&!r.trackingBall&&!r.blockAim){
    for(const cut of shape.cuts){
      const toPlant=cut.distance-r.distance;
      if(toPlant<-.8||toPlant>3)continue;
      const severity=THREE.MathUtils.clamp((cut.angle-.25)/1.75,0,1);
      const load=severity*(1-THREE.MathUtils.smoothstep(toPlant,0,2.8))*(1-THREE.MathUtils.smoothstep(-toPlant,.1,.8));
      pace=Math.min(pace,1-load*THREE.MathUtils.lerp(.66,.39,Math.min(1,cutRating)));
      if(load>r.plantPose){r.plantPose=load;r.visualCutSide=cut.side;}
    }
  }
  const top=stridePlan?Math.min(stridePlan.strideSpeed,r.maxSpeed*burst):r.maxSpeed*burst;
  const desiredSpeed=top*(1-speedCutLoss*cutPenalty)*slow*pace*contact.speed*settle;
  const accel=(r.trackingBall?34:11+16*cutRating)*release*(1+familiarity)*(1-accelCutLoss*cutPenalty)*(r.stagger>0?.62:1)*contact.accel;
  const dv=r.heading.clone().multiplyScalar(desiredSpeed).sub(r.velocity).clampLength(0,accel*dt);
  r.velocity.add(dv);if(r.comebackPlant>0)r.velocity.multiplyScalar(Math.pow(.16,dt));
  r.mesh.position.addScaledVector(r.velocity,dt).addScaledVector(r.impactVel,dt);
  r.impactVel.multiplyScalar(Math.pow(.055,dt));
  const face=Math.atan2(r.heading.x,r.heading.z),delta=Math.atan2(Math.sin(face-r.mesh.rotation.y),Math.cos(face-r.mesh.rotation.y));r.mesh.rotation.y+=THREE.MathUtils.clamp(delta,-11.5*dt,11.5*dt);
  let shouldJump=false;if(ballLive){const catchPoint=r.mesh.position.clone().add(new THREE.Vector3(0,1.92*r.mesh.scale.y,0)),approach=ballApproach(catchPoint,.9);if(r.trackingBall&&approach&&approach.time<.58&&approach.dist<1.52)r.catchPose=1;shouldJump=wantsHighPoint(r)}updateJump(r,dt,shouldJump);
  if(ballLive&&!stridePlan&&!r.catchDive&&r.trackingBall&&r.jumpY<.03){
    const point=ball.position.clone().addScaledVector(ballVel,.20);point.y-=4.905*.04;
    const to=point.clone().sub(r.mesh.position),gap=Math.hypot(to.x,to.z);
    if(point.y>.20&&point.y<.85&&gap>.8&&gap<P.traits(r.profile).diveReach&&to.setY(0).normalize().dot(r.heading)>.25){
      r.catchDive={time:0,direction:to.clone()};r.velocity.addScaledVector(to,1.4);r.jumpCooldown=.7;
    }
  }
  if(r.catchDive&&r.catchDive.time>.55){r.catchDive=null;r.landingPose=1;}
  animatePlayerContact(r,dt);const ring=r.mesh.userData.trackRing;if(ring){ring.visible=r.trackingBall;ring.rotation.z+=dt*2.8}
  if(!r.history.length||now-r.history[r.history.length-1].t>=30){
    const sample=r.history.length>=32?r.history.shift():{p:new THREE.Vector3(),v:new THREE.Vector3()};
    sample.t=now;sample.p.copy(r.mesh.position);sample.v.copy(r.velocity);r.history.push(sample);
  }
}

function observedReceiver(r,delayMs,now){let s=r.history[0]||{p:r.mesh.position,v:r.velocity};for(let i=r.history.length-1;i>=0;i--){if(r.history[i].t<=now-delayMs){s=r.history[i];break}}return s}
function getDeepThreat(side,delay,now){let best=null;for(const r of receivers){const o=observedReceiver(r,delay,now);if(side===0||Math.sign(o.p.x||side)===side||Math.abs(o.p.x)<5){if(!best||o.p.z<best.p.z)best=o}}return best}

// Assign a projected crossing to the closest zone landmark. Keep a small
// overlap at each seam so the outgoing defender carries it until help arrives.
function zoneThreat(d,landmark,delay,now,skill){
  let choice=null,best=Infinity;
  const lead=.13+.12*skill;
  for(const r of receivers){
    const o=observedReceiver(r,delay,now),x=o.p.x+o.v.x*lead,z=o.p.z+o.v.z*lead;
    const width=Math.abs(x-d.zoneX),depth=Math.abs(z-landmark.z);
    if(width>10||depth>16)continue;
    let nearest=width;
    for(const mate of defenders)if(mate.kind==='corner')nearest=Math.min(nearest,Math.abs(x-mate.zoneX));
    if(width>nearest+1.2)continue;
    const score=width+depth*.68+(width-nearest)*2;
    if(score<best){best=score;choice=o;}
  }
  return choice;
}
// DB logic only uses delayed observed position/velocity and scheme leverage. It never reads route names or route paths.
function defenderTarget(d,now){
  if(modeRuntime?.active&&d.assignment==='rush')return new THREE.Vector3(0,0,worldZForYards(snapSpotYards)+10);
  if(d.setRead&&now<d.setRead.readyAt&&d.setLandmark)return d.setLandmark.clone();
  if(d.fakeUntil>gameTime&&d.fakeTarget)return d.fakeTarget.clone();
  const repeatedScreens=V.cleanHistory(franchise.scouting).filter(p=>['Bubble','Bubble Left','Tunnel','Slip'].includes(p.route)).length;
  const delay=d.reaction*1000*(1-Math.min(.3,repeatedScreens*.045)),skill=currentSkill();
  // React to a delayed shallow release and clustered lead runners, never to a called route.
  if(playState==='live'&&throwClock<7.5&&repeatedScreens>1){
    const shallow=receivers.map(r=>observedReceiver(r,delay,now)).filter(o=>o.p.z>worldZForYards(snapSpotYards)-3&&Math.abs(o.v.x)>1.5);
    const seen=shallow.find(o=>o.p.distanceTo(d.mesh.position)<10);
    if(seen&&d.kind==='corner'&&throwClock<7.4+Math.min(.25,repeatedScreens*.04))return seen.p.clone().addScaledVector(seen.v,.18);
  }
  if(playState==='run'&&ballCarrier){
    const distance=d.mesh.position.distanceTo(ballCarrier.mesh.position);
    const o=observedReceiver(ballCarrier,delay,now);
    // At arm's length, use local contact awareness instead of chasing a stale point behind the runner.
    const position=distance<4?ballCarrier.mesh.position.clone():o.p.clone().addScaledVector(o.v,Math.min(d.reaction,.22));
    const velocity=distance<4?ballCarrier.velocity:o.v,dx=position.x-d.mesh.position.x,dz=position.z-d.mesh.position.z;
    const intercept=V.pursuitTime(dx,dz,velocity.x,velocity.z,d.maxSpeed);
    const lead=distance<4?.10+d.technique*.12:Math.max(.18,intercept*(.8+d.technique*.2));
    const target=position.addScaledVector(velocity,lead);
    // First defender closes; support protects the upfield shoulder instead of joining the same chase line.
    if(distance>4&&d.pursuitRole>0){
      const side=d.zoneX>=ballCarrier.mesh.position.x?1:-1;
      target.x+=side*(d.pursuitRole===1?.8:1.8);
      target.z-=d.pursuitRole===1?.7:1.5;
    }
    target.x=THREE.MathUtils.clamp(target.x,-25.4,25.4);target.z=Math.max(GOAL_LINE_Z-.5,target.z);return target;
  }
  const seesBall=ballLive&&defenderSeesBall(d),los=worldZForYards(snapSpotYards);
  // Recognize a receiver waiting behind the line from delayed observations, not play metadata.
  if(d.kind==='corner'&&now-snapTime>1700-skill*650){
    const near=receivers.map(r=>observedReceiver(r,delay,now)).find(o=>o.p.z>los-.5&&Math.abs(o.p.x-d.zoneX)<8&&o.v.length()<3);
    if(near)return near.p.clone().addScaledVector(near.v,.12);
  }
  if(d.kind==='corner'&&(currentDefense.corner==='zone'||currentDefense.corner==='deepzone')){
    const depth=currentDefense.corner==='deepzone'?20:8;
    const target=new THREE.Vector3(d.zoneX,0,los-depth-snapMemory.depth);
    const closest=zoneThreat(d,target,delay,now,skill);
    if(closest){
      const weight=currentDefense.corner==='zone'?.70:.52;
      target.lerp(closest.p,weight).addScaledVector(closest.v,.13+skill*.15);
    }
    if(seesBall){const approach=ballApproach(target,1.0);if(approach&&approach.dist<12)target.lerp(approach.point,.65);}
    target.z=Math.max(ENDZONE_BACK_Z+1,target.z);return target;
  }
  if(d.kind==='corner'){
    const r=receivers[d.target],o=observedReceiver(r,delay,now);let target=o.p.clone(),v=o.v.clone();v.y=0;
    const speed=v.length();if(speed>.2)v.multiplyScalar(1/speed);
    if(currentDefense.corner==='press'){
      // Stay square for the jam, then ride the near shoulder on the release.
      if(!d.jamUsed&&o.p.z>los-5)target.z-=.45;
      else target.addScaledVector(v,.5+skill*.45);
    }
    if(currentDefense.corner==='under'){target.z+=1.5;target.x*=.95}
    if(currentDefense.corner==='off'){
      // Preserve the cushion on a vertical. Give it up when the receiver
      // throttles down or breaks across the field, after the reaction delay.
      const vertical=THREE.MathUtils.smoothstep(-o.v.z,1,6);
      target.z-=.55+vertical*(1.7+.5*skill);
      target.x+=o.v.x*(.08+.12*skill);
      if(!d.hipsOpen)target.x-=Math.sign(o.p.x)*.42;
    }
    if(!ballLive)target.addScaledVector(v,(snapMemory.anticipation[d.target]||0)+(['Gamblers','Ball Hawks'].includes(V.identity(activeRound()).name)?.7:0));
    if(currentDefense.corner==='trail'){target.z+=.7}
    if(currentDefense.corner==='match'){target.addScaledVector(v,.35+skill*.85);target.z+=o.p.z<-4?.45:.1;target.x*=o.p.z<-5?.96:1}
    if(currentDefense.corner==='allout'){target.addScaledVector(v,.8+skill*1.05);target.z-=.3}
    // Better levels and route-jumping schemes try to occupy the receiver's path using only observed movement.
    if(!ballLive&&(currentDefense.corner==='match'||currentDefense.corner==='allout'||currentDefense.id==='robber'))target.addScaledVector(v,THREE.MathUtils.lerp(.15,1.45,skill));
    if(!ballLive&&d.smartDeep&&o.v.z<-1){
      target.z=Math.min(target.z,o.p.z-d.depth);
      target.x=o.p.x+o.v.x*Math.min(.45,d.reaction+.15);
      target.z=Math.max(ENDZONE_BACK_Z+1,target.z);
    }
    if(seesBall){
      // Break on a nearby chest-high crossing before chasing the turf behind it.
      const chest=d.mesh.position.clone().add(new THREE.Vector3(0,1.65*d.mesh.scale.y,0));
      const cross=ballApproach(chest,1.0);
      if(cross&&cross.dist<4.5)target.lerp(cross.point,.74+.16*skill);
      else {
        const land=getBallLanding(),ballTarget=land?land.point:ball.position;
        if(ballTarget.distanceTo(d.mesh.position)<8.5+9.5*skill)target.lerp(ballTarget,.28+.40*skill);
      }
    }
    return target;
  }
  if(d.kind==='safety'){
    const side=d.zoneX<0?-1:1;
    const best=receivers.reduce((a,r,i)=>playerOverall(r.profile)>playerOverall(receivers[a].profile)?i:a,0);
    const help=snapMemory.attention>.2?snapMemory.help:best;
    const bracket=(currentDefense.safety==='bracket'||snapMemory.attention>.4)&&Math.sign(receivers[help].start.x)===side;
    const th=bracket?observedReceiver(receivers[help],delay,now):getDeepThreat(side,delay,now);if(!th)return d.mesh.position.clone();let target=th.p.clone();
    if(currentDefense.safety==='patient'&&!seesBall){target.x=THREE.MathUtils.clamp(target.x,-20,20);target.z-=7.2}
    else if(currentDefense.safety==='aggressive'&&!seesBall){target.x*=.45;target.z-=4.5}
    else if(seesBall){const land=getBallLanding();target.lerp(land?land.point:ball.position,THREE.MathUtils.lerp(.45,.84,skill))}else{target.x*=.72;target.z-=6}
    if(!seesBall){
      target.z-=snapMemory.depth+V.identity(activeRound()).depth;
      if(bracket){target.x=th.p.x;target.z=th.p.z-4-snapMemory.depth;}
      if(currentDefense.safety==='rotate'){
        if(side<0){target.x*=.4;target.z=Math.min(los-16,th.p.z-9);}
        else {target.x=THREE.MathUtils.clamp(th.p.x,-12,12);target.z=los-10;}
      }
    }
    target.z=Math.max(ENDZONE_BACK_Z+1,target.z);return target;
  }
  if(d.kind==='robber'){
    if(seesBall){const land=getBallLanding();return land?land.point.clone():ball.position.clone();}
    // The robber reads QB gaze with delay, plus actual inside receiver movement—not the called play.
    const look=new THREE.Vector3();camera.getWorldDirection(look);const gazeX=THREE.MathUtils.clamp(camera.position.x+look.x*28,-9,9);let inside=0,count=0;
    for(const r of receivers){const o=observedReceiver(r,delay,now);if(Math.abs(o.p.x)<12){inside+=o.p.x;count++}}
    return new THREE.Vector3(THREE.MathUtils.lerp(gazeX,count?inside/count:0,.35),0,los-12-snapMemory.depth);
  }
  return d.mesh.position.clone();
}
// Coverage stance is separate from travel heading. Square defenders can see
// the QB while retreating. Once the receiver stacks them they must turn and run.
function coverageStance(d){
  d.readingField=false;d.backpedal=false;
  if(playState!=='live'&&playState!=='thrown'||d.assignment==='rush'||d.fakeUntil>gameTime||
     modeConfig?.controlledRole==='defender'&&modeRuntime?.actor()===d)return;
  const zone=d.kind!=='corner'||currentDefense.corner==='zone'||currentDefense.corner==='deepzone';
  const p=d.mesh.position;
  let yaw=Math.atan2(-p.x,worldZForYards(snapSpotYards)+10-p.z);
  if(!zone){
    const r=receivers[d.target];if(!r)return;
    const o=observedReceiver(r,d.reaction*1000,gameTime),gap=o.p.z-p.z;
    if(gap<1.65&&o.v.z<-2||Math.abs(o.p.x-p.x)>3.5||d.jamUsed)d.hipsOpen=true;
    if(d.hipsOpen)return;
    yaw=Math.atan2(o.p.x-p.x,Math.max(1,gap));
  }
  if(!ballLive)d.breakingOnPass=false;
  else if(d.ballSeen&&d.velocity.length()>3.5)d.breakingOnPass=true;
  if(d.breakingOnPass)return;
  d.readingField=true;
  return yaw;
}
function updateDefender(d,target,dt){
  d.tackleCooldown=Math.max(0,(d.tackleCooldown||0)-dt);
  d.catchPose=Math.max(0,(d.catchPose||0)-dt*5);
  if(d.blockEngagement)return;
  if(footballExperience?.defense(d,dt)){animatePlayerContact(d,dt);return;}
  if(d.diveTime>0){
    // A launched tackle has committed momentum. It cannot home in on a receiver's next cut.
    d.diveTime=Math.max(0,d.diveTime-dt);d.mesh.position.addScaledVector(d.velocity,dt);
    const progress=1-d.diveTime/.28;d.mesh.position.y=Math.sin(progress*Math.PI)*.28;
    d.mesh.rotation.x=0;d.finishPose={pitch:Math.sin(Math.min(1,progress*2)*Math.PI/2)*1.12,roll:0,yaw:0,drop:progress*.25,fold:.6,wrapTarget:ballCarrier};
    d.mesh.rotation.y=Math.atan2(d.heading.x,d.heading.z);d.catchPose=1;animatePlayerContact(d,dt);
    if(d.diveTime===0){d.diveRecovery=.58-.2*d.technique;d.velocity.multiplyScalar(.25);}
    return;
  }
  if(d.diveRecovery>0){
    d.diveRecovery=Math.max(0,d.diveRecovery-dt);d.mesh.rotation.x=0;const settle=Math.min(1,d.diveRecovery/.3);d.finishPose={pitch:1.25*settle,roll:.18*settle,drop:.5*settle,fold:.6*settle};
    d.mesh.position.y=0;d.velocity.multiplyScalar(Math.pow(.04,dt));d.mesh.position.addScaledVector(d.velocity,dt);
    animatePlayerContact(d,dt);return;
  }
  d.finishPose=null;d.mesh.rotation.x=0;
  d.shoveCooldown=Math.max(0,d.shoveCooldown-dt);d.shoveSlow=Math.max(0,d.shoveSlow-dt);d.stagger=Math.max(0,d.stagger-dt);d.swatPose=Math.max(0,(d.swatPose||0)-dt*5.2);
  const squareYaw=coverageStance(d);
  d.ballSeen=defenderSeesBall(d);
  const pos=d.mesh.position,desired=target.clone().sub(pos).setY(0),gap=desired.length();
  if(gap<.045)desired.copy(d.heading);else desired.normalize();
  const current=d.heading.clone().normalize();let angle=Math.acos(THREE.MathUtils.clamp(current.dot(desired),-1,1));
  // Planting: a DB pointed the wrong way cannot instantly rotate 90–180 degrees. Big changes reduce usable speed and acceleration.
  const cross=current.x*desired.z-current.z*desired.x,sign=cross<0?-1:1,maxTurn=d.turnRate*V.weather(matchWeather().name).cut*dt*(d.fakeUntil>gameTime?.65:1),turn=Math.min(angle,maxTurn)*sign;const c=Math.cos(turn),ss=Math.sin(turn);d.heading.set(current.x*c-current.z*ss,0,current.x*ss+current.z*c).normalize();
  const plantPenalty=THREE.MathUtils.clamp(angle/(Math.PI*.75),0,1);
  if(plantPenalty>.48){d.plantPose=THREE.MathUtils.clamp((plantPenalty-.48)*1.6,0,.85);d.visualCutSide=sign;}
  else d.plantPose=Math.max(0,(d.plantPose||0)-dt*4.5);
  const slow=(d.shoveSlow>0?.67:1)*(d.stagger>0?.76:1),pursuitBoost=d.blockTime>0?d.blockSlow:1;
  const retreat=d.readingField&&d.heading.z<-.35,limit=d.maxSpeed*pursuitBoost*(1-.5*plantPenalty)*slow;
  // Ease into a landmark to avoid orbiting a stationary receiver. A pursuit
  // defender keeps driving through the runner and can still miss in space.
  const pace=d.readingField&&!d.ballSeen?Math.min(limit*(retreat?.76:1),gap*4.2):gap<.045?0:limit;
  const maxDv=d.accel*(1-.45*plantPenalty)*(d.stagger>0?.62:1)*dt;
  d.velocity.add(d.heading.clone().multiplyScalar(pace).sub(d.velocity).clampLength(0,maxDv));
  pos.addScaledVector(d.velocity,dt).addScaledVector(d.impactVel,dt);d.impactVel.multiplyScalar(Math.pow(.055,dt));
  const yaw=squareYaw??Math.atan2(d.heading.x,d.heading.z),diff=yaw-d.mesh.rotation.y;
  d.mesh.rotation.y+=THREE.MathUtils.clamp(Math.atan2(Math.sin(diff),Math.cos(diff)),-10*dt,10*dt);
  const speed=d.velocity.length();
  d.backpedal=d.readingField&&d.velocity.z<-.6;
  d.runIntensity=THREE.MathUtils.lerp(d.runIntensity||0,Math.min(1,speed/d.maxSpeed),1-Math.exp(-dt*12));
  d.runPhase=(d.runPhase||0)+dt*speed*(d.backpedal?-2.45:2.1);
  let shouldJump=false;if(ballLive){const handTarget=pos.clone().add(new THREE.Vector3(0,2.00*d.mesh.scale.y,0)),approach=ballApproach(handTarget,.72);if(d.ballSeen&&approach&&approach.time<.42&&approach.dist<THREE.MathUtils.lerp(1.02,1.38,currentSkill()))d.swatPose=1;shouldJump=wantsHighPoint(d)}updateJump(d,dt,shouldJump);animatePlayerContact(d,dt);
}


// Physical collisions + hand-fighting. STR controls who keeps momentum, who gets displaced, and how effective a shove is.
function shovePlayer(shover,target,nx,nz){
  const shoveStr=actorStrength(shover),targetStr=actorStrength(target),edge=THREE.MathUtils.clamp(shoveStr-targetStr,-.75,.75),edge01=(edge+.75)/1.5;
  const force=(2.35+shoveStr*1.95+Math.random()*.65)*THREE.MathUtils.lerp(.72,1.22,edge01),selfRetention=THREE.MathUtils.lerp(.69,.88,edge01),targetRetention=THREE.MathUtils.lerp(.82,.61,edge01);
  shover.shoveCooldown=.75+Math.random()*.5;target.shoveCooldown=.55;shover.shoveSlow=THREE.MathUtils.lerp(.34,.18,edge01);target.stagger=.16+shoveStr*.15+Math.max(0,edge)*.18+Math.random()*.08;shover.shoveAnim=.34;target.shoveAnim=Math.max(target.shoveAnim||0,.12);
  shover.velocity.multiplyScalar(selfRetention);target.velocity.multiplyScalar(targetRetention);shover.impactVel.add(new THREE.Vector3(-nx,0,-nz).multiplyScalar(THREE.MathUtils.lerp(.78,.38,edge01)));target.impactVel.add(new THREE.Vector3(nx,0,nz).multiplyScalar(force));
}
function solvePlayerCollisions(dt){
  const all=[...receivers,...defenders];for(let a=0;a<all.length;a++)for(let b=a+1;b<all.length;b++){
    const A=all[a],B=all[b];if(A.blockEngagement&&A.blockEngagement===B.blockEngagement)continue;if((A.hurdleTime>0&&A.hurdleTarget===B&&A.jumpY>.48&&(B.diveTime>0||B.divingThisStep||B.diveRecovery>0))||(B.hurdleTime>0&&B.hurdleTarget===A&&B.jumpY>.48&&(A.diveTime>0||A.divingThisStep||A.diveRecovery>0)))continue;const dx=B.mesh.position.x-A.mesh.position.x,dz=B.mesh.position.z-A.mesh.position.z,dist=Math.hypot(dx,dz),min=.40*(A.mesh.scale.x+B.mesh.scale.x);if(dist>0&&dist<min){const overlap=min-dist,nx=dx/dist,nz=dz/dist,crossTeam=!!A.profile!==!!B.profile,sA=crossTeam?actorStrength(A):.5,sB=crossTeam?actorStrength(B):.5,total=Math.max(.01,sA+sB),moveA=overlap*(sB/total),moveB=overlap*(sA/total);A.mesh.position.x-=nx*moveA;A.mesh.position.z-=nz*moveA;B.mesh.position.x+=nx*moveB;B.mesh.position.z+=nz*moveB;if(A.velocity)A.velocity.multiplyScalar(THREE.MathUtils.lerp(.98,.89,moveA/Math.max(.001,overlap)));if(B.velocity)B.velocity.multiplyScalar(THREE.MathUtils.lerp(.98,.89,moveB/Math.max(.001,overlap)))}
  }
  // Only press corners get a jam. A successful release or a missed punch
  // costs the corner the same opportunity; no repeat shove on a flying ball.
  if(playState!=='live'||ballLive||!['press','allout'].includes(currentDefense.corner))return;
  const los=worldZForYards(snapSpotYards);
  for(const d of defenders){
    if(d.kind!=='corner'||d.jamUsed||d.blockEngagement||d.jumpY>.08||d.shoveCooldown>0)continue;
    const r=receivers[d.target];
    if(!r||r.blockEngagement||r.jumpY>.08||r.shoveCooldown>0)continue;
    const dx=d.mesh.position.x-r.mesh.position.x,dz=d.mesh.position.z-r.mesh.position.z,dist=Math.hypot(dx,dz);
    if(r.mesh.position.z<los-5||dz>.15){d.jamUsed=true;continue;}
    if(dist>1.12||dist<.05)continue;
    d.jamUsed=true;
    const edge=actorStrength(r)-actorStrength(d),outside=Math.abs(dx)/dist;
    const beat=THREE.MathUtils.clamp(.48+edge*.35+outside*.19,.18,.88);
    if(Math.random()<beat)shovePlayer(r,d,dx/dist,dz/dist);
    else shovePlayer(d,r,-dx/dist,-dz/dist);
  }
}

function centerThrowDirection(){
  // Use the camera's true forward vector so the football follows the exact center reticle.
  // This avoids any projection/unprojection mismatch between the HUD crosshair and the 3D throw ray.
  camera.updateMatrixWorld(true);
  const dir=new THREE.Vector3();
  camera.getWorldDirection(dir);
  return dir.normalize();
}
function throwStats(held){
  const power=THREE.MathUtils.clamp(.12+held/1.55,0,1);let quality;if(held<.22)quality=THREE.MathUtils.lerp(.35,.72,held/.22);else if(held<=1.22)quality=THREE.MathUtils.lerp(.82,1,1-Math.abs(held-.68)/.54);else quality=THREE.MathUtils.lerp(.80,.28,THREE.MathUtils.clamp((held-1.22)/.58,0,1));const qb=D?.unitPlayer(franchise,'QB');if(qb)quality*=THREE.MathUtils.clamp(.72+(qb.specialties.accuracy||65)*.0018+(qb.specialties.release||65)*.001+(qb.turning||65)*.0004,.8,1.05);return{power,quality:THREE.MathUtils.clamp(quality,.25,1)};
}
function currentHeld(){return Math.min(1.8,(gameTime-chargeStart)/1000)}
function startCharge(){if(playState!=='live'||ballLive||charging||modeRuntime?.config()?.autoQB)return;charging=true;chargeStart=gameTime}
function stopCharge(){if(!charging)return;charging=false;if(playState==='live'&&!ballLive)throwBall();else{arcLine.visible=false;landRing.visible=false}}
function updateCharge(){const pct=Math.round(chargePower*100);$('charge').style.width=`${pct}%`;const shape=loftBias>.28?'LOFT':loftBias<-.28?'BULLET':'BALANCED';if(!charging){$('throwQuality').textContent=`${shape} · PERFECT SPIRAL WINDOW`;$('throwQuality').style.color='var(--good)';return}const q=throwStats(currentHeld()).quality;$('throwQuality').textContent=`${shape} · ${q>.86?'TIGHT SPIRAL':q>.62?'STABLE BALL':'DUCK / WOBBLE RISK'}`;$('throwQuality').style.color=q>.86?'#62ff9c':q>.62?'#ffe174':'#ff756f'}
function idealLaunchVelocity(power){
  const automatic=modeRuntime?.autoLaunch();if(automatic)return automatic;
  const aim=centerThrowDirection();
  // Preserve the exact horizontal aim angle. W/S only changes vertical launch angle and speed.
  const flat=new THREE.Vector3(aim.x,0,aim.z);
  if(flat.lengthSq()<1e-8)flat.set(0,0,-1);else flat.normalize();
  const aimedPitch=Math.asin(THREE.MathUtils.clamp(aim.y,-.999,.999));
  const pitchAdjust=Math.max(0,loftBias)*.28-Math.max(0,-loftBias)*.12;
  const launchPitch=THREE.MathUtils.clamp(aimedPitch+pitchAdjust,-.42,.72);
  const dir=flat.multiplyScalar(Math.cos(launchPitch));
  dir.y=Math.sin(launchPitch);
  const quarterback=D?.unitPlayer(franchise,'QB'),arm=quarterback?.strength;
  const speed=(18.5+power*26.5)*(1+Math.max(0,-loftBias)*.20-Math.max(0,loftBias)*.07)*(arm?THREE.MathUtils.clamp(.76+P.effective(arm)*.0032,.85,1.16):1);
  const velocity=dir.normalize().multiplyScalar(speed);
  return footballExperience?footballExperience.adjustLaunch(velocity,power):velocity;
}
function drawTrajectory(origin,v){
  let landing=null,count=0;
  for(let t=0;t<=4.6&&count<64;t+=.075){
    const x=origin.x+v.x*t,y=origin.y+v.y*t-4.905*t*t,z=origin.z+v.z*t;
    arcPositions[count*3]=x;arcPositions[count*3+1]=y;arcPositions[count*3+2]=z;count++;
    if(y<=.08&&t>.08){landing=new THREE.Vector3(x,.02,z);break;}if(z<-78||Math.abs(x)>38)break;
  }
  arcGeo.setDrawRange(0,count);arcGeo.attributes.position.needsUpdate=true;arcLine.frustumCulled=false;arcLine.visible=count>1;
  if(landing){landRing.position.copy(landing);landRing.visible=true;}else landRing.visible=false;return landing;
}

function updateArcPreview(){
  if(!charging||playState!=='live'||ballLive){if(!ballLive){arcLine.visible=false;landRing.visible=false}return}const stats=throwStats(currentHeld()),v=idealLaunchVelocity(stats.power),origin=pocket?pocket.releasePoint(camera):camera.position.clone().add(centerThrowDirection().multiplyScalar(1.05));drawTrajectory(origin,v);
}
function throwBall(){
  modeRuntime?.release();
  playLog=playLog||F.newPlay(plays[selectedPlay].name);playLog.attempt=true;
  if(!replayRecording){replayFrames=[];replayPool=[];replayInterval=1/30;replaySample=0;}replayRecording=true;throwDown=down;replayEligible=replayEligible||down===4;captureReplay(true);
  const held=currentHeld(),stats=throwStats(held);
  chargePower=stats.power;spiralQuality=stats.quality;duckPhase=Math.random()*Math.PI*2;
  const ideal=centerThrowDirection(),baseVel=idealLaunchVelocity(chargePower);
  // The real throw now uses the same center-line velocity as the green preview.
  // Release quality can affect vertical wobble in flight, but never adds hidden left/right aim error.
  const origin=modeRuntime?.config()?.autoQB?modeRuntime.passOrigin():globalThis.QBPocket?globalThis.QBPocket.releasePoint(camera):camera.position.clone().add(ideal.clone().multiplyScalar(1.05));
  seedFlightCamera(origin);
  pendingCatch=null;ballTumble=0;ballSpin=0;receiverDrop=false;ball.userData.spin.rotation.set(0,0,0);for(const a of [...receivers,...defenders]){a.contactLock=false;a.contactRig=null;a.catchTrackingUntil=0;a.gatherUntil=0;a.gatherUsed=false;}
  attemptPending=true;throwBobbles=0;
  releaseTiming=receivers.map(r=>{let dist=0;for(let i=1;i<r.path.length-1;i++){dist+=r.path[i].distanceTo(r.path[i-1]);if(Math.abs(dist-r.distance)<r.maxSpeed*.45)return true;}return false;});
  ball.position.copy(origin);ballPrev.copy(origin);ballVel.copy(baseVel);ball.visible=true;ballLive=true;throwTime=0;playState='thrown';
  if(globalThis.QBPocket)releaseQuarterback(origin,held);
  const landing=drawTrajectory(origin,ballVel);if(landing){predictedLanding.copy(landing)}
  const shape=loftBias>.28?'LOFT':loftBias<-.28?'BULLET':'BALANCED';
  showMessage(spiralQuality>.86?'BALL OUT — TIGHT SPIRAL':'BALL OUT — WOBBLE',`${shape} · Power ${Math.round(chargePower*100)}% · Release ${Math.round(spiralQuality*100)}%`,600);
}
function pointSegmentDistance(point,a,b){const ab=b.clone().sub(a),den=ab.lengthSq();if(den<1e-8)return point.distanceTo(a);const t=THREE.MathUtils.clamp(point.clone().sub(a).dot(ab)/den,0,1);return point.distanceTo(a.clone().addScaledVector(ab,t))}
function nearestOpponentInfo(player,isDefense){let best=null,bestDist=99;const pool=isDefense?receivers:defenders;for(const o of pool){const dist=Math.hypot(o.mesh.position.x-player.mesh.position.x,o.mesh.position.z-player.mesh.position.z);if(dist<bestDist){best=o;bestDist=dist}}return{player:best,dist:bestDist}}
function nearestOpponentDistance(player,isDefense){return nearestOpponentInfo(player,isDefense).dist}
function receiverNormalCatchDistance(r){
  // Kept for diagnostics: this measures the visible hands, never chest/head proximity.
  r.mesh.updateMatrixWorld(true);
  return Math.min(...(r.mesh.userData.assetContact?.hands||r.mesh.userData.hands).map(h=>pointSegmentDistance(h.getWorldPosition(new THREE.Vector3()),ballPrev,ball.position)));
}
function resolveDivingCatch(r){
  const catchZ=ball.position.z;recordAttempt(r);logCatch(r,catchZ);markCatch(r);pendingCatch=null;
  ballLive=false;arcLine.visible=false;landRing.visible=false;predictedFlightTime=0;charging=false;playState='divecatch';catches++;r.hasBall=true;
  // Preserve the pose and position at the real contact, including the extended hands.
  flashResult('DIVING CATCH!',true,900);showMessage('DIVING CATCH!',`${r.label} secured the ball in his hands while laying out.`,1050);updateScore();
  transition={at:gameTime+700,fn:()=>finishPlayAtSpot(catchZ,'DIVING CATCH')};
}
function catchPlacement(r){
  const contact=nearestOpponentInfo(r,false),d=contact.player;
  return V.placement({dx:ball.position.x-r.mesh.position.x,dz:ball.position.z-r.mesh.position.z,
    height:(ball.position.y-r.mesh.position.y)/r.mesh.scale.y,headingX:r.heading.x,headingZ:r.heading.z,
    speed:r.velocity.length(),contest:contact.dist,defenderX:d?d.mesh.position.x-r.mesh.position.x:0,
    defenderZ:d?d.mesh.position.z-r.mesh.position.z:0,jump:r.jumpY,
    sideline:Math.abs(r.mesh.position.x)>24,timing:releaseTiming[receivers.indexOf(r)],bobbled:throwBobbles>0});
}
// Contact shapes come directly from the rendered rig, including rotation and size.
function footballAxis(){
  ball.updateMatrixWorld(true);
  return new THREE.Vector3(0,0,1).applyQuaternion(ball.userData.spin.getWorldQuaternion(new THREE.Quaternion()));
}
function sampleContactRig(a,remember=false){
  const controller=a.mesh.userData.assetController;
  const parts=controller?.contactLimbs||[...a.mesh.userData.hands,...a.mesh.userData.arms,...a.mesh.userData.forearms];
  if(!a.contactRig||a.contactRig[0]?.mesh!==parts[0])a.contactRig=parts.map((mesh,i)=>({mesh,hand:controller?!!mesh.userData.contactHand:i<2,forearm:controller?!!mesh.userData.contactForearm:i>=4,a:new THREE.Vector3(),b:new THREE.Vector3(),prevA:new THREE.Vector3(),prevB:new THREE.Vector3(),radius:0}));
  a.mesh.updateMatrixWorld(true);
  for(const c of a.contactRig){
    const half=Math.max(0,c.mesh.userData.boneLength/2-c.mesh.userData.contactRadius);
    c.a.set(0,-half,0).applyMatrix4(c.mesh.matrixWorld);c.b.set(0,half,0).applyMatrix4(c.mesh.matrixWorld);
    c.radius=c.mesh.userData.contactRadius*c.mesh.matrixWorld.getMaxScaleOnAxis();
    if(remember||!c.ready){c.prevA.copy(c.a);c.prevB.copy(c.b);c.ready=true;}
  }
  return a.contactRig;
}
// Conservative advancement sweeps a moving football lobe against a moving capsule.
// The relative-speed bound prevents bullets or fast reaching hands tunneling between frames.
function sweepLimb(from,to,limb,radius){
  const travel=to.clone().sub(from),da=limb.a.clone().sub(limb.prevA),db=limb.b.clone().sub(limb.prevB);
  const bound=travel.length()+Math.max(da.length(),db.length()),combined=radius+limb.radius;
  const p=new THREE.Vector3(),a=new THREE.Vector3(),b=new THREE.Vector3(),ab=new THREE.Vector3(),nearest=new THREE.Vector3();
  let t=0;
  for(let i=0;i<48&&t<=1;i++){
    p.copy(from).addScaledVector(travel,t);a.copy(limb.prevA).addScaledVector(da,t);b.copy(limb.prevB).addScaledVector(db,t);
    ab.copy(b).sub(a);const fraction=THREE.MathUtils.clamp(p.clone().sub(a).dot(ab)/Math.max(1e-9,ab.lengthSq()),0,1);
    nearest.copy(a).addScaledVector(ab,fraction);const distance=p.distanceTo(nearest),gap=distance-combined;
    if(gap<=.0001){
      const normal=p.clone().sub(nearest);
      if(normal.lengthSq()<1e-8)normal.copy(travel).negate();if(normal.lengthSq()<1e-8)normal.set(0,1,0);
      return {time:t,normal:normal.normalize(),point:nearest.clone(),velocity:da.clone().lerp(db,fraction).divideScalar(Math.max(.001,contactStep))};
    }
    if(bound<1e-8)return null;
    t+=Math.max(.00001,gap/bound*.95);
  }
  return null;
}
function playerBallContacts(a){
  // Broad phase only rejects; it can never award a catch or a tip.
  if(pointSegmentDistance(a.mesh.position.clone().add(new THREE.Vector3(0,1.3,0)),ballPrev,ball.position)>3.8){a.contactLock=false;return [];}
  const rig=sampleContactRig(a),axis=footballAxis(),hits=[];
  // Three small overlapping lobes approximate the visible .19 x .3325 football.
  for(const limb of rig){
    // A wrist cushion briefly permits the gloves to gather, never another forearm catch.
    if(a.profile&&a.gatherUntil>throwTime&&limb.forearm)continue;
    let earliest=null;
    for(const [offset,radius] of [[0,.19],[-.17,.15],[.17,.15]]){
      const from=ballPrev.clone().addScaledVector(previousBallAxis,offset),to=ball.position.clone().addScaledVector(axis,offset);
      const hit=sweepLimb(from,to,limb,radius);
      if(hit&&(!earliest||hit.time<earliest.time))earliest={...hit,actor:a,limb};
    }
    if(earliest)hits.push(earliest);
  }
  // A touched actor cannot repeatedly kick an overlapping ball; re-arm on separation.
  if(a.contactLock){if(!hits.length)a.contactLock=false;return [];}
  return hits;
}
// A momentary pursuit-planner gap must not make a receiver forget a ball he just tracked.
function receiverCatchAware(a){return a.trackingBall||throwTime<(a.catchTrackingUntil||0);}
function receiverCatchControl(a,speed,twoHands,contested=false){
  const rating=Math.min(1,P.effective(a.profile.catching)/100),athletic=Math.min(1,P.effective(a.profile.athleticism)/100);
  const signature=a.signature==='Sure Hands'?.025:0;
  return THREE.MathUtils.clamp(.90+rating*.085+athletic*.020+(twoHands?.025:0)+spiralQuality*.015+signature
    -V.weather(matchWeather().name).hands*.40-Math.max(0,speed-38)*.0015
    -(a.stagger>0?.035:0)-(a.comebackActive?(a.underthrowDifficulty||0)*.08:0)
    +(throwBobbles>0?.025:0)-(contested?.12+currentSkill()*.06:0),.55,contested?.94:.995);
}
function tryReceiverGather(hit,aware,contested){
  const a=hit.actor;
  if(!a.profile||!aware||contested||pendingCatch||a.gatherUsed)return false;
  const contacts=a.mesh.userData.assetContact||a.mesh.userData;
  const index=contacts.forearms.indexOf(hit.limb.mesh);
  if(index<0)return false;
  const hand=contacts.hands[index].getWorldPosition(new THREE.Vector3());
  // Only a real wrist-side forearm impact qualifies, not the chest, upper arm or nearby air.
  const scale=a.mesh.getWorldScale(new THREE.Vector3());
  if(hit.point.distanceTo(hand)>.30*Math.max(scale.x,scale.y,scale.z))return false;
  const relative=ballVel.clone().sub(a.velocity),inward=relative.dot(hit.normal);
  if(inward<0)relative.addScaledVector(hit.normal,-inward*.90);
  ballVel.copy(relative.multiplyScalar(.55)).add(a.velocity);
  // One brief cushion per receiver per throw. No attraction or possession is awarded here.
  a.gatherUsed=true;a.gatherUntil=throwTime+.075;a.catchTrackingUntil=Math.max(a.catchTrackingUntil||0,throwTime+.16);a.catchPose=1;
  ballPrev.copy(ball.position);return true;
}
function deflectBall(hit,contested=false){
  const soft=!!hit.actor.profile&&hit.limb.hand&&!contested&&receiverCatchAware(hit.actor);
  // Preserve moving-glove impulses, but bound the animation's extra kick on attempted catches.
  const surface=soft?hit.actor.velocity.clone().add(hit.velocity.clone().sub(hit.actor.velocity).clampLength(0,3)):hit.velocity;
  const relative=ballVel.clone().sub(surface),normalSpeed=relative.dot(hit.normal);
  const restitution=soft?.12:hit.limb.hand?.30:.46;
  if(normalSpeed<0)relative.addScaledVector(hit.normal,-(1+restitution)*normalSpeed);
  relative.multiplyScalar(soft?.48:hit.limb.hand?.64:.82);
  ballVel.copy(relative).add(surface.clone().clampLength(0,12));
  ballVel.clampLength(.6,48);ball.position.addScaledVector(hit.normal,.006);
  ballTumble=Math.min(soft?8:22,4+Math.abs(normalSpeed)*.32);spiralQuality=Math.min(spiralQuality,soft?.70:.35);
  effects?.play('tip');
  hit.actor.contactLock=true;pendingCatch=null;throwBobbles++;receiverDrop=!!hit.actor.profile;
  if(playLog&&hit.actor.profile&&hit.limb.hand&&!contested)playLog.dropped=hit.actor.profile.id;
  ballPrev.copy(ball.position);flashResult(contested?'CONTESTED TIP':hit.actor.profile?'BOBBLE!':'PASS TIPPED',false,450);
}
function differentContactHand(a,b){const sideA=a.mesh.userData.contactSide,sideB=b.mesh.userData.contactSide;return sideA==null||sideB==null?a!==b:sideA!==sideB;}
function checkBallContact(){
  if(!ballLive)return false;
  const contacts=[],holder=pendingCatch?.actor;
  if(holder&&holder.profile&&!pendingCatch.twoHands){
    // A second glove may arrive on a later physics step; it must actually touch the ball.
    const second=playerBallContacts(holder).some(c=>c.limb.hand&&differentContactHand(c.limb,pendingCatch.limb));
    if(second){pendingCatch.twoHands=true;pendingCatch.remaining=Math.min(pendingCatch.remaining,.020);holder.catchOneHand=false;}
  }
  for(const actor of [...receivers,...defenders]){
    if(actor===holder||Math.abs(actor.mesh.position.x)>25.6)continue;
    // Teammates cannot steal or knock out a ball already being secured in a receiver's hands.
    if(holder?.profile&&actor.profile)continue;
    contacts.push(...playerBallContacts(actor));
  }
  contacts.sort((a,b)=>a.time-b.time);
  const hit=contacts[0];if(!hit)return false;
  const actor=hit.actor,isDefense=!actor.profile;
  modeRuntime?.contact(actor,hit.limb.hand);
  // A held ball stays on its glove when a receiver wins a real, once-per-contact contest.
  if(holder?.profile){
    const control=receiverCatchControl(holder,ballVel.clone().sub(hit.velocity).length(),pendingCatch.twoHands,true);
    if(Math.random()<control){actor.contactLock=true;return true;}
    ball.position.lerpVectors(ballPrev,ball.position,hit.time);
    deflectBall(hit,true);holder.contactLock=true;holder.placement=null;return true;
  }
  ball.position.lerpVectors(ballPrev,ball.position,hit.time);
  // Defense-first contact still wins chronological priority; no late receiver is promoted ahead of it.
  const opponent=contacts.find(c=>!!c.actor.profile!==!!actor.profile&&(c.time-hit.time)*contactStep<.006);
  const aware=isDefense?actor.ballSeen:receiverCatchAware(actor);
  if(tryReceiverGather(hit,aware,!!opponent))return true;
  const rating=isDefense?.52+currentSkill()*.23+(actor.hands||0):Math.min(1,P.effective(actor.profile.catching)/100);
  const athletic=isDefense?currentSkill():Math.min(1,P.effective(actor.profile.athleticism)/100);
  const handWindow=isDefense?.006:.040;
  const speed=ballVel.clone().sub(hit.velocity).length(),twoHands=contacts.some(c=>c.actor===actor&&c.limb.hand&&differentContactHand(c.limb,hit.limb)&&(c.time-hit.time)*contactStep<handWindow);
  const signature=actor.signature==='Sure Hands'?.025:0;
  // Defensive interception odds are intentionally unchanged; forgiveness belongs to receivers.
  const control=isDefense?THREE.MathUtils.clamp(.64-V.weather(matchWeather().name).hands+signature+rating*.30+athletic*.07+(twoHands?.09:0)+spiralQuality*.04-Math.max(0,speed-24)*.006-(actor.stagger>0?.14:0)-(actor.comebackActive?(actor.underthrowDifficulty||0)*.3:0),.18,.99)
    :receiverCatchControl(actor,speed,twoHands,!!opponent);
  if(hit.limb.hand&&aware&&(!opponent||!isDefense)&&!pendingCatch&&!(isDefense&&actor.passTechnique?.forceSwat)&&Math.random()<control){
    if(!isDefense){actor.placement=catchPlacement(actor);actor.catchOneHand=!twoHands;}
    actor.mesh.updateMatrixWorld(true);
    pendingCatch={actor,isDefense,limb:hit.limb,offset:hit.limb.mesh.worldToLocal(ball.position.clone()),twoHands,remaining:isDefense?(twoHands?.045:.075):(twoHands?.020:.040)};
    if(opponent)opponent.actor.contactLock=true;
    ballVel.copy(actor.velocity);actor.catchPose=1;
  }else{
    deflectBall(hit,!!opponent||!!holder);
    if(holder){holder.contactLock=true;holder.placement=null;}
    if(opponent){opponent.actor.contactLock=true;opponent.actor.placement=null;}
  }
  return true;
}
function finishSecuringCatch(dt){
  if(!pendingCatch)return;
  pendingCatch.remaining-=dt;
  if(pendingCatch.remaining>0)return;
  const {actor,isDefense,limb}=pendingCatch;pendingCatch=null;
  if(!isDefense){
    const palms=actor.mesh.userData.assetContact?.hands||actor.mesh.userData.hands;
    const hand=palms.findIndex(h=>h===limb.mesh);
    // Carry the original offset in the contacting glove's coordinate space.
    // This prevents the ball snapping to the midpoint on a one-handed grab.
    actor.grip={hand:Math.max(0,hand),offset:limb.mesh.worldToLocal(ball.position.clone()),rotation:ball.quaternion.clone()};
    effects?.play('catch');
  }
  if(actor.catchDive&&!isDefense)resolveDivingCatch(actor);else resolveCatch(actor,isDefense);
}


function attachBallToCarrier(){
  if(!ballCarrier)return;
  const r=ballCarrier;r.mesh.updateMatrixWorld(true);
  const hands=r.mesh.userData.assetContact?.hands||r.mesh.userData.hands;
  const anchor=r.stiffArmTime>0?1:.5+.5*(r.finishPose?.brace||0);
  ball.position.copy(hands[0].getWorldPosition(new THREE.Vector3())).lerp(hands[1].getWorldPosition(new THREE.Vector3()),anchor);
  ball.visible=true;ball.rotation.set(-.21,r.mesh.rotation.y,Math.PI*.18);
  if(r.grip&&!r.finishPose){
    const elapsed=.6-r.catchStyleTime;
    const close=THREE.MathUtils.smoothstep(elapsed,0,r.catchOneHand?.20:.115);
    const glove=hands[r.grip.hand].localToWorld(r.grip.offset.clone());
    ball.position.lerp(glove,1-close);
    ball.quaternion.slerp(r.grip.rotation,1-close);
    if(close===1)r.grip=null;
  }
}
function clearGoalLane(r){
  const distance=r.mesh.position.z-GOAL_LINE_Z;
  if(distance<0||distance>5*WORLD_PER_YARD||Math.abs(r.mesh.position.x)>25.4)return false;
  const horizon=Math.min(.8,distance/Math.max(4,r.maxSpeed));
  return !defenders.some(d=>{
    if(d.diveRecovery>0)return false;
    const ahead=r.mesh.position.z-d.mesh.position.z;
    if(ahead<-.25||d.mesh.position.z<GOAL_LINE_Z-1)return false;
    const dx=d.mesh.position.x-r.mesh.position.x,next=dx+d.velocity.x*horizon;
    return Math.min(Math.abs(dx),Math.abs(next))<1.65||dx*next<0;
  });
}
function earlyScreenRun(r){return !!r?.screenTarget&&r.screenCatchAt!=null&&gameTime-r.screenCatchAt>=0&&gameTime-r.screenCatchAt<1800;}
function attemptCarrierMove(r,d,kind){
  if(playState!=='run'||ballLive||r!==ballCarrier||r.moveCooldown>0||r.jumpY>.08||r.stagger>.1||r.jukeAnim>0||r.stumbleTime>0)return false;
  const delta=d.mesh.position.clone().sub(r.mesh.position).setY(0),gap=delta.length();
  if(gap<.01||r.heading.dot(delta.clone().normalize())<-.1)return false;
  if(kind==='hurdle'&&(!(d.diveTime>0)||gap<1.8||gap>4.5||r.velocity.length()<4))return false;
  if(kind==='stiff'&&(gap>1.65||d.divingThisStep||d.diveTime>0))return false;
  // Evaluate each threat once per move, rather than rolling success every frame.
  const reads=kind==='hurdle'?(r.hurdleReads??=new Set()):(r.stiffReads??=new Set());
  if(reads.has(d))return false;reads.add(d);
  const odds=V.escapeOdds(r.profile,kind,d.strength,d.technique,earlyScreenRun(r));
  odds.timing=Math.min(1,odds.timing*(.97+F.awareness(r.profile)*.0003));
  if(Math.random()>odds.timing)return false;
  r.moveCooldown=1.35;r.jukeCooldown=Math.max(r.jukeCooldown||0,1.35);
  if(kind==='stiff'){r.stiffArmTime=.42;r.stiffTarget=d;}
  if(Math.random()>odds.success){if(kind==='stiff')flashResult('STIFF ARM — DEFENDER HELD',false,450);return false;}
  if(kind==='hurdle'){
    F.event(playLog,r.profile,'hurdles');r.hurdleTarget=d;r.hurdleTime=.9;r.jumpVel=4.6+Math.min(1.4,P.effective(r.profile.athleticism)/100)*1.1;r.jumpCooldown=1.4;r.takeoffPose=1;
    flashResult('HURDLE!',true,600);return true;
  }
  F.event(playLog,r.profile,'stiffArms');F.event(playLog,r.profile,'brokenTackles');
  d.contactDuration=.6+actorStrength(r)*.2;d.contactReaction=d.contactDuration;d.contactSide=Math.sign(delta.x)||1;d.contactPower=THREE.MathUtils.clamp(actorStrength(r)-actorStrength(d)+.55,0,1);
  const away=delta.normalize();d.mesh.position.addScaledVector(away,.85);d.velocity.addScaledVector(away,2.5);d.impactVel.addScaledVector(away,2);d.stagger=Math.max(d.stagger,.32);r.velocity.multiplyScalar(.94);
  flashResult('STIFF ARM!',true,600);return true;
}
function updateCarrierMoves(r,dt){
  r.moveCooldown=Math.max(0,(r.moveCooldown||0)-dt);r.stiffArmTime=Math.max(0,(r.stiffArmTime||0)-dt);r.hurdleTime=Math.max(0,(r.hurdleTime||0)-dt);
  const low=defenders.filter(d=>d.diveTime>0).sort((a,b)=>a.mesh.position.distanceToSquared(r.mesh.position)-b.mesh.position.distanceToSquared(r.mesh.position))[0];
  if(low)attemptCarrierMove(r,low,'hurdle');
}
function updateBallCarrier(r,dt){
  updateCarrierMoves(r,dt);
  r.stumbleTime=Math.max(0,(r.stumbleTime||0)-dt);
  updateTricks(r,dt,true);updateJump(r,dt,false);
  if(r.catchStyle==='TOE TAP'&&transition){r.velocity.set(0,0,0);animatePlayerContact(r,dt);return;}
  r.runIntensity=THREE.MathUtils.lerp(r.runIntensity||0,1,Math.min(1,dt*12));r.runPhase=(r.runPhase||0)+dt*r.velocity.length()*2.1;r.catchPose=Math.max(0,(r.catchPose||0)-dt*3.5);r.plantPose=Math.max(0,(r.plantPose||0)-dt*5);
  const pos=r.mesh.position,openGoal=clearGoalLane(r),goal=new THREE.Vector3(openGoal?pos.x:0,0,GOAL_LINE_Z-3),desired=goal.clone().sub(pos);desired.y=0;if(desired.lengthSq()<.001)desired.set(0,0,-1);desired.normalize();
  r.bestRunZ=Math.min(r.bestRunZ??pos.z,pos.z);
  const screenBoost=earlyScreenRun(r);
  const threats=defenders.filter(d=>!(d.diveRecovery>0)).map(d=>({id:d,x:d.mesh.position.x,z:d.mesh.position.z,vx:d.velocity.x,vz:d.velocity.z,blocked:!!d.blockEngagement,tackleRadius:tackleRadiusFor(d,r),diving:d.diveTime>0||d.divingThisStep}));
  const blockers=receivers.filter(a=>a!==r&&a.blockAim).map(a=>({x:a.mesh.position.x,z:a.mesh.position.z,target:a.blockTarget,engaged:!!a.blockEngagement,vx:a.velocity.x,vz:a.velocity.z,radius:.4*a.mesh.scale.x+.25}));
  const screenPlan=r.screenTarget?V.screenRead({x:pos.x,z:pos.z,elapsed:(gameTime-(r.screenCatchAt??gameTime))/1000,awareness:F.awareness(r.profile),blockers,defenders:threats}):null;
  r.screenPhase=screenPlan?.phase||null;
  const laneOptions={x:pos.x,z:pos.z,speed:r.maxSpeed*(screenBoost?1.22:1),vx:r.velocity.x,vz:r.velocity.z,bestZ:r.bestRunZ,awareness:F.awareness(r.profile),style:r.style||V.playstyle(r.profile),goalZ:GOAL_LINE_Z,markerZ:worldZForYards(lineToGainYards),lead:screenPlan?.lead,screen:!!r.screenTarget,blockers,previous:r.runLane,defenders:threats};
  // Commit to a running lane for about one step instead of oscillating between
  // gaps every physics tick. Re-read immediately on a dive or at the boundary.
  const urgent=Math.abs(pos.x)>22||threats.some(d=>!d.blocked&&Math.hypot(d.x-pos.x,d.z-pos.z)<d.tackleRadius+(d.diving?3:1.15));
  r.laneTime=(r.laneTime||0)-dt;
  if(!r.runLane||r.laneTime<=0||urgent||r.jukeAnim>0||r.lanePhase!==r.screenPhase){
    const choice=T.safeLane(laneOptions,V.lane(laneOptions));
    r.runLane={x:choice.x,z:choice.z,limit:choice.limit};
    r.laneTime=.125;r.lanePhase=r.screenPhase;
  }
  const lane=r.runLane;
  if(!openGoal)desired.set(lane.x,0,lane.z);
  else {desired.set(0,0,-1);r.impactVel.x*=Math.pow(.04,dt);}
  // Limit voluntary backward travel, including leftover momentum after a cut.
  // Contact impulses remain separate so tackle/collision physics keep authority.
  const retreatLeft=Math.max(0,lane.limit-(pos.z-r.bestRunZ));
  if(retreatLeft<.3&&desired.z>0)desired.set(desired.x,0,-.4).normalize();
  const current=r.heading.clone().normalize(),angle=Math.acos(THREE.MathUtils.clamp(current.dot(desired),-1,1)),cross=current.x*desired.z-current.z*desired.x,sign=cross<0?-1:1,turnRating=P.effective((r.profile?.turning||50))/100,turn=Math.min(angle,THREE.MathUtils.lerp(7.0,10.2,turnRating)*V.weather(matchWeather().name).cut*dt)*sign,c=Math.cos(turn),s=Math.sin(turn);r.heading.set(current.x*c-current.z*s,0,current.x*s+current.z*c).normalize();
  if(angle>.48&&r.jumpY<.05&&r.velocity.length()>2){
    r.plantPose=Math.max(r.plantPose,Math.min(1,angle*.74));
    r.visualCutSide=sign;
  }
  const cutPenalty=THREE.MathUtils.clamp(angle/(Math.PI*.70),0,1),cutRating=P.effective((r.profile?.cutting||50))/100,targetSpeed=r.maxSpeed*(screenBoost?1.22:1)*(openGoal?1:screenPlan?.pace||1)*(r.signature==='YAC Specialist'?1.02:.98)*(1-THREE.MathUtils.lerp(.31,.15,cutRating)*cutPenalty),desiredVel=r.heading.clone().multiplyScalar(targetSpeed),dv=desiredVel.sub(r.velocity),maxDv=THREE.MathUtils.lerp(20,29,cutRating)*(screenBoost?1.45:1)*dt;if(dv.length()>maxDv)dv.setLength(maxDv);r.velocity.add(dv);if(r.velocity.z>0)r.velocity.z=Math.min(r.velocity.z,retreatLeft/Math.max(dt,.001),2.4);pos.addScaledVector(r.velocity,dt);pos.addScaledVector(r.impactVel,dt);r.impactVel.multiplyScalar(Math.pow(.055,dt));r.mesh.rotation.y=Math.atan2(r.heading.x,r.heading.z);animatePlayerContact(r,dt);attachBallToCarrier();
  if(!r.history.length||gameTime-r.history[r.history.length-1].t>=30){const sample=r.history.length>=32?r.history.shift():{p:new THREE.Vector3(),v:new THREE.Vector3()};sample.t=gameTime;sample.p.copy(pos);sample.v.copy(r.velocity);r.history.push(sample);}
}
function finishSeries(offenseWon,headline,detail){
  endBall();if(offenseWon){flashResult('TOUCHDOWN!',true,1200);showMessage(headline||'TOUCHDOWN!',detail||'Drive complete.',1600)}else{flashResult('TURNOVER ON DOWNS',false,1200);showMessage(headline||'SERIES LOST',detail||'The defense stopped the drive.',1600)}
  resetDrive();if(!seriesResult(offenseWon))scheduleResult(()=>setupPlay(true),1450);
}
function finishPlayAtSpot(worldZ,reason='TACKLED',exactSpot=false){
  if(modeRuntime?.active){const spot=yardsForWorldZ(worldZ);modeRuntime.endPlay(spot>=50?'touchdown':'complete',spot,{outOfBounds:/SIDELINE|BOUNDS/.test(reason)});return;}
  replayEligible=replayEligible||yardsForWorldZ(worldZ)-snapSpotYards>=10||worldZ<=GOAL_LINE_Z;
  captureReplay(true);replayRecording=false;playState='dead';
  const rawSpot=yardsForWorldZ(worldZ),newSpot=Math.min(50,Math.max(exactSpot?0:ballSpotYards+1,rawSpot)),gain=Math.max(0,newSpot-snapSpotYards);F.commitPlay(franchise,playLog,{spot:newSpot,snap:snapSpotYards,touchdown:newSpot>=50});ballSpotYards=newSpot;ballCarrier=null;tackler=null;tackleTimer=0;ball.visible=false;
  if(ballSpotYards>=50){score+=7;finishSeries(true,'TOUCHDOWN!',`${Math.round(gain)} yards on the play. Three touchdowns win this best-of-5 matchup.`);return}
  if(ballSpotYards>=lineToGainYards-.01){const oldTarget=lineToGainYards;lineToGainYards=Math.min(50,lineToGainYards+25);down=1;flashResult('FIRST DOWN!',true,950);showMessage('FIRST DOWN!',`${Math.round(gain)}-yard gain · reached ${oldTarget} yards. New set of downs.`,1250);updateScore();scheduleResult(()=>setupPlay(true),1100);return}
  if(down>=4){finishSeries(false,'STOPPED ON DOWNS',`${reason} after ${Math.round(gain)} yards. You needed ${Math.ceil(lineToGainYards-ballSpotYards)} more.`);return}
  down++;flashResult(gain>=15?'BIG PLAY!':reason==='TACKLED'?'TACKLED':'PLAY OVER',true,850);showMessage(reason,`${Math.round(gain)}-yard gain · ${downLabel()} & ${Math.ceil(lineToGainYards-ballSpotYards)} next.`,1100);updateScore();scheduleResult(()=>setupPlay(true),950);
}
function useDown(head,detail,countDrop=false){
  if(modeRuntime?.endPlay('incomplete'))return;
  endBall();if(countDrop)drops++;flashResult(head==='PASS BROKEN UP'?'BREAKUP':'INCOMPLETE',false,900);if(down>=4){finishSeries(false,'STOPPED ON DOWNS',`${detail} Four downs expired before reaching ${lineToGainYards} yards.`);return}down++;showMessage(head,`${detail} ${downLabel()} & ${Math.ceil(lineToGainYards-ballSpotYards)} next.`,1150);updateScore();scheduleResult(()=>setupPlay(true),1050);
}
function logCatch(player,worldZ=player.mesh.position.z){if(!playLog)return;playLog.receiver=player.profile.id;playLog.target=player.profile.id;playLog.catchSpot=yardsForWorldZ(worldZ);playLog.contested=nearestOpponentDistance(player,false)<1.6;playLog.dropped=null;}
function beginRunAfterCatch(player){
  player.placement=player.placement||catchPlacement(player);recordAttempt(player);logCatch(player);markCatch(player);
  const placement=player.placement;
  ballLive=false;arcLine.visible=false;landRing.visible=false;predictedFlightTime=0;charging=false;
  player.securedHands=player.mesh.userData.hands.map(h=>h.position.clone());
  ballCarrier=player;player.hasBall=true;player.catchPose=.45;player.catchStyle=placement.kind;player.catchStyleTime=.6;
  const nearest=defenders.slice().sort((a,b)=>a.mesh.position.distanceToSquared(player.mesh.position)-b.mesh.position.distanceToSquared(player.mesh.position))[0];
  const side=nearest?Math.sign(player.mesh.position.x-nearest.mesh.position.x)||1:1;
  player.catchAnimation=V.catchAnimation({kind:placement.kind,screen:player.screenTarget,oneHand:player.catchOneHand,catching:P.effective(player.profile.catching),side});player.catchAnimationTime=player.catchAnimation.duration;player.screenCatchAt=gameTime;
  player.velocity.multiplyScalar(placement.retention);playState='run';catches++;
  flashResult(placement.feedback,true,900);
  showMessage(placement.feedback,`${player.label} · ${placement.kind.toLowerCase()} · find space upfield.`,850);
  attachBallToCarrier();updateScore();
  if(Math.abs(player.mesh.position.x)>24.8){
    // Feet remain at the real catch location; toe taps end the play, never teleport a receiver inbounds.
    playState='sidelinecatch';player.velocity.set(0,0,0);const catchZ=player.mesh.position.z;transition={at:gameTime+380,fn:()=>finishPlayAtSpot(catchZ,'SIDELINE CATCH')};
  }
}

function assignPursuitRoles(){
  if(!ballCarrier)return;
  const ranked=defenders.filter(d=>!(d.diveRecovery>0)).sort((a,b)=>a.mesh.position.distanceToSquared(ballCarrier.mesh.position)-b.mesh.position.distanceToSquared(ballCarrier.mesh.position));
  ranked.forEach((d,i)=>{d.pursuitRole=i;});
}
function startDivingTackle(d,r){
  if(d.blockEngagement)return false;
  if(d.tackleCooldown>0||d.diveTime>0||d.diveRecovery>0||d.fakeUntil>gameTime||d.jumpY>.1||d.stagger>.15)return false;
  const delta=r.mesh.position.clone().sub(d.mesh.position).setY(0),gap=delta.length();
  const reach=2.15+d.technique*.65;
  if(gap<1.25||gap>reach||d.velocity.length()<3.2||d.heading.dot(delta.clone().normalize())<.72)return false;
  const aim=r.mesh.position.clone().addScaledVector(r.velocity,.16).sub(d.mesh.position).setY(0).normalize();
  const speed=d.maxSpeed+3.2+.8*d.technique,duration=.28;
  // Launch only if this committed path has a plausible physical contact window.
  const miss=V.sweptContact(-delta.x,-delta.z,aim.x*speed*duration-delta.x-r.velocity.x*duration,aim.z*speed*duration-delta.z-r.velocity.z*duration);
  if(miss.distance>1.35)return false;
  d.diveTime=duration;d.diveRecovery=0;d.tackleCooldown=2.1-.65*d.technique;
  d.heading.copy(aim);d.velocity.copy(aim).multiplyScalar(speed);d.fakeTarget=null;return true;
}
function tackleContact(d,r){
  if(d.diveRecovery>0&&!d.divingThisStep)return null;
  const start=d.tacklePrevious||d.mesh.position,runnerStart=r.tacklePrevious||r.mesh.position;
  const radius=tackleRadiusFor(d,r);
  const sweep=V.sweptContact(start.x-runnerStart.x,start.z-runnerStart.z,d.mesh.position.x-r.mesh.position.x,d.mesh.position.z-r.mesh.position.z,radius);
  // Being fooled affects steering, not whether actual shoulder/body contact can tackle.
  if(sweep.distance>radius)return null;
  if(d.blockEngagement){
    const b=d.blockEngagement.blocker,t=sweep.entry;
    const defender=start.clone().lerp(d.mesh.position,t),runner=runnerStart.clone().lerp(r.mesh.position,t);
    const blocker=(b.blockPrevious||b.mesh.position).clone().lerp(b.mesh.position,t);
    if(T.shielded(defender,runner,blocker,.40*b.mesh.scale.x+.25))return null;
  }
  // A hurdle clears only its low diving threat, and only at actual contact height.
  const clearance=THREE.MathUtils.lerp(r.tacklePreviousY??(r.jumpY||0),r.jumpY||0,sweep.entry);
  if(r.hurdleTime>0&&r.hurdleTarget===d&&(d.divingThisStep||d.diveTime>0)&&clearance>.48)return null;
  return {time:sweep.entry,distance:sweep.distance,radius};
}
// Finish-play decisions use existing attributes: turning/evasion provide body control.
function runnerFinishAbility(r){
  const rating=k=>THREE.MathUtils.clamp(P.effective(r.profile[k]||50)/100,0,1);
  return {athletic:rating('athleticism'),control:(rating('turning')+rating('evasion'))*.5,strength:actorStrength(r),speed:rating('speed')};
}
function effortDivePlan(r){
  if(playState!=='run'||r.effortConsidered||r.jumpY>.08||r.stagger>.1||r.stumbleTime>0||r.jukeAnim>0||r.velocity.z>-3.5||Math.abs(r.mesh.position.x)>23.8)return null;
  const ability=runnerFinishAbility(r),speed=r.velocity.length();
  if(ability.athletic<.65||speed<4||r.heading.z>-.72)return null;
  // Only reach for a marker still ahead, within the runner's real launch/arm range.
  const reach=Math.min(3.6,speed*(.22+ability.athletic*.10)+.65);
  const goal=lineToGainYards>=50||r.mesh.position.z-GOAL_LINE_Z<=reach,markerZ=goal?GOAL_LINE_Z:worldZForYards(lineToGainYards);
  const gap=r.mesh.position.z-markerZ;
  if(gap<.45||gap>reach)return null;
  let threat=null,closest=Infinity;
  for(const d of defenders){
    if(d.diveRecovery>0||d.fakeUntil>gameTime)continue;
    const delta=d.mesh.position.clone().sub(r.mesh.position).setY(0),distance=delta.length();
    if(distance<1.15)return null; // Already wrapped up: no late invulnerability dive.
    if(distance>3.8)continue;
    const future=delta.clone().addScaledVector(d.velocity,.28).addScaledVector(r.velocity,-.28);
    const contact=V.sweptContact(delta.x,delta.z,future.x,future.z,1.35+.14*d.technique);
    if(contact.distance<1.35+.14*d.technique&&distance<closest){threat=d;closest=distance;}
  }
  if(!threat)return null;
  return {goal,markerZ,ability,threat,chance:THREE.MathUtils.clamp(.12+(ability.athletic-.65)*.85+ability.control*.16+ability.strength*.06+(F.awareness(r.profile)-60)*.0005,.12,.64)};
}
function tryEffortDive(r){
  const plan=effortDivePlan(r);if(!plan)return false;
  r.effortConsidered=true; // One decision per possession, not a lottery every frame.
  if(Math.random()>=plan.chance)return false;
  const a=plan.ability,vertical=1.8+a.athletic*.65;
  r.jukeAnim=0;r.catchStyleTime=0;r.handTargets=null;r.securedHands=null;
  r.finishMotion={kind:'dive',elapsed:0,downAt:vertical*2/9.81,duration:vertical*2/9.81+.30,
    velocity:r.velocity.clone().multiplyScalar(1+.05*a.speed).clampLength(0,11),vertical,startY:r.mesh.position.y,
    side:1,ability:a,markerZ:plan.markerZ,goal:plan.goal,freeDive:true,extend:1,startPose:finishPoseSnapshot(r),
    bestZ:carriedBallFrontZ(),spotZ:null,down:false,result:null,contacts:0};
  playState='tackle';tackler=null;tackleTimer=r.finishMotion.duration;replayEligible=true;
  flashResult(plan.goal?'GOAL-LINE DIVE!':'REACH FOR THE FIRST!',true,650);
  return true;
}
function finishPoseSnapshot(a){
  const rig=a.mesh.userData.visualRig;
  return {pitch:rig.rotation.x,roll:rig.rotation.z,yaw:rig.rotation.y,drop:a.finishPose?.drop||0,extend:a.finishPose?.extend||0,fold:a.finishPose?.fold||0};
}
function triggerTackle(d,contactTime=1){
  if(!ballCarrier||!(playState==='run'||ballCarrier.finishMotion?.freeDive))return;
  const r=ballCarrier,prior=r.finishMotion,start=r.tacklePrevious||r.mesh.position;
  r.mesh.position.lerpVectors(start,r.mesh.position,contactTime);
  if(d.tacklePrevious)d.mesh.position.lerpVectors(d.tacklePrevious,d.mesh.position,contactTime);
  attachBallToCarrier();
  const a=runnerFinishAbility(r),rv=prior?prior.velocity:r.velocity,dv=d.velocity.clone();
  const offset=d.mesh.position.clone().sub(r.mesh.position).setY(0).normalize(),along=offset.dot(r.heading);
  const lateral=r.heading.z*offset.x-r.heading.x*offset.z,closing=rv.clone().sub(dv).length();
  const support=defenders.filter(other=>other!==d&&other.diveRecovery<=0&&other.mesh.position.distanceTo(r.mesh.position)<2).length;
  effects?.play('pads');
  const kind=d.divingThisStep?'trip':along<-.45?'drag':Math.abs(along)<.55?'side':closing>8?'hit':'wrap';
  const rm=.8+a.strength*.7,dm=.8+actorStrength(d)*.7;
  const velocity=rv.clone().multiplyScalar(rm).addScaledVector(dv,dm*.65).divideScalar(rm+dm*.65);
  velocity.multiplyScalar(THREE.MathUtils.clamp(.42+a.strength*.22+a.control*.12-support*.14,.18,.8)).clampLength(0,7);
  const downAt=THREE.MathUtils.clamp(.22+a.control*.09+a.athletic*.05-(kind==='trip'?.05:0)-support*.04,.16,.36);
  const startPose=finishPoseSnapshot(r);
  r.finishMotion={kind,elapsed:0,downAt,duration:.72,velocity,vertical:0,startY:r.mesh.position.y,
    side:Math.sign(lateral)||1,ability:a,freeDive:false,extend:prior?.extend||0,startPose,
    bestZ:prior?.bestZ??carriedBallFrontZ(),spotZ:null,down:false,result:null,contacts:1+support};
  tackler=d;d.finishedDive=!!d.divingThisStep;d.diveTime=0;d.finishStart=finishPoseSnapshot(d);
  d.finishOffset=d.mesh.position.clone().sub(r.mesh.position);d.velocity.copy(velocity);r.velocity.copy(velocity);
  tackleTimer=.72;playState='tackle';
  flashResult(kind==='trip'?'TRIPPED UP':kind==='drag'?'DRAGGED DOWN':kind==='hit'?'BIG HIT':'WRAP TACKLE',false,600);
}
function carriedBallFrontZ(){return ball.position.z-(.19+.1425*Math.abs(footballAxis().z));}

function releaseBlock(e){
  if(!e)return;const b=e.blocker,d=e.defender;
  if(b.blockEngagement===e){b.blockEngagement=null;b.blockPose=0;b.blockCooldown=Math.max(b.blockCooldown||0,.55);}
  if(d.blockEngagement===e){d.blockEngagement=null;d.blockPose=0;d.blockTime=0;d.blockSlow=1;d.blockCooldown=Math.max(d.blockCooldown||0,.85);}
}
function faceBlock(a,opponent,dt){
  const dx=opponent.mesh.position.x-a.mesh.position.x,dz=opponent.mesh.position.z-a.mesh.position.z;
  const face=Math.atan2(dx,dz),delta=Math.atan2(Math.sin(face-a.mesh.rotation.y),Math.cos(face-a.mesh.rotation.y));
  a.mesh.rotation.y+=THREE.MathUtils.clamp(delta,-12*dt,12*dt);
}
function updateBlocking(dt,screenReceiver=null){
  const runner=ballCarrier||screenReceiver;if(!runner)return;
  const carrier=runner.mesh.position,claimed=new Set();
  for(const d of defenders){d.blockCooldown=Math.max(0,(d.blockCooldown||0)-dt);if(!d.blockEngagement)d.blockTime=0;}
  for(const b of receivers){
    b.blockCooldown=Math.max(0,(b.blockCooldown||0)-dt);
    if(b.blockEngagement){
      const e=b.blockEngagement,d=e.defender;
      if(b===runner||b.trackingBall||b.mesh.position.distanceTo(d.mesh.position)>2.05||b.mesh.position.distanceTo(carrier)>18||d.diveTime>0)releaseBlock(e);
      else claimed.add(d);
    }
  }
  const blockers=receivers.filter(b=>b!==runner).sort((a,b)=>(b.style==='Blocking Receiver')-(a.style==='Blocking Receiver')||b.profile.strength-a.profile.strength);
  for(const b of blockers){
    if(b.blockEngagement)continue;
    b.blockPose=0;b.blockAim=null;
    if(!ballCarrier&&b.route!=='Lead'){b.blockTarget=null;continue;}
    const pos=b.mesh.position;if(pos.distanceTo(carrier)>18){b.blockTarget=null;continue;}
    const useful=d=>!claimed.has(d)&&!d.blockEngagement&&d.mesh.position.distanceTo(carrier)<16&&d.mesh.position.z<carrier.z+2&&d.diveRecovery<=0;
    const score=d=>pos.distanceTo(d.mesh.position)*.65+carrier.distanceTo(d.mesh.position)*.35+Math.abs(d.mesh.position.x-carrier.x)*.24-(b.blockTarget===d?1.6:0);
    const d=defenders.filter(useful).sort((a,c)=>score(a)-score(c))[0];
    if(!d){b.blockTarget=null;if(runner.screenTarget)b.blockAim=new THREE.Vector3(THREE.MathUtils.clamp(carrier.x+(b.start.x<runner.start.x?-3:3),-23,23),0,Math.max(ENDZONE_BACK_Z+1,carrier.z-5));continue;}
    claimed.add(d);b.blockTarget=d;
    const toRunner=carrier.clone().sub(d.mesh.position).setY(0).normalize();
    b.blockAim=d.mesh.position.clone().addScaledVector(d.velocity,.08+F.awareness(b.profile)*.0008).addScaledVector(toRunner,.95);
    b.blockAim.x=THREE.MathUtils.clamp(b.blockAim.x,-24.5,24.5);
    const toward=d.mesh.position.clone().sub(pos).setY(0),dist=toward.length();toward.normalize();
    if(dist<2.4)faceBlock(b,d,dt);
    const facing=Math.sin(b.mesh.rotation.y)*toward.x+Math.cos(b.mesh.rotation.y)*toward.z;
    if(dist>1.5||dist<.05||b.blockCooldown>0||d.blockCooldown>0||d.diveTime>0||b.jumpY>.1||d.jumpY>.1||facing<.35||b.trackingBall)continue;
    const leverage=pos.clone().sub(d.mesh.position).setY(0).normalize().dot(toRunner);
    if(leverage<-.1)continue;
    const contest=T.blockContest({strength:P.effective(b.profile.strength)+P.traits(b.profile).bodyBonus*100,defenseStrength:d.strength,alignment:leverage+(b.style==='Blocking Receiver'?.15:0),technique:d.technique});
    const e={...T.engagement(contest,Math.random()),blocker:b,defender:d};
    b.blockEngagement=e;d.blockEngagement=e;b.blockPrevious=pos.clone();
    b.blockPose=contest.duration;d.blockTime=contest.duration;d.blockSlow=.15;
    b.velocity.copy(toward).multiplyScalar(contest.driveSpeed);d.velocity.copy(b.velocity);
    b.impactVel.multiplyScalar(.1);d.impactVel.multiplyScalar(.1);F.event(playLog,b.profile,'blocks');
  }
}
function advanceBlockEngagements(dt){
  const runner=ballCarrier||receivers.find(r=>r.screenTarget);
  for(const b of receivers){
    const e=b.blockEngagement;if(!e||e.blocker!==b)continue;const d=e.defender;
    const normal=d.mesh.position.clone().sub(b.mesh.position).setY(0),gap=normal.length();normal.normalize();
    const toRunner=runner?runner.mesh.position.clone().sub(d.mesh.position).setY(0).normalize():normal.clone().negate();
    const leverage=-normal.dot(toRunner);
    if(gap>2.05||gap<.01||leverage<-.25||T.advanceEngagement(e,dt,leverage)){releaseBlock(e);continue;}
    b.blockPrevious=b.blockPrevious||new THREE.Vector3();b.blockPrevious.copy(b.mesh.position);
    // Restore shoulder spacing after third-party contact without overriding the strength contest.
    const overlap=Math.max(0,.40*(b.mesh.scale.x+d.mesh.scale.x)+.04-gap),separation=Math.min(overlap,dt*4);
    const resistance=THREE.MathUtils.clamp(.5+e.edge*.4,.15,.85);
    b.mesh.position.addScaledVector(normal,-separation*(1-resistance));d.mesh.position.addScaledVector(normal,separation*resistance);
    // The pair translates together: a weak defender cannot shove through a strong blocker.
    const velocity=normal.clone().multiplyScalar(e.driveSpeed),dx=velocity.x*dt,dz=velocity.z*dt;
    const safeX=THREE.MathUtils.clamp(dx,-24.9-Math.min(b.mesh.position.x,d.mesh.position.x),24.9-Math.max(b.mesh.position.x,d.mesh.position.x));
    b.mesh.position.x+=safeX;d.mesh.position.x+=safeX;b.mesh.position.z+=dz;d.mesh.position.z+=dz;
    b.velocity.copy(velocity);d.velocity.copy(velocity);b.impactVel.multiplyScalar(Math.pow(.01,dt));d.impactVel.multiplyScalar(Math.pow(.01,dt));
    b.heading.copy(normal);d.heading.copy(normal).negate();faceBlock(b,d,dt);faceBlock(d,b,dt);
    b.blockPose=Math.max(.01,e.duration-e.elapsed);d.blockTime=b.blockPose;d.blockPose=b.blockPose;
    for(const a of [b,d]){a.runIntensity=Math.min(.65,Math.abs(e.driveSpeed)/3+.12);a.runPhase+=dt*(4+Math.abs(e.driveSpeed)*2);updateJump(a,dt,false);animatePlayerContact(a,dt);}
  }
}
function tackleRadiusFor(d,r){
  return T.tackleRadius({defenderSize:d.mesh.scale.x,runnerSize:r.mesh.scale.x,technique:d.technique,evasion:P.effective(r.profile.evasion)/100,fooled:d.fakeUntil>gameTime,diving:!!(d.divingThisStep||d.diveTime>0),blockReach:d.blockEngagement?.reach??1});
}

function updateRunAfterCatch(dt,now){
  if(!ballCarrier)return;
  const r=ballCarrier;
  if(tryEffortDive(r)){updateTackle(dt);return;}
  r.tacklePrevious=r.tacklePrevious||new THREE.Vector3();r.tacklePrevious.copy(r.mesh.position);r.tacklePreviousY=r.jumpY||0;
  for(const d of defenders){d.tacklePrevious=d.tacklePrevious||new THREE.Vector3();d.tacklePrevious.copy(d.mesh.position);d.divingThisStep=false;}
  if(r.screenCatchAt==null)r.screenCatchAt=gameTime;
  updateBlocking(dt);
  assignPursuitRoles();
  // Expose committed low tackles before the runner's timing decision this step.
  for(const d of defenders)if(!(d.blockTime>0))startDivingTackle(d,r);
  for(const receiver of receivers){if(receiver===r)updateBallCarrier(receiver,dt);else updateReceiver(receiver,dt,now);}
  for(const d of defenders){
    d.divingThisStep=d.diveTime>0;
    updateDefender(d,defenderTarget(d,now),dt);
  }
  advanceBlockEngagements(dt);
  attachBallToCarrier();
  let first=null;
  for(const d of defenders){const contact=tackleContact(d,r);if(contact&&(!first||contact.time<first.contact.time))first={d,contact};}
  const goalTime=r.mesh.position.z<=GOAL_LINE_Z?THREE.MathUtils.clamp((GOAL_LINE_Z-r.tacklePrevious.z)/(r.mesh.position.z-r.tacklePrevious.z||-1),0,1):Infinity;
  const sidelineTime=Math.abs(r.mesh.position.x)>25.6?THREE.MathUtils.clamp((Math.sign(r.mesh.position.x)*25.6-r.tacklePrevious.x)/(r.mesh.position.x-r.tacklePrevious.x||1),0,1):Infinity;
  // Award a score only when the goal-line crossing precedes contact or stepping out.
  if(goalTime<=sidelineTime&&goalTime<=(first?.contact.time??Infinity)&&goalTime!==Infinity){finishPlayAtSpot(GOAL_LINE_Z,'TOUCHDOWN');return;}
  if(sidelineTime<(first?.contact.time??Infinity)){
    const z=THREE.MathUtils.lerp(r.tacklePrevious.z,r.mesh.position.z,sidelineTime);finishPlayAtSpot(z,'OUT OF BOUNDS');return;
  }
  if(first){
    if(attemptCarrierMove(r,first.d,'stiff')){
      // A second tackler is still dangerous on the very same simulation step.
      const support=defenders.filter(d=>d!==first.d).map(d=>({d,contact:tackleContact(d,r)})).filter(x=>x.contact).sort((a,b)=>a.contact.time-b.contact.time)[0];
      if(support){triggerTackle(support.d,support.contact.time);return;}
      solvePlayerCollisions(dt);attachBallToCarrier();return;
    }
    const {d,contact}=first,dx=d.mesh.position.x-r.mesh.position.x,dz=d.mesh.position.z-r.mesh.position.z;
    const glancing=Math.abs(r.heading.x*dx+r.heading.z*dz)<contact.radius*.55;
    const support=defenders.some(other=>other!==d&&tackleContact(other,r));
    if(!support&&!d.divingThisStep&&glancing&&!r.brokenTackle&&actorStrength(r)>actorStrength(d)+.08&&r.velocity.length()>4){
      F.event(playLog,r.profile,'brokenTackles');r.brokenTackle=true;r.stumbleTime=.48;r.stumbleSide=Math.sign(dx)||1;r.velocity.multiplyScalar(.65);d.fakeUntil=gameTime+300;d.stagger=.3;
      d.diveRecovery=.22;d.impactVel.add(new THREE.Vector3(-r.heading.z,0,r.heading.x).multiplyScalar(2));
      flashResult('CONTACT BALANCE',true,650);
    }else {triggerTackle(d,contact.time);return;}
  }
  solvePlayerCollisions(dt);attachBallToCarrier();
}

// Small pose library on the existing joints; no ragdoll solver or new assets.
function poseFinishPlayer(a){
  const p=a.finishPose,rig=a.mesh.userData.visualRig,{hands,arms,forearms,legs,shins,feet}=a.mesh.userData;
  a.mesh.rotation.x=0;a.mesh.rotation.z=0;
  rig.rotation.set(p.pitch,p.yaw||0,p.roll);
  const hip=new THREE.Vector3(0,.9,0),rotated=hip.clone().applyQuaternion(rig.quaternion);
  rig.position.copy(hip).sub(rotated);rig.position.y-=p.drop||0;
  for(let i=0;i<2;i++){
    const side=i?1:-1,shoulder=new THREE.Vector3(side*.48,1.48,.02);
    if(a.hasBall){
      // The football stays between both gloves as the arms extend or protect it.
      hands[i].position.set(i?.40:.16,1.18,.32).lerp(new THREE.Vector3(side*.12,1.65,.80),p.extend||0);
      if(i===0&&p.brace)hands[i].position.lerp(new THREE.Vector3(-.55,1.05,.62),p.brace);
    }else hands[i].position.set(side*.35,1.24,.68);
    if(p.wrapTarget){
      a.mesh.updateMatrixWorld(true);const target=p.wrapTarget.mesh.position.clone();target.y+=p.wrapTarget.mesh.scale.y*(a.finishedDive?.62:1.08);
      rig.worldToLocal(target);target.x+=side*.22;hands[i].position.lerp(target,.9);
    }
    const elbow=bendJoint(shoulder,hands[i].position,.44,.46,new THREE.Vector3(side*.65,-.55,-.3));
    poseBone(arms[i],shoulder,elbow);poseBone(forearms[i],elbow,hands[i].position);
    const fold=p.fold||0,ankle=new THREE.Vector3(side*.24,.15+fold*(i?.22:.38),-fold*(i?.40:.25));
    const legHip=new THREE.Vector3(side*.21,.94,0),knee=bendJoint(legHip,ankle,.45,.45,new THREE.Vector3(side*.1,0,1));
    poseBone(legs[i],legHip,knee);poseBone(shins[i],knee,ankle);feet[i].position.copy(ankle);feet[i].rotation.set(Math.PI/2+fold*.5,0,0);
  }
  // Bounds are cached on shared geometry; only the one/two falling rigs are tested.
  a.mesh.updateMatrixWorld(true);let bottom=Infinity;const corner=new THREE.Vector3();
  rig.traverse(part=>{if(!part.isMesh)return;const g=part.geometry;if(!g.boundingBox)g.computeBoundingBox();const b=g.boundingBox;
    for(let n=0;n<8;n++){corner.set(n&1?b.max.x:b.min.x,n&2?b.max.y:b.min.y,n&4?b.max.z:b.min.z).applyMatrix4(part.matrixWorld);bottom=Math.min(bottom,corner.y);}
  });
  if(bottom<.025)rig.position.y+=(.025-bottom)/a.mesh.scale.y;
  a.mesh.updateMatrixWorld(true);
}
function poseFinishMotion(r,m){
  const t=THREE.MathUtils.clamp(m.elapsed/m.downAt,0,1),blend=t*t*(3-2*t),settle=THREE.MathUtils.clamp((m.elapsed-m.downAt)/.3,0,1);
  const dive=m.kind==='dive',side=m.kind==='side',back=m.kind==='hit'&&m.velocity.dot(r.heading)<1;
  const pitch=dive?1.32:back?-1.02:side?.60:m.kind==='trip'?1.42:1.18;
  const roll=(side?1.20:m.kind==='drag'?.45:.18)*m.side;
  const extension=m.extend?THREE.MathUtils.clamp(m.elapsed/(dive?.20:.10),0,1)*(m.down?1-settle*.25:1):0;
  r.finishPose={pitch:THREE.MathUtils.lerp(m.startPose.pitch,pitch,blend),roll:THREE.MathUtils.lerp(m.startPose.roll,roll,blend)+m.side*Math.sin(settle*Math.PI)*.18,
    yaw:THREE.MathUtils.lerp(m.startPose.yaw,0,blend),drop:THREE.MathUtils.lerp(m.startPose.drop||0,.54,blend),brace:blend*(1-extension),extend:Math.max(m.startPose.extend*(1-blend),extension),fold:.25+Math.sin(t*Math.PI)*.6};
  poseFinishPlayer(r);
  if(tackler){
    const d=tackler,initial=d.finishStart||{pitch:0,roll:0,yaw:0};
    d.finishPose={pitch:THREE.MathUtils.lerp(initial.pitch,d.finishedDive?1.4:.95,blend),roll:THREE.MathUtils.lerp(initial.roll,m.side*.6,blend),yaw:0,drop:blend*.45,fold:.4+blend*.3,wrapTarget:r};
    poseFinishPlayer(d);
  }
  attachBallToCarrier();
}
function updateTackle(dt){
  const r=ballCarrier;if(!r||!r.finishMotion)return;
  // Fixed small steps keep contact, marker crossing and the down spot independent of FPS.
  if(dt>1/120+.000001){const n=Math.ceil(dt/(1/120));for(let i=0;i<n&&playState==='tackle';i++)updateTackle(dt/n);return;}
  let m=r.finishMotion;
  // Stop exactly at the down event before any cosmetic settling can extend the ball.
  if(!m.down&&m.elapsed<m.downAt-1e-9&&m.elapsed+dt>m.downAt+1e-9){const live=m.downAt-m.elapsed;updateTackle(live);if(playState==='tackle')updateTackle(dt-live);return;}
  const before=r.mesh.position.clone(),beforeBall=carriedBallFrontZ();
  r.tacklePrevious=r.tacklePrevious||new THREE.Vector3();r.tacklePrevious.copy(before);
  const activeDt=m.down?0:Math.min(dt,Math.max(0,m.downAt-m.elapsed));
  if(activeDt>0){
    const drag=m.freeDive?.45:2.6,travel=(1-Math.exp(-drag*activeDt))/drag;
    r.mesh.position.addScaledVector(m.velocity,travel);m.velocity.multiplyScalar(Math.exp(-drag*activeDt));r.velocity.copy(m.velocity);
  }else r.mesh.position.addScaledVector(m.velocity,dt*.12); // cosmetic settling never changes the spot
  m.elapsed+=dt;
  r.mesh.position.y=m.freeDive?Math.max(0,m.startY+m.vertical*Math.min(m.elapsed,m.downAt)-4.905*Math.min(m.elapsed,m.downAt)**2):m.startY*Math.max(0,1-m.elapsed/m.downAt);
  if(tackler){tackler.mesh.position.copy(r.mesh.position).add(tackler.finishOffset);tackler.mesh.position.y=0;}
  poseFinishMotion(r,m);
  if(m.freeDive&&!m.down){
    updateBlocking(dt);for(const b of receivers)if(b!==r)updateReceiver(b,dt,gameTime);advanceBlockEngagements(dt);
    let hit=null;
    for(const d of defenders){
      d.tacklePrevious=d.tacklePrevious||new THREE.Vector3();d.tacklePrevious.copy(d.mesh.position);
      startDivingTackle(d,r);d.divingThisStep=d.diveTime>0;
      updateDefender(d,r.mesh.position.clone().addScaledVector(r.velocity,.12),dt);
      const contact=tackleContact(d,r);if(contact&&(!hit||contact.time<hit.contact.time))hit={d,contact};
    }
    // A real tackle can shorten or stop a dive; it never grants invulnerability.
    if(hit){
      const ballNow=carriedBallFrontZ(),goalTime=ballNow<=GOAL_LINE_Z?(GOAL_LINE_Z-beforeBall)/(ballNow-beforeBall||-1):Infinity;
      const sideTime=Math.abs(r.mesh.position.x)>25.6?(Math.sign(r.mesh.position.x)*25.6-before.x)/(r.mesh.position.x-before.x||1):Infinity;
      if(hit.contact.time<Math.min(goalTime,sideTime)){triggerTackle(hit.d,hit.contact.time);return;}
    }
  }
  const front=carriedBallFrontZ();
  if(!m.down){
    const sideTime=Math.abs(r.mesh.position.x)>25.6?THREE.MathUtils.clamp((Math.sign(r.mesh.position.x)*25.6-before.x)/(r.mesh.position.x-before.x||1),0,1):Infinity;
    const goalTime=front<=GOAL_LINE_Z?THREE.MathUtils.clamp((GOAL_LINE_Z-beforeBall)/(front-beforeBall||-1),0,1):Infinity;
    if(goalTime<=sideTime&&goalTime!==Infinity){m.result='TOUCHDOWN';m.spotZ=GOAL_LINE_Z;m.down=true;replayEligible=true;flashResult('TOUCHDOWN REACH!',true,800);}
    else if(sideTime!==Infinity){m.result='OUT OF BOUNDS';m.spotZ=Math.min(m.bestZ,THREE.MathUtils.lerp(beforeBall,front,sideTime));m.down=true;}
    else {
      m.bestZ=Math.min(m.bestZ,front);
      if(m.elapsed+1e-9>=m.downAt){m.down=true;m.spotZ=m.bestZ;m.result=m.kind==='dive'?'DIVING REACH':'TACKLED';}
    }
    if(m.down){tackleSpotYards=yardsForWorldZ(m.spotZ);m.velocity.multiplyScalar(.35);r.velocity.set(0,0,0);}
  }
  if(m.down)m.velocity.multiplyScalar(Math.exp(-7*dt));
  tackleTimer=Math.max(0,m.duration-m.elapsed);
  if(m.elapsed+1e-9>=m.duration){
    // Capture the landing/roll before ending; replay skip resumes the next snap once.
    captureReplay(true);finishPlayAtSpot(m.spotZ??m.bestZ,m.result||'TACKLED',true);
  }
}

function seriesResult(offenseWon){
  if(offenseWon)seriesOffense++;else seriesDefense++;updateScore();
  if(seriesOffense>=3){showMessage('MATCHUP WON!',`You won Round ${activeRound()}. Cash payout and the receiver market are opening.`,1600);endMatchup(true);return true}
  if(seriesDefense>=3){score=Math.max(0,score-7);showMessage('MATCHUP LOST',`The defense won the best-of-5. Your roster and money remain saved.`,1600);endMatchup(false);return true}return false;
}
function endBall(){pendingCatch=null;recordAttempt();if(!modeRuntime?.active)F.commitPlay(franchise,playLog,{spot:snapSpotYards,snap:snapSpotYards});captureReplay(true);replayRecording=false;ballLive=false;ball.visible=false;if(playState!=='run'&&playState!=='tackle')playState='dead';arcLine.visible=false;landRing.visible=false;predictedFlightTime=0}
function resolveCatch(player,isDefense){pendingCatch=null;if(isDefense){if(modeRuntime?.active){modeRuntime.contact(player,true);modeRuntime.endPlay('interception');flashResult('INTERCEPTION',false,1050);return;}ints++;if(playLog)playLog.interception=true;endBall();flashResult('INTERCEPTION',false,1050);showMessage('INTERCEPTED','Turnover — the defense wins this series.',1300);resetDrive();if(!seriesResult(false))scheduleResult(()=>setupPlay(true),1250)}else {modeRuntime?.contact(player,true);beginRunAfterCatch(player);}updateScore()}
function resolveDrop(head='DROP',detail='The receiver could not secure the catch.',countDrop=false){useDown(head,detail,countDrop)}
function resolveGround(){useDown('INCOMPLETE',throwBobbles?'The loose ball was not secured before it hit the ground or left the field.':'Placement missed the hands.',receiverDrop)}
function resolveNoThrow(){charging=false;arcLine.visible=false;landRing.visible=false;useDown('THROW CLOCK EXPIRED','Eight seconds elapsed before the ball came out.')}

function update(dt,now){
  // Bound physics work to five substeps at the existing .035-second frame cap.
  if(ballLive&&dt>1/120+.000001){const steps=Math.ceil(dt/(1/120)),step=dt/steps;for(let i=0;i<steps;i++)update(step,now-(steps-i-1)*step*1000);return;}
  footballExperience?.updateWindow(dt);
  modeRuntime?.tick(dt);
  if(!['live','thrown','run'].includes(playState))for(const d of defenders)if(d.passTechniqueState&&footballExperience?.defense(d,dt))animatePlayerContact(d,dt);
  if(ballLive){contactStep=dt;previousBallAxis.copy(footballAxis());
    // A substep travels less than a yard. Sample nearby hands before movement,
    // including a generous margin around the 3.8-unit contact broad phase.
    for(const a of [...receivers,...defenders]){
      const p=a.mesh.position;
      if(Math.abs(p.x-ball.position.x)<6&&Math.abs(p.z-ball.position.z)<6)sampleContactRig(a,true);
    }}
  if(playState==='call'){updateFormationShift(dt,now);if(playState==='call')updatePreSnapDefense(dt,now);}
  if(playState==='countdown'){
    const progress=THREE.MathUtils.clamp(1-(snapTime-now)/motionDuration,0,1);
    for(const motion of V.motions(plays[selectedPlay],formationMotion)){
      const r=receivers[motion.slot];if(!r)continue;const point=V.motionSample(motion,r.start,progress),dx=point.x-r.mesh.position.x,dz=point.z-r.mesh.position.z;
      r.mesh.position.set(point.x,0,point.z);if(Math.hypot(dx,dz)>.001)r.mesh.rotation.y=Math.atan2(dx,dz);
      r.runIntensity=point.done?0:.65;r.runPhase+=dt*10;animatePlayerContact(r,dt);
      // Coverage adjustments below use delayed observations and bounded acceleration.
      if(progress===1){r.start.copy(r.mesh.position);r.path=pathFor(r.route,r.start);r.heading.set(0,0,-1);r.velocity.set(0,0,-r.speed*.15);}
    }

    sampleAlignment(now);updatePreSnapDefense(dt,now);
    const left=Math.max(0,snapTime-now),count=Math.ceil(left/1000);if(count>0&&count!==nextCount){nextCount=count;showMessage(String(count),`${plays[selectedPlay].name} locked in.`,760)}
    if(now>=snapTime){replayFrames=[];replayPool=[];replayInterval=1/30;replayRecording=true;replaySample=0;replayEligible=down===4;captureReplay(true);playState='live';modeRuntime?.snap();franchise.conceptMemory=[...(Array.isArray(franchise.conceptMemory)?franchise.conceptMemory:[]),plays[selectedPlay].name].slice(-24);throwClock=modeConfig?.throwClockSeconds||8;routeVisuals.visible=false;$('playCallPanel').style.display='none';updateThrowClock();showMessage('SNAP',modeConfig?.controlledRole==='qb'||!modeConfig?`${downLabel()} & ${Math.ceil(lineToGainYards-ballSpotYards)}. Aim through the reticle and release the pass.`:'Arrows or the direction pad move your athlete. Space or REACH jumps and reaches. The quarterback throws automatically.',950)}
  }
  if(playState==='sidelinecatch'&&ballCarrier){updateJump(ballCarrier,dt,false);animatePlayerContact(ballCarrier,dt);attachBallToCarrier();}
  if(playState==='live'||playState==='thrown'){const screen=receivers.find(r=>r.screenTarget);if(screen)updateBlocking(dt,screen);receivers.forEach(r=>{if(!modeRuntime?.moveReceiver(r,dt,now))updateReceiver(r,dt,now);});defenders.forEach(d=>updateDefender(d,modeRuntime?.defenderTarget(d,defenderTarget(d,now))||defenderTarget(d,now),dt));advanceBlockEngagements(dt);solvePlayerCollisions(dt)}else if(playState==='run'){updateRunAfterCatch(dt,now);if(ballCarrier&&!globalThis.QBCameraFollow){const target=ballCarrier.mesh.position.clone().add(new THREE.Vector3(0,3.6*PLAYER_SCALE,8));camera.position.lerp(target,1-Math.exp(-dt*3));camera.lookAt(ballCarrier.mesh.position.clone().add(new THREE.Vector3(0,1.3*PLAYER_SCALE,-3)))}}else if(playState==='tackle'){updateTackle(dt)}
  if(playState==='live'&&!ballLive){throwClock=Math.max(0,throwClock-dt);updateThrowClock();if(throwClock<=0){resolveNoThrow();return}}
  if(charging){if(keyLoft)loftBias=Math.min(1,loftBias+dt*1.5);if(keyBullet)loftBias=Math.max(-1,loftBias-dt*1.5);const st=throwStats(currentHeld());chargePower=st.power;updateCharge();updateArcPreview()}else if(!ballLive){chargePower*=Math.pow(.08,dt);loftBias*=Math.pow(.18,dt);updateCharge()}
  if(ballLive){
    throwTime+=dt;ballPrev.copy(ball.position);
    // Poor spirals can flutter vertically and lose a little speed, but no longer curve sideways away from the reticle.
    ballVel.x+=V.weather(matchWeather().name).wind*Math.min(1,Math.max(0,ball.position.y-3)/8)*dt*(activeRound()%2?1:-1);
    const wobble=(1-spiralQuality);if(wobble>.05){ballVel.y+=Math.cos(throwTime*11+duckPhase)*wobble*.8*dt;ballVel.multiplyScalar(1-wobble*.012*dt)}
    const securing=!!pendingCatch;
    if(pendingCatch){
      pendingCatch.actor.mesh.updateMatrixWorld(true);
      ball.position.copy(pendingCatch.limb.mesh.localToWorld(pendingCatch.offset.clone()));
    }else{ball.position.addScaledVector(ballVel,dt);ball.position.y-=4.905*dt*dt;ballVel.y-=9.81*dt;}
    const dir=ballVel.clone().normalize();if(!pendingCatch&&dir.lengthSq()>.001)ball.quaternion.setFromUnitVectors(new THREE.Vector3(0,0,1),dir);
    ballSpin+=dt*(18+spiralQuality*28);ball.userData.spin.rotation.z=ballSpin;
    ball.userData.spin.rotation.x=ballTumble?Math.sin(throwTime*ballTumble)*.9:Math.sin(throwTime*16+duckPhase)*(1-spiralQuality)*.18;
    // Ground/boundary contact must win over later limb contacts in the same step.
    const groundRadius=.19+Math.abs(footballAxis().y)*.1425;
    if(ballPrev.y<=.19){resolveGround();return;}
    let stop=1;
    if(ball.position.y<=groundRadius)stop=Math.min(stop,THREE.MathUtils.clamp((ballPrev.y-groundRadius)/Math.max(1e-9,ballPrev.y-ball.position.y),0,1));
    for(const [key,limit] of [['x',26],['z',78]])if(Math.abs(ball.position[key])>limit){const boundary=Math.sign(ball.position[key])*limit;stop=Math.min(stop,THREE.MathUtils.clamp((boundary-ballPrev[key])/(ball.position[key]-ballPrev[key]),0,1));}
    if(stop<1)ball.position.lerpVectors(ballPrev,ball.position,stop);
    const touched=checkBallContact();
    if(ballLive&&(stop<1&&!touched||throwTime>7)){pendingCatch=null;resolveGround();}
    else if(securing&&pendingCatch)finishSecuringCatch(dt);
    if(ballLive){const landing=drawTrajectory(ball.position,ballVel);if(landing){predictedLanding.copy(landing);const livePrediction=getBallLanding();predictedFlightTime=livePrediction?livePrediction.time:0;}}

  }
  updateFollowingCamera(dt);
  if(resultFlashTimer&&now>resultFlashTimer){resultFlashTimer=0;$('resultFlash').className=''}
  if(messageTimer&&now>messageTimer&&playState==='live'){messageTimer=0;$('headline').textContent='THROW THE WINDOW';$('detail').textContent=`${downLabel()} & ${Math.ceil(lineToGainYards-ballSpotYards)} · Aim through the exact center reticle. W = loft, S = bullet.`}
}
function resize(){
  // IMPORTANT: keep the canvas CSS size exactly matched to the viewport.
  // With a >1 devicePixelRatio, setSize(..., false) can leave the canvas' visible
  // CSS/intrinsic size wider than the HUD, making the true 3D center appear right
  // of the 50% crosshair even though the camera-forward throw math is correct.
  if(qualityReady)setQuality(qualityMode);
  renderer.setSize(innerWidth,innerHeight,true);
  canvas.style.width='100vw';
  canvas.style.height='100vh';
  camera.aspect=innerWidth/innerHeight;
  camera.updateProjectionMatrix();
}addEventListener('resize',resize);resize();
function loop(now){const frameMs=now-lastTime,dt=Math.min(.035,frameMs/1000);lastTime=now;
  // Paused overlays are DOM-only. Do not keep repainting a hidden stadium.
  if(document.hidden||menuOpen){requestAnimationFrame(loop);return;}
  metricsElapsed+=Math.max(0,frameMs);metricsFrames++;if(metricsElapsed>=1000){canvas.dataset.fps=String(Math.round(metricsFrames*10000/metricsElapsed)/10);canvas.dataset.glbActors=String([...receivers,...defenders,...fieldPersonnel].filter(a=>a.mesh.userData.assetController).length);canvas.dataset.drawCalls=String(renderer.info?.render?.calls||0);canvas.dataset.triangles=String(renderer.info?.render?.triangles||0);metricsElapsed=0;metricsFrames=0;}
  if(replay){if(!menuOpen&&!document.hidden)updateReplay(dt)}
  else if(!inputBlocked()&&!document.hidden){gameTime+=dt*1000;if(transition&&gameTime>=transition.at){const fn=transition.fn;transition=null;fn()}update(dt,gameTime);if(!replay)poseQuarterback();captureReplay(false,dt)}
  updateHUD();updateEnvironment(dt,frameMs);renderPocket();
  if(qualityLevel===1){
    renderer.shadowMap.autoUpdate=false;
    renderer.shadowMap.needsUpdate=metricsFrames%3===0;
  }else renderer.shadowMap.autoUpdate=true;
  renderer.render(scene,camera);requestAnimationFrame(loop)}requestAnimationFrame(loop);

// Desktop aiming and throws.
canvas.addEventListener('click',e=>{if(inputBlocked())return;if(playState==='call'){const idx=findReceiverAtScreen(e.clientX,e.clientY);if(idx>=0){openAudible(idx);return}}if(matchMedia('(pointer:fine)').matches&&document.pointerLockElement!==canvas)canvas.requestPointerLock?.()});
addEventListener('mousemove',e=>{if(!inputBlocked()&&['call','countdown','live'].includes(playState)&&document.pointerLockElement===canvas){yaw-=e.movementX*.0019;pitch-=e.movementY*.0017;pitch=THREE.MathUtils.clamp(pitch,-.68,.44);yaw=THREE.MathUtils.clamp(yaw,-Math.PI/2,Math.PI/2);applyCamera()}});
addEventListener('keydown',e=>{
  if(replay){if(['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.code)){e.preventDefault();if(!e.repeat)cycleReplayCamera(['ArrowLeft','ArrowUp'].includes(e.code)?-1:1);return}if(e.code==='Space'||e.code==='Escape'){e.preventDefault();finishReplay()}return}
  if(inputBlocked())return;
  if(modeRuntime?.key(e,true))return;
  if(['live','call'].includes(playState)&&audibleReceiverIndex==null&&(e.code==='KeyV'||e.code==='KeyB')){e.preventDefault();if(!e.repeat)footballExperience?.cycle(e.code==='KeyB'?'target':'placement');return;}
  if(e.code==='Escape'&&audibleReceiverIndex==null){showMainMenu();return}
  if(e.code==='KeyF'&&playState==='live'){e.preventDefault();if(!e.repeat)pumpFake();return}
  if(e.code==='KeyJ'&&playState==='run'){e.preventDefault();if(!e.repeat)tryJuke(ballCarrier,true);return}
  if(playState==='call'){
    if(audibleReceiverIndex!=null&&/^Key[A-Z]$/.test(e.code)){const route=routeByKey[e.code.slice(3)];if(route){e.preventDefault();assignAudibleRoute(route);return}}
    if(/^Key[XHYZ]$/.test(e.code)){const idx=receiverByKey[e.code.slice(3)];if(idx!=null){e.preventDefault();openAudible(idx);return}}
    if(/^Digit[1-8]$/.test(e.code)){e.preventDefault();callPlay(Number(e.code.slice(-1))-1);return}
  }
  if(e.code==='Space'){e.preventDefault();if(playState==='call'){if(!e.repeat)beginCountdown();return}if(playState==='live'&&!e.repeat)startCharge()}
  if(e.code==='KeyW'){keyLoft=true;if(charging)e.preventDefault()}if(e.code==='KeyS'){keyBullet=true;if(charging)e.preventDefault()}
  if(e.code==='Escape'&&playState==='call'&&audibleReceiverIndex!=null){e.preventDefault();closeAudible(true)}
  if(e.code==='Enter'){e.preventDefault();beginCountdown()}if(e.code==='KeyR'&&playState==='call'){e.preventDefault();callPlay(selectedPlay)}
});addEventListener('keyup',e=>{if(modeRuntime?.key(e,false))return;if(inputBlocked())return;if(e.code==='Space'){e.preventDefault();if(playState==='live'||playState==='thrown')stopCharge()}if(e.code==='KeyW')keyLoft=false;if(e.code==='KeyS')keyBullet=false});

// Touch: swipe aims; stationary/slow hold charges. Release throws.
let touch=null;canvas.addEventListener('pointerdown',e=>{if(inputBlocked()||e.pointerType!=='touch')return;if(playState==='call'){const idx=findReceiverAtScreen(e.clientX,e.clientY);if(idx>=0)openAudible(idx);return}touch={id:e.pointerId,lastX:e.clientX,lastY:e.clientY,startY:e.clientY,t:gameTime,charging:false,moved:0};canvas.setPointerCapture?.(e.pointerId)});
canvas.addEventListener('pointermove',e=>{if(inputBlocked()||!['call','countdown','live'].includes(playState)||!touch||e.pointerId!==touch.id)return;const dx=e.clientX-touch.lastX,dy=e.clientY-touch.lastY;touch.lastX=e.clientX;touch.lastY=e.clientY;touch.moved+=Math.hypot(dx,dy);if(touch.charging){yaw-=dx*.0028;loftBias=THREE.MathUtils.clamp(loftBias-dy*.018,-1,1)}else{yaw-=dx*.0045;pitch-=dy*.0041;pitch=THREE.MathUtils.clamp(pitch,-.72,.46)}yaw=THREE.MathUtils.clamp(yaw,-Math.PI/2,Math.PI/2);applyCamera();if(!touch.charging&&gameTime-touch.t>220&&playState==='live'){touch.charging=true;startCharge()}});
function endTouch(e){if(inputBlocked()||!touch||e.pointerId!==touch.id)return;const held=gameTime-touch.t;if(!touch.charging&&held>220&&playState==='live'){touch.charging=true;startCharge()}if(touch.charging)stopCharge();touch=null}canvas.addEventListener('pointerup',endTouch);canvas.addEventListener('pointercancel',()=>{touch=null;charging=false});setInterval(()=>{if(!inputBlocked()&&touch&&!touch.charging&&gameTime-touch.t>220&&playState==='live'){touch.charging=true;startCharge()}},40);

$('audibleClose').addEventListener('click',e=>{e.stopPropagation();closeAudible(true)});
$('startBtn').addEventListener('click',resumeGame);$('startTeamBtn').addEventListener('click',()=>openManager('Train each attribute, sign prospects, and develop jukes, head fakes and stronger catches.',false));$('snapBtn').addEventListener('click',e=>{e.stopPropagation();beginCountdown()});$('newPlayBtn').addEventListener('click',e=>{e.stopPropagation();if(playState==='call')setupPlay(false)});$('cameraBtn').addEventListener('click',e=>{e.stopPropagation();resetAim()});
$('teamBtn').addEventListener('click',e=>{e.stopPropagation();if(playState==='call')openManager('Train your receivers between snaps. ATH lifts jumping and diving; SIZE adds reach and leverage; TRICK sells jukes and head fakes.',false);else showMessage('FINISH THE PLAY','Team management is available between snaps and automatically between matchups.',950)});
$('continueBtn').addEventListener('click',()=>closeManager());
$('cloudOfferSave').onclick=()=>{$('cloudOffer').hidden=true;openSaves();$('cloudName').focus()};
$('cloudOfferDismiss').onclick=()=>{$('cloudOffer').hidden=true};
$('refreshMarketBtn').addEventListener('click',()=>{if(D){const result=D.refreshMarket(franchise);$('managerStatus').textContent=result.ok?'Scouting board refreshed with 48 prospects.':result.reason;saveFranchise();renderManager();return;}if(franchise.cash<175){$('managerStatus').textContent=`You need $${175-franchise.cash} more to refresh the market.`;return}franchise.cash-=175;franchise.market=freshMarket();$('managerStatus').textContent='Market refreshed with five new prospects.';saveFranchise();renderManager()});
$('resetFranchiseBtn').addEventListener('click',()=>{$('managerLayer').style.display='none';showMainMenu();openSaves()});
// Menu, saved franchises, visual themes and deterministic replay playback.
function inputBlocked(){return !!studio?.isOpen||!!modeUI?.isOpen||!!developmentUI?.isOpen||menuOpen||saveOpen||cloudBusy||!!replay||$('managerLayer').style.display==='flex'}
function checkpoint(){
  franchise.checkpoint={seriesOffense,seriesDefense,ballSpotYards,down,lineToGainYards,selectedPlay};
  saveFranchise();
}
function restoreCheckpoint(){
  const c=franchise.checkpoint;resetDrive();seriesOffense=0;seriesDefense=0;
  if(c){seriesOffense=c.seriesOffense;seriesDefense=c.seriesDefense;ballSpotYards=c.ballSpotYards;down=c.down;lineToGainYards=c.lineToGainYards;selectedPlay=THREE.MathUtils.clamp(c.selectedPlay||0,0,plays.length-1)}
}
function renderMenu(){
  studio?.hub();
  $('menuSummary').textContent=`Franchise ${activeSlot+1} · Round ${franchise.round} · ${franchise.wins} wins · $${franchise.cash}${localSaveAvailable?'':' · Local saving unavailable'}`;
  $('startBtn').textContent=receivers.length?'RESUME GAME':'PLAY GAME';
  for(const id of ['trainingBtn','recruitBtn','opponentsBtn'])$(id).disabled=receivers.length>0&&!['call','manager'].includes(playState);
  $('startTeamBtn').disabled=receivers.length>0&&playState!=='call';
}
function cancelInput(){charging=false;keyLoft=false;keyBullet=false;touch=null;arcLine.visible=false;landRing.visible=false;document.exitPointerLock?.()}
function showMainMenu(){cancelInput();menuOpen=true;$('startLayer').style.display='flex';renderMenu()}
function resumeGame(){
  const graphics=globalThis.QBGraphics;if(graphics?.status==='loading'){if(!graphicsResumePending){graphicsResumePending=true;graphics.ready.finally(()=>{graphicsResumePending=false;resumeGame();});}return;}
  if(cloudBusy)return;menuOpen=false;saveOpen=false;$('startLayer').style.display='none';$('saveLayer').hidden=true;
  if(!receivers.length){restoreCheckpoint();setupPlay(false)}
}
function openSaves(){saveOpen=true;cancelInput();$('saveLayer').hidden=false;renderSlots()}
function renderSlots(){
  const host=$('saveSlots');host.replaceChildren();
  for(let i=0;i<3;i++){
    const slot=slots[i],row=document.createElement('div');row.className='slotRow';
    const text=document.createElement('span');text.textContent=slot?`Slot ${i+1}${activeSlot===i?' · active':''} — Round ${slot.data.round} · $${slot.data.cash} · ${new Date(slot.updatedAt).toLocaleString()}`:`Slot ${i+1} — Empty`;
    row.appendChild(text);const load=document.createElement('button');load.className='ghost';load.textContent=slot?'LOAD':'NEW GAME';load.disabled=cloudBusy;
    load.onclick=()=>slot?loadSlot(i):newSlot(i);row.appendChild(load);
    if(slot){const fresh=document.createElement('button');fresh.textContent='NEW';fresh.className='ghost';fresh.disabled=cloudBusy;fresh.onclick=()=>newSlot(i);row.appendChild(fresh)}
    host.appendChild(row);
  }
}
function activateFranchise(f,slot){
  if(replay)finishReplay();clearLastReplay();transition=null;clearPlayers();replayFrames=[];replayRecording=false;replayEligible=false;
  snapDefense=null;attemptPending=false;franchise=F.normalize(P.normalizeCompetition(f));D?.normalize(franchise);playLog=null;studio?.close();franchise.scouting=V.cleanHistory(franchise.scouting);franchise.team=franchise.team.map(normalizeReceiver);franchise.market=franchise.market.map(normalizeMarketReceiver);
  $('cloudOffer').hidden=true;activeSlot=slot;selectedRosterIndex=0;managerLocked=false;$('managerLayer').style.display='none';
  score=0;catches=0;drops=0;ints=0;playState='dead';ball.visible=false;ballLive=false;restoreCheckpoint();saveFranchise();
  saveOpen=false;$('saveLayer').hidden=true;showMainMenu();
}
function loadSlot(i){if(cloudBusy)return;try{const f=P.validateSave(slots[i].data);activateFranchise(f,i)}catch(err){$('cloudStatus').textContent=`Could not load: ${err.message}`}}
function newSlot(i){
  if(cloudBusy)return;if(slots[i]&&!confirm(`Replace local franchise ${i+1}? Its cloud save, if any, is kept.`))return;
  activateFranchise(defaultFranchise(),i);
}
$('menuBtn').onclick=showMainMenu;$('savesBtn').onclick=openSaves;
$('newGameBtn').onclick=()=>{const empty=[0,1,2].find(i=>!slots[i]);if(empty!==undefined)newSlot(empty);else openSaves()};
$('closeSaves').onclick=()=>{if(cloudBusy)return;saveOpen=false;$('saveLayer').hidden=true};
async function cloudAction(mode){
  if(cloudBusy)return;
  const name=$('cloudName').value,password=$('cloudPassword').value;
  if(mode==='load'&&!confirm(`Load the cloud franchise into local slot ${activeSlot+1}? This replaces that local slot.`))return;
  cloudBusy=true;$('cloudSave').disabled=true;$('cloudLoad').disabled=true;renderSlots();$('cloudStatus').textContent=mode==='save'?'Encrypting and saving…':'Loading cloud franchise…';
  try{
    if(mode==='save'){saveFranchise();await QBCloud.save(name,password,{...franchise,cloudSaveOffered:true});franchise.cloudSaveOffered=true;saveFranchise();$('cloudStatus').textContent='Cloud save complete. Use this name and password on any device.'}
    else{const f=await QBCloud.load(name,password);activateFranchise(f,activeSlot);$('cloudStatus').textContent='Cloud franchise loaded.'}
  }catch(err){$('cloudStatus').textContent=`Cloud ${mode} failed: ${err.message}. Your local progress is still available.`}
  finally{cloudBusy=false;$('cloudSave').disabled=false;$('cloudLoad').disabled=false;$('cloudPassword').value='';renderSlots()}
}
$('cloudSave').onclick=()=>cloudAction('save');$('cloudLoad').onclick=()=>cloudAction('load');
addEventListener('blur',()=>{if(!menuOpen)showMainMenu()});
document.addEventListener('visibilitychange',()=>{if(document.hidden){cancelInput();saveFranchise()}});

function tryJuke(r,manual=false){
  if(!r||r.moveCooldown>0||(r.jukeCooldown||0)>0||r.jumpY>.08||r.stagger>.1||ballLive)return false;
  const candidates=defenders.filter(d=>d.mesh.position.distanceTo(r.mesh.position)<4.8&&d.mesh.position.z<=r.mesh.position.z+1.5&&d.fakeUntil<=gameTime&&!(d.diveTime>0)&&!(d.diveRecovery>0));
  if(!candidates.length){if(manual)flashResult('GET CLOSER TO A DEFENDER',true,550);return false}
  const nearest=candidates.reduce((a,b)=>a.mesh.position.distanceTo(r.mesh.position)<b.mesh.position.distanceTo(r.mesh.position)?a:b);
  let side=nearest.mesh.position.x>=r.mesh.position.x?-1:1;
  if(r.mesh.position.x>22)side=-1;else if(r.mesh.position.x<-22)side=1;
  const traits=P.traits(r.profile),distance=nearest.mesh.position.distanceTo(r.mesh.position);
  // Evaluate both exit shoulders; avoid juking into a second tackler.
  const exitRisk=s=>defenders.reduce((risk,d)=>risk+Math.max(0,3-Math.hypot(r.mesh.position.x+s*2-d.mesh.position.x,r.mesh.position.z-1.5-d.mesh.position.z)),0);
  if(Math.abs(r.mesh.position.x)<21&&exitRisk(-side)+.6<exitRisk(side))side=-side;
  const toward=nearest.mesh.position.clone().sub(r.mesh.position).setY(0).normalize(),closing=r.velocity.clone().sub(nearest.velocity).dot(toward);
  const last=gameTime-(r.lastJukeAt??-Infinity)<4500?r.jukeMove:'';
  const move=V.evasionMove({distance,side,closing,lateral:nearest.velocity.x-r.velocity.x,crowded:candidates.length>1,screen:!!r.screenTarget,nearSideline:Math.abs(r.mesh.position.x)>21,style:r.style,athleticism:P.effective(r.profile.athleticism),last});
  r.jukeMove=move.name;r.lastJukeAt=gameTime;
  r.jukeSide=side;r.jukeDuration=move.duration*THREE.MathUtils.clamp(1.12-P.effective(r.profile.evasion)*.002,.84,1.08);
  r.jukeCooldown=traits.jukeCooldown;r.jukeAnim=r.jukeDuration;r.plantPose=1;
  r.velocity.multiplyScalar(move.retention);
  r.impactVel.addScaledVector(new THREE.Vector3(side,0,0),(2.6+P.effective(r.profile.tricks)*.015)*move.impulse);
  let beaten=0;
  for(const d of [nearest]){
    const gap=d.mesh.position.distanceTo(r.mesh.position);
    const timing=gap>=2&&gap<=3.6?.12:0;
    const familiarity=!r.hasBall?Math.max(0,(franchise.conceptMemory||[]).filter(x=>x===plays[selectedPlay].name).length-1):0;
    const chance=THREE.MathUtils.clamp(traits.jukeChance-familiarity*.07-(V.identity(activeRound()).discipline??.5)*.06+timing+(r.screenTarget&&gameTime-(r.screenCatchAt??-Infinity)<1800?.28:0)-currentSkill()*.32-(d.technique||0)*.1-(gap>4?.18:0),.10,.92);
    if(Math.random()<chance){
      beaten++;d.fakeUntil=gameTime+THREE.MathUtils.clamp(260+P.effective(r.profile.tricks)*1.5-currentSkill()*160,180,470);
      d.fakeTarget=r.mesh.position.clone().add(new THREE.Vector3(-side*2.2,0,-1));
      d.plantPose=1;d.velocity.multiplyScalar(.68);
      d.fakeSide=-side;d.impactVel.addScaledVector(new THREE.Vector3(-side,0,0),1.6);
    }
  }
  if(beaten&&r.hasBall)F.event(playLog,r.profile,'jukes');
  if(manual||r===ballCarrier)flashResult(beaten?r.jukeMove+' — BEAT '+beaten+'!':r.jukeMove+' — DEFENDER HELD',!!beaten,700);
  return true;
}
function updateTricks(r,dt,carrier){
  r.jukeCooldown=Math.max(0,(r.jukeCooldown||0)-dt);r.jukeAnim=ballLive?0:Math.max(0,(r.jukeAnim||0)-dt);
  // Players choose a moment near a defender. Chance is time based, not frame based.
  if(!ballLive&&(carrier||(!r.screenTarget&&!r.blockAim&&r.route!=='Lead'))&&(!carrier||!clearGoalLane(r))&&(carrier||playState==='live')&&Math.random()<dt*(.5+P.effective(r.profile.tricks)*.009)*(carrier?(1+P.effective(r.profile.evasion)/100)*(earlyScreenRun(r)?2.8:1):1)*(.94+F.awareness(r.profile)*.0006)*(r.style==='YAC Specialist'?1.3:r.style==='Power Receiver'||r.style==='Possession Receiver'?.6:1))tryJuke(r);
}
$('jukeBtn').onclick=()=>{if(!inputBlocked()&&playState==='run')tryJuke(ballCarrier,true)};
function updateHUD(){
  document.body.dataset.phase=playState;document.body.dataset.active=String(['live','thrown','run','tackle'].includes(playState));document.body.dataset.charging=String(charging);document.body.dataset.replay=String(!!replay);
  for(const id of ['watchReplayBtn','watchReplayMenu','watchReplayTeam'])$(id).disabled=!canWatchReplay();
  $('pumpBtn').hidden=playState!=='live'||inputBlocked();$('pumpBtn').disabled=gameTime<pumpReadyAt;
  $('jukeBtn').hidden=playState!=='run'||inputBlocked();
  if(ballCarrier){$('jukeBtn').disabled=(ballCarrier.jukeCooldown||0)>0;$('jukeBtn').textContent=ballCarrier.jukeCooldown>0?`JUKE · ${ballCarrier.jukeCooldown.toFixed(1)}s`:'JUKE · J'}
  $('throwClock').hidden=menuOpen||playState!=='live';
}

// A small reusable environment: mowing stripes, painted numbers, seating tiers,
// end-zone lettering and upright goals. No new geometry is allocated per matchup.
const fieldDecor=new THREE.Group();scene.add(fieldDecor);
const stripeMat=new THREE.MeshStandardMaterial({color:0xffffff,transparent:true,opacity:.045,roughness:1});
for(let z=35;z>=-55;z-=20){const m=new THREE.Mesh(new THREE.PlaneGeometry(52,10),stripeMat);m.rotation.x=-Math.PI/2;m.position.set(0,.009,z);m.userData.legacyFieldPaint=true;fieldDecor.add(m)}
function fieldLabel(text,w,h,x,z,color='#f6f7e8'){
  const c=document.createElement('canvas');c.width=512;c.height=128;const cx=c.getContext('2d');cx.fillStyle=color;cx.font='bold 90px system-ui';cx.textAlign='center';cx.textBaseline='middle';cx.fillText(text,256,64);
  const tex=new THREE.CanvasTexture(c);tex.colorSpace=THREE.SRGBColorSpace;
  const m=new THREE.Mesh(new THREE.PlaneGeometry(w,h),new THREE.MeshBasicMaterial({map:tex,transparent:true,depthWrite:false}));m.rotation.x=-Math.PI/2;m.position.set(x,.022,z);fieldDecor.add(m);return m;
}
for(let yards=10;yards<=40;yards+=10){for(const x of [-20,20])fieldLabel(String(50-yards),3.1,1.5,x,worldZForYards(yards)).userData.legacyFieldPaint=true;}
const teamEndzoneLabel=fieldLabel('RECEIVER WINDOW',35,4,0,-65);
teamEndzoneLabel.userData.legacyFieldPaint=true;
let endzoneLabelKey='';
function updateEndzoneIdentity(u){const key=u.name+u.logo+u.endzoneStyle;if(key===endzoneLabelKey)return;endzoneLabelKey=key;const c=teamEndzoneLabel.material.map.image,cx=c.getContext('2d');cx.clearRect(0,0,c.width,c.height);cx.fillStyle=u.secondary;cx.textAlign='center';cx.textBaseline='middle';cx.font='bold 48px "Segoe UI Emoji", system-ui';cx.fillText(u.endzoneStyle===1?`${u.logo}  ${u.name.toUpperCase()}  ${u.logo}`:`${u.logo} ${u.name.toUpperCase()}`,256,64,495);teamEndzoneLabel.material.map.needsUpdate=true;}
stadiumDetails=R?.stadium(scene)||null;
const seats=new THREE.MeshStandardMaterial({color:0x596c7c,roughness:.95});
for(const side of [-1,1])for(let tier=0;tier<4;tier++){
  const m=new THREE.Mesh(new THREE.BoxGeometry(2.5,2.32+tier*1.7,110),seats);m.position.set(side*(30.5+tier*2),1.135+tier*.85,-10);fieldDecor.add(m);
}
const postMat=new THREE.MeshStandardMaterial({color:0xffc936,metalness:.35,roughness:.4});
for(const [x,y,z,sx,sy,sz] of [[0,2.6,-72,.2,5.2,.2],[0,5.2,-72,9,.18,.18],[-4.5,7.7,-72,.18,5,.18],[4.5,7.7,-72,.18,5,.18]]){const m=new THREE.Mesh(new THREE.BoxGeometry(sx,sy,sz),postMat);m.position.set(x,y,z);m.userData.legacyFieldPaint=true;fieldDecor.add(m)}
if(globalThis.QBFieldGraphics){
  fieldGraphics=QBFieldGraphics.create({THREE,scene,turf,endzone,quality:'high',world:{startZ:FIELD_START_Z,goalZ:GOAL_LINE_Z,endZ:ENDZONE_BACK_Z,halfWidth:26,unitsPerYard:WORLD_PER_YARD}});
  fieldDecor.traverse(o=>{if(o.userData.legacyFieldPaint)o.visible=false;});sun.shadow.normalBias=.035;
}
const skyDome=globalThis.QBSky?.create(THREE,scene);
const venues=[{name:'Riverside Field',turf:0x28733d,sky:0x8abbd5,end:0x184578,sun:0xfff6e2},{name:'Hillcrest Stadium',turf:0x336b40,sky:0xa3bfce,end:0x243954,sun:0xfff4d8},{name:'Harbor Park',turf:0x266c48,sky:0x93b6c5,end:0x174f5b,sun:0xe8f3ff},{name:'Sunset Bowl',turf:0x3e7044,sky:0xc4ac98,end:0x544047,sun:0xffd4a6}];
const weatherLooks=[
  {name:'Day',sky:0x8abbd5,sun:0xfff6e2,power:2.2,ambient:2.15,fog:155},
  {name:'Sunset',sky:0xc59287,sun:0xffba78,power:1.65,ambient:1.85,fog:150},
  {name:'Night',sky:0x121f39,sun:0xd9e8ff,power:1.7,ambient:1.55,fog:130},
  {name:'Overcast',sky:0x9baab3,sun:0xe3ecf0,power:.9,ambient:2.1,fog:130},
  {name:'Light Rain',sky:0x8396a3,sun:0xcddfe9,power:.75,ambient:2.0,fog:112},
  {name:'Windy',sky:0x9baab3,sun:0xe3ecf0,power:1.4,ambient:2.1,fog:140},
  {name:'Cold',sky:0xa5b9cf,sun:0xe3ecff,power:1.6,ambient:2.1,fog:145}
];
function matchWeather(){
  if(!Number.isInteger(franchise.matchWeather)||franchise.matchWeather<0||franchise.matchWeather>=weatherLooks.length)franchise.matchWeather=Math.floor(Math.random()*weatherLooks.length);
  return weatherLooks[franchise.matchWeather];
}
const skyline=new THREE.InstancedMesh(new THREE.BoxGeometry(1,1,1),new THREE.MeshStandardMaterial({color:0x334456,roughness:1}),12);
const decorMatrix=new THREE.Matrix4();
for(let i=0;i<12;i++){decorMatrix.compose(new THREE.Vector3((i-5.5)*9,4+(i%4)*2,-89),new THREE.Quaternion(),new THREE.Vector3(5,8+(i%4)*4,6));skyline.setMatrixAt(i,decorMatrix);}scene.add(skyline);
const banners=new THREE.InstancedMesh(new THREE.BoxGeometry(.3,1.3,5),new THREE.MeshStandardMaterial({color:0xa63742}),12);
for(let i=0;i<12;i++){decorMatrix.makeTranslation(i<6?-27.5:27.5,.8,30-(i%6)*16);banners.setMatrixAt(i,decorMatrix);}scene.add(banners);
const rainPositions=new Float32Array(96*3),rainGeo=new THREE.BufferGeometry();
for(let i=0;i<96;i++){rainPositions[i*3]=(i*17%53)-26;rainPositions[i*3+1]=(i*7%19)+2;rainPositions[i*3+2]=40-i*1.1;}
const rainBase=rainPositions.slice();rainGeo.setAttribute('position',new THREE.BufferAttribute(rainPositions,3).setUsage(THREE.DynamicDrawUsage));
const rain=new THREE.Points(rainGeo,new THREE.PointsMaterial({color:0xd7e9f4,size:.12,transparent:true,opacity:.5,depthWrite:false}));rain.frustumCulled=false;rain.visible=false;scene.add(rain);

try{const saved=localStorage.getItem('receiverWindowQB_quality');if(['auto','low','high'].includes(saved))qualityMode=saved;}catch{}
function setQuality(mode=qualityMode){
  qualityReady=true;qualityMode=mode;if(mode==='low')qualityLevel=0;else if(mode==='high')qualityLevel=2;
  const dpr=devicePixelRatio||1;
  const budget=qualityLevel===0?980000:qualityLevel===1?1650000:2750000;
  const limit=qualityLevel===0?1:qualityLevel===1?1.25:1.7;
  const ratio=mode==='high'?Math.min(dpr,limit):Math.min(dpr,limit,Math.sqrt(budget/Math.max(1,innerWidth*innerHeight)));
  renderer.setPixelRatio(Math.max(.6,ratio));
  renderer.shadowMap.enabled=qualityLevel>0;rain.visible=matchWeather().name==='Light Rain'&&qualityLevel>0;
  fieldGraphics?.quality(qualityLevel);
  $('qualityBtn').textContent=`GRAPHICS · ${mode.toUpperCase()}`;
  try{localStorage.setItem('receiverWindowQB_quality',mode);}catch{}
}
$('qualityBtn').onclick=()=>{const modes=['auto','low','high'];setQuality(modes[(modes.indexOf(qualityMode)+1)%3]);};
function updateEnvironment(dt,frameMs){
  stadiumDetails?.animate(inputBlocked()||replay?0:dt,qualityLevel===0);
  if(rain.visible){for(let i=0;i<96;i++){rainPositions[i*3+1]=1+(rainBase[i*3+1]+20000-gameTime*.008%20)%20;rainPositions[i*3+2]=camera.position.z-15-(i*13%65);}rainGeo.attributes.position.needsUpdate=true;}
  if(qualityMode==='auto'&&!document.hidden&&!inputBlocked()&&['live','thrown','run'].includes(playState)&&frameMs<250){
    qualityFrames++;if(frameMs>27)slowFrames++;
    // Drop one step early on sustained stalls, then allow time to settle.
    const windowSize=qualityLevel===2?60:150;
    if(qualityFrames>=windowSize){
      if(slowFrames>windowSize*.45&&qualityLevel>0){qualityLevel--;setQuality();}
      qualityFrames=0;slowFrames=0;
    }
  }
}
function applyFieldTheme(){
  const uniform=F.opponent(activeRound()),v=venues[uniform.venue%venues.length],weather=matchWeather(),w=uniform.venue===2?{...weather,sky:0x121f39,sun:0xd9e8ff,power:1.7,ambient:1.55}:weather;
  stadiumDetails?.theme(activeRound());updateEndzoneIdentity({...uniform,name:opponentForRound(activeRound()).name});
  turf.material.color.set(v.turf);turf.material.roughness=w.name==='Light Rain'?.7:.95;endzone.material.color.set(uniform.primary);
  fieldGraphics?.theme({primary:uniform.primary,secondary:uniform.secondary,name:opponentForRound(activeRound()).name,turfColor:v.turf,wet:w.name==='Light Rain'});
  skyDome?.theme(uniform.venue===2?"Night":w.name);
  scene.background.set(w.sky);scene.fog.color.set(w.sky);scene.fog.far=w.fog;sun.color.set(w.sun);sun.intensity=w.power;ambient.intensity=w.ambient;
  sun.position.set(w.name==='Sunset'?-55:-35,w.name==='Sunset'?22:55,25);
  seats.color.set(uniform.primary);banners.material.color.set(uniform.secondary);skyline.scale.y=1+((activeRound()-1)%3)*.22;
  rain.visible=w.name==='Light Rain'&&qualityLevel>0;$('defensePanel').title=`${['Small Outdoor Field','Grand Bowl','Night Stadium','Urban Grounds','Classic Field','Modern Arena'][uniform.venue]} · ${uniform.venue===2&&['Day','Sunset','Night'].includes(w.name)?'Under the lights':w.name}`;
}
const reducedMotion=globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
let replayObjects=null,lastReplay=null,replayAngle=pocket&&!reducedMotion?'film':'qb';
const replayAngles=['qb','sideline','overhead'];
if(pocket)replayAngles.push('film');
setQuality();

function scenePose(reuse=null){
  if(!replayObjects){replayObjects=[];for(const a of [...receivers,...defenders,...fieldPersonnel])a.mesh.traverse(o=>replayObjects.push(o));ball.traverse(o=>replayObjects.push(o));}
  const objects=replayObjects,pose=reuse&&reuse.objects===objects?reuse:{objects,transforms:new Float32Array(objects.length*8),ball:new THREE.Vector3()};
  for(let i=0;i<objects.length;i++){const o=objects[i],j=i*8,a=pose.transforms;
    a[j]=o.position.x;a[j+1]=o.position.y;a[j+2]=o.position.z;a[j+3]=o.quaternion.x;a[j+4]=o.quaternion.y;a[j+5]=o.quaternion.z;a[j+6]=o.quaternion.w;a[j+7]=o.visible?1:0;
  }
  pose.delivery=delivery;
  pose.release=releaseAt==null?null:releaseAt/1000;
  pose.ball.copy(ball.position);pose.qbZ=worldZForYards(snapSpotYards)+(modeConfig?10:14);pose.time=gameTime/1000;pose.phase=playState;
  if(!pose.focus)pose.focus=new THREE.Vector3();pose.focus.copy(ballCarrier?ballCarrier.mesh.position:ball.position);if(ballCarrier)pose.focus.y+=1.1;else if(playState==='live'||playState==='countdown'){pose.focus.copy(camera.position);pose.focus.z-=12;pose.focus.y=1.1;}return pose;
}

function captureReplay(force=false,dt=0){
  if(!replayRecording||replay)return;
  replaySample+=dt;if(!force&&replaySample<replayInterval)return;replaySample=0;
  const last=replayFrames[replayFrames.length-1];
  if(last&&last.time===gameTime/1000){scenePose(last);return;}
  if(replayFrames.length>=360){
    const kept=[];replayFrames.forEach((frame,i)=>{if(i%2===0||i===replayFrames.length-1)kept.push(frame);else replayPool.push(frame);});
    replayFrames=kept;replayInterval*=2;
  }
  replayFrames.push(scenePose(replayPool.pop()));
}

function markCatch(r){
  r.bestRunZ=r.mesh.position.z;r.screenCatchAt=gameTime;
  const gain=yardsForWorldZ(ball.position.z)-snapSpotYards;
  replayEligible=replayEligible||r.placement?.kind==='CONTACT CATCH'||r.placement?.kind==='HIGH POINT'||gain>=10||ball.position.z<=GOAL_LINE_Z;captureReplay(true);
}
function scheduleResult(fn,delay){
  captureReplay(true);replayRecording=false;archiveReplay(replayFrames);checkpoint();
  if(replayEligible&&replayFrames.length>=2){
    const frames=replayFrames;replayFrames=[];replayEligible=false;
    transition={at:gameTime+Math.min(delay,800),fn:()=>startReplay(frames,fn)};
  }else transition={at:gameTime+delay,fn};
}
// Keep one detached, independently owned replay so setupPlay can dispose old actors.
function clearLastReplay(){
  if(!lastReplay)return;
  scene.remove(lastReplay.group);for(const mesh of lastReplay.group.children)R?.release(mesh);
  const boneTextures=new Set();lastReplay.group.traverse(o=>{if(o.skeleton?.boneTexture)boneTextures.add(o.skeleton.boneTexture);});for(const texture of boneTextures)texture.dispose();
  for(const g of lastReplay.geometries)g.dispose();
  for(const m of lastReplay.materials)m.dispose();
  lastReplay=null;
}
function archiveReplay(frames){
  if(frames.length<2)return;
  clearLastReplay();
  const group=new THREE.Group(),mapping=new Map(),geometries=new Map(),materials=new Map();
  const cloneMaterial=m=>{if(!materials.has(m))materials.set(m,m.clone());return materials.get(m)};
  for(const root of [...receivers.map(a=>a.mesh),...defenders.map(a=>a.mesh),...fieldPersonnel.map(a=>a.mesh),ball]){
    // Three serializes userData recursively on clone. Keep decal ownership,
    // but skip the live controller and redundant references to every limb.
    let copy;
    const metadata=root.userData,source=[],clones=[];
    try{
      root.userData={decals:metadata.decals};
      copy=globalThis.QBGraphics?.cloneForReplay?.(root)||root.clone(true);
    }finally{root.userData=metadata;}
    root.traverse(o=>source.push(o));copy.traverse(o=>clones.push(o));
    source.forEach((o,i)=>{const c=clones[i];mapping.set(o,c);if(o.geometry){if(!geometries.has(o.geometry))geometries.set(o.geometry,o.geometry.clone());c.geometry=geometries.get(o.geometry);}if(o.material)c.material=Array.isArray(o.material)?o.material.map(cloneMaterial):cloneMaterial(o.material);});
    R?.retain(copy);group.add(copy);
  }
  const objects=frames[0].objects.map(o=>mapping.get(o));
  const copies=frames.map(f=>({...f,objects,transforms:f.transforms.slice(),ball:f.ball.clone(),focus:f.focus.clone()}));
  group.visible=false;scene.add(group);lastReplay={group,frames:copies,geometries:[...geometries.values()],materials:[...materials.values()]};
}
function canWatchReplay(){return !!lastReplay&&!replay&&!transition&&!cloudBusy&&!saveOpen&&['call','dead','manager'].includes(playState);}
function watchLastReplay(){
  if(!canWatchReplay())return;
  const previous={menu:menuOpen,start:$('startLayer').style.display,manager:$('managerLayer').style.display,routes:routeVisuals.visible,los:losLine.visible,gain:gainLine.visible,focus:document.activeElement};
  menuOpen=false;$('startLayer').style.display='none';$('managerLayer').style.display='none';
  startReplay(lastReplay.frames,()=>{lastReplay.group.visible=false;menuOpen=previous.menu;$('startLayer').style.display=previous.start;$('managerLayer').style.display=previous.manager;routeVisuals.visible=previous.routes;losLine.visible=previous.los;gainLine.visible=previous.gain;previous.focus?.focus?.();});
  for(const a of [...receivers,...defenders,...fieldPersonnel])a.mesh.visible=false;
  ball.visible=false;routeVisuals.visible=false;losLine.visible=false;gainLine.visible=false;lastReplay.group.visible=true;
  updateReplay(0);
}
function replayCameraLabel(){return {film:'FILM ROOM',qb:'QB VIEW',sideline:'SIDELINE',overhead:'ANGLED OVERHEAD'}[replay.angle];}
function cycleReplayCamera(direction){
  if(!replay)return;
  replayAngle=replayAngles[(replayAngles.indexOf(replay.angle)+direction+replayAngles.length)%replayAngles.length];replay.angle=replayAngle;
  $('replayBar').querySelector('span').textContent=`REPLAY · ${replayCameraLabel()} · Arrow keys change view`;updateReplay(0);
}
function startReplay(frames,after){
  if(replay||frames.length<2)return;
  const release=frames.find(f=>f.release!=null)?.release??Infinity;
  const catchTime=frames.find(f=>['run','sidelinecatch','divecatch','tackle'].includes(f.phase))?.time??Infinity;
  cancelInput();replay={frames,after,release,catchTime,time:0,saved:scenePose(),cameraP:camera.position.clone(),cameraQ:camera.quaternion.clone(),angle:replayAngle,index:0};$('replayBar').hidden=false;$('replayBar').querySelector('span').textContent=`REPLAY · ${replayCameraLabel()} · Arrow keys change view`;
}
const replayQuaternion=new THREE.Quaternion();
function putPose(a,b,t){
  for(let i=0;i<a.objects.length;i++){const o=a.objects[i],j=i*8,f=a.transforms,g=b.transforms;
    o.position.set(f[j]+(g[j]-f[j])*t,f[j+1]+(g[j+1]-f[j+1])*t,f[j+2]+(g[j+2]-f[j+2])*t);
    o.quaternion.set(f[j+3],f[j+4],f[j+5],f[j+6]);replayQuaternion.set(g[j+3],g[j+4],g[j+5],g[j+6]);o.quaternion.slerp(replayQuaternion,t);o.visible=!!(t<.5?f[j+7]:g[j+7]);
  }
}

function updateReplay(dt){
  const r=replay;
  const stamp=r.frames[0].time+r.time;
  const slow=r.angle==='film'&&!reducedMotion&&(Math.abs(stamp-r.catchTime)<.23||Math.abs(stamp-r.release)<.17);
  r.time+=dt*(slow?.36:.72);
  const time=r.frames[0].time+r.time,last=r.frames[r.frames.length-1];
  while(r.index<r.frames.length-2&&r.frames[r.index+1].time<=time)r.index++;
  const a=r.frames[r.index],b=r.frames[Math.min(r.index+1,r.frames.length-1)];
  const t=THREE.MathUtils.clamp((time-a.time)/Math.max(.0001,b.time-a.time),0,1);putPose(a,b,t);
  const target=a.focus.clone().lerp(b.focus,t);
  const desired=new THREE.Vector3(0,QB_EYE_HEIGHT,r.frames[0].qbZ??worldZForYards(snapSpotYards)+14);
  if(r.angle==='sideline')desired.set(32,8,target.z+6);
  if(r.angle==='overhead')desired.set(target.x*.35,32,target.z+18);
  camera.position.copy(desired);camera.lookAt(target);
  if(r.angle==='film')pocket.frameFilm(camera,r.frames,time,r.release,r.catchTime,target);
  if(time>=last.time+.3)finishReplay();
}

function finishReplay(){
  if(!replay)return;const r=replay;putPose(r.saved,r.saved,0);camera.position.copy(r.cameraP);camera.quaternion.copy(r.cameraQ);replay=null;$('replayBar').hidden=true;r.after();
}
$('skipReplay').onclick=finishReplay;
$('replayPreviousCamera').onclick=()=>cycleReplayCamera(-1);
$('replayNextCamera').onclick=()=>cycleReplayCamera(1);
for(const id of ['watchReplayBtn','watchReplayMenu','watchReplayTeam'])$(id).onclick=watchLastReplay;
if(globalThis.QBFranchiseUI){
  studio=QBFranchiseUI.create({franchise:()=>franchise,round:activeRound,slot:()=>activeSlot,opponent:opponentForRound,defense:V.identity,overall:playerOverall,style:V.playstyle,save:saveFranchise,pauseInput:cancelInput,
    canCustomize:()=>!replay&&!transition&&(!receivers.length||['call','manager','dead'].includes(playState)),
    refreshUniform:()=>{if(receivers.length&&playState==='call')setupPlay(false);if($('managerLayer').style.display==='flex')renderManager();},
    plays:()=>plays,categories:()=>V.categories,category:V.category,paths:diagramPaths,situation:()=>({down,toGo:lineToGainYards-ballSpotYards,spot:ballSpotYards}),selected:()=>previewPlayIndex??selectedPlay,previewPlay:i=>previewPlayIndex=i,
    canChoosePlay:()=>!replay&&!transition&&(!receivers.length||playState==='call'),choosePlay:i=>{if(receivers.length&&playState!=='call')return;if(receivers.length)callPlay(i);else{selectedPlay=i;playCategory=V.category(plays[i]);setupPlay(false);}previewPlayIndex=null;}});
  for(const id of ['uniformBtn','teamUniformBtn'])$(id).onclick=()=>studio.uniform();
  for(const id of ['recordsBtn','teamRecordsBtn'])$(id).onclick=()=>studio.records();
  $('menuPlaybookBtn').onclick=()=>{previewPlayIndex=selectedPlay;studio.playbook();};
  for(const [id,target] of [['trainingBtn','rosterGrid'],['recruitBtn','marketGrid'],['opponentsBtn','matchupPreview']])$(id).onclick=()=>{if(receivers.length&&!['call','manager'].includes(playState))return;openManager();$(target).scrollIntoView({block:'start'});};
  updatePlayButtons();
}
if(globalThis.QBFootballExperience)footballExperience=QBFootballExperience.create({THREE,
  state:()=>({franchise,receivers,defenders,camera,ball,ballVel,ballLive,playState,down,throwBobbles,pendingCatch}),
  jumpVelocity:a=>a.profile?P.traits(a.profile).jumpVelocity:a.jumpVelocity,
  skill:currentSkill,personality:()=>V.identity(activeRound()),seesBall:defenderSeesBall});
function canManageDevelopment(){return !transition&&!replay&&(!receivers.length||managerLocked||playState==='call'&&down===1&&(modeRuntime?.active||ballSpotYards===0));}
if(globalThis.QBModeRuntime){
  modeRuntime=QBModeRuntime.create({THREE,state:()=>({franchise,receivers,defenders,camera,ball,ballVel,ballLive,playState,snapSpotYards}),save:saveFranchise,
    begin:()=>{cancelInput();menuOpen=false;saveOpen=false;transition=null;ballLive=false;$('startLayer').style.display='none';$('managerLayer').style.display='none';modeUI?.close();},
    applySetup:()=>setupPlay(true),stop:()=>{pendingCatch=null;ballLive=false;ball.visible=false;ballCarrier=null;tackler=null;playState='dead';charging=false;arcLine.visible=false;landRing.visible=false;captureReplay(true);replayRecording=false;},
    exit:()=>{cancelInput();transition=null;$('modeHud').hidden=true;$('roleControls').hidden=true;academyTarget.visible=false;restoreCheckpoint();setupPlay(true);showMainMenu();},result:r=>{modeUI?.showResult(r);},schedule:scheduleResult,
    routePoint:r=>routePosition(r.path,r.distance),worldZ:worldZForYards,throwBall:()=>{chargeStart=gameTime-750;throwBall();},jump:(a,dt)=>updateJump(a,dt,wantsHighPoint(a)),animate:animatePlayerContact,
    snapshot:a=>footballExperience.snapshot(a),peekLaunch:()=>idealLaunchVelocity(throwStats(currentHeld()).power),drawTarget:point=>{academyTarget.visible=!!point;if(point)academyTarget.position.set(point.x,point.y,point.z);},
    jumpVelocity:a=>P.traits(a.profile).jumpVelocity,juke:a=>tryJuke(a,true),blocked:inputBlocked,
    hud:c=>{modeUI?.updateHUD();$('modeHud').hidden=false;$('tournamentLine').textContent=c.name;$('score').textContent=c.score.player+'–'+c.score.opponent;}});
  const start=(id,options)=>{const g=globalThis.QBGraphics;if(g?.status==='loading'){g.ready.then(()=>modeRuntime.start(id,options));return;}modeRuntime.start(id,options);};
  modeUI=globalThis.QBModesUI?.create({profile:()=>modeRuntime.profile,start,continue:()=>modeRuntime.next(),event:e=>modeRuntime.dispatch(e),exit:()=>modeRuntime.exit(),pauseInput:cancelInput,hudMount:$('modeHud')});
  $('modesBtn').onclick=()=>modeUI?.open();$('fieldModesBtn').onclick=()=>{if(['call','dead'].includes(playState))modeUI?.open();else showMainMenu();};
}
if(globalThis.QBDevelopmentUI){
  developmentUI=QBDevelopmentUI.create({franchise:()=>franchise,save:saveFranchise,pauseInput:cancelInput,canManage:canManageDevelopment,
    onRosterChange:()=>{if(receivers.length&&playState==='call')setupPlay(false);renderManager();},
    onAcademy:(id,playerId)=>modeRuntime?.start('academy_'+id,{playerId}),onPreview:(host,players)=>globalThis.QBGraphics?.preview?.(host,players)});
  $('recruitBtn').onclick=()=>developmentUI.open('market');$('trainingBtn').onclick=()=>developmentUI.open('training');$('developmentBtn').onclick=()=>developmentUI.open('roster');
}
addEventListener('beforeunload',saveFranchise);saveFranchise();
})();
