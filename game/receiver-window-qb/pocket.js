/* QB throwing rig, first-person arms and replay framing. No physics or possession decisions. */
(function(root){
'use strict';
const T=root.THREE;
const vec=(x,y,z)=>new T.Vector3(x,y,z);
function ease(x){
  x=Math.max(0,Math.min(1,x));
  return x*x*(3-2*x);
}
function delivery(held,relative,pump=0){
  const load=ease(held/.33),drive=ease((relative+.16)/.16);
  return {
    load: Math.max(load,pump)*(1-drive),
    drive: Math.max(drive,pump*.56),
    finish: ease(relative/.29),
    recover: ease((relative-.32)/.46)
  };
}
function releasePoint(camera){
  return camera.position.clone().addScaledVector(camera.getWorldDirection(vec()),1.05);
}
// Use the same geometry as the playable football. Each per-snap prop owns its copies.
function copyBall(spin){
  const copy=spin.clone();
  copy.traverse(o=>{
    if(!o.isMesh)return;
    o.geometry=o.geometry.clone();o.material=o.material.clone();
    o.castShadow=false;
  });
  return copy;
}
function createQuarterback(mesh,spin,bendJoint,poseBone){
  const u=mesh.userData,rig=u.visualRig,heldBall=copyBall(spin);
  rig.add(heldBall);
  const parts=[];
  mesh.traverse(o=>{o.layers.set(1);parts.push(o);});
  // Isolate the shoulders so the hips can lead the throw and the cleats stay planted.
  const chest=new T.Group();
  chest.position.set(0,1,0);rig.add(chest);parts.push(chest);
  const limbs=new Set([...u.arms,...u.forearms,...u.hands,...u.legs,...u.shins,...u.feet,heldBall,chest]);
  for(const o of [...rig.children]){
    if(limbs.has(o)||o.position.y<1)continue;
    o.position.y-=1;chest.add(o);
  }
  function pose({yaw,origin,held,relative,pump}){
    const {load,drive,finish,recover}=delivery(held,relative,pump);
    const through=drive*(1-recover),across=finish*(1-recover);
    mesh.rotation.y=yaw+Math.PI;
    // Keep the throwing shoulder on the same ray as the preview, even on a rollout.
    mesh.position.copy(vec(.25,0,-.60).applyQuaternion(mesh.quaternion)).add(origin);
    mesh.position.y=0;
    chest.rotation.set(.18*through+.15*across-.12*load,.55*load-.47*through-.25*across,.10*load-.11*through);
    chest.position.z=.09*through-.07*load;
    chest.position.y=1-.075*load-.05*across+T.MathUtils.clamp(origin.y/mesh.scale.y-2.1,-.19,.19)*through;
    if(u.headRig){
      u.headRig.rotation.y=-chest.rotation.y*.86;
      u.headRig.rotation.x=-chest.rotation.x*.65;
    }
    mesh.updateMatrixWorld(true);
    const release=rig.worldToLocal(origin.clone());
    const right=vec(-.13,1.47,.46).lerp(vec(-.69,1.95,-.26),load)
      .lerp(release,drive).lerp(vec(.23,1.12,.47),finish).lerp(vec(-.46,.94,.16),recover);
    const left=vec(.12,1.43,.49).lerp(vec(.48,1.52,.78),load)
      .lerp(vec(.56,1.16,.17),drive).lerp(vec(.42,1.08,-.16),finish).lerp(vec(.43,.95,.12),recover);
    for(let i=0;i<2;i++){
      const side=i?1:-1,hand=u.hands[i].position.copy(i?left:right);
      const shoulder=vec(.43*side,.48,.025).applyQuaternion(chest.quaternion).add(chest.position);
      const elbow=bendJoint(shoulder,hand,.44,.46,vec(side,-.95+(!i?1.4*load:0),-.66));
      poseBone(u.arms[i],shoulder,elbow);poseBone(u.forearms[i],elbow,hand);
      const hip=vec(.21*side,.94,0),ankle=vec(.235*side,.145,.21*side+(i?.15*(load+through):.18*across));
      const knee=bendJoint(hip,ankle,.45,.45,vec(.06*side,0,1));
      poseBone(u.legs[i],hip,knee);poseBone(u.shins[i],knee,ankle);
      u.feet[i].position.copy(ankle);u.feet[i].position.z+=.07;
      u.feet[i].rotation.set(Math.PI/2+(i?0:.38*through),side*(.23-.18*through),0);
    }
    heldBall.visible=relative<0;
    heldBall.position.copy(right).add(vec(.04,.07,.015).multiplyScalar(1-drive));
    heldBall.rotation.set(-.42-load*.56+drive*.42,.32*load,.14);
  }
  // Player input is instant. Rebuild just the final arm acceleration in the recorded
  // samples once release time is known, leaving aim, defenders and live clocks intact.
  function completeFilm(frames,time){
    const last=frames.at(-1);
    if(!last?.delivery)return;
    const indices=parts.map(o=>last.objects.indexOf(o)*8);
    for(let i=frames.length-1;i>=0;i--){
      const f=frames[i],relative=f.time-time;
      if(relative<-.16||!f.delivery)break;
      pose({...f.delivery,relative});
      parts.forEach((o,n)=>{
        const j=indices[n];
        if(j<0)return;
        o.position.toArray(f.transforms,j);o.quaternion.toArray(f.transforms,j+3);
        f.transforms[j+7]=+o.visible;
      });
    }
  }
  return {mesh,pose,completeFilm};
}
function createView(camera,spin){
  // The grip is built in football coordinates. Z runs along the seam and +Y
  // faces the passer, so the fingertips stay against the leather as he loads.
  const view=new T.Group(),grip=new T.Group(),football=copyBall(spin);
  camera.add(view);view.add(grip);grip.add(football);view.visible=false;
  const skin=new T.MeshStandardMaterial({color:0x985739,roughness:.79});
  const jersey=new T.MeshStandardMaterial({color:0x1758a9,roughness:.84});
  const tape=new T.MeshStandardMaterial({color:0xf2f3f4,roughness:.85});
  const piping=new T.MeshStandardMaterial({color:0x152235});
  const unitBall=new T.SphereGeometry(1,20,14);
  function piece(parent,geometry,material,pos){
    const mesh=new T.Mesh(geometry,material);mesh.position.copy(pos);parent.add(mesh);return mesh;
  }
  function pad(parent,material,position,x,y,z){
    const m=piece(parent,unitBall,material,position);m.scale.set(x,y,z);return m;
  }
// A broad metacarpal pad supports a staggered row of knuckles. The thumb
  // wraps under the far side, opposite the fingertips crossing the laces.
  const palm=pad(grip,skin,vec(.146,.132,.103),.079,.071,.158);
  palm.rotation.y=-.14;palm.rotation.z=.54;
  const heel=pad(grip,skin,vec(.135,.118,.215),.082,.074,.101);
  heel.rotation.z=.4;
  const thumb=piece(grip,new T.CapsuleGeometry(.034,.126,5,10),skin,vec(.128,-.067,.247));
  thumb.rotation.z=-.67;thumb.rotation.x=-.07;
  const laceTurn=.26;
  const nails=new T.MeshStandardMaterial({roughness:.58});
  const fingers=[];
  const digits=[
    // seam position, spread, arc, knuckle width, base angle
    [-.047,-.048,.89,.028,.85],
    [.018,-.018,1.01,.030,.93],
    [.078,.006,.93,.028,.94],
    [.134,.027,.75,.023,.90]
  ];
  for(const [z,spread,arc,radius,base] of digits){
    // Sweep an oval section over the three phalanges. Narrow the joints and
    // round off the fingertip rather than ending each digit in a cylinder.
    function center(t){
      const angle=base+t*arc,depth=z+spread*t;
      const r=.19*Math.sqrt(1-(depth/.3325)**2)+radius*(.7+.14*Math.cos(t*5.4));
      return vec(r*Math.cos(angle),r*Math.sin(angle),depth);
    }
    const joint=new T.Group();joint.position.copy(center(0));grip.add(joint);
    joint.name='Finger '+(fingers.length+1);
    const profile=[[-.13,.7],[0,1.07],[.16,.96],[.35,.89],[.42,.96],[.52,.84],
      [.67,.78],[.74,.83],[.81,.75],[.91,.72],[.97,.57],[1,.32],[1.013,0]];
    const geometry=new T.BufferGeometry(),points=[],indices=[],sides=12;
    profile.forEach(([t,thick],row)=>{
      const p=center(t).sub(joint.position),angle=base+t*arc;
      for(let k=0;k<sides;k++){
        const phi=k*Math.PI*2/sides,radial=radius*thick*Math.cos(phi);
        points.push(p.x+radial*Math.cos(angle),p.y+radial*Math.sin(angle),p.z+radius*thick*Math.sin(phi));
        if(!row)continue;
        const a=(row-1)*sides+k,b=(row-1)*sides+(k+1)%sides;
        indices.push(a,a+sides,b,b,a+sides,b+sides);
      }
    });
    geometry.setAttribute('position',new T.Float32BufferAttribute(points,3));
    geometry.setIndex(indices);geometry.computeVertexNormals();
    piece(joint,geometry,skin,vec());
    const ang=base+.882*arc;
    const tip=center(.882).sub(joint.position).addScaledVector(vec(Math.cos(ang),Math.sin(ang),0),radius*.69);
    const nail=pad(joint,nails,tip,radius*.65,.0025,radius*.46);
    nail.rotation.z=ang-Math.PI/2;
    fingers.push(joint);
  }
  // Fit the inner surface of each digit once, in the ball's local space.
  // Include the protruding stitches and the two painted end bands. The
  // geometry stays fixed relative to the football until it leaves the hand.
  const pt=vec(),inverse=new T.Matrix4();
  grip.updateMatrixWorld(true);
  grip.traverse(o=>{
    if(!o.isMesh||o.parent===football||o.parent?.parent===football)return;
    if(o.geometry===unitBall)o.geometry=unitBall.clone();
    const pos=o.geometry.attributes.position;
    inverse.copy(o.matrixWorld).invert();
    for(let i=0;i<pos.count;i++){
      pt.fromBufferAttribute(pos,i).applyMatrix4(o.matrixWorld);
      const z=Math.abs(pt.z),r=Math.hypot(pt.x,pt.y);
      if(z>=.3325||r<1e-6)continue;
      let surface=.19*Math.sqrt(1-(z/.3325)**2);
      if(z>.196&&z<.238)surface=Math.max(surface,.158);
      const laceX=Math.abs(pt.x*Math.cos(laceTurn)+pt.y*Math.sin(laceTurn));
      if(pt.y>0&&z<.14&&laceX<.055)surface=Math.max(surface,.206);
      const factor=Math.max(1,(surface+.002)/r);
      pt.x*=factor;pt.y*=factor;
      pt.applyMatrix4(inverse);pos.setXYZ(i,pt.x,pt.y,pt.z);
    }
    o.geometry.computeVertexNormals();
  });

  // One continuous tapered profile extends beyond the near edge even at
  // portrait aspect ratios. The wrist band and jersey move with the forearm.
  const arm=new T.Group();view.add(arm);
  function section(material,rows){
    return piece(arm,new T.LatheGeometry(rows.map(([y,r])=>new T.Vector2(r,y)),28),material,vec());
  }
  section(skin,[[-.06,.052],[0,.073],[.08,.075],[.17,.082],[.32,.105],[.45,.119],[.65,.123]]);
  section(tape,[[.025,.076],[.033,.082],[.111,.083],[.12,.08]]);
  section(piping,[[.091,.084],[.101,.084]]);
  section(jersey,[[.32,.109],[.34,.119],[.405,.126],[.48,.131],[.55,.128],[.68,.14],[4.5,.19]]);
  section(tape,[[.35,.122],[.374,.125]]);
  const axis=vec(0,1,0),basis=new T.Matrix4();
  function update(active,held,relative,pump,look){
    view.visible=active&&relative<.3;
    if(!view.visible)return;
    jersey.color.set(look.jerseyPrimary);skin.color.set(look.skinColor||'#915234');
    nails.color.copy(skin.color).lerp(new T.Color(0xf2c0a4),.19);
    const d=delivery(held,relative,pump),width=.66*Math.min(1.48,camera.aspect);
    const scale=Math.min(.57,width*.78);
    view.scale.setScalar(scale);
    const socket=vec(width*.58,-.456,-1.05).lerp(vec(width*.59,-.297,-1.06),d.load);
    socket.x+=.009*Math.sin(held*5)*d.load;
    const open=relative<0?0:ease(relative/.12);
    if(relative>=0)socket.set(.03,-.062,-1.05).lerp(vec(-width*.15,-1.01,-.83),d.finish);
    socket.x-=pump*width*.19;socket.y+=pump*.09;
    football.visible=relative<0;
    grip.position.copy(socket).divideScalar(scale);
    const along=vec(.76-.24*d.load-.79*open,-.66-.18*d.load,.28+.08*d.load).normalize();
    const lateral=vec(0,0,1).cross(along).normalize();
    const normal=along.clone().cross(lateral);
    grip.quaternion.setFromRotationMatrix(basis.makeBasis(lateral,normal,along));
    football.rotation.z=laceTurn;
    fingers.forEach((f,i)=>{f.rotation.z=-open*(1.13-i*.085);f.rotation.x=(i-1.5)*.21*open;});
    arm.position.copy(vec(.134,.119,.235)).applyQuaternion(grip.quaternion).add(grip.position);
    arm.quaternion.setFromUnitVectors(axis,vec(.47+.33*open,-1,.42).normalize());
  }
  return {update};
}

function frameFilm(camera,frames,time,release,catchTime,target){
  const origin=frames[0].delivery?.origin;
  if(!origin)return;
  const flight=time-release,close=time-catchTime;
  const pull=ease(flight/.55),zoom=1-ease((Math.abs(close)-.14)/.75);
  const aim=origin.clone();aim.y=1.96;
  const focus=aim.clone().lerp(target,ease(flight/.31));
  const width=Math.max(1,1/camera.aspect);
  const offset=vec(4.1,1.14,2.75).lerp(vec(5,3.2,8.7),pull).lerp(vec(5.3,1.05,2.9),zoom);
  if(focus.x>18)offset.x=Math.min(offset.x,Math.max(1,26-focus.x));
  camera.position.copy(focus).addScaledVector(offset,width);
  camera.lookAt(focus);
}
// Short filtered noise bursts. Nothing starts until the user enables field audio.
function createEffects(button){
  if(!button||!root.AudioContext){if(button)button.hidden=true;return null;}
  let audio,enabled=false,noise;
  function play(kind){
    if(!enabled||audio.state!=='running')return;
    const [pitch,duration,volume]={
      release:[1850,.17,.11],catch:[670,.115,.45],tip:[1240,.09,.24],pads:[155,.24,.73]
    }[kind];
    const now=audio.currentTime,source=audio.createBufferSource(),filter=audio.createBiquadFilter(),gain=audio.createGain();
    source.buffer=noise;filter.type='bandpass';filter.Q.value=.7;
    filter.frequency.setValueAtTime(pitch,now);filter.frequency.exponentialRampToValueAtTime(pitch*.47,now+duration);
    gain.gain.setValueAtTime(.0001,now);gain.gain.linearRampToValueAtTime(volume,now+.006);
    gain.gain.exponentialRampToValueAtTime(.0001,now+duration);
    source.connect(filter).connect(gain).connect(audio.destination);
    source.start(now);source.stop(now+duration);
  }
  button.onclick=async()=>{
    try{
      if(!audio){
        audio=new root.AudioContext();noise=audio.createBuffer(1,Math.ceil(audio.sampleRate*.26),audio.sampleRate);
        const data=noise.getChannelData(0);
        for(let i=0;i<data.length;i++)data[i]=Math.random()*2-1;
      }
      if(!enabled)await audio.resume();
      enabled=!enabled;button.textContent=enabled?'Sound on':'Sound off';
      button.setAttribute('aria-pressed',String(enabled));play('catch');
    }catch{enabled=false;button.textContent='Audio unavailable';button.disabled=true;}
  };
  return {play};
}
root.QBPocket={delivery,ease,releasePoint,createQuarterback,createView,frameFilm,createEffects};
})(globalThis);
