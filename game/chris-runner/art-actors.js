/* The authored GLBs keep their animation hierarchy; gameplay owns the outer rig. */
(function (global) {
  'use strict';
  const names = ['torso','head','leftArm','leftArmLower','leftArmEnd','rightArm','rightArmLower','rightArmEnd','leftLeg','leftLegLower','leftLegEnd','rightLeg','rightLegLower','rightLegEnd'];
  function actor(path, privateMaterials = true) {
    const model = global.RunnerGraphics.create(path, {ownMaterials: privateMaterials});
    const rig = new THREE.Group(); rig.add(model);
    rig.userData.runnerAsset = model.userData.runnerAsset;
    const parts = Object.fromEntries(names.map(name => [name, model.getObjectByName(name)]).filter(([,node]) => node));
    for (const name of ['leftLeg','rightLeg']) if (parts[name]) parts[name].userData.length ||= Math.abs(parts[name+'Lower']?.position.y || .82);
    return {rig, parts, model};
  }
  function materials(root, visit) {
    const seen = new Set(); root.traverse(node => {
      for (const material of (node.material ? Array.isArray(node.material) ? node.material : [node.material] : [])) {
        if (!seen.has(material)) { seen.add(material); visit(material); }
      }
    });
  }
  function character(profile, jerseyColor) {
    const custom = ['tyler','justin','severing'].includes(profile.id);
    const made = actor('characters/'+(custom?'dawit':profile.id)+'.glb');
    if(custom) styleNewRunner(made,profile);
    made.rig.scale.fromArray(profile.modelScale);
    made.rig.userData.characterKey = profile.id;
    // Keep each runner's signature palette; orange marks the second player.
    if (jerseyColor === 0xea580c) materials(made.model, m => { if (m.name === 'jersey') m.color.setHex(jerseyColor); });
    return made;
  }
  function enemy(role, variant, realm, equipped) {
    const made = actor('troops/'+role+'.glb');
    made.rig.userData.role = role;
    made.rig.scale.y = 1 + (variant % 3 - 1) * .025;
    materials(made.model, m => {
      if (m.name === 'skin') m.color.setHex([0xd5a280,0x774e3c,0x402921][variant % 3]);
      if (realm === 'neon' && m.name === 'trim' && m.emissive) {m.emissive.setHex(0x35d8cd);m.emissiveIntensity=.4;}
    });
    let handTorch = made.model.getObjectByName('handTorch');
    if (equipped && !handTorch && made.parts.rightArmLower) {
      handTorch = global.RunnerGraphics.create('props/held-torch.glb');
      handTorch.name='handTorch'; handTorch.position.y=-.7; handTorch.scale.setScalar(.65);
      made.parts.rightArmLower.add(handTorch);
    }
    return {...made, handTorch};
  }
  function canine(spirit = false) {
    const made = actor('troops/'+(spirit?'spirit-dog':'dog')+'.glb', spirit);
    const legs = [0,1,2,3].map(i=>made.model.getObjectByName('leg'+i));
    for (const leg of legs) leg.userData.runnerBaseY=leg.position.y;
    const body=made.model.getObjectByName('body'),head=made.model.getObjectByName('head'),tail=made.model.getObjectByName('tail');
    let eyeMaterial;materials(made.model,m=>{if(m.name==='eyeMaterial')eyeMaterial=m;});
    const trails=[];
    if (spirit) {
      const shellMaterial=new THREE.MeshBasicMaterial({color:0xbaffff,side:THREE.BackSide,fog:false,toneMapped:false,depthWrite:false});
      const originals=[];made.model.traverse(n=>{if(n.isMesh)originals.push(n);});
      for(const mesh of originals){const shell=new THREE.Mesh(mesh.geometry,shellMaterial);shell.scale.setScalar(1.055);shell.userData.spiritOutline=true;mesh.add(shell);}
      const trailMaterial=new THREE.MeshBasicMaterial({color:0xb8a4ff,transparent:true,opacity:.16,depthWrite:false,fog:false});
      const trailGeometry=new THREE.SphereGeometry(.38,6,4);
      for(let i=0;i<3;i++){const trail=new THREE.Mesh(trailGeometry,trailMaterial);trail.position.set(0,1,-2.1-i*.6);made.rig.add(trail);trails.push(trail);}
    }
    return {...made,legs,body,head,tail,eyeMaterial,trails};
  }
  function prop(path) { return global.RunnerGraphics.create('props/'+path+'.glb'); }
  function pickup(type) {
    const kind={green:'energy',blue:'shield',gold:'distance',red:'risk',black:'attack'}[type];
    const model=global.RunnerGraphics.create('pickups/'+kind+'.glb');
    // Pickups were authored with floor origins; center them around the old orb.
    const entry=global.RunnerGraphics.asset('pickups/'+kind+'.glb');
    model.position.y=-(entry.bounds.max[1]-entry.bounds.min[1])*.5;
    return model;
  }
  global.RunnerActorArt=Object.freeze({actor,character,enemy,canine,prop,pickup});
})(window);

function styleNewRunner({model,parts,rig},profile) {
  const id=profile.id;
  const colors={tyler:[0xe72d75,0xffee89],justin:[0xff883d,0x77eeff],severing:[0x101623,0x43ff9a]}[id];
  const palette={jersey:colors[0],trim:colors[1],skin:profile.skin,hair:id==='justin'?0x45251c:0x201a29};
  model.traverse(node=>{
    if(node.name==='headband') node.visible=false;
    const m=node.material;
    if(profile.bald && m?.name==='hair') node.visible=false;
    if(m && palette[m.name]!==undefined) m.color.setHex(palette[m.name]);
  });
  const {head,torso}=parts;
  const attach=(parent,geometry,color,x,y,z)=>{
    const mesh=new THREE.Mesh(geometry,new THREE.MeshStandardMaterial({color}));
    mesh.position.set(x,y,z);parent.add(mesh);return mesh;
  };
  if(id==='justin'){
    const curls=new THREE.InstancedMesh(new THREE.DodecahedronGeometry(.225),new THREE.MeshStandardMaterial({color:0x45251c}),18);
    for(let i=0;i<18;i++){
      const r=i<11?.49:.26;
      curls.setMatrixAt(i,new THREE.Matrix4().makeTranslation(Math.cos(i*2.3)*r,i<11?.41:.61,Math.sin(i*2.3)*r));
    }
    head.add(curls);
    for(const side of [-1,1]) attach(head,new THREE.TorusGeometry(.202,.038,5,16),0x16162c,side*.245,.025,.56);
    runnerBox(head,[.14,.06,.06],[0,.03,.57],0x16162c);
    runnerBox(torso,[1.16,1.35,.58],[0,.94,-.51],0x18305a);
    runnerBox(torso,[.92,.6,.2],[0,.8,-.87],0x18dbe6);
    const ride=parts.scooter=new THREE.Group();ride.visible=false;rig.add(ride);
    runnerBox(ride,[.68,.17,2.9],[0,.29,0],0x17faff,true);
    runnerBox(ride,[.12,2.6,.12],[0,1.6,1.22],0x132338);
    runnerBox(ride,[1.74,.15,.18],[0,2.85,1.22],0xff7431,true);
    for(const side of [-1,1]){
      attach(ride,new THREE.TorusGeometry(.24,.11,6,16),0x111527,0,.31,side*1.32).rotation.y=Math.PI/2;
      runnerBox(ride,[.05,.05,5],[side*.31,.27,-3],0x72fff9,true);
    }
  } else if(id==='tyler'){
    head.scale.x*=1.3;
    for(const sign of [-1,1]){
      const shape=new THREE.Shape();
      shape.moveTo(0,-.36);shape.bezierCurveTo(-1,.36,-.19,.55,0,.23);shape.bezierCurveTo(.19,.55,1,.36,0,-.36);
      attach(torso,new THREE.ShapeGeometry(shape),0xfff4d0,0,1.14,sign*.48).rotation.y=sign<0?Math.PI:0;
    }
  } else {
    // Keep the face close to its original size on the stockier rig.
    head.scale.multiply(new THREE.Vector3(.94,1,.95));
    head.getObjectByName('head_eye-white').visible=false;
    head.getObjectByName('head_dark').visible=false;
    const visor=attach(head,new THREE.CylinderGeometry(.57,.57,.26,24,1,true,-1.50,3),0x081622,0,.065,.015);
    visor.material.metalness=.45;
    visor.material.roughness=.24;
    const lens=attach(head,new THREE.CylinderGeometry(.58,.58,.092,24,1,true,-1.29,2.58),0x38ff9c,0,.085,.015);
    lens.material.emissive.setHex(0x1cff85);
    runnerBox(torso,[1.02,1.39,.14],[0,.99,-.53],0x08111a);
    for(let i=-1;i<=1;i++) runnerBox(torso,[.08,1.04-.42*Math.abs(i),.05],[i*.24,.99,-.61],0x43ff9a,true);
  }
}
