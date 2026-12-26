// These reads refine the existing playbook at a player's normal decision tick.
// They only choose destinations: movement, contact and reaction delays stay shared.
function aiCoordIQ(settings,defense=false){
  return THREE.MathUtils.clamp((defense?settings.defensiveIQ:settings.offensiveIQ??settings.spacingIQ) || 0,0,1);
}

function aiCoordRead(observer,player,settings,horizon=0){
  if(typeof aiReadPosition==="function"){
    const result=aiReadPosition(observer,player,settings).setY(0);
    if(horizon>0){
      const projection=aiReadPosition(observer,player,settings,horizon).setY(0).sub(result);
      const length=projection.length();
      result.addScaledVector(projection,length>1.15?1.15/length:1);
    }
    return result;
  }
  const result=player.group.position.clone().setY(0);
  const projection=player.velocity?.clone().setY(0);
  if(projection){
    const length=projection.length()*horizon;
    result.addScaledVector(projection,horizon*(length>1.15?1.15/length:1));
  }
  return result;
}

function aiCoordLookAhead(settings){
  return THREE.MathUtils.clamp(settings.lookAhead ?? .18,0,.4)*THREE.MathUtils.clamp(settings.courtVision ?? .7,0,1);
}

function aiCoordDistanceToLane(position,start,end){
  const dx=end.x-start.x,dz=end.z-start.z,lengthSq=dx*dx+dz*dz;
  const t=lengthSq>.001?THREE.MathUtils.clamp(((position.x-start.x)*dx+(position.z-start.z)*dz)/lengthSq,0,1):0;
  return Math.hypot(position.x-start.x-t*dx,position.z-start.z-t*dz);
}

function aiCoordLaneSpace(observer,start,end,settings){
  let clearance=8;
  for(const defender of getOpponents(observer)){
    const p=aiCoordRead(observer,defender,settings,aiCoordLookAhead(settings));
    clearance=Math.min(clearance,aiCoordDistanceToLane(p,start,end));
  }
  return clearance;
}

function aiCoordHasRimRole(player,plan){
  if(plan.style==="motion"&&plan.passerId&&plan.passCutUntil>teamAITime){
    const passer=typeof getPlayerById==="function"?getPlayerById(plan.passerId):null;
    if(passer&&!aiIsHuman(passer)) return player.id===plan.passerId;
  }
  const brain=player.aiBrain;
  if(brain&&(brain.role==="cut"||brain.role==="roll")&&brain.roleUntil>teamAITime) return true;
  return plan.actorId===player.id&&(plan.phase==="cut"||plan.phase==="roll");
}

function aiCoordCrossesDrive(start,end,handler){
  const from=handler.group.position,dx=HOOP_POS.x-from.x,dz=HOOP_POS.z-from.z;
  const length=Math.hypot(dx,dz);
  if(length<.1) return false;
  const a=dx*(start.z-from.z)-dz*(start.x-from.x);
  const b=dx*(end.z-from.z)-dz*(end.x-from.x);
  // A player already in the lane may leave it. An opposite-side cut must not
  // run across a teammate who has a direct, unguarded path to the basket.
  if(a*b>=0||Math.abs(a)/length<1.05) return false;
  const t=a/(a-b),x=start.x+(end.x-start.x)*t,z=start.z+(end.z-start.z)*t;
  const along=((x-from.x)*dx+(z-from.z)*dz)/(length*length);
  return along>.05&&along<.95;
}

function aiCoordCatchBodyClear(player,target,handler,settings){
  for(const defender of getOpponents(handler)){
    const body=(player.bodyRadius || .55)+(defender.bodyRadius || .55)+.06;
    if(flatDistance(defender.group.position,target)<body||
      flatDistance(aiCoordRead(handler,defender,settings,aiCoordLookAhead(settings)),target)<body) return false;
  }
  return true;
}

function aiCoordYieldClearDrive(char,brain,handler,settings,intended){
  const position=handler.group.position,toward=HOOP_POS.clone().sub(position).setY(0);
  const distance=toward.length(),velocity=handler.velocity.clone().setY(0),speed=velocity.length();
  if(distance<1.1||distance>10.5||speed<1.1||velocity.normalize().dot(toward.normalize())<.38||
    aiCoordLaneSpace(handler,position,HOOP_POS,settings)<=1.55) return false;
  const laneWidth=(handler.bodyRadius || .55)+(char.bodyRadius || .55)+.12;
  if(!aiCoordCrossesDrive(char.group.position,intended,handler)&&
    aiCoordDistanceToLane(intended,position,HOOP_POS)>=laneWidth) return false;
  const across=new THREE.Vector3(-toward.z,0,toward.x);
  const side=char.group.position.clone().sub(position).dot(across)<0?-1:1;
  let target=null;
  // Keep the authored cutter/roller, but let the unblocked ball handler go
  // first. A covered same-side catch is a reason to wait outside the lane.
  for(const [width,depth] of [[3.1,3.1],[4.3,4.4]]){
    const waypoint=HOOP_POS.clone().addScaledVector(toward,-depth).addScaledVector(across,side*width).setY(0);
    keepInCourt(waypoint);
    if(aiCoordCrossesDrive(char.group.position,waypoint,handler)||
      aiCoordDistanceToLane(waypoint,position,HOOP_POS)<laneWidth||
      !aiCoordCatchBodyClear(char,waypoint,handler,settings)) continue;
    const crowded=aiRoster().some(other=>other!==char&&other.teamId===char.teamId&&
      flatDistance(other.group.position,waypoint)<(char.bodyRadius || .55)+(other.bodyRadius || .55)+.25);
    if(!crowded){target=waypoint;break;}
  }
  brain.target.copy(target || char.group.position).setY(0);
  brain.sprint=!!target&&flatDistance(char.group.position,brain.target)>1.6;
  brain.roleUntil=Math.max(brain.roleUntil,teamAITime+.55);
  return true;
}

function aiCoordFindReceivingRead(handler,settings,plan){
  const support=aiRoster().filter(player=>player.teamId===handler.teamId&&player!==handler);
  const bots=support.filter(player=>!aiIsHuman(player));
  if(!bots.length) return null;
  const position=handler.group.position,handlerDistance=flatDistance(position,HOOP_POS);
  if(handlerDistance<2.5||handlerDistance>10.5) return null;
  const toward=HOOP_POS.clone().sub(position).setY(0).normalize();
  const velocity=handler.velocity.clone().setY(0),speed=velocity.length();
  const driving=speed>1.1&&velocity.normalize().dot(toward)>.38&&handlerDistance<7.3;
  const pressure=getOpponents(handler).filter(player=>flatDistance(aiCoordRead(handler,player,settings),position)<2.25).length;
  const rimActors=bots.filter(player=>aiCoordHasRimRole(player,plan));
  // A set screen must finish before its player becomes a receiver. Motion also
  // retains its one selected cutter rather than sending a second support inside.
  const setup=plan.style!=="balanced"&&(plan.phase==="setup"||plan.phase==="screen");
  if(setup) return null;
  const driveSupport=driving&&pressure>0;
  const clearDrive=driving&&aiCoordLaneSpace(handler,position,HOOP_POS,settings)>1.55;
  const candidates=rimActors.length?rimActors:bots.filter(player=>{
    const brain=player.aiBrain;
    const specialist=typeof aiPlayerTendencies==='function'&&aiPlayerTendencies(player).perimeter>.55;
    return brain&&brain.role!=="screen"&&brain.role!=="screen_setup"&&
      (!specialist||flatDistance(player.group.position,HOOP_POS)<4.2)&&
      (brain.moveCooldown<=0||plan.receivingRead?.selected?.playerId===player.id);
  });
  let best=null;
  for(const player of candidates){
    if(support.some(other=>other!==player&&(flatDistance(other.group.position,HOOP_POS)<2.85||aiCoordHasRimRole(other,plan)))) continue;
    for(const side of [-1,1]) for(const depth of [1.35,2.05]){
      // Stand beside the cylinder, not on the dribbler's route to the basket.
      const target=new THREE.Vector3(side*(depth<1.5?1.7:1.25),0,HOOP_POS.z+depth);
      const passingDistance=flatDistance(position,target);
      const travel=flatDistance(player.group.position,target);
      const laneWidth=Math.max(1.05,(handler.bodyRadius || .55)+(player.bodyRadius || .55)+.12);
      if(passingDistance<2||travel>8.5||aiCoordDistanceToLane(target,position,HOOP_POS)<laneWidth||
        clearDrive&&aiCoordCrossesDrive(player.group.position,target,handler)) continue;
      const clearance=aiCoordLaneSpace(handler,position,target,settings);
      const catchSpace=Math.min(8,...getOpponents(handler).map(defender=>flatDistance(aiCoordRead(handler,defender,settings,aiCoordLookAhead(settings)),target)));
      const finishRead=typeof aiReadShotAt==="function"?aiReadShotAt(player,handler,target,settings,aiCoordLookAhead(settings)):null;
      const seal=!!finishRead?.finishFavorable;
      // A useful seal may have a small defender nearby. The pass still needs a
      // real clear corridor and a catch point with room for both actual bodies.
      const actualClearance=Math.min(8,...getOpponents(handler).map(defender=>aiCoordDistanceToLane(defender.group.position,position,target)));
      if(clearance<1.0||actualClearance<.82||(!seal&&catchSpace<1.3)||
        !aiCoordCatchBodyClear(player,target,handler,settings)) continue;
      if(!rimActors.length&&!driveSupport&&!seal) continue;
      const weakSide=position.x*side<0?.24:0;
      const value=Math.min(clearance,2.6)*.42+Math.min(catchSpace,2.2)*.24-travel*.11+weakSide+
        (aiCoordHasRimRole(player,plan)?.4:0)+(finishRead?.quality ?? .6)*.7+
        (seal?.4+(finishRead.mismatchAdvantage || 0)*.55:0)+((player.profile?.layup || 1)-1)*.14;
      if(!best||value>best.value||value===best.value&&String(player.id)<String(best.playerId)) best={playerId:player.id,target,value,seal};
    }
  }
  return best;
}

function aiCoordinateOffBall(char,brain,handler,settings,plan){
  const iq=aiCoordIQ(settings);
  if(!handler||handler===char||handler.teamId!==char.teamId||aiIsHuman(char)||iq<.62||!plan) return false;
  if(brain.role==="screen"||brain.role==="screen_setup") return false;
  const action=plan.action||plan.style;
  if(["pick_pop","post_up","isolation","fast_break","drive_kick"].includes(action)&&
    ["pop","post","clear","break","outlet"].includes(brain.role)){
    if(brain.role==="post") return aiCoordYieldClearDrive(char,brain,handler,settings,brain.target);
    return false;
  }
  // Reserve one receiving pocket for the team for a short read interval. A
  // different update order cannot create two cutters on opposite sides.
  if(!plan.receivingRead||plan.receivingRead.handlerId!==handler.id||plan.receivingRead.until<=teamAITime){
    const selected=aiCoordFindReceivingRead(handler,settings,plan);
    plan.receivingRead={handlerId:handler.id,until:teamAITime+.32,selected};
  }
  const selected=plan.receivingRead.selected;
  if(aiCoordHasRimRole(char,plan)&&aiCoordYieldClearDrive(char,brain,handler,settings,
    selected?.playerId===char.id?selected.target:brain.target)) return true;
  if(selected?.playerId===char.id){
    const rimRole=aiCoordHasRimRole(char,plan);
    if(!rimRole){brain.role="dump_off";brain.moveCooldown=Math.max(brain.moveCooldown,.85);}
    brain.roleUntil=Math.max(brain.roleUntil,teamAITime+.55);
    brain.target.copy(selected.target);
    brain.sprint=flatDistance(char.group.position,brain.target)>1.6;
    keepInCourt(brain.target);
    return true;
  }
  if(aiCoordHasRimRole(char,plan)) return false;
  const rimDistance=flatDistance(handler.group.position,HOOP_POS);
  const nearDrive=flatDistance(brain.target,handler.group.position)<2.6||
    rimDistance<7&&aiCoordDistanceToLane(brain.target,handler.group.position,HOOP_POS)<1.7;
  const crowdingPocket=selected&&flatDistance(brain.target,selected.target)<3;
  if(!nearDrive&&!crowdingPocket) return false;
  const support=aiRoster().filter(player=>player.teamId===char.teamId&&player!==handler);
  const slot=Math.max(0,support.indexOf(char));
  const side=slot%2===0?-1:1;
  brain.target.set(side*5.8,0,HOOP_POS.z+(handler.group.position.x*side>0?7.0:4.6));
  brain.role="outlet";
  brain.sprint=false;
  keepInCourt(brain.target);
  return true;
}

function aiCoordDriveRead(observer,handler,settings){
  const position=aiCoordRead(observer,handler,settings,aiCoordLookAhead(settings));
  const toward=HOOP_POS.clone().sub(position).setY(0).normalize();
  const velocity=handler.velocity.clone().setY(0),speed=velocity.length();
  return {position,toward,speed,driving:speed>1.25&&velocity.normalize().dot(toward)>.4};
}

// Use the positions seen before and after a planted pick. The offense cannot
// inspect the defense's assignment table, coverage call or queued actions.
function aiReadScreenCoverage(handler,screener,plan,settings){
  const pick=plan.pick;
  if(!pick||!screener||pick.actorId!==screener.id||aiIsHuman(screener)||aiCoordIQ(settings)<.55) return null;
  const pos=handler.group.position,spot=screener.group.position;
  const step=pos.clone().sub(pick.origin);
  const away=(step.z*pick.toward.x-step.x*pick.toward.z)*plan.screenSide;
  if(away>1.4&&step.dot(pick.toward)>.45) return {kind:"reject",route:"pop"};

  const players=getOpponents(handler).map(player=>{
    const point=aiCoordRead(handler,player,settings,aiCoordLookAhead(settings));
    return {player,point,gap:flatDistance(point,pos),screenGap:flatDistance(point,spot)};
  });
  const guard=players.find(d=>d.player.id===pick.guardId);
  if(!guard) return null;
  const others=players.filter(d=>d!==guard).sort((a,b)=>a.gap-b.gap);
  const next=others[0];
  if(!next) return null;
  if(guard.gap<2.25&&next.gap<2.25) return {kind:"double",route:"short_roll"};
  if(next.gap<2.45&&guard.gap>next.gap+.55&&guard.screenGap<2.25&&guard.screenGap<guard.gap){
    const sizeEdge=aiPlayerIdentity(screener).screening-aiPlayerIdentity(guard.player).screening;
    return {kind:"switch",route:sizeEdge>.09?"seal":aiPlanAction(plan)==="pick_pop"?"pop":"roll",
      slower:aiPlayerIdentity(handler).speed>aiPlayerIdentity(next.player).speed+.08};
  }
  const drop=others.some(d=>d.gap>2.6&&flatDistance(d.point,HOOP_POS)<flatDistance(pos,HOOP_POS)-1.6&&
    aiCoordDistanceToLane(d.point,pos,HOOP_POS)<2.45);
  if(drop) return {kind:"drop",route:aiPlanAction(plan)==="pick_pop"?"pop":"short_roll"};
  return null;
}

// Keep the first counter long enough for teammates on different reaction
// ticks to agree. Only the third attacker can cut, and only into a free lane.
function aiSetScreenCounter(handler,plan,read,settings){
  const side=plan.screenSide;
  const wing=getTeammates(handler).find(p=>p.id!==plan.actorId&&!aiIsHuman(p));
  if(wing&&read.route==="pop"&&read.kind!=="reject"&&flatDistance(handler.group.position,HOOP_POS)>5){
    const pos=wing.group.position;
    const cut=new THREE.Vector3(pos.x<0?-1.5:1.5,0,HOOP_POS.z+1.85);
    const denied=getOpponents(handler).some(player=>{
      const d=aiCoordRead(handler,player,settings);
      const lane=aiReadSegment(d,handler.group.position,pos);
      return lane.t>.55&&lane.t<.98&&lane.distance<1.05&&flatDistance(d,pos)<2.4;
    });
    if(denied&&aiCoordLaneSpace(handler,pos,cut,settings)>1.1&&
      !aiCoordDriveRead(handler,handler,settings).driving){
      read.cut=cut;read.cutterId=wing.id;
    }
  }
  if(read.route==="short_roll"){
    // Step out of the trap to a visible passing angle near the foul line.
    // Judge both elbows once to prevent oscillating as the defenders move.
    const elbows=[side,-side].map(sign=>new THREE.Vector3(sign*2.25,0,HOOP_POS.z+4.1));
    const score=p=>Math.min(2,aiCoordLaneSpace(handler,handler.group.position,p,settings))+
      Math.min(2,aiCoordLaneSpace(handler,p,p,settings))*.45-flatDistance(plan.screenTarget,p)*.12;
    read.elbow=score(elbows[1])>score(elbows[0])?elbows[1]:elbows[0];
  }
  plan.pick.counter=read;
  plan.receivingRead=null;
  aiAdvancePlay(plan,read.route==="pop"?"pop":"roll");
}

function aiRunScreenCounter(char,brain,handler,plan,settings){
  const read=plan.pick?.counter;
  if(!read||!["roll","pop"].includes(plan.phase)) return false;
  // During flight the passer is still the plan's handler. Do not send them
  // to the same outlet as the third attacker while waiting for the catch.
  if(char===handler){
    brain.role="space";brain.target.copy(char.group.position);brain.sprint=false;
    return true;
  }
  const side=plan.screenSide;
  brain.roleUntil=teamAITime+.45;
  if(char.id===plan.actorId){
    if(read.route==="short_roll"){
      brain.role="short_roll";brain.target.copy(read.elbow);
    }else if(read.route==="pop"){
      brain.role="pop";brain.target.set(-side*4.7,0,HOOP_POS.z+6.35);
    }else{
      brain.role=read.route==="seal"?"post":"roll";
      brain.protect=brain.role==="post";
      brain.target.set(side*1.3,0,HOOP_POS.z+1.65);
      aiAdaptOffBallRoute(char,brain,handler,plan,settings);
    }
  }else if(read.cutterId===char.id&&plan.phaseAge<1.15){
    brain.role="cut";brain.target.copy(read.cut);
    aiAdaptOffBallRoute(char,brain,handler,plan,settings);
  }else{
    // Preserve an open corner. Lift behind the handler if the drive or a
    // teammate has already occupied that spot.
    brain.role="outlet";brain.target.set(side*6.25,0,HOOP_POS.z+3.85);
    if(getTeammates(char).some(p=>flatDistance(p.group.position,brain.target)<2.65))
      brain.target.z=HOOP_POS.z+7.1;
  }
  brain.sprint=flatDistance(char.group.position,brain.target)>2;
  aiCoordYieldClearDrive(char,brain,handler,settings,brain.target);
  keepInCourt(brain.target);
  return true;
}

function aiCoordinateDefense(char,brain,handler,settings){
  if(typeof aiUseTeamDefense==="function"&&aiUseTeamDefense(settings)) return aiTeamDefense(char,brain,handler,settings);
  const iq=aiCoordIQ(settings,true);
  if(!handler||handler.teamId===char.teamId||aiIsHuman(char)||iq<.62) return false;
  const assigned=aiAssignedOpponent(char);
  if(!assigned) return false;
  const trap=typeof aiDefensePlans!=="undefined"?aiDefensePlans[char.teamId]?.trap:null;
  if(trap||["help","double","rotate","intercept"].includes(brain.role)) return false;
  const read=aiCoordDriveRead(char,handler,settings);
  if(assigned===handler){
    const rimDistance=flatDistance(read.position,HOOP_POS);
    const charging=typeof shotCharging!=="undefined"&&shotCharging&&chargingPlayer===handler;
    const spacing=read.driving?Math.min(1.65,Math.max(.7,rimDistance*.24)):charging?.8:1.05;
    brain.target.copy(read.position).addScaledVector(read.toward,spacing);
    brain.role=read.driving?"contain":charging?"closeout":"guard";
    brain.sprint=flatDistance(char.group.position,brain.target)>2.6;
    keepInCourt(brain.target);
    return true;
  }
  const receiver=aiCoordRead(char,assigned,settings,aiCoordLookAhead(settings));
  const receiverRimDistance=flatDistance(receiver,HOOP_POS);
  const toReceiver=receiver.clone().sub(handler.group.position).setY(0).normalize();
  const aim=getForward(handler.angle).dot(toReceiver);
  const cutting=assigned.velocity.length()>1.15&&receiverRimDistance<4.1;
  if(receiverRimDistance<3.35||cutting){
    brain.target.copy(receiver).addScaledVector(HOOP_POS.clone().sub(receiver).setY(0).normalize(),.8);
    brain.role="tag";
  }else if(aim>.82&&receiverRimDistance<9.2){
    // Close the likely catch from the basket side; don't jump on an unseen pass.
    brain.target.copy(receiver).addScaledVector(HOOP_POS.clone().sub(receiver).setY(0).normalize(),.95);
    brain.role="deny";
  }else{
    // One nearby weak-side defender can show in a driving gap, without chasing
    // the ball or abandoning an existing rim receiver or high-value shooter.
    const defenders=aiRoster().filter(player=>player.teamId===char.teamId);
    const primary=defenders.find(player=>aiAssignedOpponent(player)===handler);
    // Use the primary's read for the shared helper choice. Independent small
    // perception errors must not let two defenders each elect themselves.
    const helpRead=primary?aiCoordDriveRead(primary,handler,settings):read;
    const rimDistance=flatDistance(helpRead.position,HOOP_POS);
    const beaten=primary&&flatDistance(primary.group.position,HOOP_POS)>rimDistance+.45;
    const gap=helpRead.position.clone().addScaledVector(helpRead.toward,1.9);
    const helpers=defenders.filter(player=>{
      const opponent=aiAssignedOpponent(player);
      return !aiIsHuman(player)&&opponent&&opponent!==handler&&flatDistance(opponent.group.position,HOOP_POS)>4.2&&
        (opponent.profile.shot || 1)<=1.12&&flatDistance(player.group.position,gap)<4.0;
    }).sort((a,b)=>flatDistance(a.group.position,gap)-flatDistance(b.group.position,gap)||String(a.id).localeCompare(String(b.id)));
    if(iq<.8||!helpRead.driving||!beaten||rimDistance>6.5||rimDistance<3.3||helpers[0]!==char) return false;
    const helpTarget=brain.target.clone().lerp(gap,.42);
    if(flatDistance(helpTarget,read.position)<1.85) return false;
    brain.target.copy(helpTarget);
    brain.role="gap_help";
  }
  brain.sprint=flatDistance(char.group.position,brain.target)>2.6;
  keepInCourt(brain.target);
  return true;
}
