let menuFrameTimer=0;

function onKeyDown(e){
  if(inputManager.onKeyDown(e)===false) return;
  if(inputManager.configurationMode||inputManager.suspended||inputManager.blockedKeys.has(e.code)) return;
  keys[e.code] = true;
  keys[e.key.toLowerCase()] = true;

  if(!e.repeat&&gameStarted&&!gamePaused&&!possessionFrozen&&teamSize>1&&e.code==="KeyB"){
    if(typeof aiRequestOffensiveAction==="function"){
      const caller=getHumanPlayer(e.altKey?"p2":"p1");
      if(caller&&getBallHandler()?.teamId===caller.teamId){
        if(aiRequestOffensiveAction(caller.teamId,e.shiftKey?"cut":"screen")){
          e.preventDefault?.();
          flash(e.shiftKey?"Cut to the basket":"Set a screen");
        }
      }
    }
  }

  if(e.key.toLowerCase() === "h" && gameStarted){
    toggleUI();
    return;
  }
  if(e.code === "F3"){
    debugDirections = !debugDirections;
    if(debugDirHelpers){
      debugDirHelpers.group.visible = debugDirections;
    }
    flash(debugDirections ? "Direction debug ON" : "Direction debug OFF");
    return;
  }
}

function onKeyUp(e){
  inputManager.onKeyUp(e);
  keys[e.code] = false;
  keys[e.key.toLowerCase()] = false;
}

function processUnifiedInputActions(char,state){
  if(!char || gameOver || gamePaused || possessionFrozen) return;
  const isOffense = possession === char.id && ballState === "dribble";
  if(state.pressed.switchPlayer){ switchControlledPlayer(char.controllerSlot); return; }
  if(state.pressed.pass && isOffense && tryDirectionalPass(char)) return;

  if(state.pressed.shoot && isOffense) handleActionButton(char);
  if(state.released.shoot && shotCharging && chargingPlayer === char) releaseShootOrFake(char);

  if(state.pressed.block && !isOffense){
    if(state.protect) raiseHands(char);
    else if(char.onGround) tryJumpBlock(char,state.sprint);
  }
  if(state.block && state.protect && !isOffense) char.handsUpTime = Math.max(char.handsUpTime,.12);

  const useSkill = screenSide=>{
    if(!char.unifiedTap) char.unifiedTap = {left:-99,right:-99};
    const now = performance.now()*.001;
    const double = now-char.unifiedTap[screenSide] < DOUBLE_TAP_WINDOW;
    char.unifiedTap[screenSide] = now;
    if(isOffense && double) startSideJump(char,screenSide);
    else handleHandAction(char,screenSide,`unified-${screenSide}`);
  };
  if(state.pressed.leftSkill) useSkill("left");
  if(state.pressed.rightSkill) useSkill("right");

  if(state.pressed.steal && !isOffense){
    if(char.swipeTime > .12){
      punishBadReach(char);
    }else{
      const exposedSide = ballSideValue < 0 ? "left" : "right";
      handleHandAction(char,exposedSide,"unified-steal");
    }
  }

  if(state.protect && !isOffense){
    const lateral = Math.abs(state.moveX)>.12 ? (state.moveX<0?"left":"right") : null;
    char.defensiveShadeSide = lateral;
    char.defensiveShadeTime = lateral ? Math.min(1.35,(char.defensiveShadeTime||0)+.05) : Math.max(0,(char.defensiveShadeTime||0)-.08);
  }else{
    char.defensiveShadeSide=null;
    char.defensiveShadeTime=0;
  }

  if(state.pressed.takeover && char.takeover>=100) activateTakeover(char);

  const flick = inputManager.consumeFlick(char.controllerSlot || char.id);
  if(flick && isOffense){
    if(flick.direction === "back") startBackJump(char);
    else if(flick.direction === "forward") startHesitation(char);
    else if(flick.double) startSideJump(char,flick.direction);
    else attemptCrossover(char,flick.direction);
  }
}

function queueHandAction(char,screenSide,inputKey){
  if(!char) return;
  if(possession === char.id && ballState === "dribble"){
    handleHandAction(char,screenSide,inputKey);
    return;
  }
  char.pendingStealTap = performance.now() * .001;
  char.pendingStealSide = getBestHandForScreenSide(char,screenSide);
  char.pendingStealScreenSide = screenSide;
  char.pendingStealCode = inputKey;
}

function finalizeHandActionOnRelease(char,inputCode){
  if(!char || !char.pendingStealTap || char.pendingStealCode !== inputCode) return;
  const held = performance.now() * .001 - char.pendingStealTap;
  if(held < DEFENSIVE_SHADE_HOLD){
    handleHandAction(char,char.pendingStealScreenSide,char.pendingStealCode);
  }
  clearPendingSteal(char,inputCode);
}

function clearPendingSteal(char,inputCode=null){
  if(!char) return;
  if(inputCode && char.pendingStealCode !== inputCode) return;
  char.pendingStealTap = null;
  char.pendingStealSide = null;
  char.pendingStealScreenSide = null;
  char.pendingStealCode = null;
}

function handleActionButton(char){
  if(gameOver || (char.moveState !== "normal" && char.moveState !== "backjump")) return;
  if(possession === char.id && ballState === "dribble" && !hasShotThisPossession){
    if(char.moveState === "backjump"){
      shotPower = Math.max(shotPower,0.56);
      shootBall(char,"fadeaway");
      return;
    }
    if(!shotCharging){
      // Keep the close finish the player started while their feet settle.
      // A stop during the hold must not silently turn a layup into a jumper.
      char.moveMeta.shotGatherIntent=null;
      const gatherType=chooseShotType(char);
      if(gatherType==='layup'||gatherType==='dunk') char.moveMeta.shotGatherIntent=gatherType;
      shotCharging = true;
      chargingPlayer = char;
      shotPower = .08;
      chargeDir = 1;
      char.moveMeta.chargeHeld = 0;
    }
  }else{
    if(char.onGround) tryJumpBlock(char, isSprinting(char));
    else raiseHands(char);
  }
}

function handleHandAction(char,screenSide,inputKey){
  if(gameOver||gamePaused||possessionFrozen) return;
  const handSide = getBestHandForScreenSide(char,screenSide);
  if(screenSide === "left") char.debugLeftInputTimer = .2;
  else char.debugRightInputTimer = .2;

  if(possession === char.id && ballState === "dribble"){
    attemptCrossover(char,screenSide);
  }else{
    const handler=getBallHandler();
    if(!handler||handler.teamId===char.teamId||char.reachRecovery>0||char.swipeTime>0) return;
    char.swipeConnected=false;
    char.swipeSide = handSide;
    char.swipeScreenSide = screenSide;
    char.swipeTime = .34;
    char.swipeReachScale = char.defensiveShadeSide ? 0.78 : 1;
    char.defensiveContainLabelTime = 0.3;
    char.defensiveShadeTime = 0;
    char.defensiveShadeSide = null;
  }
}

function processTapInputs(e){
  const key = e.key.toLowerCase();
  const code = e.code;
  const now = performance.now() * .001;
  if(key === "q"){
    if(now - tapMemory.p1.q < DOUBLE_TAP_WINDOW && playerHasBall(p1)) startSideJump(p1,"left");
    tapMemory.p1.q = now;
  }
  if(key === "e"){
    if(now - tapMemory.p1.e < DOUBLE_TAP_WINDOW && playerHasBall(p1)) startSideJump(p1,"right");
    tapMemory.p1.e = now;
  }
  if(key === "s"){
    if(now - tapMemory.p1.s < DOUBLE_TAP_WINDOW && playerHasBall(p1)) startBackJump(p1);
    tapMemory.p1.s = now;
  }
  if(twoPlayerMode){
    if(key === "u"){
      if(now - tapMemory.p2.u < DOUBLE_TAP_WINDOW && playerHasBall(p2)) startSideJump(p2,"left");
      tapMemory.p2.u = now;
    }
    if(key === "o"){
      if(now - tapMemory.p2.o < DOUBLE_TAP_WINDOW && playerHasBall(p2)) startSideJump(p2,"right");
      tapMemory.p2.o = now;
    }
    if(key === "k"){
      if(now - tapMemory.p2.k < DOUBLE_TAP_WINDOW && playerHasBall(p2)) startBackJump(p2);
      tapMemory.p2.k = now;
    }
    if(code === "Numpad4"){
      if(now - tapMemory.p2.numpad4 < DOUBLE_TAP_WINDOW && playerHasBall(p2)) startSideJump(p2,"left");
      tapMemory.p2.numpad4 = now;
    }
    if(code === "Numpad6"){
      if(now - tapMemory.p2.numpad6 < DOUBLE_TAP_WINDOW && playerHasBall(p2)) startSideJump(p2,"right");
      tapMemory.p2.numpad6 = now;
    }
  }
}

function attemptCrossover(char,screenSide){
  if(!playerHasBall(char)||char.moveState!=="normal") return;
  const handSide = getBestHandForScreenSide(char,screenSide);
  const desiredSide = handSide === "left" ? -1 : 1;
  if(crossover.active && crossover.player === char){
    const unsafe = crossover.progress < .72 || crossover.riskWindow > 0;
    if(unsafe){
      const chainPenalty = THREE.MathUtils.clamp((.74 - crossover.progress) * .35 + crossover.riskWindow*.4,0,.35);
      const speedPenalty = char.velocity.length() > 5 ? .14 : 0;
      char.anim.crossStumble = .22 + chainPenalty;
      char.stumbledTimer = Math.max(char.stumbledTimer,.12+speedPenalty);
      char.stamina = Math.max(0,char.stamina-.035);
      // A rushed chain exposes the ball for a timed steal instead of rolling a turnover.
    }

    crossover.from = ballSideValue;
    crossover.to = desiredSide;
    crossover.progress = 0;
    crossover.riskWindow = .28;
    crossover.cut=null;
    flash(`${char.id.toUpperCase()} risky crossover!`);
    return;
  }

  if(Math.sign(ballSideValue) === desiredSide && !crossover.active){
    flash("Ball already there.");
    return;
  }

  crossover.active = true;
  crossover.player = char;
  crossover.from = ballSideValue;
  crossover.to = desiredSide;
  crossover.progress = 0;
  crossover.riskWindow = .28;
  crossover.screenSide = screenSide;
  // Record the court direction before the handler turns. The change of hand
  // earns separation only if the feet attack that side during the transfer.
  crossover.cut=getBodyRightVector(char).multiplyScalar(desiredSide);
  char.stamina=Math.max(0,char.stamina-.024);
  flash(`${char.id.toUpperCase()} crossover!`);
}

function loseBallOnCrossover(char){
  crossover.active = false;
  crossover.progress = 1;
  crossover.riskWindow = 0;

  ballState = "loose";
  char.hasBall = false;
  clearShotCreationStates();

  const forward = getForward(char.angle);
  const right = new THREE.Vector3(forward.z,0,-forward.x);
  const looseDir = forward.clone()
    .multiplyScalar(1.6)
    .add(right.clone().multiplyScalar((Math.random()-.5)*2.0))
    .normalize();

  ballVelocity.copy(looseDir.multiplyScalar(3.5));
  ballVelocity.y = 1.05;

  flash("Lost the handle! Loose ball!");
}

function animate(){
  requestAnimationFrame(animate);
  const frameDelta = clock.getDelta();
  const dt = Math.min(frameDelta,.1);
  inputManager.tick();
  if(gameStarted){
    const pausePressed = inputManager.getState("p1").pressed.pause || (twoPlayerMode && inputManager.getState("p2").pressed.pause);
    if(pausePressed) togglePause();
    messageTimer -= dt;
    updateTouchPresentation();
    if(!gameOver && !gamePaused){
      processUnifiedInputActions(p1,inputManager.getState("p1"));
      if(twoPlayerMode) processUnifiedInputActions(p2,inputManager.getState("p2"));
      simulationAccumulator+=dt;
      while(simulationAccumulator>=SIMULATION_STEP){
        captureSimulationPrevious();
        simulateBasketball(SIMULATION_STEP);
        captureSimulationCurrent();
        simulationAccumulator-=SIMULATION_STEP;
      }
    }else simulationAccumulator=0;
    tutorialCoach.update(dt);
    adaptiveQuality.sample(frameDelta);
  }
  const interpolated=gameStarted&&!gamePaused&&!gameOver;
  if(interpolated) interpolateBasketball(simulationAccumulator/SIMULATION_STEP);
  updateDebugDirections(dt);
  updateShotMeterVisuals(dt);
  const frameDue=gameStarted||(menuFrameTimer-=dt)<=0;
  if(frameDue&&!gameStarted){
    menuFrameTimer=1/12;
    if(document.getElementById("quickPlayScreen").classList.contains("active")){
      refreshSneakerSelectorUI(); refreshJerseySelectorUI(); refreshCourtSelectorUI();
    }else if(document.getElementById("tournamentSetupScreen").classList.contains("active")) refreshTournamentSelectorUI();
  }
  updateCameras(dt);
  updateHUD();
  // The menu artwork is static; the covered 3D court and cosmetic previews do
  // not need a full-rate redraw. HTML controls retain normal browser response.
  if(frameDue) renderScene();
  if(interpolated) restoreSimulationTransforms();
}

function captureSimulationPrevious(){
  for(const player of matchPlayers){
    player.previousPosition.copy(player.group.position);
    player.previousAngle=player.group.rotation.y;
  }
  ballPreviousPosition.copy(ball.position);
}
function captureSimulationCurrent(){
  for(const player of matchPlayers){
    player.simulationPosition.copy(player.group.position);
    player.simulationAngle=player.group.rotation.y;
  }
  ballSimulationPosition.copy(ball.position);
}
function interpolateBasketball(alpha){
  for(const player of matchPlayers){
    player.group.position.lerpVectors(player.previousPosition,player.simulationPosition,alpha);
    player.group.rotation.y=lerpAngle(player.previousAngle,player.simulationAngle,alpha);
  }
  ball.position.lerpVectors(ballPreviousPosition,ballSimulationPosition,alpha);
}
function restoreSimulationTransforms(){
  for(const player of matchPlayers){
    player.group.position.copy(player.simulationPosition);
    player.group.rotation.y=player.simulationAngle;
  }
  ball.position.copy(ballSimulationPosition);
}
function simulateBasketball(dt){
  if(typeof readChallenge!=="undefined"&&readChallenge.active&&readChallenge.tick(dt)) return;
  simulationTime+=dt;
  if(typeof updateRiseRuntime==="function") updateRiseRuntime(dt);
  if(updateScoredPossession(dt)){
    updateHoopReaction(dt); updateParticles(dt); updateConfetti(dt);
    return;
  }
  updateCountdown(dt);
  if(possessionFrozen){ updateCountdownMovement(dt); return; }
  updateHumanControls(dt,false);
  updateTeamAI(dt);
  for(const player of matchPlayers){ updateJumpPhysics(player,dt); resolveHoopPlayerCollision(player); }
  resolveBodyCollisions(dt);
  updateCharacters(dt);
  updateBall(dt);
  updateLayup(dt);
  updateDunk(dt);
  updateHoopReaction(dt);
  loosePickupDelay=Math.max(0,loosePickupDelay-dt);
  ballCollisionCooldown=Math.max(0,ballCollisionCooldown-dt);
  backboardCollisionCooldown=Math.max(0,backboardCollisionCooldown-dt);
  checkSteals(); checkBlocksAndCatches(); checkFouls(dt);
  updateTakeover(dt); updateTeamPresentation(dt);
  updateCrowd(dt); updateShotTrail(dt); updateParticles(dt); updateConfetti(dt); updateCameraEffects(dt);
  ledBoardTimer-=dt;
  if(ledBoardTimer<=0){ ledBoardTimer=2.8; updateLEDBoards(`${teamSize}V${teamSize} · FIRST TO ${targetScore}`); }
  pulseArenaLights(.35+crowdWave*.5);
}

function updateCountdown(dt){
  if(gamePaused){ possessionFrozen=true; return; }
  if(countdownTimer <= 0){
    possessionFrozen = false;
    document.getElementById("countdown").style.display = "none";
    return;
  }

  possessionFrozen = true;
  countdownTimer -= dt;

  const cd = document.getElementById("countdown");
  cd.style.display = "flex";

  if(countdownTimer > 2) cd.textContent = "3";
  else if(countdownTimer > 1) cd.textContent = "2";
  else if(countdownTimer > 0) cd.textContent = "1";
  else{
    cd.textContent = "GO!";
    setTimeout(() => cd.style.display = "none",250);
    possessionFrozen = false;
  }
}

function updateHumanControls(dt,processActions=true){
  if(p1?.controllerSlot==="p1"){
    const p1State = inputManager.getState("p1");
    if(processActions) processUnifiedInputActions(p1,p1State);
    updatePlayerControl(p1, {
      state:p1State,
      left:"KeyA", right:"KeyD", forward:"KeyW", back:"KeyS", sprint:"ShiftLeft", handLeft:"KeyQ", handRight:"KeyE"
    }, dt);
  }

  if(twoPlayerMode&&p2?.controllerSlot==="p2"){
    const p2State = inputManager.getState("p2");
    if(processActions) processUnifiedInputActions(p2,p2State);
    updatePlayerControl(p2, {
      state:p2State,
      left:"KeyJ", right:"KeyL", forward:"KeyI", back:"KeyK", sprint:"ShiftRight", handLeft:["KeyU","Numpad4"], handRight:["KeyO","Numpad6"]
    }, dt);
  }

  if(shotCharging && chargingPlayer){
    chargingPlayer.moveMeta.chargeHeld = (chargingPlayer.moveMeta.chargeHeld || 0) + dt;
    const chargeShotType = chooseShotType(chargingPlayer);
    const chargeContest = calculateShotContest(chargingPlayer);
    const profile = getShotMeterProfile(chargeShotType,chargingPlayer,chargeContest);
    shotPower = THREE.MathUtils.clamp(.12 + chargingPlayer.moveMeta.chargeHeld * .82 * profile.meterFillSpeed, .12, 1);
  }
}

function updateCountdownMovement(dt){
  updateHumanControls(dt,false);
  updateTeamAI(dt,{countdown:true});
  resolveBodyCollisions(dt);
  updateCharacters(dt);
  const handler = getBallHandler();
  if(handler && ballState === "dribble"){
    for(const defender of getOpponents(handler)) enforceCountdownDefenderGap(defender,handler,COUNTDOWN_DEFENDER_MIN_DISTANCE);
  }
  updateBall(dt);
  updateTeamPresentation(dt);
}

function enforceCountdownDefenderGap(defender,ballHandler,minDistance){
  const push = defender.group.position.clone().sub(ballHandler.group.position);
  push.y = 0;
  if(push.lengthSq() < 0.0001){
    push.copy(defender.group.position).sub(HOOP_POS);
    push.y = 0;
  }
  if(push.lengthSq() < 0.0001) push.set(1,0,0);
  const dist = push.length();
  if(dist>minDistance+.001) return;
  push.normalize();
  if(dist<minDistance){
    defender.group.position.copy(ballHandler.group.position.clone().addScaledVector(push,minDistance));
    keepInCourt(defender.group.position);
  }
  // Keep tangential movement, but do not bank inward sprint momentum against
  // the ready boundary and carry it into an immediate steal when play begins.
  const inward=defender.velocity.dot(push);
  if(inward<0) defender.velocity.addScaledVector(push,-inward);
}

function updateShotMeterVisuals(dt){
  if(!shotMeter) return;
  if(!gameSettings.get("shotMeter") || !shotCharging || !chargingPlayer){
    shotMeter.group.visible = false;
    return;
  }
  const held = chargingPlayer.moveMeta.chargeHeld || 0;
  const shotType = chooseShotType(chargingPlayer);
  const contest = calculateShotContest(chargingPlayer);
  const timing = calculateShotTiming(held,shotType,chargingPlayer,contest);
  const profile = timing.profile;
  paintShotMeterProfile(profile);
  shotMeter.group.visible = true;
  shotMeter.group.position.copy(chargingPlayer.group.position.clone().add(new THREE.Vector3(0, 2.65 * chargingPlayer.profile.height, 0)));
  const cam = getActiveCameraForChar(chargingPlayer);
  shotMeter.group.lookAt(cam.position);
  shotMeter.fill.position.x = -0.6 + timing.pct * 1.2;
  shotMeter.greenRegion.position.x = -0.6 + ((profile.greenStart + profile.greenEnd)*.5) * 1.2;
  shotMeter.greenRegion.scale.x = Math.max(.001,(profile.greenEnd-profile.greenStart)*6);
  shotMeter.fill.material.color.setHex(timing.color);
  shotMeter.glow.position.x = shotMeter.fill.position.x;
  const inGreen = timing.grade === "Green Release";
  const alphaBase = 0.2 + Math.max(0,0.8-contest.value)*0.22;
  shotMeter.greenRegion.material.opacity = inGreen ? 0.5 + Math.sin(performance.now()*.02)*.2 : alphaBase;
  shotMeter.glow.material.opacity = inGreen ? .55 + Math.sin(performance.now()*.02)*.25 : 0;
  if(tutorialMode && canStartHookShot(chargingPlayer)){
    const el = document.getElementById("shotFeedback");
    if(el && el.style.display !== "block"){
      el.style.display = "block";
      el.textContent = "HOOK SHOT";
      setTimeout(()=>{ if(el.textContent === "HOOK SHOT") el.style.display = "none"; },220);
    }
  }
}

function isKeyDown(codeOrCodes){
  if(Array.isArray(codeOrCodes)) return codeOrCodes.some(code => !!keys[code]);
  return !!keys[codeOrCodes];
}

function activeFinishOwnsMovement(char){
  return typeof layupActive!=='undefined'&&layupActive&&typeof layupOwner!=='undefined'&&layupOwner===char.id||
    typeof dunkActive!=='undefined'&&dunkActive&&typeof dunkOwner!=='undefined'&&dunkOwner===char.id;
}

function isDefendingLiveBall(char){
  // Possession retains the shooter until a rebound is secured. A released or
  // loose ball has no defending team: everyone can turn and run to it.
  if(!["dribble","pass","layup","dunk"].includes(ballState)) return false;
  const handler=getBallHandler();
  return !!handler&&handler.teamId!==char.teamId;
}

// With the common exponential stop, remaining travel is speed / decay rate.
// The final half step leaves space to contest without running through the catch.
function closingDistance(char,tuning){
  return .45+char.velocity.length()/(7.2*char.movement.stopSpeed*tuning.deceleration);
}

function updateModernPlayerControl(char,input,dt){
  char.closeoutBrake=Math.max(0,(char.closeoutBrake||0)-dt);
  // Finish and block solvers own their captured approach until landing.
  // A second running motor would overshoot gathers or steer airborne blocks.
  if(activeFinishOwnsMovement(char)||typeof activeBlockJumpOwnsMovement==="function"&&activeBlockJumpOwnsMovement(char)) return;
  const profile = char.profile;
  const tuning = getGameplayTuning();
  if(char.stumbledTimer>0) char.stumbledTimer=Math.max(0,char.stumbledTimer-dt);
  char.pumpFakeCooldown=Math.max(0,char.pumpFakeCooldown-dt);
  char.sideHopCooldown=Math.max(0,char.sideHopCooldown-dt);
  if(char.moveMeta?.fadeawayArmed){
    char.moveMeta.fadeawayWindow=Math.max(0,(char.moveMeta.fadeawayWindow||0)-dt);
    if(char.moveMeta.fadeawayWindow<=0) char.moveMeta.fadeawayArmed=false;
  }
  if(char.moveState!=="normal"){
    updateMoveState(char,dt);
    return;
  }

  const countdownDribble=possessionFrozen&&countdownTimer>0&&ballState==="dribble";
  const isBallHandler=possession===char.id;
  if(countdownDribble&&isBallHandler){
    char.velocity.multiplyScalar(Math.max(0,1-dt*18));
    setAnimationState(char,"idle");
    return;
  }

  const amount=THREE.MathUtils.clamp(Math.hypot(input.moveX,input.moveY),0,1);
  // Court axes never change with a camera, a turn or a possession change.
  const desiredDirection=input.worldDirection?input.worldDirection.clone().setY(0):new THREE.Vector3(input.moveX,0,-input.moveY);
  if(desiredDirection.lengthSq()>.001) desiredDirection.normalize();

  const balancedSpeed=THREE.MathUtils.lerp(1,profile.speed,.76);
  const balancedSprint=THREE.MathUtils.lerp(1,profile.sprint,.76);
  const offense=isBallHandler&&ballState==="dribble";
  const handler=getBallHandler();
  const defending=isDefendingLiveBall(char);
  const defenderTarget=defending?handler:null;
  if(input.source==="ai"&&defending&&ballState==="dribble"&&char.onGround){
    const gap=flatDistance(char.group.position,handler.group.position);
    if(gap<3.6&&input.targetDistance<closingDistance(char,tuning)&&char.velocity.dot(desiredDirection)>2.8){
      input.sprint=false;
      input.protect=true;
    }
    if(char.closeoutBrake>0&&gap<2.65&&char.swipeTime<=0&&char.reachRecovery<=0&&
       isFacingTarget(char,handler.group.position,.6)) char.handsUpTime=Math.max(char.handsUpTime,.12);
  }
  const wantsSprint=input.sprint&&amount>.18&&char.sprint>SPRINT_MIN;
  const baseSpeed=4.3*balancedSpeed*tuning.lateralSpeed;
  const sprintSpeed=7.05*balancedSpeed*balancedSprint*tuning.sprintSpeed;
  const defensiveSpeed=4.05*balancedSpeed*tuning.lateralSpeed*(profile.ratings?(.7+(profile.ratings.lateralMovement??50)*.006):1);
  let targetSpeed=(defending?defensiveSpeed:baseSpeed)*amount;
  if(wantsSprint) targetSpeed=sprintSpeed*amount;
  if(input.protect) targetSpeed*=offense ? .72 : .82;
  if(char.stamina<.2) targetSpeed*=.82;
  if(char.stumbledTimer>0) targetSpeed*=.42;
  if(char.reachRecovery>0) targetSpeed*=.55;

  const facing=getForward(char.angle);
  const currentDirection=char.velocity.lengthSq()>.04?char.velocity.clone().normalize():facing;
  const reversal=amount>.1?currentDirection.dot(desiredDirection):-1;
  const speed=char.velocity.length();
  if(defending&&char.onGround&&ballState==="dribble"&&!countdownDribble){
    const toward=handler.group.position.clone().sub(char.group.position).setY(0);
    const gap=toward.length();
    const closing=char.velocity.dot(toward)/Math.max(.01,gap);
    if(!wantsSprint&&closing>3.35&&gap<1.45+closingDistance(char,tuning)&&
      char.closeoutBrake<=0&&char.reachRecovery<=0){
      char.closeoutBrake=.2;
      char.anim.cutPlant=1;
    }
    // No automated hand contest for a human. Holding sprint commits the
    // momentum, while releasing it before contact lets either side brake.
    if(char.closeoutBrake>0&&!wantsSprint&&closing>0&&reversal>.35){
      targetSpeed=Math.min(targetSpeed,Math.max(0,gap-1.05)*2.8);
    }
  }else char.closeoutBrake=0;
  char.plantTimer=Math.max(0,(char.plantTimer||0)-dt);
  if(amount>.35&&speed>3.2&&reversal<-.34&&char.plantTimer<=0){
    char.plantTimer=.16+(profile.width>1.08?.07:0);
    char.anim.cutPlant=Math.max(char.anim.cutPlant||0,.82);
    char.anim.cutDir=desiredDirection.x<0?-1:1;
  }
  if(char.plantTimer>0) targetSpeed*=tuning.reversePenalty;

  const targetVelocity=amount>.04?desiredDirection.clone().multiplyScalar(targetSpeed):new THREE.Vector3();
  const sizeAgility=THREE.MathUtils.clamp(1.12-(profile.width-1)*.55+(profile.handle-1)*.2,.7,1.35);
  const ratedAcceleration=profile.ratings?(.65+(profile.ratings.acceleration??50)*.007):1;
  const stopping=amount<=.04||(!wantsSprint&&char.closeoutBrake>0&&targetSpeed<speed&&reversal>.35);
  const response=stopping?7.2*char.movement.stopSpeed*tuning.deceleration:5.4*sizeAgility*tuning.acceleration*ratedAcceleration;
  const blend=1-Math.exp(-response*dt);
  char.velocity.lerp(targetVelocity,blend);
  if(char.plantTimer>0) char.velocity.multiplyScalar(1-dt*(profile.width>1.08?3.8:2.7));

  if(wantsSprint){
    char.sprint=Math.max(0,char.sprint-SPRINT_DRAIN*tuning.staminaDrain*dt);
    char.stamina=Math.max(0,char.stamina-(.29+(profile.width-1)*.09)*tuning.staminaDrain*dt*(profile.ratings?1.5-(profile.ratings.stamina??50)*.01:1));
  }else{
    char.sprint=Math.min(1,char.sprint+SPRINT_RECOVER*char.movement.recoverySpeed*dt);
    char.stamina=Math.min(1,char.stamina+(amount>.15?.11:.24)*dt*(profile.width>1.1?.78:1.05));
  }

  if(!defending&&amount>.08){
    const targetAngle=Math.atan2(desiredDirection.x,desiredDirection.z);
    char.angle=lerpAngle(char.angle,targetAngle,dt*(wantsSprint?9.2:11.5)*sizeAgility);
  }else if(defenderTarget){
    const track=ballState==="pass"?ball.position:defenderTarget.group.position;
    const toHandler=track.clone().sub(char.group.position).setY(0);
    if(toHandler.lengthSq()>.001){
      const targetAngle=Math.atan2(toHandler.x,toHandler.z);
      char.angle=lerpAngle(char.angle,targetAngle,dt*(input.protect?12:8.5));
    }
  }else if(amount>.08){
    char.angle=lerpAngle(char.angle,Math.atan2(desiredDirection.x,desiredDirection.z),dt*9);
  }

  char.inputX=input.moveX;
  char.inputZ=input.moveY;
  char.sprintMul=wantsSprint?1.35:1;
  const relativeForward=char.velocity.lengthSq()>.02?char.velocity.clone().normalize().dot(getForward(char.angle)):0;
  const animationState=!amount?"idle":(defending&&Math.abs(input.moveX)>.25&&!wantsSprint?"defense":relativeForward<-.28?"backpedal":wantsSprint?"sprint":"run");
  setAnimationState(char,animationState);

  char.group.position.addScaledVector(char.velocity,dt);
  if(countdownDribble&&!isBallHandler){
    const handler=getBallHandler();
    if(handler&&handler.teamId!==char.teamId) enforceCountdownDefenderGap(char,handler,COUNTDOWN_DEFENDER_MIN_DISTANCE);
  }
  keepInCourt(char.group.position);
  char.group.rotation.y=char.angle;
}

function updatePlayerControl(char,ctrl,dt){
  if(activeFinishOwnsMovement(char)||typeof activeBlockJumpOwnsMovement==="function"&&activeBlockJumpOwnsMovement(char)) return;
  const input=ctrl.state||(char.controllerSlot?inputManager.getState(char.controllerSlot):char.aiInput||createInputFrame());
  if(gameSettings.get("controlStyle")==="modern"||input.source!=="keyboard"){
    updateModernPlayerControl(char,input,dt);
    return;
  }
  const p = char.profile;
  if(char.stumbledTimer > 0){
    char.stumbledTimer -= dt;
  }
  char.pumpFakeCooldown = Math.max(0,char.pumpFakeCooldown - dt);
  char.sideHopCooldown = Math.max(0,char.sideHopCooldown - dt);
  if(char.moveMeta && char.moveMeta.fadeawayArmed){
    char.moveMeta.fadeawayWindow = Math.max(0,(char.moveMeta.fadeawayWindow || 0) - dt);
    if(char.moveMeta.fadeawayWindow <= 0){
      char.moveMeta.fadeawayArmed = false;
    }
  }

  const move = char.movement;
  const balancedSpeed = THREE.MathUtils.lerp(1.0,p.speed,0.75);
  const balancedSprint = THREE.MathUtils.lerp(1.0,p.sprint,0.75);
  const turnSpeed = move.turnSpeed * (balancedSpeed > 1 ? 1.08 : .98);
  const baseSpeed = 4.15 * balancedSpeed + move.acceleration*.32;
  const sprintSpeed = 6.95 * balancedSpeed * balancedSprint;
  const backSpeed = 2.1 * balancedSpeed + move.stopSpeed*.2;
  updateDefensiveShade(char,ctrl,dt);
  if(char.moveState !== "normal"){
    updateMoveState(char,dt);
    return;
  }

  const countdownDribble = possessionFrozen && countdownTimer > 0 && ballState === "dribble";
  const isBallHandler = possession === char.id;
  if(countdownDribble && isBallHandler){
    char.velocity.set(0,0,0);
    setAnimationState(char,"idle");
    char.group.rotation.y = char.angle;
    return;
  }

  if(isKeyDown(ctrl.left)) char.angle += turnSpeed * dt;
  if(isKeyDown(ctrl.right)) char.angle -= turnSpeed * dt;

  char.velocity.set(0,0,0);
  const forward = getForward(char.angle);

  const wantsSprint = isKeyDown(ctrl.sprint) && isKeyDown(ctrl.forward);
  if(wantsSprint && char.sprint > SPRINT_MIN){
    char.velocity.add(forward.clone().multiplyScalar(sprintSpeed));
    char.sprint = Math.max(0,char.sprint - SPRINT_DRAIN * dt);
    char.stamina = Math.max(0,char.stamina - (.32 + (1-char.profile.width)*.08)*dt);
  }else{
    if(isKeyDown(ctrl.forward)) char.velocity.add(forward.clone().multiplyScalar(baseSpeed));
    char.sprint = Math.min(1,char.sprint + SPRINT_RECOVER * dt);
    char.stamina = Math.min(1,char.stamina + (isKeyDown(ctrl.forward) ? .12 : .24)*dt*(char.profile.width>1.1?.8:1.05));
  }

  if(isKeyDown(ctrl.back)) char.velocity.add(forward.clone().multiplyScalar(-backSpeed));
  if(char.defensiveShadeSide && possession !== char.id && ballState === "dribble"){
    const screenVec = getScreenSideVectorForChar(char,char.defensiveShadeSide);
    const shadeSlide = screenVec.multiplyScalar((0.36 + char.movement.defensiveWidth*0.1) * dt);
    char.group.position.add(shadeSlide);
    const handler = getBallHandler();
    if(handler){
      const toBall = handler.group.position.clone().sub(char.group.position);
      toBall.y = 0;
      if(toBall.lengthSq() > 0.001){
        const targetAngle = Math.atan2(toBall.x,toBall.z);
        char.angle = lerpAngle(char.angle,targetAngle,dt*6.4);
      }
    }
  }
  setAnimationState(char, isKeyDown(ctrl.back) ? "backpedal" : (isKeyDown(ctrl.forward) ? wantsSprint&&char.sprint>SPRINT_MIN?"sprint":"run" : "idle"));
  if(char.stumbledTimer > 0) char.velocity.multiplyScalar(.45);
  if(char.stamina < .2) char.velocity.multiplyScalar(.82);
  if(char.hasBall && ballState === "dribble"){
    const defender = getNearestOpponent(char);
    if(defender){
      const toRim = HOOP_POS.clone().sub(char.group.position).setY(0).normalize();
      const defToBall = char.group.position.clone().sub(defender.group.position).setY(0);
      const between = isDefenderBetweenBallAndRim(defender,char.group.position) && defToBall.length() < 1.45;
      if(between){
        defender.bodyUpTimer = Math.min(0.5,(defender.bodyUpTimer||0) + dt*2.2);
        const lateral = getBodyRightVector(char).setY(0).normalize().dot(defToBall.clone().normalize());
        const ride = THREE.MathUtils.clamp(0.09 + (defender.profile.width-char.profile.width)*0.05,0.04,0.16);
        char.velocity.multiplyScalar(1 - ride);
        char.velocity.add(getBodyRightVector(char).multiplyScalar(-lateral * 0.85 * Math.max(0,1.05-char.profile.handle) * dt));
        char.bodyUpTimer = Math.min(0.45,(char.bodyUpTimer||0) + dt*2);
      }else{ defender.bodyUpTimer = Math.max(0,(defender.bodyUpTimer||0)-dt*2.5); char.bodyUpTimer = Math.max(0,(char.bodyUpTimer||0)-dt*3.2); }
    }
  }
  if(char.hasBall && canStartDunk(char)){
    const now = performance.now()*.001;
    if(now - lastDunkReadyFlash[char.id] > 0.8){
      showMoveFeedback("DUNK READY",0.45);
      lastDunkReadyFlash[char.id] = now;
    }
  }

  char.group.position.add(char.velocity.clone().multiplyScalar(dt));
  if(countdownDribble && !isBallHandler){
    const handler = getBallHandler();
    if(handler&&handler.teamId!==char.teamId) enforceCountdownDefenderGap(char,handler,COUNTDOWN_DEFENDER_MIN_DISTANCE);
  }
  keepInCourt(char.group.position);
  char.group.rotation.y = char.angle;
}

function updateDefensiveShade(char,ctrl,dt){
  if(!char) return;
  char.defensiveContainLabelTime = Math.max(0,char.defensiveContainLabelTime - dt);
  if(possession === char.id || ballState !== "dribble"){
    clearPendingSteal(char);
    char.defensiveShadeSide = null;
    char.defensiveShadeTime = 0;
    char.defensiveContainBonus = 0;
    return;
  }
  if(char.pendingStealTap && char.pendingStealScreenSide){
    const held = performance.now() * .001 - char.pendingStealTap;
    if(held >= DEFENSIVE_SHADE_HOLD && keys[char.pendingStealCode]){
      char.defensiveShadeSide = char.pendingStealScreenSide;
      char.defensiveShadeTime = Math.min(1.2,char.defensiveShadeTime + dt*2.4);
      char.defensiveContainBonus = 0.2 + char.defensiveShadeTime*0.33;
      char.defensiveContainLabelTime = 0.24;
      clearPendingSteal(char,char.pendingStealCode);
    }
  }
  const holdingLeft = char.controllerSlot === "p1" ? !!keys["KeyQ"] : (!!keys["KeyU"] || !!keys["Numpad4"]);
  const holdingRight = char.controllerSlot === "p1" ? !!keys["KeyE"] : (!!keys["KeyO"] || !!keys["Numpad6"]);
  const desired = holdingLeft && !holdingRight ? "left" : holdingRight && !holdingLeft ? "right" : null;
  if(!desired){
    char.defensiveShadeTime = Math.max(0,char.defensiveShadeTime - dt*3.4);
    if(char.defensiveShadeTime <= 0.02) char.defensiveShadeSide = null;
  }else if(char.defensiveShadeSide === desired){
    char.defensiveShadeTime = Math.min(1.35,char.defensiveShadeTime + dt*2.2);
    char.defensiveContainBonus = 0.18 + char.defensiveShadeTime*0.35;
  }
}

function updateBotCountdown(dt){
  if(!p1 || !p2 || ballState !== "dribble" || possession !== "p1") return;
  const containTarget = getDefensiveTarget(p2,p1,"contain_drive");
  moveBotToward(p2,containTarget,difficultySettings[selectedDifficulty].speed * 0.82,dt);
}
