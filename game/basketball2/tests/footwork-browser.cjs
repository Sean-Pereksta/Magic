/* Visual footwork, catch cues and ground shadows with bundled and procedural players. */
const assert=require('node:assert/strict');
const onCourt=require('./court-fixture.cjs');
onCourt(async page=>{
    const result=await page.evaluate(()=>{
      teamSize=3;selectedDifficulty='impossible';twoPlayerMode=false;isTournamentGame=false;startGame();
      countdownTimer=0;possessionFrozen=false;gamePaused=false;gameOver=false;pendingInbound=null;
      const guard=getOpponents(p1)[0],wing=getTeammates(p1)[0];
      const tick=player=>{animateCharacter(player,1/60);if(player.playerModel) updatePlayerModel(player,1/60);};
      const foot=(p,side)=>p.playerModel?getModelJointWorld(p,'foot_'+p.playerModel.sideBones[side]):p[side+'Shoe'].getWorldPosition(new THREE.Vector3());
      takePossession(p1,{silent:true});
      p1.group.position.set(0,0,3);
      const rows=[];
      for(const fallback of [false,true]){
        if(fallback){disposePlayerModel(guard);disposePlayerModel(wing);}
        guard.angle=0;guard.group.rotation.set(0,0,0);guard.group.position.set(0,0,1);
        guard.velocity.set(0,0,0);guard.closeoutBrake=0;
        guard.aiBrain=createTeamBrain(guard);guard.aiBrain.role='closeout';
        for(let i=0;i<15;i++) tick(guard);
        const spread=foot(guard,'right').x-foot(guard,'left').x;
        guard.velocity.set(0,0,2);guard.closeoutBrake=.2;
        tick(guard);
        const pose=guard.anim.courtPose,clip=guard.playerModel?.current.getClip().name;
        const first=pose.step,side=first<0?'left':'right';
        const before=foot(guard,side),hand=getWorldHand(guard,side);
        guard.group.position.z+=.04;guard.closeoutBrake=.18;tick(guard);
        const drift=flatDistance(foot(guard,side),before);
        guard.closeoutBrake=.075;tick(guard);
        const second=pose.step;
        guard.group.position.z-=3;tick(guard);
        const released=!pose.anchored;
        guard.closeoutBrake=0;guard.onGround=false;guard.group.position.y=1;
        tick(guard);guard.shadow.onBeforeRender();
        const floorY=guard.shadow.matrixWorld.elements[13];
        guard.onGround=true;
        wing.group.position.set(-6,0,6);wing.velocity.set(0,0,0);wing.aiBrain=createTeamBrain(wing);
        wing.aiBrain.role='outlet';tick(wing);
        const ready=wing.anim.courtPose.signal,readyHeight=getWorldHand(wing,'left').y;
        wing.aiBrain.role='cut';wing.aiBrain.target.set(0,0,1);tick(wing);
        const calling=wing.anim.courtPose.signal;
        wing.aiBrain.role='screen';tick(wing);
        const silent=wing.anim.courtPose.signal;
        rows.push({fallback,clip,spread,first,second,drift,released,high:hand.y,floorY,ready,readyHeight,calling,silent});
      }
      return rows;
    });
    assert.equal(result[0].clip,'stop');
    for(const row of result){
      assert.ok(row.spread>.38,'knees face outward with space between shoes');
      assert.ok(Math.abs(row.first)===1 && row.first===-row.second,'braking shifts weight once');
      assert.ok(row.drift<.02,'shoe holds court position');
      assert.ok(row.released,'a collision correction frees the shoe');
      assert.ok(row.high>1.65 && row.readyHeight>1.1,'closeout arm and catch target are raised');
      assert.ok(row.floorY>0 && row.floorY<.08,'shadow stays at floor height');
      assert.ok(row.ready===2 && Math.abs(row.calling)===1 && row.silent===0,'show both hands, call with one, brace to screen');
    }
    console.log('PASS: brake, plant, correction, grounded shadows and passing gestures on both rigs.');
},{v2Players:true}).catch(error=>{console.error(error);process.exitCode=1;});
