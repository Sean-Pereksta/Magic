/* Starts the actual solo 3v3 drill and checks the regular movement solver. */
const assert=require('node:assert/strict');
const onCourt=require('./court-fixture.cjs');
onCourt(async page=>{
  await page.locator('#primary3v3Btn').click();
  await page.locator('#readChallengeBtn').click();
  assert.equal(await page.locator('#readChallenge').isVisible(),true);
  const result=await page.evaluate(()=>{
    const step=(count=1)=>{for(let i=0;i<count;i++)simulateBasketball(1/60);};
    const drill=readChallenge;
    step(93);
    const ready=aiGetTeamPlan(p1).action==='pick_roll'&&!possessionFrozen;
    const defender=getOpponents(p1)[0];
    function approach(sprint){
      defender.group.position.copy(p1.group.position);defender.group.position.z-=2.3;
      defender.velocity.set(0,0,5.8);defender.angle=0;defender.closeoutBrake=0;
      for(let i=0;i<10;i++)updateModernPlayerControl(defender,{moveX:0,moveY:-1,sprint},1/60);
      return {speed:defender.velocity.length(),brake:defender.closeoutBrake,gap:flatDistance(defender.group.position,p1.group.position)};
    }
    const controlled=approach(false),late=approach(true);
    function transfer(speed){
      defender.velocity.set(speed,0,0);
      defender.plantTimer=0;
      p1.velocity.set(2,0,0);p1.lastSeparationTime=-Infinity;
      triggerAnkleBreaker(defender,p1,new THREE.Vector3(1,0,0));
      return defender.plantTimer;
    }
    const planted=transfer(0),wrongWay=transfer(-3);
    const width=speed=>{
      p1.velocity.set(speed,0,0);
      const m=getShotMeterProfile('setshot',p1,{value:0});
      return m.greenEnd-m.greenStart;
    };
    const meter=[width(0),width(.4),width(3)];
    for(const d of getOpponents(p1))d.group.position.set(5,0,4);
    p1.moveMeta.chargeHeld=.8;
    releaseShot(p1,'setshot');
    const drifting=document.getElementById('shotFeedback-p1').textContent.includes('Still drifting');
    p1.velocity.set(0,0,0);finishShotRead('Missed');
    const captured=document.getElementById('shotFeedback-p1').textContent.includes('Still drifting');
    let rounds=0;
    while(!gameOver&&rounds++<11){
      const index=drill.index;
      // No movement for the defensive round. Use real bots and possession transitions.
      if(index>0&&index<8){
        step(93);
        if(index===3)setPaused(true);
        const before=drill.timer;
        if(index===3){step(30);setPaused(false);if(drill.timer!==before) throw Error('pause advanced clock');}
        if(index===3){
          for(const d of getOpponents(p1))d.group.position.set(5,0,4);
          p1.group.position.set(0,0,HOOP_POS.z+5);
          p1.moveMeta.chargeHeld=.05;
          releaseShot(p1,'setshot');
        }else if(index===4){
          drill.release(p1,.85,false);
          awardBasket(p1,2);
        }else takePossession(p2,{silent:true});
      }
      for(let t=0;t<1500&&drill.index===index&&!gameOver;t++)step();
      if(drill.index===index)throw Error('stalled at '+index+' '+ballState);
    }
    return {ready,controlled,late,planted,wrongWay,meter,drifting,captured,rounds,reads:drill.reads,gameOver,score:scoreP1};
  });
  assert.ok(result.ready);
  assert.ok(result.controlled.brake>0&&result.controlled.gap>result.late.gap&&result.controlled.speed<result.late.speed);
  assert.ok(result.planted===0&&result.wrongWay>0);
  assert.ok(result.meter[0]===result.meter[1]&&result.meter[1]>result.meter[2]);
  assert.ok(result.drifting&&result.captured);
  assert.equal(result.rounds,11);
  assert.ok(result.gameOver&&result.score>=2);
  assert.equal(result.reads,1,'open miss earns credit, smothered make does not');
  await page.locator('#rematchBtn').click();
  assert.ok(await page.evaluate(()=>readChallenge.index===0&&readChallenge.active&&scoreP1===0));
  await page.evaluate(()=>setPaused(true));
  await page.locator('#pauseMenuBtn').click();
  assert.equal(await page.locator('#readChallenge').isVisible(),false);
  console.log('PASS: controlled stops, crossovers, shot balance, release feedback, 11 practice reps, restart and exit');
}).catch(error=>{console.error(error);process.exitCode=1;});
