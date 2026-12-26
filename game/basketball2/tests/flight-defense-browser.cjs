/* Real passes, movement, collisions and possession. The offense holds its
 * spots to isolate rotations from the automated playbook. */
const assert=require('node:assert/strict');
const onCourt=require('./court-fixture.cjs');
onCourt(async page=>{
    const run=config=>page.evaluate(({side=1,reverse=false,mode='skip',difficulty='impossible'})=>{
      selectedP1='smooth';selectedP2='smooth';selectedDifficulty=difficulty;
      teamSize=mode==='short'?2:3;twoPlayerMode=true;localTeamMode='cooperative';
      isTournamentGame=false;tutorialMode=false;startGame();
      inputManager.clearAll();gameOver=false;gamePaused=false;countdownTimer=0;possessionFrozen=false;
      let seed=4813;Math.random=()=>{seed=(Math.imul(seed,1664525)+1013904223)>>>0;return seed/4294967296;};
      const defense=getOpponents(p1),[guard,wing,big]=defense;
      const rim=getTeammates(p1).find(player=>player!==p2);
      const place=(player,x,z)=>{
        resetBody(player);player.stamina=player.sprint=1;player.velocity.set(0,0,0);
        player.group.position.set(side*x,0,HOOP_POS.z+z);
        player.angle=angleToward(player.group.position,HOOP_POS);player.group.rotation.y=player.angle;
      };
      place(p1,-4.8,7);place(p2,mode==='short'?-2.5:5,7);
      if(rim){place(rim,0,1.6);rim.controllerSlot='fixture';place(big,0,2.9);}
      place(guard,mode==='intercept'?-.5:4,mode==='intercept'?7:4.5);place(wing,-4,4.5);
      initBotBrain();takePossession(p1,{silent:true});
      const plan=aiGetDefensePlan(1,p1,aiSettings());
      for(const defender of defense) defender.aiBrain.lastHandler=p1.id;
      if(reverse) matchPlayers.reverse();
      const fire=(from,to)=>{
        from.angle=angleToward(from.group.position,to.group.position);from.group.rotation.y=from.angle;
        scene.updateMatrixWorld(true);
        if(!tryDirectionalPass(from,to)) throw new Error('fixture failed to release pass');
      };
      fire(p1,p2);
      const trace=[];
      let heldTarget=null;
      for(let frame=0;frame<65&&ballState==='pass';frame++){
        if(frame===10&&mode==='human'){
          guard.controllerSlot='fixture';heldTarget=guard.aiBrain.target.clone();
        }
        if(frame===10&&mode==='deflection'){
          ballState='loose';passFlight.active=false;break;
        }
        simulateBasketball(1/60);
        const flight=plan.flight;
        if(!flight) continue;
        trace.push({frame,receiver:flight.receiverId,switch:!!flight.switchUntil,
          assignments:flight.assignments,roles:defense.map(player=>player.aiBrain.role),
          humanStable:!heldTarget||guard.aiBrain.target.equals(heldTarget),
          guardGap:flatDistance(guard.group.position,p2.group.position)});
      }
      const owner=ballOwner;
      simulateBasketball(1/60);
      const cleared=!plan.flight,primary=plan.coverage?.primaryId;
      let extra=null;
      if(mode==='skip'&&owner===p2.id){
        fire(p2,p1);
        for(let frame=0;frame<12&&ballState==='pass';frame++) simulateBasketball(1/60);
        extra=plan.flight;
      }
      return {owner,cleared,primary,trace,extra,guard:guard.id,wing:wing.id,big:big?.id,rim:rim?.id};
    },config);
    for(const side of [-1,1])for(const reverse of [false,true]){
      const r=await run({side,reverse}),first=r.trace[0];
      assert.ok(first?.frame>=5,'reaction time before rotating');
      assert.equal(first.receiver,'p2');
      assert.deepEqual(first.roles,['closeout','recover','tag']);
      assert.equal(first.assignments[r.guard],'p2');
      assert.equal(first.assignments[r.wing],'p1');
      assert.equal(first.assignments[r.big],r.rim);
      assert.ok(r.trace.at(-1).guardGap<first.guardGap,'the closeout actually shortens the gap during flight');
      assert.equal(r.owner,'p2');
      assert.ok(r.cleared);
      assert.equal(r.primary,r.guard,'the rotation survives the catch');
      assert.equal(r.extra?.receiverId,'p1','an immediate return pass gets its own read');
      assert.equal(r.extra?.switchUntil,undefined,'the pair does not flip back during cooldown');
    }
    const stolen=await run({mode:'intercept'});
    assert.ok(stolen.trace.some(t=>t.roles.includes('intercept')),'one defender takes the exposed lane');
    assert.ok(stolen.trace.every(t=>t.roles.filter(role=>role==='intercept').length<=1));
    assert.equal(stolen.owner,stolen.guard,'the actual ball solver awards the interception');
    assert.ok(stolen.cleared);
    const human=await run({mode:'human'});
    assert.ok(human.trace.some(t=>t.frame>10)&&human.trace.every(t=>t.humanStable));
    assert.ok((await run({mode:'deflection'})).cleared,'loose ball cancels the previous route');
    const help=await page.evaluate(()=>{
      const [guard,big,wing]=getOpponents(p1);
      const shooter=getTeammates(p1).find(p=>p!==p2);
      const place=(player,x,z)=>{
        player.group.position.set(x,0,HOOP_POS.z+z);
        player.velocity.set(0,0,0);
      };
      place(p1,0,5);place(p2,-1,2);place(shooter,6,5);
      place(guard,0,7.5);place(big,0,1.6);place(wing,1.8,1);
      p1.velocity.set(0,0,-2.5);
      takePossession(p1,{silent:true});initBotBrain();
      const c=aiGetDefensePlan(1,p1,aiSettings()).coverage;
      wing.stamina=1;
      const fresh=aiDefenseArrival(wing,shooter.group.position);
      wing.stamina=.1;
      return {big:c.roles[big.id],wing:c.roles[wing.id],
        distance:flatDistance(c.targets[wing.id],p2.group.position),
        tired:aiDefenseArrival(wing,shooter.group.position),fresh};
    });
    assert.equal(help.big,'rim_help');
    assert.equal(help.wing,'tag');
    assert.ok(help.distance<2,'weak-side defender covers the roller while the big contains the drive');
    assert.ok(help.tired>help.fresh,'a tired defender loses time in the recovery estimate');
    const rookie=await run({mode:'short',difficulty:'rookie'});
    assert.equal(rookie.trace.length,0,'a short pass can beat the reaction delay');
    assert.equal(rookie.owner,'p2');
    console.log('PASS: mirrored skips, roster reversal, rim tag, real interception, short pass, extra pass, human takeover and deflection');
}).catch(error=>{console.error(error);process.exitCode=1;});
