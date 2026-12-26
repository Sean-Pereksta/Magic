/* Mirror the same basketball screen against four observed coverages. */
const assert=require('node:assert/strict');
const onCourt=require('./court-fixture.cjs');
onCourt(async page=>{
    const result=await page.evaluate(()=>{
      teamSize=3;selectedDifficulty='impossible';twoPlayerMode=false;isTournamentGame=false;startGame();
      countdownTimer=0;possessionFrozen=false;gamePaused=false;gameOver=false;pendingInbound=null;
      const [big,wing]=getTeammates(p1),[guard,center,other]=getOpponents(p1);
      const place=(p,x,z)=>p.group.position.set(x,0,HOOP_POS.z+z);
      const rows=[];
      for(const side of [-1,1]) for(const scenario of ['drop','double','switch','reject','denial','late']){
        for(const p of matchPlayers){
          resetBody(p);
          p.profile={...p.profile,shot:1,width:1,height:1,speed:1,sprint:1,role:'balanced',archetype:'all_rounder'};
        }
        Object.assign(big.profile,{height:1.25,width:1.3,shot:1.55});
        Object.assign(center.profile,{speed:.78,sprint:.78});
        teamOffensiveStyles[0]=scenario==='denial'?'pick_pop':'pick_roll';
        place(p1,0,8);place(big,-side*4,5);place(wing,side*6,4);
        place(guard,0,6.5);place(center,0,2);place(other,side*7,1);
        takePossession(p1,{silent:true});initBotBrain();
        const tick=dt=>{teamAITime+=dt;updateAITactics(p1,dt,false);};
        tick(.01);
        const plan=aiGetTeamPlan(p1);
        big.group.position.copy(plan.screenTarget);tick(.45);
        big.aiBrain.thinkIn=0;updateTeamAI(1/60);
        if(!big.aiScreen) throw new Error('Expected a planted screen');
        if(scenario==='late') big.aiScreen=false;
        if(scenario==='double') place(center,side*1.65,7.8);
        if(scenario==='switch'){place(p1,-side*2.9,6.2);place(center,-side*2.9,4.7);}
        if(scenario==='reject') place(p1,side*2,6.6);
        if(scenario==='denial') place(other,side*4.6,5);
        tick(.8);
        for(const p of side<0?[big,wing]:[wing,big]) decideAIOffBall(p,p.aiBrain,p1,aiSettings());
        const row={side,scenario,read:plan.pick?.counter?.kind,role:big.aiBrain.role,wing:wing.aiBrain.role,
          depth:flatDistance(big.aiBrain.target,HOOP_POS),width:Math.abs(wing.aiBrain.target.x),
          separated:flatDistance(big.aiBrain.target,wing.aiBrain.target)>1.75};
        if(scenario==='denial'){
          tick(1.2);decideAIOffBall(wing,wing.aiBrain,p1,aiSettings());
          row.wingLater=wing.aiBrain.role;
        }
        aiGetTeamPlan(big);
        row.reset=plan.phase==='reset'&&!plan.pick&&!plan.screenTarget;
        rows.push(row);
      }
      // The short-roll receiver sees a closeout, one covered return and
      // a clean third player. Re-check at release if the corner closes.
      initBotBrain();place(p1,-6,3);place(big,0,5);place(wing,6.25,4);
      place(guard,-6,4);place(center,0,3.7);place(other,-3,5);
      takePossession(p1,{silent:true});aiGetTeamPlan(p1);
      takePossession(big,{silent:true});big.lastCatchTime=simulationTime;
      Object.assign(wing.profile,{shot:1.55,role:'shooter'});
      const b=big.aiBrain;
      b.actionCooldown=0;b.possessionAge=.12;
      decideAIHandler(big,b,aiSettings());
      const swing=b.passReason==='extra_pass'&&b.passTargetId===wing.id;
      place(other,3,4.5);updateAIShotAndPass(big,b,big,1/60);
      return {rows,swing,canceled:!b.passTargetId&&ballState==='dribble'};
    });
    for(const row of result.rows){
      const message=JSON.stringify(row);
      const coverage=row.scenario==='late'?undefined:row.scenario==='denial'?'drop':row.scenario;
      assert.equal(row.read,coverage,message);
      if(row.scenario==='late') continue;
      assert.ok(row.reset&&row.separated,message);
      assert.equal(row.role,({drop:'short_roll',double:'short_roll',switch:'post',reject:'pop',denial:'pop'})[row.scenario],message);
      if(row.scenario==='switch') assert.ok(row.depth<2.2,message);
      if(row.role==='short_roll') assert.ok(row.depth>3.5&&row.depth<5,message);
      if(row.scenario==='denial'){
        assert.equal(row.wing,'cut',message);
        assert.equal(row.wingLater,'outlet',message);
      }else assert.ok(row.wing==='outlet'&&row.width>5,message);
    }
    assert.ok(result.swing,'recent short-roll catch should find the open third player');
    assert.ok(result.canceled,'a closed passing lane must cancel the extra pass');
    console.log('PASS: mirrored drops, doubles, switches, rejections, denied wings, late picks and safe extra passes');
}).catch(error=>{console.error(error);process.exitCode=1;});
