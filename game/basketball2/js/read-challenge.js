// Quick Play practice uses the ordinary pass, shot, contact and rebound solvers.
// The drill owns the starting positions and grades the decision separately.
const readChallenge={
  active:false,
  panel:document.getElementById("readChallenge"),
  start(){
    if(teamSize!==3||twoPlayerMode||isTournamentGame||riseMatch) return;
    if(startGame()===false) return;
    this.active=true;
    this.index=0;
    this.reads=0;
    this.stops=0;
    this.panel.hidden=false;
    this.setup();
  },
  stop(){
    if(!this.active) return;
    this.active=false;
    this.panel.hidden=true;
    pendingInbound=null;
  },
  display(title,detail){
    const [heading,caption]=this.panel.children;
    heading.textContent=title;
    caption.textContent=detail;
  },
  setup(){
    const captain=getPlayerById("p1");
    if(captain!==p1){
      p1.controllerSlot=null;
      p1.controlLabel.visible=false;
      p1=captain;
      captain.controllerSlot="p1";
      captain.controlLabel.visible=true;
    }
    this.defending=this.index>=8;
    const handler=this.defending?p2:p1;
    const [guard,helper,wing]=getOpponents(handler);
    this.timer=0;
    this.review=0;
    this.attempt=null;
    this.passRead=false;
    this.initialTakeaways=this.takeaways();
    inputManager.clearAll();
    resetPlayerShotFeedback();
    initBotBrain();
    resetPossession(handler.id,true,1.5);
    const place=(player,x,depth)=>{
      player.group.position.set(x,0,HOOP_POS.z+depth);
      player.angle=angleToward(player.group.position,player.teamId===handler.teamId?HOOP_POS:handler.group.position);
      player.group.rotation.y=player.angle;
    };
    place(handler,0,8.25);
    place(guard,0,6.5);
    const [roller,shooter]=getTeammates(handler);
    place(roller,2,6.65);
    place(shooter,-5.8,3.3);
    // Vary the help depth, never the players' ratings or reaction times.
    const variation=this.index%3;
    place(helper,variation===1?1.45:2.1,variation===1?6:3.45);
    place(wing,variation===2?-2:-5,3.1);
    aiRequestOffensiveAction(handler.teamId,"pick_roll");
    const plan=aiGetTeamPlan(handler);
    plan.screenTarget.set(.96,0,HOOP_POS.z+6.55);
    if(plan.actorId!==roller.id){
      place(shooter,2,6.65);
      place(roller,-5.8,3.3);
    }
    plan.screenSide=-1;
    for(const p of matchPlayers){
      p.previousPosition.copy(p.group.position);
      p.simulationPosition.copy(p.group.position);
      p.previousAngle=p.simulationAngle=p.angle;
      p.stamina=1;p.sprint=1;p.passCooldown=0;p.jumpCooldown=0;
      p.assistPasserId=null;p.passAnimation=0;p.pumpFakeCooldown=0;p.sideHopCooldown=0;
      p.aiBrain.target.copy(p.group.position);
      p.teamRing.material.color.setHex(p.teamId===0?0x62d9ff:0xff795c);
      p.teamRing.scale.setScalar(1);
    }
    takePossession(handler,{silent:true});
    this.highlight=variation===2?wing:helper;
    if(this.index<3){
      this.highlight.teamRing.material.opacity=1;
      this.highlight.teamRing.material.color.setHex(0xffd65c);
      this.highlight.teamRing.scale.setScalar(1.3);
      this.display("Guided · "+(this.index+1)+" / 3",[
        "Watch the gold ring. If help stays deep, stop and shoot.",
        "If two defenders follow you, pass to the roller.",
        "If the wing helps inside, look for the far shooter."
      ][variation]);
    }else if(this.defending) this.display("Defense · "+(this.index-7)+" / 3","Contest and secure the rebound, or force a turnover.");
    else this.display("Attack · "+(this.index-2)+" / 5","Create a clean look in 15 seconds. A good miss counts.");
  },
  takeaways(){
    return matchPlayers.reduce((sum,p)=>p.teamId===0?sum+(p.stats.steals||0)+(p.stats.blocks||0):sum,0);
  },
  release(shooter,pressure,finish){
    if(this.review||this.attempt) return;
    const range=flatDistance(shooter.group.position,HOOP_POS);
    const balanced=finish||shooter.velocity.length()<2.6;
    const open=pressure<(finish?.4:.28);
    const inRange=range<THREE_RADIUS+1.6;
    this.attempt={good:open&&balanced&&inRange,contested:!open,
      note:!open?"Draw help and find the free player.":!inRange?"Step into range.":!balanced?"Set your feet before the release.":"Clean look."};
  },
  grade(good,note){
    if(this.defending) this.stops+=Number(good);
    else if(this.index>=3) this.reads+=Number(good);
    this.display(this.defending?(good?"Stop":"Try again"):(good?"Good read":"Next read"),note);
    this.review=1.65;
    this.highlight.teamRing.scale.setScalar(1);
    pendingInbound=null;
    possessionFrozen=true;
  },
  tick(dt){
    if(gamePaused||gameOver) return true;
    if(this.review>0){
      this.review-=dt;
      updateHoopReaction(dt);
      if(this.review<=0){
        if(++this.index<11) this.setup();
        else{
          gameOver=true;
          this.panel.hidden=true;
          showWinnerOverlay("p1");
          document.getElementById("winnerText").textContent="Three Reads";
          document.getElementById("winnerSub").textContent=this.reads+" / 5 good reads · "+this.stops+" / 3 stops · "+scoreP1+"–"+scoreP2+" on court";
        }
      }
      return true;
    }
    // Hold this exact alignment until the rep starts.
    if(countdownTimer>0){updateCountdown(dt);return true;}
    this.timer+=dt;
    if(this.index>=3&&!this.attempt&&Math.floor(this.timer)!==Math.floor(this.timer-dt)){
      const clock=Math.max(0,15-Math.floor(this.timer));
      this.panel.firstElementChild.textContent=(this.defending?"Defense · "+(this.index-7)+" / 3":"Attack · "+(this.index-2)+" / 5")+" · "+clock+"s";
    }
    if(this.index<3){
      if(this.timer>=3&&this.timer-dt<3){
        this.highlight.teamRing.material.color.setHex(0xff795c);
        this.highlight.teamRing.scale.setScalar(1);
      }
    }
    const owner=ballState==="dribble"?getBallHandler():null;
    if(!this.defending&&owner?.teamId===0&&owner.assistPasserId===p1.id&&owner.lastCatchTime===simulationTime){
      this.passRead=flatDistance(owner.group.position,HOOP_POS)<THREE_RADIUS+1.5&&
        flatDistance(owner.group.position,getNearestOpponent(owner).group.position)>2.35;
    }
    if(!this.attempt&&ballState==="dunk"){
      const player=getPlayerById(dunkOwner);
      if(player) this.release(player,calculateShotContest(player).value,true);
    }
    const board=owner&&this.attempt;
    const turnover=owner&&owner.teamId!==(this.defending?1:0);
    const expired=(this.timer>15&&!this.attempt&&ballState==="dribble")||this.timer>21;
    if(!lastScored&&!board&&!turnover&&!pendingInbound&&!expired) return false;
    if(this.defending){
      const takeaway=this.takeaways()>this.initialTakeaways;
      const stop=!lastScored&&turnover&&(takeaway||this.attempt?.contested||!this.attempt);
      this.grade(!!stop,stop?"Possession secured.":lastScored?"Basket allowed.":board&&!turnover?"Finish the stop with a rebound.":"Take away the open shot.");
    }else{
      const good=this.passRead||this.attempt?.good;
      this.grade(!!good,this.passRead?"You found an open teammate.":this.attempt?.note||(expired?"Make your move sooner.":"Protect the passing lane."));
    }
    return true;
  }
};
document.getElementById("readChallengeBtn").addEventListener("click",()=>readChallenge.start());
