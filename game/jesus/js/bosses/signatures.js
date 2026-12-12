import { clamp } from "../common.js";

// One plan drives the tell, the live hazards and the illustrated overlay.
// Sub-beats remain locked to the original coordinates after the player dodges.
const signatures = {
  hedge:["Vineyard thorns","Jump the low brambles"],
  breaker:["Breaking wave","Leap the crest or take a boat"],
  fissures:["Searing sand","Step off the glowing sand"],
  deluge:["The flood","Reach high ground"],
  portcullis:["Iron gates","Stand between the gates"],
  crypt:["Shifting seals","Move between the seals"],
  avalanche:["Avalanche","Climb above the debris"],
  thicket:["Root snare","Run out of the roots"],
  orrery:["Turning seals","Step between the moving seals"],
  eclipse:["Nightfall","Stay inside the moonlight"],
  conductor:["Forked lightning","Leave the charged lane"],
  dawn:["First light","Jump the wave between rays"],
};

export function planSignature(attack, boss, arena) {
  const signature = signatures[attack.id];
  if (!signature) return;
  const [name,hint] = signature;
  const { targetX:tx, targetY:ty, direction:dir } = attack;
  const { floorY:floor, width } = arena, phase=boss.phase.index;
  Object.assign(attack,{ name, hint, beats:[], tellDuration:1.48-.13*phase, activeDuration:0 });
  function zone(kind, x, y, w, h, at, life, vx=0, vy=0) {
    if (w<=0 || h<=0) return;
    attack.beats.push({kind,x,y,w,h,at,life,vx,vy});
    attack.activeDuration=Math.max(attack.activeDuration,at+life);
  }
  const column = (x,w,at,kind) => zone(kind,x-w/2,-230,w,floor+230,at,.32);
  const wave = (speed,height,at,side=dir) => {
    const distance = 245+phase*25;
    zone("wave",tx-side*distance-35,floor-height,70,height,at,1.45,side*speed);
  };
  switch (attack.id) {
    case "hedge":
      for (let i=0;i<5+phase;i++) {
        const x=tx+dir*(i-2)*68;
        zone("thorn",x-32,floor-46,64,46,i*.145,.35);
      }
      break;
    case "breaker":
      wave(390,56,0);
      if (phase>0) wave(340,phase===2?72:50,1.03,phase===2?-dir:dir);
      break;
    case "fissures":
      for (let i=-2;i<=2;i++) zone("fire",tx+i*238-44,floor-150,88,150,Math.abs(i)*.25,.46);
      break;
    case "deluge":
      attack.tellDuration=1.85;
      // A broad high-water line with an escape shelf, plus a rising front.
      zone("water",0,floor-42,width,42,0,.45);
      zone("water",0,floor-79,width,79,.45,.35+phase*.14);
      break;
    case "portcullis":
      for (let i=-2;i<=2;i++) zone("iron",tx+i*250-38,-260,76,245,.17*Math.abs(i),.68,0,710);
      break;
    case "crypt":
      for (let i=-2;i<=2;i++) {
        column(tx+i*290,90,0,"seal");
        column(tx+i*290+145,70,.98,"seal");
      }
      break;
    case "avalanche":
      for (let i=0;i<5;i++) zone("rock",tx+(i-2)*135-24,0,48,48,i*.12,.9,0,523);
      zone("rock",tx-dir*230-28,floor-55,56,55,.7,1.1,dir*395);
      break;
    case "thicket":
      for(let i=-1;i<=1;i++) zone("root",tx+i*310-58,floor-182,116,182,Math.abs(i)*.46,.68);
      break;
    case "orrery":
      // Offset rows of seals cross the marked height in opposing directions.
      for (const side of [-1,1]) for(let i=0;i<3;i++) {
        const h=clamp(ty-27-i*110,12,floor-46);
        zone("seal",tx+side*(260+48*i)-20,h,40,40,.17*i,1.55,-side*315);
      }
      break;
    case "eclipse": {
      const safeWidth=276-phase*29;
      const left=clamp(tx-safeWidth/2-dir*62,10,width-safeWidth-10);
      zone("shadow",0,-230,left,floor+230,0,.83);
      zone("shadow",left+safeWidth,-230,width-left-safeWidth,floor+230,0,.83);
      break;
    }
    case "conductor": {
      const ledge=arena.movers.find(p=>p.x<=tx && tx<=p.x+p.w && Math.abs(ty-p.y)<26);
      const span=ledge?ledge.w:92;
      column(ledge ? ledge.x+span/2 : tx,span,0,"bolt");
      for (const side of [-1,1]) column(tx+side*258,78,.52,"bolt");
      if (phase===2) column(tx,76,1.18,"bolt");
      break;
    }
    case "dawn":
      wave(400,56,0);
      for (const side of [-1,1]) column(tx+side*205,66,.58,"bolt");
      column(tx,68,1.45,"bolt");
      break;
  }
  attack.beats.sort((a,b)=>a.at-b.at);
  attack.activeDuration+=.08;
}

export function signatureShapes(attack) {
  return attack.beats.map(({x,y,w,h,vx,vy,life,at,kind})=>({
    type:"rect",x:x+Math.min(0,vx*life),y:y+Math.min(0,vy*life),
    w:w+Math.abs(vx*life),h:h+Math.abs(vy*life),at,kind,
  }));
}

export function releaseSignature(attack,world,spawn) {
  while(attack.spawned<attack.beats.length && attack.beats[attack.spawned].at<=attack.elapsed) {
    const beat=attack.beats[attack.spawned++];
    spawn(world,{ ...beat, type:"sigil", zone:true },"bossHazards");
  }
}
