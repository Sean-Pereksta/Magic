import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { preparePaintings } from "../js/assets/painted.js";
import { CHAPTER_GUARDIANS } from "../js/bosses/guardians.js";
import { createBossEncounter } from "../js/bosses/boss-controller.js";
import { GUARDIAN_FRAMES, STRIKE_FRAMES } from "../js/bosses/guardian-frames.js";
import { drawGuardianBody, drawGuardianArena } from "../js/bosses/guardian-art.js";

// Exercise the same regional loader, with dimensions read from the shipped
// images. No additional image decoding packages are needed in the CI job.
globalThis.Image=class {
  set src(url) {
    if(!/\/(guardians-|terrain-[23])/.test(url))return queueMicrotask(()=>this.onerror());
    this.name=url.split("/").pop().split(".")[0];
    const bytes=readFileSync(new URL(url));
    assert.equal(bytes.toString("ascii",8,16),"WEBPVP8X");
    assert.ok(bytes[20]&16,"Guardian sheet requires alpha");
    this.naturalWidth=bytes.readUIntLE(24,3)+1;
    this.naturalHeight=bytes.readUIntLE(27,3)+1;
    queueMicrotask(()=>this.onload());
  }
};

const draws=[];
const ctx=new Proxy({
  drawImage(image,x,y,w,h,dx,dy,width,height) {
    assert.ok(x>=0 && y>=0 && w>0 && h>0 && x+w<=image.naturalWidth && y+h<=image.naturalHeight);
    assert.ok(width>0 && height>0 && [dx,dy,width,height].every(Number.isFinite));
    draws.push({image:image.name, bounds:[x,y,x+w,y+h], foot:dy+height});
  },
},{get:(target,key)=>target[key] || (()=>({addColorStop(){}}))});

const painted=new Set();
const states=["IDLE","TELL","ATTACK","VULNERABLE","DEFEATED"];
const strikeFrames=new Set();
for(const [chapter,guardian] of Object.entries(CHAPTER_GUARDIANS)){
  const {boss,arena}=createBossEncounter(guardian.bossId,1,chapter);
  await preparePaintings({chapter,bossArena:true});
  const {sheet,poses}=GUARDIAN_FRAMES[chapter];
  for(const [i,state] of states.entries()) {
    boss.state=state;
    boss.currentAttack={tellDuration:1};
    boss.stateTime=.5;
    for(const t of [0,.39]) {
      assert.equal(drawGuardianBody(ctx,boss,t,boss),true,chapter);
      const {image,bounds,foot}=draws.pop();
      assert.equal(image,sheet);
      assert.deepEqual(bounds,poses[Math.min(i,3)]);
      assert.equal(foot,0,"unstable ground plane");
      painted.add([image,...bounds].join());
    }
  }
  // Include upward winds and the gold beacon, and both sizes of moving seals.
  boss.state="IDLE";
  arena.movers[0].solid=true;
  const bossHazards=[...Object.keys(STRIKE_FRAMES).filter(id=>id!=="wind" && id!=="beacon"),"seal"]
    .map((kind,i)=>({kind,x:i*80,y:120,w:70,h:i===10?320:60,active:true,type:"sigil"}));
  drawGuardianArena(ctx,{bossController:{boss,arena},world:{bossHazards}},2,{x:0,y:0,w:1200,h:800});
  const harbor=chapter==="sea" || chapter==="jordan";
  for(const sheet of ["terrain-2","terrain-3"])assert.equal(draws.some(d=>d.image===sheet),harbor);
  for(const {image,bounds} of draws){
    if(image.startsWith("terrain-"))continue;
    assert.equal(image,"guardians-hazards");
    strikeFrames.add(bounds.join());
  }
  draws.length=0;
}
delete globalThis.Image;
assert.equal(painted.size,48);
for(const [name,bounds] of Object.entries(STRIKE_FRAMES))assert.ok(strikeFrames.has(bounds.join()),name);
assert.equal(drawGuardianBody(ctx,createBossEncounter("warBeast").boss,0,{}),false,"legacy fallback");
console.log("Verified 48 guardian poses, foot registration, arena atlas coverage and legacy fallback.");
