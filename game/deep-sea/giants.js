/* Offshore megafauna use their own territories and a small active population. */
(() => {
  'use strict';
  const tau = Math.PI*2;
  const clamp = (x,min,max)=>Math.max(min,Math.min(max,x));
  const distance = (a,b)=>Math.hypot(a.x-b.x,a.y-b.y,a.z-b.z);
  const kinds = ['whale','siphon','crown'];
  const types = {
    whale:{name:'Cathedral Whale',giant:'whale',color:'#427388',color2:'#c2efea',grazer:true},
    siphon:{name:'Riftglass Siphonophore',giant:'siphon',color:'#7752a2',color2:'#81fff1',glow:true},
    crown:{name:'Crown of the Deep',giant:'crown',color:'#354364',color2:'#ffd497',predator:true,glow:true}
  };
  const hash = (x,z,n)=>{
    let a=Math.imul(x,0x1f123bb5)^Math.imul(z,0x5f356495)^n;
    a=Math.imul(a^(a>>>16),0x85ebca6b);
    return ((a^(a>>>13))>>>0)/4294967296;
  };
  function direction(from,to){
    const d=distance(from,to)||1;
    return {x:(to.x-from.x)/d,y:(to.y-from.y)/d,z:(to.z-from.z)/d};
  }
  function along(g,length){
    return {x:g.pos.x+g.dir.x*length,y:g.pos.y+g.dir.y*length,z:g.pos.z+g.dir.z*length};
  }
  function setPhase(g,phase,duration){
    g.giantPhase=phase; g.phaseLeft=duration;
    g.attackState=phase==='warning'?'windup':phase==='surge'?'lunge':'stalk';
  }
  function spawn(p,tier,kind,variation,floorHeight){
    const mature=({whale:18,siphon:14,crown:22}[kind]+Math.sqrt(tier)*3);
    const ancient=kind==='crown' ? Math.max(0,tier-5)*2.8 : Math.log2(tier+1)*1.5;
    const size=(mature+ancient)*(1+variation*.18);
    const bearing=p.yaw+(variation>.5?1:-1)*(.30+variation*.48);
    const range=230+Math.min(275,size*4.8);
    const x=p.pos.x+Math.sin(bearing)*range,z=p.pos.z+Math.cos(bearing)*range;
    const y=clamp(p.pos.y+(variation-.48)*48,floorHeight(x,z)+size*2.8,-20-size*2);
    const heading=bearing+(variation>.5?-1:1)*1.75;
    return {type:types[kind],size,pos:{x,y,z},dir:{x:Math.sin(heading),y:0,z:Math.cos(heading)},
      home:{x,y,z},heading,drift:variation>.5?1:-1,phase:variation*tau,phaseLeft:0,
      giantPhase:'cruise',attackState:'stalk',mouthOpen:0,cooldown:5,contactCooldown:0};
  }
  function move(g,speed,dt,floor){
    const p=g.pos, size=g.size;
    p.x+=g.dir.x*speed*dt; p.z+=g.dir.z*speed*dt;
    p.y=clamp(p.y+g.dir.y*speed*dt,floor(p.x,p.z)+size*2.5,-10-size*2);
  }
  function track(g,p,dt){
    const tip=along(g,g.type.giant==='crown'?6*g.size:0);
    const aim=direction(tip,p.pos),turn=1-Math.exp(-1.15*dt);
    const target={x:g.dir.x+(aim.x-g.dir.x)*turn,y:g.dir.y+(aim.y-g.dir.y)*turn,z:g.dir.z+(aim.z-g.dir.z)*turn};
    const len=Math.hypot(target.x,target.y,target.z)||1;
    g.dir={x:target.x/len,y:target.y/len,z:target.z/len};
  }
  function cruise(g,dt){
    g.heading+=dt*g.drift*.046;
    const d=distance(g.pos,g.home),returnTo=direction(g.pos,g.home);
    const pull=clamp((d-240)/200,0,.88);
    const target={x:Math.sin(g.heading)*(1-pull)+returnTo.x*pull,
      y:Math.sin(g.phase*.24)*.085+clamp((g.home.y-g.pos.y)*.004,-.25,.25),
      z:Math.cos(g.heading)*(1-pull)+returnTo.z*pull};
    const mix=1-Math.exp(-dt*.65);
    const dx=g.dir.x+(target.x-g.dir.x)*mix,dy=g.dir.y+(target.y-g.dir.y)*mix,dz=g.dir.z+(target.z-g.dir.z)*mix;
    const len=Math.hypot(dx,dy,dz)||1;g.dir={x:dx/len,y:dy/len,z:dz/len};
  }
  function encounter(g,p){
    const kind=g.type.giant,phase=g.giantPhase;
    let warning='';
    if(phase==='warning') warning=kind==='crown'?'Its crown is flaring. Turn across its path.':'The bells are lighting up. Swim clear of its filaments.';
    else if(phase==='surge') warning=kind==='crown'?'Leviathan charging. Dodge sideways!':'Charged filaments. Keep your distance.';
    else if(kind==='whale') warning='A filter feeder. Its flukes push a strong wake.';
    return {name:g.type.name,kind,phase,range:Math.round(distance(g.pos,p.pos)),warning};
  }
  function create(seed){
    const seen=new Set();
    let lastSector='',nextCheck=0,highest=0;
    function update(state,dt,{floorHeight,frontier,onMeal,die}){
      if(state.mode!=='play' || dt<=0)return;
      const p=state.player, local=frontier(p.pos.x,p.pos.z);
      const animals=state.giants;
      nextCheck-=dt;
      if(nextCheck<=0){
        nextCheck=.75;
        for(let i=animals.length-1;i>=0;i--){
          if(distance(animals[i].pos,p.pos)>Math.max(1200,animals[i].size*24))animals.splice(i,1);
        }
        if(local.tier>0 && p.pos.y < -390){
          const key=local.sectorX+','+local.sectorZ+','+local.tier;
          const variation=hash(local.sectorX,local.sectorZ,seed);
          const newDepth=local.tier>highest;
          if(lastSector!==key && animals.length<2 && !seen.has(key) &&
            (newDepth || variation<.20) && !animals.some(g=>distance(p.pos,g.pos)<380)){
            const kind=newDepth?kinds[(local.tier-1)%3]:kinds[Math.min(2,Math.floor(variation*15))];
            animals.push(spawn(p,local.tier,kind,hash(local.sectorZ,local.sectorX,seed^8171),floorHeight));
            highest=Math.max(highest,local.tier);seen.add(key);
            if(seen.size>192)seen.delete(seen.values().next().value);
          }
          // A departing animal may leave room for the first sighting in a new depth band.
          lastSector=newDepth && !seen.has(key)?'':key;
        }else lastSector='';
      }
      let nearest=null;
      for(let i=animals.length-1;i>=0;i--){
        const g=animals[i],kind=g.type.giant,s=g.size;
        g.cooldown=Math.max(0,g.cooldown-dt);g.contactCooldown=Math.max(0,g.contactCooldown-dt);
        g.phaseLeft-=dt;g.phase+=dt*(g.giantPhase==='surge'?2.5:1.05);
        const dx=p.pos.x-g.pos.x,dy=p.pos.y-g.pos.y,dz=p.pos.z-g.pos.z;
        const spine=clamp(dx*g.dir.x+dy*g.dir.y+dz*g.dir.z,-s*6,s*5.5);
        const nearBody=along(g,spine);
        const gap=distance(p.pos,nearBody);
        const edible=s<=p.size*(.94+(p.mods.bitePower||0));
        if(edible && gap<s*1.8+2*p.size){
          animals.splice(i,1);onMeal(g);continue;
        }
        let speed=kind==='siphon'?4:kind==='whale'?12:15;
        if(g.giantPhase==='cruise'){
          cruise(g,dt);
          if(!edible && !g.cooldown && kind!=='whale' && gap<(kind==='crown'?245:120)){
            setPhase(g,'warning',kind==='crown'?3.1:2.4);
          }
        }else if(g.giantPhase==='warning'){
          speed=2;
          if(kind==='crown') track(g,p,dt);
          if(g.phaseLeft<=0){
            // Capture one charge direction. The head never homes during the strike.
            if(kind==='crown') g.dir=direction(g.pos,p.pos);
            setPhase(g,'surge',kind==='crown'?2.35:3.5);
          }
        }else if(g.giantPhase==='surge'){
          speed=kind==='crown'?92:2;
          if(g.phaseLeft<=0){setPhase(g,'recover',4);g.heading=Math.atan2(g.dir.x,g.dir.z);}
        }else if(g.phaseLeft<=0){setPhase(g,'cruise',0);g.cooldown=10;}
        move(g,speed,dt,floorHeight);
        g.mouthOpen=g.giantPhase==='surge'?.96:g.giantPhase==='warning'?.65:.12;
        if(!edible && g.giantPhase==='surge' && kind==='crown' && distance(p.pos,along(g,s*6))<s*.9+p.size &&
          state.t>=p.spawnGraceUntil && !(p.aegisT>0)){
          die('Caught by the Crown.', 'Swim across its lit crown while it gathers for a charge.',g);
          break;
        }
        const inFilaments=kind==='siphon' && g.giantPhase==='surge' && dy<0 && dy>-s*5 && gap<s*5;
        if(!g.contactCooldown && (inFilaments || (kind==='whale' && gap<s*1.7 && spine<0))){
          const away=direction(nearBody,p.pos);
          p.vel.x+=away.x*32;p.vel.z+=away.z*32;p.vel.y+=away.y*16+3;
          if(inFilaments)p.sprintEnergy=Math.max(0,p.sprintEnergy-28);
          g.contactCooldown=2.4;
        }
        const sight=encounter(g,p);
        if(!nearest || sight.range<nearest.range)nearest=sight;
      }
      state.giantEncounter=nearest;
    }
    return {update};
  }
  globalThis.DeepSeaGiants=Object.freeze({create,types});
})();
