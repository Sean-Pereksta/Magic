import { enemyArt } from "./specialists.js";
// Each painted regional enemy pairs a movement and damage profile with its own
// readable attack pattern. The name also identifies its row on the local atlas.
const foe = (name,type,pattern,color) => ({name,type,pattern,color});
export const CHAPTER_ENEMIES = {
  countryside:[
    foe("Thorn Crawler","leaping-scorpion","bramble","#b4e886"),
    foe("Wild Ram","hound","stampede","#ffcb83"),
    foe("Briar Sower","briar-sower","vine","#90e35e"),
  ],
  sea:[
    foe("Reef Serpent","leaping-scorpion","ripple","#57f7d2"),
    foe("Storm Gull","vulture","dive","#b9e8ff"),
    foe("Tide Spirit","wraith","undertow","#6dcfff"),
  ],
  desert:[
    foe("Sand Burrower","zealot","burrow","#fcd282"),
    foe("Scorpion","leaping-scorpion","sting","#ffa572"),
    foe("Sand Caller","sand-caller","sirocco","#ffbb53"),
  ],
  jordan:[
    foe("River Stalker","hound","undertow","#78c6ff"),
    foe("Vine Crawler","leaping-scorpion","vine","#aaf879"),
    foe("Water Spirit","wraith","ripple","#9dfffb"),
  ],
  city:[
    foe("Relay Guard","relay-guard","relay","#ffba76"),
    foe("Rooftop Pursuer","legionary","vault","#ffc8b7"),
    foe("Gatekeeper","shield-bearer","portcullis","#ffe09f"),
  ],
  catacombs:[
    foe("Stone Sentinel","stone-guardian","debris","#ffd8ab"),
    foe("Spectral Watcher","wraith","echo","#ce9cff"),
    foe("Tomb Crawler","leaping-scorpion","burrow","#aeffee"),
  ],
  mountains:[
    foe("Crag Keeper","crag-keeper","debris","#d1f3ff"),
    foe("Mountain Beast","hound","avalanche","#ffdeab"),
    foe("Ice Spirit","wraith","shards","#74ebff"),
  ],
  cedar:[
    foe("Root Walker","stone-guardian","root","#bdec7a"),
    foe("Giant Spider","leaping-scorpion","web","#ffd49e"),
    foe("Forest Spirit","wraith","seed","#acffcd"),
  ],
  ruins:[
    foe("Animated Statue","stone-guardian","statue","#ffe8a9"),
    foe("Echo Priest","echo-priest","echo","#dfb7ff"),
    foe("Temple Sentry","temple-guard","seal","#88f3e4"),
  ],
  garden:[
    foe("Shadow Stalker","zealot","shadow","#f3afff"),
    foe("Night Wisp","cave-bat","wisp","#91ffed"),
    foe("Doubt Spirit","wraith","doubt","#baabff"),
  ],
  storm:[
    foe("Storm Oracle","storm-oracle","fork","#f8ef9b"),
    foe("Lightning Spirit","wraith","bolt","#9bceff"),
    foe("Wind Guardian","tempest-sentinel","gust","#d7feff"),
  ],
  gates:[
    foe("Celestial Sentinel","tempest-sentinel","halo","#ffe387"),
    foe("Radiant Watcher","wraith","radiance","#ffffd3"),
    foe("Trial Keeper","temple-guard","trial","#ffb992"),
  ],
};
export function chapterSprites(chapter) {
  return (CHAPTER_ENEMIES[chapter] || []).map(foe=>enemyArt(foe.type));
}

export function dressChapterEnemies(world,descriptor,enemies) {
  const roster=CHAPTER_ENEMIES[world.chapter];
  if (!roster || world.layoutVersion<5) return;
  enemies.forEach((enemy,i)=>{
    // Keep support enemies on the original roster. Reselecting based on
    // stable chunk identity preserves the group on checkpoint and restream.
    if (!enemy.miniGuardian && !enemy.elite && i>0 && (descriptor.index+i)%2) return;
    const slot=enemy.miniGuardian ? enemy.miniGuardian-1 : (descriptor.index+i)%3;
    const lineage=roster[slot];
    if (!lineage) return;
    enemy.lineage=lineage;
    enemy.type=lineage.type;
    if (enemy.miniGuardian || enemy.guardian) {
      enemy.miniGuardian=slot+1;
      enemy.elite=true;
      enemy.hp=Math.max(enemy.hp||0,5+Math.floor((world.tier||1)/3));
      enemy.customHealth=true;
    }
  });
}

// Casts replace alternating melee moves. Champions change rhythm at
// half health and layer a second, escapable pattern onto the warning.
export function chapterVolley(enemy,player) {
  if (!enemy.lineage) return null;
  if (enemy.attackCount%2===0 && enemyArt(enemy.type)===enemy.type) return null;
  const x=enemy.x+enemy.w/2, y=enemy.y+enemy.h/2;
  const tx=player.x+player.w/2, feet=player.y+player.h, ty=feet-player.h/2;
  const dx=tx-x, dy=ty-y, dir=Math.sign(dx)||enemy.facing;
  const shots=[];
  function shot(type,x,y,vx,vy,life,size=18,extra={}) {
    shots.push({type,x:x-size/2,y:y-size/2,w:size,h:size,vx,vy,life,...extra});
  }
  function lob(type,duration,gravity,size) {
    shot(type,x,y,dx/duration,dy/duration-gravity*duration/2,duration+.4,size,{gravity,terrain:true});
  }
  const side=enemy.attackCount%4===1 ? 1:-1;
  switch(enemy.lineage.pattern) {
    case "bramble": shot("thorn",x,feet-12,dir*224,0,1.3,22); break;
    case "stampede": shot("shockwave",x,feet-14,dir*328,0,1,28); break;
    case "vine": lob("thorn",.84,920,21); break;
    case "ripple":
      for (let i=0;i<2;i++) shot("orb",x,feet-18,dir*(200+i*158),0,1.4,26);
      break;
    case "dive": shot("stone",x,y,dx/.61,dy/.61-165,1,18,{gravity:540}); break;
    case "undertow": shot("orb",tx+dir*112,feet-22,-dir*264,0,1,26,{returnAfter:.64}); break;
    case "burrow": shot("stone",tx,feet+26,0,-455,.65,42,{gravity:770}); break;
    case "sting": shot("thorn",x,ty,dir*406,0,.81,17); break;
    case "sirocco":
      for (const sign of [-1,0,1]) shot("thorn",tx,feet+28,sign*122,-330,.7);
      break;
    case "relay":
      shot("javelin",x,feet-96,dir*438,0,1.1);
      shot("javelin",x,feet-14,dir*205,0,2);
      break;
    case "vault": lob("stone",.58,550,20); break;
    case "portcullis":
      for (const sign of [-1,1]) shot("stone",tx+sign*56,feet-250,0,408,.71,38);
      break;
    case "debris":
      for (const sign of [-1,1]) shot("stone",tx+sign*68,feet-276,0,72,.85,34,{gravity:880});
      break;
    case "echo": {
      const speed=300/Math.max(1,Math.hypot(dx,dy));
      const time=1/speed+.27;
      shot("orb",x,y,dx*speed,dy*speed,2*time,21,{returnAfter:time});
      break;
    }
    case "avalanche": shot("stone",tx-dir*150,feet-48,dir*307,0,1,36); break;
    case "shards":
      for (const sign of [-1,1]) shot("light",x,y,dx/.76+sign*55,dy/.76,1);
      break;
    case "root":
      for (const offset of [-69,0,69]) shot("thorn",tx+offset,feet+20,0,-198,.49,24);
      break;
    case "web":
      for (const sign of [-1,1]) shot("orb",x,y,dx/.61,dy/.61+sign*39,.9,16);
      break;
    case "seed": lob("thorn",1.15,484,32); break;
    case "statue":
      for (const sign of [-1,1]) shot("shockwave",x,feet-16,sign*244,0,1.1,30);
      break;
    case "seal": shot("orb",tx,feet-192,0,310,1.36,28,{returnAfter:.69}); break;
    case "shadow": shot("orb",tx+dir*90,ty,-dir*286,0,1.3,25); break;
    case "wisp": shot("light",x,y,dx/.78,dy/.78,1.75,19,{returnAfter:.88}); break;
    case "doubt":
      for (const sign of [-1,1]) shot("orb",tx+sign*140,ty,-sign*191,0,1.3,23);
      break;
    case "fork":
      for (const sign of [-1,1]) shot("light",tx+sign*105,feet-270,-sign*175,400,.87,24);
      break;
    case "bolt": shot("light",tx,feet-360,0,765,.58,33); break;
    case "gust": shot("orb",x,ty,dir*375,0,1.31,31,{returnAfter:.72}); break;
    case "halo":
      for (const sign of [-1,1]) shot("light",x,ty+sign*38,dir*318,0,.96,18);
      break;
    case "radiance": shot("light",tx+side*120,feet-280,-side*210,440,.82,28); break;
    case "trial":
      shot("light",tx,feet-264,0,470,.8,20);
      shot("shockwave",x,feet-18,dir*162,0,1.4,28);
      break;
  }
  if (enemy.miniGuardian && enemy.hp<=enemy.maxHp/2) {
    if (enemy.miniGuardian===1) shot("shockwave",x,feet-14,dir*172,0,1.4,24);
    if (enemy.miniGuardian===2) shot("stone",tx-dir*92,feet-280,0,265,1.2,28);
    if (enemy.miniGuardian===3) shot("orb",tx+dir*120,feet-72,-dir*125,0,1.7,19);
  }
  return shots.length ? shots : null;
}
