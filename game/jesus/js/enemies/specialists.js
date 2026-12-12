// Each regional variant shares its local animated body sheet. Its orbiting
// crest shows the attack pattern, and the warning samples the committed path.
const caster = (art, color, w, h, hp, range, tell, extra = {}) =>
  ({ art, color, w, h, hp, range, tell, speed: 62, detection: range + 90, style: "volley", ...extra });
export const SPECIALISTS = Object.freeze({
  "briar-sower": caster("zealot", "#b9f58b", 34, 52, 1, 320, .95),
  "sand-caller": caster("leaping-scorpion", "#ffbd55", 46, 32, 2, 305, 1.12),
  "relay-guard": caster("javelin", "#ff8472", 38, 60, 2, 360, 1.05),
  "crag-keeper": caster("stone-guardian", "#9ce4ff", 58, 72, 3, 340, 1.22),
  "echo-priest": caster("zealot", "#dc9bff", 36, 57, 2, 340, .96),
  "storm-oracle": caster("wraith", "#fff298", 42, 66, 2, 350, 1.1, { flying: true }),
});
export const enemyArt = type => SPECIALISTS[type]?.art || type;

function shot(type, x, y, vx, vy, life, size = 18, extra = {}) {
  return { type, x: x-size/2, y: y-size/2, w: size, h: size, vx, vy, life, ...extra };
}

// Snapshot the entire volley at the start of the tell. The marked lanes
// stay fixed even if the runner moves or reverses direction.
export function planVolley(enemy, player) {
  const x = enemy.x + enemy.w/2, y = enemy.y + enemy.h/2;
  const tx = player.x + player.w/2, feet = player.y + player.h;
  const dx = tx-x, dy = feet-player.h/2-y, dir = Math.sign(dx) || enemy.facing;
  switch (enemy.type) {
    case "briar-sower": {
      const flight = .82, gravity = 880;
      return [shot("thorn", x, y, dx/flight, dy/flight-gravity*flight/2, 1.22, 20, { gravity, terrain:true })];
    }
    case "sand-caller":
      // A fan rises from under the marked spot. Clear it to either side.
      return [-1,0,1].map(side => shot("thorn", tx+side*10, feet+24, side*102, -340, .56, 22));
    case "relay-guard":
      // Let the upper shot pass overhead before clearing the slower ankle shot.
      return [shot("javelin", x, feet-86, dir*445, 0, 1.15, 16, { terrain:true }),
              shot("javelin", x, feet-14, dir*180, 0, 2.25, 18, { terrain:true })];
    case "crag-keeper":
      return [-1,1].map(side => shot("stone", tx+side*67, feet-265, 0, 75, .84, 34, { gravity:880 }));
    case "echo-priest": {
      const speed = 305 / Math.max(1, Math.hypot(dx,dy));
      const turn = Math.min(1.52, Math.hypot(dx,dy)/305+.24);
      return [shot("orb", x, y, dx*speed, dy*speed, turn*2, 20, { returnAfter:turn, terrain:true })];
    }
    case "storm-oracle":
      // Converge on the marked lane from both sides. A vertical jump alone
      // leaves the runner exposed at the crossing point.
      return [-1,1].map(side => shot("light", tx+side*105, feet-270, -side*175, 400, .87, 24));
    default: return [];
  }
}

function jewel(ctx, x, y, r) {
  ctx.beginPath(); ctx.moveTo(x,y-r*1.45); ctx.lineTo(x+r,y);
  ctx.lineTo(x,y+r*1.45); ctx.lineTo(x-r,y); ctx.closePath();
  ctx.stroke(); ctx.fill();
  ctx.fillStyle="#fff9db";ctx.fillRect(x-1,y-r*.55,2,r*.8);
}
export function drawEnemyAccent(ctx, enemy, point, time) {
  const d = enemy.lineage || SPECIALISTS[enemy.type];
  const warning = enemy.telegraph;
  if (enemy.dead || (!d && !warning)) return;
  const progress = warning?.progress || 0;
  ctx.save();
  const x = point.x+enemy.w/2, y = point.y-(enemy.elite?48:13)+Math.sin(time*3)*2;
  if (!d) {
    // Legacy attacks now share the same countdown as the regional variants.
    ctx.lineWidth=2;ctx.strokeStyle="#431929";ctx.fillStyle="#ff9963";
    jewel(ctx,x,y,4+progress*2);
    ctx.fillStyle="#271d30";ctx.fillRect(x-19,y+10,38,5);
    ctx.fillStyle="#ff9963";ctx.fillRect(x-18,y+11,36*progress,3);
    ctx.restore();return;
  }
  ctx.lineWidth=2;ctx.strokeStyle="#2b2233";ctx.shadowColor=d.color;ctx.shadowBlur=5+progress*9;
  if (enemy.lineage) {
    // The crest warms as a champion enters its second attack pattern.
    const width=enemy.w*.56, feet=point.y+enemy.h;
    ctx.shadowBlur=0;
    ctx.strokeStyle=enemy.miniGuardian && enemy.hp<=enemy.maxHp/2?"#ff9559":d.color;
    ctx.beginPath();ctx.ellipse(x,feet,width,4+progress*3,0,0,2*Math.PI);ctx.stroke();
    if (enemy.miniGuardian && warning) {
      ctx.font="bold 12px Georgia,serif";ctx.textAlign="center";
      ctx.lineWidth=3;ctx.strokeStyle="#1e1d2a";ctx.fillStyle="#fff1c9";
      ctx.strokeText(d.name,x,y-16);ctx.fillText(d.name,x,y-16);
    }
    ctx.strokeStyle="#2b2233";ctx.lineWidth=2;
    // Idle, windup, recovery and hurt have separate crest gestures in
    // addition to the inherited body animation.
    if (enemy.aiState==="recover" || enemy.aiState==="hurt") ctx.globalAlpha=.38;
    ctx.shadowBlur=5+progress*8;
  }
  const angle = time*2, sway = Math.sin(angle)*3;
  const crests = {
    "briar-sower":[[-10,2,3],[0,-4,6],[10,2,3]],
    "sand-caller":[[-7-sway,0,5],[7+sway,0,5]],
    "relay-guard":[[-6,-5,4],[6,5,4]],
    "crag-keeper":[[-13,sway,6],[13,-sway,6]],
    "echo-priest":[[Math.cos(angle)*12,sway,4],[-Math.cos(angle)*12,-sway,4],[0,0,5]],
    "storm-oracle":[[-11,-6,3],[0,2+sway,6],[11,-6,3]],
  };
  const chapterCrest=enemy.miniGuardian===1 ? [[-9,sway,4],[0,-6,5],[9,sway,4]]
    :enemy.miniGuardian===2 ? [[-8-sway,-4,5],[8+sway,4,5]]
    :enemy.miniGuardian===3 ? [[-9,3,3],[0,-6-sway,6],[9,3,3]]
    :[[0,sway,5]];
  for (const [dx,dy,r] of enemy.miniGuardian ? chapterCrest : (crests[enemy.type] || chapterCrest)) {
    ctx.fillStyle=d.color; jewel(ctx,x+dx,y+dy,r+progress*2);
  }
  if (warning?.volley) {
    ctx.shadowBlur=0;
    for (const p of warning.volley) {
      const duration=p.returnAfter??p.life;
      for(let i=0;i<=20;i++){
        const t=duration*i/20, px=p.x+p.w/2+p.vx*t, py=p.y+p.h/2+p.vy*t+(p.gravity||0)*t*t/2;
        const r=i/20<=progress?3:1.7;
        ctx.fillStyle="#291f34";ctx.fillRect(px-r-1,py-r-1,2*r+2,2*r+2);
        ctx.fillStyle=i/20<=progress?"#fff9db":d.color;ctx.fillRect(px-r,py-r,2*r,2*r);
      }
    }
    ctx.fillStyle="#271d30";ctx.fillRect(x-19,y+10,38,5);
    ctx.fillStyle=d.color;ctx.fillRect(x-18,y+11,36*progress,3);
  }
  ctx.restore();
}
