import { atlas, preparePaintings } from "../assets/painted.js";
import { JOURNEY_BY_ID, JOURNEY_NODES } from "../world/journey.js";
import { CHAPTER_ENEMIES } from "../enemies/chapter-enemies.js";
import { enemyRow } from "../enemies/painted-foes.js";
import { CELL, BOUNDS } from "../enemies/foe-frames.js";
import { CHAPTER_GUARDIANS } from "../bosses/guardians.js";
import { GUARDIAN_FRAMES } from "../bosses/guardian-frames.js";
import { drawPortrait } from "./vistas.js";

export const DODGE = {
  bramble: "Jump the thorn as it skims across the ground.",
  stampede: "Hold your jump until the low shockwave approaches.",
  vine: "Wait for the thorn to arc upward, then leave its landing spot.",
  ripple: "The fast orb overtakes the slow one. Jump over both near their crossing.",
  dive: "Keep moving when the gull drops its stone.",
  undertow: "The orb comes back. Stay clear until its second pass.",
  burrow: "Move off the marked spot before the stone erupts.",
  sting: "Jump as the scorpion uncurls its tail.",
  sirocco: "Dash sideways out of the rising fan of thorns.",
  relay: "Let the high shot pass first, then jump the slower one.",
  vault: "Step back when the guard aims, then run under the arc.",
  portcullis: "Stand between the two falling stones.",
  debris: "Two rocks fall on either side of you. Hold the center.",
  echo: "Sidestep the orb and keep its return path clear.",
  avalanche: "A rock arrives from behind. Jump above its path.",
  shards: "The two shards spread apart. Move beyond the glowing paths.",
  root: "Jump over the three roots as they rise together.",
  web: "Change height as the two orbs leave the spider.",
  seed: "The seed hangs in the air. Move away from its landing spot.",
  statue: "Jump the twin waves as they spread from the statue.",
  seal: "Step aside as the orb drops. Wait for it to rise again.",
  shadow: "Watch behind you and leap over the incoming orb.",
  wisp: "The light retraces its path. Stay off that line.",
  doubt: "Jump when the two orbs close in from opposite sides.",
  fork: "Dash to one side before the twin streaks cross.",
  bolt: "Move sideways as soon as the column lights up.",
  gust: "Clear the first gust, then make room for its return.",
  halo: "Watch both lanes and jump high over the pair.",
  radiance: "The diagonal strike switches sides. Follow the warning line.",
  trial: "Move off the falling bolt’s mark, then jump the low wave.",
};

function element(tag, text) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  return node;
}

function frameFor(id, foe, pose) {
  if (!foe) {
    const art = GUARDIAN_FRAMES[id];
    const [x, y, right, bottom] = art.poses[[0, 1, 2][pose]];
    return [atlas(art.sheet), x, y, right - x, bottom - y];
  }
  const [sheet, row] = enemyRow({lineage: foe});
  const col = [0, 2, 3][pose], [w,h] = BOUNDS[sheet-1][row][col];
  return [atlas("foes-" + sheet), (col+.5)*CELL-w/2-2, (row+1)*CELL-h-7, w+4, h+4];
}

function paintCard(canvas, id, foe, pose) {
  const [image,x,y,w,h] = frameFor(id,foe,pose);
  if (!image) return;
  const c = canvas.getContext("2d");
  drawPortrait(c,id,400,288);
  c.fillStyle = "#10233180";
  c.fillRect(0,0,400,288);
  const scale = Math.min(360/w,244/h);
  c.save();
  c.shadowColor = "#020f1f";
  c.shadowOffsetY = 6;
  c.shadowBlur = 12;
  c.drawImage(image,x,y,w,h,200-w*scale/2,265-h*scale,w*scale,h*scale);
  c.restore();
}

export function renderEnemyGuide(body,save) {
  const root=element("div"), controls=element("div"), list=element("div"), poses=element("div");
  root.className="enemy-guide";
  controls.className="guide-nav";
  list.className="guide-roster";
  poses.className="guide-poses";
  poses.setAttribute("role","group");
  poses.setAttribute("aria-label","Combat pose");
  const select=element("select");
  select.setAttribute("aria-label","Region");
  for (const n of JOURNEY_NODES) select.add(new Option((n.index+1)+" · "+n.name,n.id));
  select.value=JOURNEY_BY_ID[save.currentNode]?.id || JOURNEY_NODES[0].id;
  const prev=element("button","‹"), next=element("button","›");
  prev.setAttribute("aria-label","Previous region");
  next.setAttribute("aria-label","Next region");
  controls.append(prev,select,next);
  root.append(controls,poses,list);
  body.append(root);
  let pose=0, revision=0;
  const buttons=["Ready","Windup","Strike"].map((name,i)=>{
    const button=element("button",name);
    button.onclick=()=>{pose=i; redraw();};
    poses.append(button);
    return button;
  });
  function redraw() {
    buttons.forEach((button,i)=>button.setAttribute("aria-pressed",String(i===pose)));
    const id=select.value;
    list.querySelectorAll("canvas").forEach((canvas,i)=>paintCard(canvas,id,CHAPTER_ENEMIES[id][i],pose));
  }
  async function show() {
    const id=select.value, version=++revision;
    list.replaceChildren();
    for (const [i,actor] of [...CHAPTER_ENEMIES[id], CHAPTER_GUARDIANS[id]].entries()) {
      const card=element("article"), canvas=element("canvas");
      canvas.width=400;
      canvas.height=288;
      canvas.setAttribute("aria-hidden","true");
      const kind=element("small",i===3?"Guardian":"Champion "+(i+1));
      card.append(canvas,kind,element("h3",actor.name),
        element("p",i===3 ? actor.lesson+"." : DODGE[actor.pattern]));
      list.append(card);
    }
    redraw();
    await preparePaintings({chapter:id,guide:true});
    if (revision === version && root.isConnected) redraw();
  }
  function move(step) {
    select.selectedIndex=(select.selectedIndex+step+select.length)%select.length;
    show();
  }
  prev.onclick=()=>move(-1);
  next.onclick=()=>move(1);
  select.onchange=show;
  show();
}
