/* Frontier biomes, city districts and cached landscape illustrations. */
(() => {
'use strict';
const themes = {
  delta: {
    name: "Tidemill Delta", city: "Wheelwater Port", square: "Tide clock",
    shore: "plank causeway", leisure: "fruit trading on the stilt porch",
    specialty: "resin", beacon: "Harbor bells", works: "Tidemill", depot: "Ferry sheds",
    gateway: "Outer quay", homes: "Stilt ward", landmark: "Waterwheel",
    adventure: "Recover the reed chart from a ferry before the tide turns.",
    crossing: "Single-file boardwalk with dry holding pads at both ends.",
    banner: "blue heron", tint: "#338C91"
  },
  caldera: {
    name: "Emberglass Caldera", city: "Cinderstep", square: "Copper court",
    shore: "basalt stair", leisure: "stone-skipping on the warm terrace",
    specialty: "iron", beacon: "Glow tower", works: "Clinker works", depot: "Ore lift",
    gateway: "Terrace gate", homes: "Tile-roof ward", landmark: "Split spire",
    adventure: "Survey a glass seam and carry a shard back to the forge.",
    crossing: "S-shaped rock shelves for a slow, shaded downhill knuckle-walk.",
    banner: "copper sun", tint: "#BE693C"
  },
  karst: {
    name: "Lantern Karst", city: "Bellvault", square: "Echo court",
    shore: "chalk arch", leisure: "watching the moth roost from a stone shelf",
    specialty: "crystal", beacon: "Lantern choir", works: "Prism hall", depot: "Basket lifts",
    gateway: "Moon arch", homes: "Gallery homes", landmark: "Star well",
    adventure: "Light three survey posts to reveal a camp shelf above the pool.",
    crossing: "Short arches chain together around a luminous central pool.",
    banner: "violet moth", tint: "#9274C1"
  },
  viaduct: {
    name: "Orchard Viaduct", city: "Boughbridge", square: "Station gardens",
    shore: "orchard ramp", leisure: "sharing pears on the old station steps",
    specialty: "iron", beacon: "Station clock", works: "Brick workshops", depot: "Fruit exchange",
    gateway: "Arcade gate", homes: "Market homes", landmark: "Glass train shed",
    adventure: "Reopen an old platform as a halfway camp for fruit expeditions.",
    crossing: "Wide platforms alternate with narrow garden walks under stone arches.",
    banner: "amber pear", tint: "#9F863C"
  }
};
const keys = ['delta','caldera','karst','viaduct'];
const styles = {
  delta: { tone:'58,147,134', base:'reed', unit:'Ferry warden', field:'recovery', factor:1.25, perk:'25% faster recovery', behavior:'Crosses marshes quickly.', icons:[61,68] },
  caldera: { tone:'169,87,54', base:'slate', unit:'Basalt guard', field:'training', factor:1.22, perk:'22% faster training', behavior:'Braces on the basalt shelves.', icons:[63,67] },
  karst: { tone:'125,101,169', base:'frost', unit:'Lantern keeper', field:'scout', factor:1.3, perk:'30% wider village scouting', behavior:'Recovers after leaving a fight in the karst.', icons:[63,68] },
  viaduct: { tone:'144,134,66', base:'orchard', unit:'Viaduct runner', field:'food', factor:1.25, perk:'25% more food', behavior:'Shares provisions with nearby allies.', icons:[65,66] }
};
for (const id of keys) themes[id].id=id;
function at(w,x,y) {
  if (x*x+y*y < 1900*1900) return null;
  const dx=Math.floor(x/2304),dy=Math.floor(y/2304);
  if (dx%2!==0) return null;
  const offset=(w.seedHash||0)%4;
  return themes[keys[((dx/2+3*dy+offset)%4+4)%4]];
}
const art = {plaza:12,gate:11,housing:2,depot:5,signal:9,works:7,landmark:0};
const template = [
  ['plaza','square',0,0],['gate','gateway',0,1],['housing','homes',-1,0],
  ['depot','depot',1,0],['signal','beacon',0,-1],['works','works',1,-1],['landmark','landmark',-1,-1]
];
function plan(w,x,y,tier) {
  const t=at(w,x,y);
  if (!t) return null;
  const halfBlocks=tier>=5?5:tier===4?4:3;
  const halfExtent=halfBlocks*124,spacing=124*(halfBlocks-1);
  const size=tier>=5?'capital':tier===4?'city':'town';
  const districts=template.slice(0,size==='capital'?7:size==='city'?6:4).map(([id,label,dx,dy])=>{
    // All anchors lie on the orthogonal street grid. Slide along connected
    // road intersections if a river crosses a peripheral district.
    const choices=[[dx,dy],[dx*.5,dy],[dx,dy*.5],[dx*.5,dy*.5],[0,0]];
    const points=choices.map(([u,v])=>({x:x+124*Math.round(u*spacing/124),y:y+124*Math.round(v*spacing/124)}));
    const point=points.find(p=>!w.waterBlocked(p.x,p.y,22))||{x,y};
    return {id,name:t[label],art:art[id],...point};
  });
  return {frontierKey:t.id,frontierBanner:t.banner,frontierSize:size,cityHalfBlocks:halfBlocks,
    footprintX:halfExtent,footprintY:halfExtent,radius:Math.ceil(halfExtent*1.31),
    name:'City of '+t.city,districts};
}
function drawBanner(c,id,x,y,scale=1,r){
  const t=themes[id];if(!t)return;
  if(window.ATSStandards)return ATSStandards.pole(c,x,y,33*scale,25*scale,15*scale,t.tint,id,
   !r||r.reducedMotion?0:r.time*4.91+x*.04);
  c.save();c.translate(x,y);c.scale(scale,scale);
  c.fillStyle='#5a4438';c.fillRect(-1,-28,2,31);
  c.fillStyle=t.tint;c.beginPath();c.moveTo(0,-28);c.lineTo(18,-26);c.lineTo(16,-12);c.lineTo(2,-15);c.closePath();c.fill();
  c.fillStyle='#f9df9e';c.beginPath();
  if(id==='caldera')c.arc(9,-21,3.5,0,Math.PI*2);
  else if(id==='viaduct'){c.ellipse(9,-19.5,3,4,0,0,Math.PI*2);c.moveTo(8,-23);c.lineTo(11,-26);c.lineTo(12,-24)}
  else if(id==='karst'){c.moveTo(3,-24);c.lineTo(9,-21);c.lineTo(15,-24);c.lineTo(12,-18);c.lineTo(8,-20);c.lineTo(6,-18)}
  else{c.moveTo(3,-23);c.lineTo(8,-21);c.lineTo(12,-24);c.lineTo(15,-23);c.lineTo(12,-22);c.lineTo(10,-18);c.lineTo(7,-19)}
  c.closePath();c.fill();c.restore();
}
window.ATSFrontierLand={at,plan,themes,drawBanner};
const W=window.ATSWorld?.prototype;
if(W){
  const discover=W._buildDiscovery;
  const names={
    delta:['Reedbank Overhang','Ferry Chart House','Stilt Market Grove','Tide Clock Lookout','Mangrove Refuge'],
    caldera:['Emberglass Vault','Crater Liftworks','Warm Terrace','Obsidian Needle','Basalt Refuge'],
    karst:['Mothlight Gallery','Basket-Lift Ruin','Star Well Garden','Lantern Shelf','Chalk Arch Refuge'],
    viaduct:['Underbridge Grotto','Orchard Signal Box','Platform Pear Grove','Railway Clocktower','Market Garden Refuge']
  };
  const kinds=['cave','ruins','grove','highground','lostApes'];
  W._buildDiscovery=function(chunk,nearby){
    const id='discovery:'+chunk.id,fresh=!this.discoveries.has(id);
    const result=discover.call(this,chunk,nearby);
    const site=fresh&&this.discoveries.get(id),t=site&&at(this,site.x,site.y);
    const index=t?kinds.indexOf(site.type):-1;
    if(index>=0){site.name=names[t.id][index];site.frontierKey=t.id}
    return result;
  };
}
const H=window.ATSHabitats;
if(H) {
  const oldLabel=H.label,oldDetail=H.detail;
  const byName=new Map(keys.map(k=>[themes[k].name,k]));
  H.label=(w,x,y,terrain)=>at(w,x,y)?.name||oldLabel(w,x,y,terrain);
  for(const id of keys) {
    const t=themes[id],s=styles[id];
    H.colors[t.name]=s.tone;
    const zones=window.ATSFrontiers?.zones;
    if(zones) zones[t.name]={habitat:t.name,id:s.base,name:s.unit,field:s.field,factor:s.factor,perk:s.perk,behavior:s.behavior};
  }
  H.detail=function(c,h,x,y,n,...args){
    const id=byName.get(h);
    if(!id)return oldDetail.call(this,c,h,x,y,n,...args);
    if(n<.58)return;
    const size=23+25*n;
    window.ATSPainted?.draw(c,styles[id].icons[n>.86?1:0],x,y+6,size,size);
    if(n>.86)paintPlace(c,id,x,y,n,false);
  };
}
// Small silhouettes are baked into the game's terrain cache. None occupies
// collision space or adds a simulation actor.
function paintPlace(c,id,x,y,n,village) {
  c.save();c.translate(x,y);const k=village?1.18:.56+.19*n;c.scale(k,k);
  const poly=(points,fill)=>{c.fillStyle=fill;c.beginPath();for(let i=0;i<points.length;i++)i?c.lineTo(...points[i]):c.moveTo(...points[i]);c.closePath();c.fill()};
  if(id==='delta'){
    poly([[-26,-4],[1,-15],[28,-2],[2,10]],'#a68152');
    poly([[-26,-4],[2,10],[2,14],[-26,0]],'#64553b');
    c.strokeStyle='#655136';c.lineWidth=2;
    for(let i=0;i<5;i++){const a=-21+i*5;c.beginPath();c.moveTo(a,-5-i*2);c.lineTo(a+23,6-i*2);c.stroke()}
    c.fillStyle='#61472e';for(const [a,b] of [[-22,0],[2,13],[23,2]])c.fillRect(a,b,3,8);
    if(village)window.ATSPainted?.draw(c,16,3,0,22,20);
  }else if(id==='caldera'){
    for(const [a,b,rad] of [[-12,1,15],[10,3,14],[2,-9,13]]){
      poly([[a-rad,b],[a-4,b-6],[a+rad,b-3],[a+6,b+4]],'#5f5660');
      poly([[a-rad,b],[a+6,b+4],[a+rad,b-3],[a+rad,b+2],[a+5,b+8],[a-rad,b+4]],'#403c48');
      poly([[a-7,b-2],[a+1,b-6],[a+4,b-5],[a-3,b]],'#d29356');
    }
  }else if(id==='karst'){
    c.fillStyle='#746c8a';c.beginPath();c.moveTo(-17,4);c.bezierCurveTo(-18,-32,15,-29,21,0);c.lineTo(14,3);c.bezierCurveTo(9,-18,-6,-25,-10,5);c.closePath();c.fill();
    c.strokeStyle='#d6d2bd';c.lineWidth=2;c.beginPath();c.moveTo(-17,1);c.bezierCurveTo(-15,-26,8,-26,17,-7);c.stroke();
    for(const [a,b] of [[-19,-13],[13,-21],[20,-11]]){c.fillStyle='#a6e3ce';c.fillRect(a,b,3,2)}
  }else{
    poly([[-25,-6],[2,-19],[27,-8],[0,5]],'#935844');
    poly([[-25,-6],[0,5],[0,9],[-25,-2]],'#c49161');
    for(const [a,b] of [[-21,-4],[-2,4],[18,-5]])poly([[a,b],[a+5,b+2],[a+5,b+12],[a,b+10]],'#795947');
    window.ATSPainted?.draw(c,19,-6,-3,17,17);
  }
  c.restore();
}
const R=window.ATSRenderer?.prototype;
if(R){
  const draw=R.drawSettlement;
  R.drawSettlement=function(c,s,...args){
    const g=this._equipmentGame;
    const t=g?.world&&at(g.world,s.x,s.y);
    if(t && s.lodge?.hp!==0)paintPlace(c,t.id,-39,15,1,true);
    return draw.call(this,c,s,...args);
  };
}
})();
