/* Apes Together Strong — illustrated canvas renderer. No external assets. */
(() => {
'use strict';
const TAU=Math.PI*2;
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));
const lerp=(a,b,t)=>a+(b-a)*t;
function hash(x,y=0){let n=Math.imul((x|0)^0x51c39,374761393)^Math.imul((y|0)+17,668265263);n=Math.imul(n^(n>>>13),1274126177);return ((n^(n>>>16))>>>0)/4294967295;}
function idHash(id){let n=0;for(const c of String(id||''))n=(Math.imul(n,31)+c.charCodeAt(0))|0;return n;}
function path(c,pts,fill,stroke,width=1){c.beginPath();pts.forEach((p,i)=>i?c.lineTo(p[0],p[1]):c.moveTo(p[0],p[1]));c.closePath();if(fill){c.fillStyle=fill;c.fill();}if(stroke){c.strokeStyle=stroke;c.lineWidth=width;c.stroke();}}
function ellipse(c,x,y,rx,ry,color,angle=0){c.beginPath();c.ellipse(x,y,rx,ry,angle,0,TAU);c.fillStyle=color;c.fill();}
function line(c,x1,y1,x2,y2,color,width=1){c.beginPath();c.moveTo(x1,y1);c.lineTo(x2,y2);c.strokeStyle=color;c.lineWidth=width;c.lineCap='round';c.stroke();}
function round(c,x,y,w,h,r,fill,stroke){c.beginPath();c.roundRect(x,y,w,h,r);if(fill){c.fillStyle=fill;c.fill();}if(stroke){c.strokeStyle=stroke;c.stroke();}}
const PALETTE={forest:['#172d2e','#193032','#1a3030','#192e33'],wetland:['#173335','#183739','#1b3537'],rocky:['#29373d','#28373c','#2d3b40'],farmland:['#2d3731','#30392f','#293830'],ruins:['#2d363d','#29343d','#303940']};
const PRIMATE_SHAPES={
 gorilla:{shoulder:19,waist:13,head:13,headY:-47,reach:27,arm:10,leg:8,face:'#727a7c',skin:'#303b43',chest:'#657174',coats:['#39454a','#48535a','#59666b'],lights:['#728086','#819096','#92a1a4'],shade:'#243138'},
 chimpanzee:{shoulder:14,waist:10,head:11,headY:-47,reach:25,arm:7,leg:6,face:'#b79e88',skin:'#705b4f',chest:'#847762',coats:['#3a3f38','#4a4e40','#5d5a46'],lights:['#747a60','#8a8c6a','#a39a73'],shade:'#29322c'},
 orangutan:{shoulder:15,waist:11,head:12,headY:-46,reach:33,arm:7.5,leg:6,face:'#806357',skin:'#5f463e',chest:'#c07845',coats:['#a54f27','#b96732','#c47d41'],lights:['#d6995b','#e5ad6e','#e9bd80'],shade:'#6d3829'},
 gibbon:{shoulder:10.5,waist:7,head:10,headY:-50,reach:37,arm:5,leg:4.5,face:'#34433c',skin:'#465244',chest:'#e5d5a5',coats:['#b9a577','#cbbb92','#968767'],lights:['#eadbb0','#f1e3c2','#c7bc96'],shade:'#736c50'},
 mandrill:{shoulder:15,waist:11,head:12,headY:-47,reach:25,arm:7.5,leg:6,face:'#877859',skin:'#555843',chest:'#c5b387',coats:['#686a47','#7b7850','#8f845b'],lights:['#a4a778','#b9b48a','#c9bd96'],shade:'#434e38'},
 capuchin:{shoulder:11,waist:8,head:11,headY:-46,reach:23,arm:5.5,leg:4.5,face:'#e3cfaa',skin:'#a18a69',chest:'#d7c395',coats:['#554432','#6a5138','#7d6041'],lights:['#9d7c52','#b09165','#c3a072'],shade:'#392f29'}
};
const PRIMATE_LOOKS=Object.fromEntries(Object.entries(PRIMATE_SHAPES).map(([species,s])=>[species,s.coats.map((fur,coatVariant)=>Object.freeze({...s,species,coatVariant,fur,light:s.lights[coatVariant]}))]));
function furGradient(c,look,mini,x=-20,y=-40,w=40,h=45){if(mini)return look.fur;const g=c.createLinearGradient?.(x,y,x+w,y+h);if(!g?.addColorStop)return look.fur;g.addColorStop(0,look.light);g.addColorStop(.42,look.fur);g.addColorStop(1,look.shade);return g}
function softShape(c,fill,outline,draw,width=.8){c.beginPath();draw();c.closePath();c.fillStyle=fill;c.fill();if(outline){c.strokeStyle=outline;c.lineWidth=width;c.lineJoin='round';c.stroke()}}
function taperedLimb(c,x,y,u,v,bend,width,fill,shade){const d=Math.hypot(u-x,v-y)||1,nx=-(v-y)/d,ny=(u-x)/d,ex=(x+u)*.5+bend,ey=(y+v)*.5-1;softShape(c,fill,shade,()=>{c.moveTo(x+nx*width,y+ny*width);c.quadraticCurveTo(ex+nx*width*.85,ey+ny*width*.85,u+nx*width*.45,v+ny*width*.45);c.quadraticCurveTo(u+nx*width*.1+2,v+ny*width*.1+2,u-nx*width*.45,v-ny*width*.45);c.quadraticCurveTo(ex-nx*width*.64,ey-ny*width*.64,x-nx*width,y-ny*width);c.quadraticCurveTo(x-ny*width,y+nx*width,x+nx*width,y+ny*width)},.8)}
class ATSRenderer {
 static fieldZoom(value){return clamp(value,.38,2.6)}
 constructor(canvas){this.canvas=canvas;this.ctx=canvas.getContext('2d',{alpha:false});this.camera={x:0,y:0,zoom:1};this.w=1;this.h=1;this.dpr=1;this.time=0;this.detailLevel=0;this.trees=[];this.apeSprites=new Map();this.humanSprites=new Map();this.corpseSprites=new Map();this.propSprites=new Map();this.glowSprites=new Map();this.beamSprites=new Map();this.groundChunks=new Map();this.groundPixels=0;this.floorCache=new Map();this.lightCache=new Map();this.entryPool=[];this.lastWorld=null;this.shake=0;this.resize();for(let i=0;i<10;i++)this.trees.push(this.makeTree(i));}
 desiredDpr(){return this.quality==='low'||this.detailLevel>=4?1:Math.min(devicePixelRatio||1,2);}
 resize(){const r=this.canvas.getBoundingClientRect();this.w=Math.max(1,r.width||this.canvas.clientWidth||innerWidth);this.h=Math.max(1,r.height||this.canvas.clientHeight||innerHeight);this.dpr=this.desiredDpr();this.canvas.width=Math.round(this.w*this.dpr);this.canvas.height=Math.round(this.h*this.dpr);this.ctx.setTransform(this.dpr,0,0,this.dpr,0,0);}
 project(x,y,z=0){return{x:this.w*.5+((x-this.camera.x)-(y-this.camera.y))*.8*this.camera.zoom,y:this.h*.53+((x-this.camera.x)+(y-this.camera.y))*.42*this.camera.zoom-z*this.camera.zoom};}
 unproject(sx,sy){const a=(sx-this.w*.5)/(.8*this.camera.zoom),b=(sy-this.h*.53)/(.42*this.camera.zoom);return{x:this.camera.x+(a+b)*.5,y:this.camera.y+(b-a)*.5};}
 visible(p,pad=100){return p.x>-pad&&p.x<this.w+pad&&p.y>-pad&&p.y<this.h+pad;}
 segmentVisible(a,b,pad=20){return Math.max(a.x,b.x)>-pad&&Math.min(a.x,b.x)<this.w+pad&&Math.max(a.y,b.y)>-pad&&Math.min(a.y,b.y)<this.h+pad;}
 renderPoint(a,z=0){let x=a.x,y=a.y;if(!a.palisadeClimb&&!(this.time-a._palisadeLandedAt<.2)&&a._lodInterval>0&&Number.isFinite(a._previousX)&&Number.isFinite(a._previousY)&&Number.isFinite(a._lodAt)){const t=clamp((this.time-a._lodAt)/a._lodInterval,0,1);x=lerp(a._previousX,x,t);y=lerp(a._previousY,y,t);}return this.project(x,y,z);}
 cacheSet(cache,key,value,limit){if(cache.size>=limit&&!cache.has(key))cache.delete(cache.keys().next().value);cache.set(key,value);return value;}
 terrain(world,x,y){const key=x+','+y;let t=this.floorCache.get(key);if(!t){try{t=world.terrain(x,y);}catch{t={biome:'forest'};}this.cacheSet(this.floorCache,key,t,8192);}return t;}
 isExplored(world,x,y){if(!world.discovered||!world.discovered.size)return true;const s=world.revealCellSize||192;return world.discovered.has(Math.floor(x/s)+','+Math.floor(y/s));}
 draw(game,dt=1/60){this.busyScene=!!game.performance?.crowdPressure||this.detailLevel>=2||(game.apes?.length||0)+(game.humans?.length||0)>=90;
 this.crowdResolution=!!game.performance?.crowdPressure&&(game.apes?.length||0)>=120;this.detailLevel=clamp(Math.max(game.performance?.qualityLevel||0,this.graphicsProfile?.detailFloor||0),0,5);if(this.dpr!==this.desiredDpr())this.resize();const c=this.ctx;this.time=game.time||this.time+dt;this.actorSpriteBudget=8;if(game.world!==this.lastWorld){this.floorCache.clear();this.lightCache.clear();this.groundChunks.clear();this.groundPixels=0;this.entryPool.length=0;this.mapTerrain=null;this.lastWorld=game.world;this.camera.x=game.king.x;this.camera.y=game.king.y;}
 const king=game.king,world=game.world,view=game.viewRadius||760;const smooth=1-Math.exp(-Math.min(dt,.08)*7);const focus=this.camera.armyFocus&&game.siege?.selected.length?this.camera.armyFocus:king;this.camera.x=lerp(this.camera.x,focus.x,smooth);this.camera.y=lerp(this.camera.y,focus.y,smooth);this.camera.zoom=ATSRenderer.fieldZoom(this.camera.zoom);
 this.shake=Math.max(this.shake,clamp(game.cannonShake||0,0,15));c.setTransform(this.dpr,0,0,this.dpr,0,0);c.fillStyle='#071216';c.fillRect(0,0,this.w,this.h);c.save();if(this.shake>0){if(!this.reducedMotion)c.translate((Math.random()-.5)*this.shake,(Math.random()-.5)*this.shake);this.shake=Math.max(0,this.shake-dt*35);}
 this._castBudget=6;this._edgeBudget=this.busyScene?2:4;
 if(!this.busyScene||this.w>(view+30)*1.5*this.camera.zoom||this.h>(view+30)*.8*this.camera.zoom)window.ATSBattlefield?.canopyEdge(this,c);
 this.drawGround(world,king,view);
 if(this.drawSettlementGround)this.drawSettlementGround(game,view);
 window.ATSCompoundArt?.ground(this,game,view);
 const kp=this.project(king.x,king.y);this.glow(c,kp.x,kp.y-30,500*this.camera.zoom,'108,174,181',.07);
 const lights=game.getLights?game.getLights():[];this.drawLights(world,lights,game);
 this.useApeAtlas=(game.apes||[]).length>(this.quality==='low'?30:70);this.useHumanAtlas=(game.humans||[]).length>35;if(this.drawCorpses)this.drawCorpses(game);
 const entries=this.drawEntries||(this.drawEntries=[]);entries.length=0;let visibleActors=1;const objects=world.getObjects(king.x,king.y,view+170)||[];
 const add=(type,a,p,dist=0)=>{const i=entries.length,e=this.entryPool[i]||(this.entryPool[i]={p:{x:0,y:0}});const wall=(type==='ape'||type==='king'||type==='human')&&world.objects?.get(a.onWallId||a.climbingWallId||a.palisadeClimb?.wallId);e.depth=p.y;
 if(wall){
   const wallY=this.project(wall.x,wall.y).y;
   // Once the climber goes over the far edge, let the parapet mask
   // the legs and then the body. Keep the mantle visible on the lip.
   const over=!!a.onWallId||a.palisadeClimb||a.siegeTransition?.stairs;
   const axis=(wall.w||20)<(wall.h||20)?'x':'y';
   const near=a[axis]>=wall[axis]-(axis==='x'?wall.w:wall.h)*.31;
   e.depth=near||over?Math.max(p.y,wallY+.2):Math.min(p.y,wallY-.2);
 }
 // A crossing can straddle two overlapping panels with different draw depths.
 // Lift only the sorting key. The actual feet stay on the simulated trajectory.
 if(a.palisadeClimb?.wallIds)for(const id of a.palisadeClimb.wallIds){
   const panel=world.objects?.get(id);if(panel)e.depth=Math.max(e.depth,this.project(panel.x,panel.y).y+.2);
 }
 e.type=type;e.a=a;e.terrainPose=null;e.p.x=p.x;e.p.y=p.y;e.dist=dist;entries.push(e);};
 for(const o of objects){if(o.hiddenRender||o.type==='rock'&&o.dead&&o.clearedBy||o.type==='tree'&&o.dead&&!o.clearedBy)continue;const dx=o.x-king.x,dy=o.y-king.y,d2=dx*dx+dy*dy;if(d2>(view+70)**2)continue;const p=this.project(o.x,o.y);if(this.visible(p,240*this.camera.zoom))add('object',o,p,d2>view*view*.64?Math.sqrt(d2):0);}
 for(const s of game.settlements||[]){const dx=s.x-king.x,dy=s.y-king.y;if(dx*dx+dy*dy<(view+(s.radius||300))**2){const p=this.project(s.x,s.y);if(this.visible(p,(s.radius||300)*this.camera.zoom+100))add('settlement',s,p);for(const hut of s.huts||[]){const hp=this.project(hut.x,hut.y);if(this.visible(hp,65*this.camera.zoom))add('hut',hut,hp);}}}
 for(const s of game.settlements||[]){if(Math.hypot(s.x-king.x,s.y-king.y)>view+(s.radius||300))continue;const structureIds=this.structureIds||(this.structureIds=new Set()),hutIds=this.hutIds||(this.hutIds=new Set());structureIds.clear();hutIds.clear();for(const hut of s.huts||[])hutIds.add(hut.id);for(const collection of [s.structures||[],s.facilities||[]])for(const structure of collection){if(structureIds.has(structure.id)||structure.kind==='lodge'||structure.kind==='barrier'||structure.kind==='lookout'&&world.objects?.has(structure.id))continue;structureIds.add(structure.id);const p=this.project(structure.x,structure.y);if(this.visible(p,(structure.kind==='spearTower'||structure.kind==='spearBattery'||structure.kind==='spearBallista'?185:110)*this.camera.zoom))add('settlementProp',structure,p);}for(const project of s.projects||[]){if(project.awaitingPlot)continue;if(hutIds.has(project.structureId)||hutIds.has(project.id))continue;const p=this.project(project.x,project.y);if(this.visible(p,95*this.camera.zoom))add('construction',project,p);}}
 for(const [type,actors,padding]of [['ape',game.apes||[],95],['human',game.humans||[],100],['vehicle',game.vehicles||[],230]])for(const a of actors){if(a.hp<=0)continue;const dx=a.x-king.x,dy=a.y-king.y;if(dx*dx+dy*dy>(view+padding)**2)continue;const p=this.renderPoint(a);if(this.visible(p,(padding+(a.wallClimbHeight||0))*this.camera.zoom)){add(type,a,p);visibleActors++;}}
 add('king',king,kp);entries.at(-1).depth+=.1;
 window.ATSUnderstory?.prepare(this,game,king,view,entries,add,dt);
 entries.sort((a,b)=>a.depth-b.depth);
 // In dense columns most adjacent depth entries only change the actor
 // transform. Preserve canvas state once per run, without reordering trees,
 // weapons, opaque walls, wading units or the King.
 const base=this.useApeAtlas&&this.drawMarcher&&this.marchReady?.()&&c.getTransform?.();
 const z=this.camera.zoom;
 let marching=false;
 for(const e of entries){
  if(base&&e.type==='ape'&&!e.terrainPose?.sea&&this.plainMarcher(e.a)){
   if(!marching){c.save();marching=true}
   c.setTransform(base.a*z,base.b*z,base.c*z,base.d*z,
    base.a*e.p.x+base.c*e.p.y+base.e,base.b*e.p.x+base.d*e.p.y+base.f);
   c.globalAlpha=e.dist>view*.8?clamp((view+70-e.dist)/(view*.2+70),0,1):1;
   if(e.terrainPose)window.ATSUnderstory.before(c,e);
   if(this.drawMarcher(c,e.a,true))continue;
  }
  if(marching){c.restore();marching=false}
  c.save();c.translate(e.p.x,e.p.y);c.scale(this.camera.zoom,this.camera.zoom);if(e.dist>view*.8)c.globalAlpha=clamp((view+70-e.dist)/(view*.2+70),0,1);
 if(e.terrainPose)window.ATSUnderstory.before(c,e);
 if(e.type==='understory')window.ATSUnderstory.draw(this,c,e.a);
 else if(e.type==='object'){if(e.a.type==='tree'){const dx=Math.abs(e.p.x-kp.x),dy=e.p.y-kp.y;if(dx<70*this.camera.zoom&&dy>0&&dy<150*this.camera.zoom)c.globalAlpha*=.38;}this.drawObject(c,e.a);}
 else if(e.type==='settlement')this.drawSettlement(c,e.a);
 else if(e.type==='hut')this.drawHut(c,e.a);
 else if(e.type==='settlementProp')this.drawSettlementProp(c,e.a);
 else if(e.type==='construction')this.drawConstruction(c,e.a);
 else if(e.type==='human'&&this.useHumanAtlas&&this.drawHumanSprite&&!(e.a.hitTimer>0)&&!(e.a.animation&&this.time<e.a.animation.start+e.a.animation.duration)&&e.a.state!=='radio')this.drawHumanSprite(c,e.a);else if(e.type==='human')this.drawHuman(c,e.a);
 else if(e.type==='vehicle')this.drawVehicle(c,e.a);
 else if(e.type==='ape'&&this.useApeAtlas&&!e.a.palisadeClimb&&!e.a.blastReaction&&!(e.a.attackTimer>0)&&!(e.a.hitTimer>0)&&!e.a.carrying&&!(e.a.climbUntil>this.time)&&!e.a.climbingWallId&&!e.a.onWallId&&!(e.a.wallClimbUntil>this.time)&&!(e.a.staggerUntil>this.time)&&!(e.a.knockbackUntil>this.time))this.drawApeSprite(c,e.a);else this.drawApe(c,e.a,e.type==='king',game.exposure||0);
 if(e.terrainPose?.sea)window.ATSUnderstory.after(this,c,e);
 c.restore();}
 if(marching)c.restore();
 this.entryPool.length=entries.length;
 window.ATSBridgeArt?.foreground(this,c,world,entries);
 window.ATSUnderstory?.canopy?.(this,c);
 for(const h of game.helis||[]){const dx=h.x-king.x,dy=h.y-king.y;if(h.hp<=0||dx*dx+dy*dy>(view+200)**2||!this.visible(this.renderPoint(h,125),200*this.camera.zoom))continue;this.drawHeli(c,h);visibleActors++;}if(game.performance?.counters)game.performance.counters.visibleActors=visibleActors;
 if(this.drawThreats)this.drawThreats(game);this.drawBullets(c,game.bullets||[]);if(this.drawSpears)this.drawSpears(game);if(this.drawSiege)this.drawSiege(game);this.drawEffects(c,game.effects||[]);this.drawAtmosphere(c,king,view,game);
 c.restore();if(this.callPreview)this.drawCallPreview(game);if(this.findSettlements)this.drawSettlementGuides(game);}
 drawCallPreview(game){const radius=this.callPreview?.radius;if(!Number.isFinite(radius)||radius<=0)return;const c=this.ctx,p=this.project(game.king.x,game.king.y),z=this.camera.zoom;c.save();c.beginPath();c.ellipse(p.x,p.y,radius*Math.SQRT2*.8*z,radius*Math.SQRT2*.42*z,0,0,TAU);c.fillStyle='rgba(229,195,116,.045)';c.fill();c.strokeStyle='#e5c374';c.lineWidth=2;c.setLineDash([9,6]);c.stroke();c.restore();}
 settlementIndicators(game){const origin=this.project(game.king.x,game.king.y),small=this.w<650,margin=small?22:28,top=Math.min(this.h*.25,small?104:110),bottom=this.h-Math.min(this.h*.22,small?78:54),left=margin,right=this.w-margin,result=[];
 for(const s of game.settlements||[]){if(!Number.isFinite(s.x)||!Number.isFinite(s.y))continue;const p=this.project(s.x,s.y),dx=p.x-origin.x,dy=p.y-origin.y,distance=Math.hypot(s.x-game.king.x,s.y-game.king.y);if(distance<45){result.push({settlement:s,x:p.x,y:p.y-75*this.camera.zoom,angle:0,distance,near:true});continue}const tx=dx>0?(right-origin.x)/dx:dx<0?(left-origin.x)/dx:Infinity,ty=dy>0?(bottom-origin.y)/dy:dy<0?(top-origin.y)/dy:Infinity,t=Math.max(0,Math.min(tx,ty));result.push({settlement:s,x:clamp(origin.x+dx*t,left,right),y:clamp(origin.y+dy*t,top,bottom),angle:Math.atan2(dy,dx),distance,near:false})}
 // Nearby bearings use separate lanes along the same edge. No destination is
 // discarded when several villages lie in the same direction.
 const groups=new Map();for(const marker of result){if(marker.near)continue;const edge=Math.abs(marker.x-left)<.1?'left':Math.abs(marker.x-right)<.1?'right':Math.abs(marker.y-top)<.1?'top':'bottom';marker.edge=edge;const group=groups.get(edge)||[];group.push(marker);groups.set(edge,group)}for(const [edge,group]of groups){const vertical=edge==='left'||edge==='right',key=vertical?'y':'x',min=vertical?top:left,max=vertical?bottom:right,gap=Math.min(small?48:62,(max-min)/Math.max(1,group.length-1));group.sort((a,b)=>a[key]-b[key]);for(let i=1;i<group.length;i++)group[i][key]=Math.max(group[i][key],group[i-1][key]+gap);if(group.length&&group.at(-1)[key]>max){group.at(-1)[key]=max;for(let i=group.length-2;i>=0;i--)group[i][key]=Math.min(group[i][key],group[i+1][key]-gap)}}return result}
 drawSettlementGuides(game){const c=this.ctx;for(const marker of this.settlementIndicators(game)){const s=marker.settlement,color=s.attack?'#efa183':'#bbd8a8';c.save();c.translate(marker.x,marker.y);if(!marker.near){c.save();c.rotate(marker.angle);path(c,[[12,0],[-7,-8],[-3,0],[-7,8]],color,'#142b27',2);c.restore()}else{path(c,[[-7,3],[-7,-4],[0,-10],[7,-4],[7,3]],null,color,2);line(c,-2,3,-2,-2,color,2)}if(s.attack){const side=marker.edge==='left'?1:marker.edge==='right'?-1:0,x=side*16,y=marker.edge==='top'?22:marker.edge==='bottom'?-22:marker.near?18:-6;c.font='700 '+(this.w<650?10:11)+'px system-ui';c.textAlign=side===1?'left':side===-1?'right':'center';c.lineWidth=3;c.strokeStyle='#071b1e';c.strokeText(s.name||'Ape village',x,y);c.fillStyle=color;c.fillText(s.name||'Ape village',x,y);c.strokeText('UNDER ATTACK',x,y+13);c.fillText('UNDER ATTACK',x,y+13)}c.restore()}}
 drawGround(world,king,radius){
 const c=this.ctx,s=72,tiles=4,span=s*tiles,z=this.camera.zoom,resolution=this.busyScene?1:Math.min(1.5,this.dpr),decoration=this.quality==='low'?1:this.detailLevel>=3?2:3;
 // Composite adjacent static chunks once at the current backing resolution.
 // Reuse the padded page while panning. Moving water, restoration, buildings,
 // lighting, units and fog are still drawn separately on every frame.
 const pad=64,scale=this.dpr,pw=Math.ceil((this.w+2*pad)*scale),ph=Math.ceil((this.h+2*pad)*scale);
 const usePage=this.busyScene&&pw*ph<=3500000;
 const key=[pw,ph,scale,z,this.quality,decoration,world.terrainVersion||0,world.chunkRevision||0,window.ATSVisualAssets?.status||''].join('/');
 const page=this.groundPage,anchor=page&&this.project(page.x,page.y);
 const sx=anchor?anchor.x-this.w*.5:0,sy=anchor?anchor.y-this.h*.53:0;
 // Test the actual coverage, so crossing an arbitrary chunk boundary does
 // not force a repaint. The king and camera may move independently.
 const reuse=usePage&&page?.world===world&&page.key===key&&Math.abs(sx)<pad-4&&Math.abs(sy)<pad-4
   &&Math.hypot(king.x-page.kingX,king.y-page.kingY)+radius<=page.radius;
 const kp=this.project(king.x,king.y);c.save();c.beginPath();c.ellipse(kp.x,kp.y,(radius+70)*Math.SQRT2*.8*z,(radius+70)*Math.SQRT2*.42*z,0,0,TAU);c.clip();
 if(reuse)c.drawImage(page.canvas,sx-pad,sy-pad,pw/scale,ph/scale);
 else{
 let target=c;
 if(usePage){
   const canvas=page?.canvas||document.createElement('canvas');
   if(canvas.width!==pw||canvas.height!==ph){canvas.width=pw;canvas.height=ph}
   target=canvas.getContext('2d');target.setTransform(1,0,0,1,0,0);target.clearRect(0,0,pw,ph);
   target.setTransform(scale,0,0,scale,pad*scale,pad*scale);
   this.groundPage={world,key,canvas,x:this.camera.x,y:this.camera.y,kingX:king.x,kingY:king.y,radius:radius+pad};
 }else this.groundPage=null;
 this.paintGroundTiles(target,world,king,usePage?this.groundPage.radius:radius,z,resolution,decoration,s,tiles,span,usePage?pad:0);
 if(usePage)c.drawImage(this.groundPage.canvas,-pad,-pad,pw/scale,ph/scale);
 }
 this.drawCurrent(c,world,king,radius,z);
 c.restore();}
 paintGroundTiles(c,world,king,radius,z,resolution,decoration,s,tiles,span,pad){
 const chunks=[];for(let bx=Math.floor((king.x-radius-70)/span);bx<=Math.floor((king.x+radius+70)/span);bx++)for(let by=Math.floor((king.y-radius-70)/span);by<=Math.floor((king.y+radius+70)/span);by++){const x=(bx+.5)*span,y=(by+.5)*span;
 // The isometric clip ellipse is a circle in world coordinates. Reject
 // chunks whose nearest corner/edge misses it, allowing for tile bleed.
 const dx=Math.max(0,Math.abs(x-king.x)-span*.5),dy=Math.max(0,Math.abs(y-king.y)-span*.5);
 if(dx*dx+dy*dy>(radius+76)**2)continue;
 const p=this.project(x,y);if(p.x < -span*.81*z-pad || p.x>this.w+span*.81*z+pad || p.y < -span*.43*z-pad || p.y>this.h+span*.43*z+pad)continue;chunks.push({bx,by,x,y,p,d2:(x-king.x)**2+(y-king.y)**2});}chunks.sort((a,b)=>a.d2-b.d2);
 // Keep the whole visible working set resident at wide zoom. Otherwise
 // near tiles evict far tiles and vice versa every frame on high-DPI screens.
 // Use discrete scales so a small camera movement can reuse the same tiles.
 const width=Math.ceil(span*1.6+4),height=Math.ceil(span*.84+4),pixelLimit=8000000;
 resolution=Math.min(resolution,Math.max(.5,Math.ceil(z*this.dpr*4)/4));
 while(resolution>.5&&Math.ceil(width*resolution)*Math.ceil(height*resolution)*Math.ceil(chunks.length/8)*8>pixelLimit)
   resolution=Math.max(.5,Math.ceil(resolution*4-1)/4);
 for(const q of chunks){const key=q.bx+','+q.by+':'+decoration+':'+resolution+':'+(world.terrainVersion||0);let cached=this.groundChunks.get(key);
 // A miss must be painted either way. Keep that first paint instead of
 // drawing the same uncached geometry again on every warm-up frame.
 if(!cached){const canvas=document.createElement('canvas');canvas.width=Math.ceil(width*resolution);canvas.height=Math.ceil(height*resolution);const sc=canvas.getContext('2d');sc.scale(resolution,resolution);sc.translate(width/2,height/2);this.drawGroundChunk(sc,world,q.bx,q.by,s,tiles,decoration);cached={canvas,width,height,pixels:canvas.width*canvas.height};while(this.groundPixels+cached.pixels>pixelLimit&&this.groundChunks.size){const oldest=this.groundChunks.keys().next().value;this.groundPixels-=this.groundChunks.get(oldest).pixels;this.groundChunks.delete(oldest);}this.groundChunks.set(key,cached);this.groundPixels+=cached.pixels;}
 this.groundChunks.delete(key);this.groundChunks.set(key,cached);c.drawImage(cached.canvas,q.p.x-cached.width*z/2,q.p.y-cached.height*z/2,cached.width*z,cached.height*z);}
 }
 drawCurrent(c,world,king,radius,z){
  if(this.reducedMotion||typeof world._riverInfo!=='function')return;
  const sparse=this.quality==='low'||this.detailLevel>=3;
  const spacing=sparse?82:48,reach=radius+90;
  for(let i=Math.floor((king.x-reach)/spacing)-1;i<=Math.ceil((king.x+reach)/spacing);i++){
   const sample=i*spacing,near=world._riverInfo(sample,king.y);
   if(near.distance>reach+100)continue;
   for(let lane=0;lane<(sparse?2:4);lane++){
    const seed=hash(i,lane),phase=(seed+this.time*(19+lane*3)/spacing)%1;
    const x=sample+spacing*phase,r=world._riverInfo(x,king.y);
    const f=(lane+.22+.56*hash(lane,i))/(sparse?2:4)*1.76-.88;
    const y=r.centerY+f*r.width,length=5+seed*10;
    const p=this.project(x,y);
    if(!this.visible(p,28*z)||world.crossingAt?.(x,y,length+3))continue;
    const ahead=world._riverInfo(x+length,y),dy=ahead.centerY+f*ahead.width-y;
    const angle=Math.atan2((length+dy)*.42,(length-dy)*.8);
    const alpha=Math.sin(phase*Math.PI)**2;
    ellipse(c,p.x,p.y,length*z,.95*z,'rgba(125,221,202,'+(.31*alpha)+')',angle);
    ellipse(c,p.x+2*z,p.y-2*z,length*.34*z,.65*z,'rgba(211,249,224,'+(.57*alpha)+')',angle);
   }
  }
 }
 drawGroundChunk(c,world,bx,by,s,tiles,decoration){const span=s*tiles,centerX=(bx+.5)*span,centerY=(by+.5)*span;c.save();path(c,[[0,-span*.42-1],[span*.8+1,0],[0,span*.42+1],[-span*.8-1,0]],null);c.clip();
 for(let ix=bx*tiles-1;ix<bx*tiles+tiles+1;ix++)for(let iy=by*tiles-1;iy<by*tiles+tiles+1;iy++){const x=(ix+.5)*s,y=(iy+.5)*s,p={x:((x-centerX)-(y-centerY))*.8,y:((x-centerX)+(y-centerY))*.42},z=1,t=this.terrain(world,x,y),n=hash(ix,iy),colors=PALETTE[t.biome]||PALETTE.forest,color=t.water?'#12303b':t.road?'#414647':colors[Math.floor(n*colors.length)%colors.length];
 const hw=s*.8,hh=s*.42;path(c,[[p.x-hw,p.y],[p.x,p.y-hh],[p.x+hw,p.y],[p.x,p.y+hh]],color);
 // Only the fallback renderer uses these material cues. Leave grass clear.
 if(!t.bridge&&!t.road&&n<.42){
   if(t.water)line(c,p.x-6,p.y,p.x+5,p.y-1,'rgba(138,211,212,.32)',1.4);
   else if(t.biome==='wetland')for(let j=-1;j<=1;j++)line(c,p.x,p.y,p.x+j*3,p.y-5-n*9,'#537467',1.5);
   else if(t.biome==='farmland')for(let j=-1;j<=1;j++)line(c,p.x-6,p.y+j*4+3,p.x+6,p.y+j*4-3,'#544d37',2);
 }
 if(t.bridge&&!this.illustratedCrossings){path(c,[[p.x-hw*.8,p.y-hh*.5],[p.x+hw*.35,p.y-hh],[p.x+hw*.8,p.y+hh*.5],[p.x-hw*.35,p.y+hh]],'#5a5b4d');for(let j=-2;j<3;j++)line(c,p.x-hw*.35+j*8*z,p.y-hh*.7-j*3*z,p.x+hw*.35+j*8*z,p.y+hh*.7-j*3*z,'#303f3f',2*z);}
 }c.restore();}
 drawLights(world,lights,game){const c=this.ctx,visible=[],jobs=[],revision=(world.navRevision||0)+':'+(world.chunkRevision||0);let losBudget=96,rayCount=0;for(let i=0;i<lights.length;i++){const l=lights[i];if(l.active===false||!l.range)continue;const p=this.project(l.x,l.y,4);if(!this.visible(p,l.range*this.camera.zoom*1.2))continue;const key=l.id||i+':'+l.kind,dir=l.dir||0;let cache=this.lightCache.get(key);if(!cache){cache={time:-Infinity,x:l.x,y:l.y,dir,range:l.range,points:[],queuedAt:this.time};this.cacheSet(this.lightCache,key,cache,512);}const dx=l.x-cache.x,dy=l.y-cache.y,expiry=.14+(idHash(key)>>>0)%5*.012;
 // Rendering has a separate ray budget from gameplay exposure/detection. A cold
 // patrol cannot trigger hundreds of obstruction tests in one render frame.
 if(!cache.job&&(this.time-cache.time>expiry||dx*dx+dy*dy>144||Math.cos(dir-cache.dir)<.993||cache.range!==l.range||cache.angle!==(l.angle||.38)||cache.revision!==revision)){cache.job={index:0,points:[],created:this.time,steps:this.quality==='low'||this.detailLevel>=4?6:(l.kind==='tower'||l.kind==='heli'?18:10)};}
 const entry={l,p,cache,key};visible.push(entry);if(cache.job){const kdx=l.x-game.king.x,kdy=l.y-game.king.y,d2=kdx*kdx+kdy*kdy;entry.priority=(l.kind==='tower'||l.kind==='heli'?45:l.kind==='alarm'?25:0)+(d2<260*260?20:0)+(cache.points.length?0:10)+(this.time-cache.job.created)*25-d2/1000000;jobs.push(entry);}}
 jobs.sort((a,b)=>b.priority-a.priority);
 for(const {l,cache}of jobs){if(losBudget<6)break;const job=cache.job;if(!job.index){job.x=l.x;job.y=l.y;job.dir=l.dir||0;job.range=l.range;job.angle=l.angle||.38;job.revision=revision;}
 while(job.index<=job.steps&&losBudget>=6){const angle=job.dir-job.angle+job.angle*2*job.index/job.steps,ux=Math.cos(angle),uy=Math.sin(angle);let range=job.range;
 if(world.lineClear){losBudget--;if(!world.lineClear(job.x,job.y,job.x+ux*range,job.y+uy*range)){let lo=10,hi=range;for(let k=0;k<5;k++){const mid=(lo+hi)/2;losBudget--;if(world.lineClear(job.x,job.y,job.x+ux*mid,job.y+uy*mid))lo=mid;else hi=mid;}range=lo;}}
 // Cache occlusion distances, never world-space beam tips. Otherwise
 // expensive ray jobs make a moving lamp snap to its old position.
 const old=cache.points[job.index];
 const before=old?lerp(old.from,old.range,clamp((this.time-cache.time)*9,0,1)):0;
 job.points.push({range,from:Math.min(range,before)});
 job.index++;rayCount++;}
 if(job.index>job.steps){cache.points=job.points;cache.time=this.time;cache.x=job.x;cache.y=job.y;cache.dir=job.dir;cache.range=job.range;cache.angle=job.angle;cache.revision=job.revision;cache.job=null;}}
 // Hundreds of overlapping search cones should not bleach a firefight.
 // Preserve the normal contrast when sneaking past a handful of guards.
 const torchAlpha=clamp(1/(1+Math.max(0,visible.length-6)*.045),.23,1);
 for(const {l,p,cache}of visible){
 const dir=l.dir||0,handheld=l.kind==='flashlight',strength=handheld?torchAlpha:1;if(!cache.points.length){this.glow(c,p.x,p.y,17*this.camera.zoom,l.kind==='heli'?'172,214,221':'238,225,163',.45);continue;}
 const far=this.project(l.x+Math.cos(dir)*l.range,l.y+Math.sin(dir)*l.range),col=l.kind==='heli'?'172,214,221':l.kind==='alarm'?'235,85,59':'238,225,163';let beam=this.beamSprites.get(col);if(!beam){beam=document.createElement('canvas');beam.width=128;beam.height=8;const sc=beam.getContext('2d'),g=sc.createLinearGradient(0,0,128,0);g.addColorStop(0,`rgba(${col},.27)`);g.addColorStop(.55,`rgba(${col},.13)`);g.addColorStop(1,`rgba(${col},.025)`);sc.fillStyle=g;sc.fillRect(0,0,128,8);this.cacheSet(this.beamSprites,col,beam,8);}
 c.save();
 if(!handheld&&!this.busyScene)c.globalCompositeOperation='screen';
 c.globalAlpha*=strength;
 c.beginPath();c.moveTo(p.x,p.y);
 const spread=l.angle||.38,step=2*spread/(cache.points.length-1),cos=Math.cos(step),sin=Math.sin(step);
 let u=Math.cos(dir-spread),v=Math.sin(dir-spread);
 const mix=clamp((this.time-cache.time)*9,0,1);
 for(const q of cache.points){
  // Obstructions close immediately. New patches of open ground fade in.
  const len=Math.min(l.range,lerp(q.from,q.range,mix)),tip=this.project(l.x+u*len,l.y+v*len);
  c.lineTo(tip.x,tip.y);
  const next=u*cos-v*sin;v=v*cos+u*sin;u=next;
 }
 c.closePath();c.strokeStyle=`rgba(${col},.07)`;c.lineWidth=1;c.stroke();c.clip();c.translate(p.x,p.y);const len=Math.hypot(far.x-p.x,far.y-p.y);c.rotate(Math.atan2(far.y-p.y,far.x-p.x));c.drawImage(beam,0,-l.range*this.camera.zoom*2,len,l.range*this.camera.zoom*4);c.restore();this.glow(c,p.x,p.y,17*this.camera.zoom,col,.45*strength);}if(game.performance?.counters){game.performance.counters.renderLosTests=96-losBudget;game.performance.counters.renderRays=rayCount;}}
 makeTree(seed){const cv=document.createElement('canvas');cv.width=166;cv.height=205;const c=cv.getContext('2d');const n=hash(seed);ellipse(c,83,185,38,12,'rgba(0,7,10,.28)');path(c,[[75,184],[77,103],[88,101],[93,187]],'#344641','#142829',2);line(c,84,181,83,116,'#526456',2);line(c,82,146,62,129,'#344b42',6);line(c,86,143,108,114,'#344b42',5);
 const g=c.createLinearGradient(0,35,0,163);g.addColorStop(0,seed%3?'#294f49':'#29484d');g.addColorStop(.5,'#1e3e3b');g.addColorStop(1,'#112b2d');
 const pts=[];for(let i=0;i<23;i++){const a=i/23*TAU,r=.8+hash(seed*13,i)*.24;pts.push([83+Math.cos(a)*65*r,96+Math.sin(a)*65*r]);}path(c,pts,g,'#0d2427',3);
 for(let i=0;i<14;i++){const a=hash(seed*17,i)*TAU,r=hash(seed*19,i)*43;const x=83+Math.cos(a)*r,y=88+Math.sin(a)*r;ellipse(c,x,y,18+hash(seed,i)*14,11+hash(i,seed)*12,i%3===0?'rgba(57,96,79,.44)':'rgba(27,62,58,.50)',a*.3);if(i%2===0)line(c,x-8,y-7,x+8,y-10,'rgba(94,126,103,.18)',2);}
 for(let i=0;i<18;i++){const x=83+(hash(seed*4,i)-.5)*98,y=60+hash(seed*6,i)*70;line(c,x,y,x+4,y-3,'rgba(114,152,119,.14)',1);}return cv;}
 drawObject(c,o){const type=o.type;if(o.dead){if(type==='cage'||type==='gate'||type==='wall'||type==='tower')this.drawRubble(c,o);else if(type!=='tree'&&type!=='berry')this.drawRubble(c,o);return;}
 switch(type){case'tree':{const v=(idHash(o.id)>>>0)%10;const size=clamp((o.r||27)/30,.58,1.22);c.drawImage(this.trees[v],-83*size,-186*size,166*size,205*size);break;}
 case'rock':this.drawRock(c,o);break;
 case'berry':this.drawBerry(c,o);break;
 case'cage':this.drawCage(c,o);break;
 case'gate':this.drawGate(c,o);break;
 case'wall':this.drawWall(c,o);break;
 case'tower':this.drawTower(c,o);break;
 case'alarm':this.drawAlarm(c,o);break;
 case'radio':this.drawRadio(c,o);break;
 case'fuel':this.drawFuel(c,o);break;
 case'depot':this.drawBuilding(c,o,'depot');break;
 case'barracks':this.drawBuilding(c,o,'barracks');break;
 case'house':this.drawBuilding(c,o,'house');break;
 case'vehicle':this.drawVehicle(c,o);break;
 default:this.drawRock(c,o);}
 if(o.hp>0&&o.maxHp&&o.hp<o.maxHp&&type!=='tree'&&type!=='berry')this.health(c,o.hp/o.maxHp,-(type==='tower'?110:type==='cage'?48:60),34,'#d7ae6b');}
 drawRock(c,o){const s=clamp((o.r||25)/24,.7,1.8);c.save();c.scale(s,s);ellipse(c,0,3,28,11,'rgba(1,13,17,.36)');path(c,[[-30,-3],[-22,-25],[-6,-34],[17,-29],[30,-12],[25,4],[5,12],[-21,7]],'#34484b','#182f34',2);path(c,[[-22,-25],[-6,-34],[17,-29],[7,-10],[-16,-12]],'#526163');path(c,[[7,-10],[17,-29],[30,-12],[25,4],[5,12]],'#2a3e43');line(c,-13,-21,-6,-10,'#667572',1.3);path(c,[[-27,0],[-14,-7],[-6,1],[-20,7]],'#3f5b47');c.restore();}
 drawBerry(c,o){ellipse(c,0,0,18,7,'rgba(4,17,18,.3)');for(let i=0;i<5;i++)ellipse(c,(i-2)*6,-5-Math.sin(i)*5,10,8,i%2?'#285747':'#32654c',i*.5);for(let i=0;i<4;i++){const x=(i-1.5)*7,y=-11+(i%2)*7;ellipse(c,x,y,2.8,2.8,'#99bd70');ellipse(c,x-.6,y-1,1,1,'#e8db99');}if(o.amount===0)c.globalAlpha*=.6;}
 drawCage(c,o){const w=clamp((o.w||62)*.6,25,70),h=clamp((o.h||50)*.3,12,35),top=-43;ellipse(c,0,4,w+9,h+5,'rgba(2,10,13,.4)');path(c,[[-w,0],[0,-h],[w,0],[0,h]],'#344440','#162a2c',2);const count=o.count??o.prisoners??3;const visible=Math.min(4,typeof count==='number'?count:3);for(let i=0;i<visible;i++){const x=(i-(visible-1)/2)*12;this.drawApeMini(c,x,-10-(i%2)*4,.36,{id:o.id+'-captive-'+i,species:Object.keys(PRIMATE_LOOKS)[(idHash(o.id+':'+i)>>>0)%6],coatVariant:(idHash(o.id+':shade:'+i)>>>0)%3});}path(c,[[-w,0],[-w,top],[0,top-h],[0,-h]],'rgba(110,145,139,.08)','#75908a',2);path(c,[[0,-h],[0,top-h],[w,top],[w,0]],'rgba(130,153,138,.04)','#819387',2);path(c,[[-w,top],[0,top-h],[w,top],[0,top+h]],'rgba(109,133,127,.13)','#90a398',2);
 for(let i=0;i<=5;i++){const t=i/5;line(c,-w+t*w,t*-h, -w+t*w,top-t*h,'#637b76',2);line(c,t*w,-h+t*h,t*w,top-h+t*h,'#70877d',2);}line(c,-w,top/2,0,top/2-h,'#687e75',1.6);line(c,0,top/2-h,w,top/2,'#687e75',1.6);round(c,-5,-21,10,10,2,'#a7a384','#283a38');ellipse(c,0,-17,1.5,2,'#20302c');
 }
 drawApeMini(c,x,y,s,appearance={}){const a=typeof appearance==='object'&&appearance?appearance:{id:'mini',species:'chimpanzee',coatVariant:1};c.save();c.translate(x,y);c.scale(s,s);this.drawPrimateGeometry(c,a,{mini:true,walk:a.moving&&!this.reducedMotion?Math.sin(this.time*this.primateTempo(a)+(a.phase||0)):0,young:a.state==='young'||a.age!=null&&a.age<20});c.restore();}
 drawGate(c,o){const w=clamp((o.w||90)*.55,35,95);ellipse(c,0,4,w,12,'rgba(0,8,10,.3)');path(c,[[-w,0],[-w,-44],[w,-44],[w,0]],'#354745','#172d31',3);for(let i=-w+5;i<w;i+=9)line(c,i,-40,i,-3,'#53615a',3);line(c,-w,-34,w,-34,'#7a8170',3);line(c,-w,-13,w,-13,'#6f7463',3);line(c,-w,-40,w,-6,'#798172',2);line(c,-w,-6,w,-40,'#798172',2);round(c,-5,-26,10,12,2,'#b5a66c');for(const x of[-w-4,w+4])round(c,x-5,-53,10,60,2,'#566258','#253b3a');}
 drawWall(c,o){const w=clamp((o.w||70)*.55,20,110);ellipse(c,0,3,w,10,'rgba(0,7,10,.26)');path(c,[[-w,0],[-w,-35],[w,-35],[w,0]],'#3c4c48','#253933',2);for(let x=-w+4;x<w;x+=9)line(c,x,0,x,-35,'#607160',2);for(let x=-w;x<w;x+=16)path(c,[[x,-35],[x+5,-43],[x+10,-35]],'#46574e');line(c,-w,-12,w,-12,'#87917b',2);line(c,-w,-30,w,-30,'#7a8874',2);}
 drawTower(c,o){ellipse(c,0,3,29,13,'rgba(0,6,8,.4)');for(const x of[-20,20]){line(c,x,0,x*.7,-90,'#52615a',5);line(c,x,0,-x*.7,-87,'#3d504a',3);}for(let y=-10;y>-75;y-=10)line(c,-4,y,4,y,'#7e8870',2);path(c,[[-27,-87],[0,-101],[27,-87],[0,-73]],'#65736a','#2e413c',2);path(c,[[-27,-87],[-27,-103],[0,-116],[27,-103],[27,-87]],'#445a52','#738171',1.5);path(c,[[-32,-109],[0,-125],[32,-109],[0,-95]],'#677264','#233d38',2);
 const dir=o.dir??o.angle??this.time*.35;ellipse(c,0,-110,10,7,'#353e39');c.save();c.translate(0,-113);c.rotate(Math.sin(dir)*.4);round(c,-11,-5,23,10,3,'#b1b19a','#324943');ellipse(c,11,0,4,5,'#fff0a7');c.restore();this.glow(c,9,-114,25,'238,222,158',.3);}
 drawAlarm(c,o){ellipse(c,0,1,14,7,'rgba(0,8,9,.3)');round(c,-4,-48,8,50,1,'#63736a');round(c,-12,-39,24,24,3,'#4b5d53','#879081');round(c,-8,-33,16,6,1,'#243c36');for(let i=0;i<3;i++)line(c,-7,-24+i*3,7,-24+i*3,'#839684',1);const alert=o.active||o.alert||o.alarming;ellipse(c,0,-46,8,5,alert?'#ef684c':'#bc6953');ellipse(c,0,-50,6,5,alert?'#ff9472':'#954f44');if(alert)this.glow(c,0,-48,34,'255,88,56',.3+Math.sin(this.time*7)*.15);}
 drawRadio(c,o){ellipse(c,0,2,28,12,'rgba(0,7,9,.3)');for(let i=0;i<2;i++)line(c,i?20:-20,2,0,-98,'#77867a',3);line(c,-17,-12,17,-12,'#4f675d',2);line(c,-11,-45,11,-45,'#4f675d',2);line(c,0,-98,0,-119,'#a6aa8e',2);for(let i=0;i<3;i++)line(c,-16+i*3,-102+i*8,16-i*3,-102+i*8,'#96a08a',2);round(c,-14,-22,28,24,3,'#53685b','#92a08a');ellipse(c,7,-14,2,2,'#dcb975');ellipse(c,0,-118,3,3,'#dd7e69');if(Math.sin(this.time*3)>.5)this.glow(c,0,-118,13,'255,115,86',.3);}
 drawFuel(c,o){ellipse(c,0,1,22,10,'rgba(0,7,9,.3)');for(let i=0;i<2;i++){const x=(i-.5)*18;round(c,x-9,-29,18,31,5,'#715d48','#263c39');ellipse(c,x,-29,9,4,'#91826b');line(c,x-8,-20,x+8,-20,'#4c4f40',2);line(c,x-8,-8,x+8,-8,'#4c4f40',2);path(c,[[x,-18],[x-3,-12],[x+3,-12]],'#e4b26b');}}
 drawBuilding(c,o,kind){const w=kind==='barracks'?62:kind==='depot'?70:47,h=kind==='house'?39:45,height=kind==='house'?52:43;ellipse(c,0,7,w+15,h*.48,'rgba(0,5,9,.34)');path(c,[[-w,0],[-w,-height],[0,-height+h*.46],[0,h*.46]],'#45534e','#263b37',2);path(c,[[0,h*.46],[0,-height+h*.46],[w,-height],[w,0]],'#354d49','#263b37',2);path(c,[[-w,-height],[0,-height-h*.55],[w,-height],[0,-height+h*.46]],kind==='house'?'#6c715e':'#65796c','#283f3b',2);for(let i=-w+10;i<w;i+=14)line(c,i,-height+Math.abs(i)*.18-13,i+35,-height+Math.abs(i)*.18+3,'rgba(39,62,53,.38)',1.5);
 round(c,-35,-28,18,24,1,'#213934','#778379');round(c,20,-26,20,16,2,kind==='house'?'#9e9c61':'#829279','#283f3b');line(c,30,-26,30,-11,'#2f463c',2);line(c,20,-18,40,-18,'#2f463c',2);if(kind==='depot'){round(c,-44,-30,31,33,1,'#536459','#84917d');for(let y=-26;y<0;y+=6)line(c,-43,y,-14,y,'#2f4841',1);}if(kind==='house')this.glow(c,30,-18,26,'208,190,111',.15);}
 drawRubble(c,o){ellipse(c,0,1,28,11,'rgba(2,12,15,.25)');for(let i=0;i<7;i++){const n=hash(idHash(o.id),i),x=(n-.5)*53,y=(hash(i,idHash(o.id))-.5)*16;path(c,[[x-9,y],[x-3,y-6],[x+10,y-1],[x+5,y+4]],i%2?'#48524a':'#6d6957','#293c35',1);}if(o.type==='cage'){line(c,-22,-16,18,-3,'#769087',2);line(c,-9,-18,14,2,'#70867c',2);}}
 primateLook(a={},king=false){const species=king||a.id==='king'?'gorilla':Object.hasOwn(PRIMATE_LOOKS,a.species)?a.species:Object.keys(PRIMATE_LOOKS)[(idHash(a.id||'ape')>>>0)%6],coatVariant=Number.isFinite(a.coatVariant)?clamp(Math.round(a.coatVariant),0,2):typeof a.fur==='number'?Math.min(2,Math.floor(clamp(a.fur,0,1)*3)):(idHash(a.id||species)>>>0)%3;return PRIMATE_LOOKS[species][coatVariant];}
 drawPrimateHand(c,x,y,look,mini=false,foot=false){const w=foot?look.leg*.86:look.arm*.55+1;ellipse(c,x,y,w,foot?3.5:4.5,look.skin,foot?-.08:.12);ellipse(c,x+1,y-1,w*.72,foot?1.5:2.1,look.face);if(!mini){for(let i=0;i<3;i++)line(c,x-w*.55+i*w*.5,y+.2,x-w*.6+i*w*.5,y+(foot?2.2:3),'rgba(18,25,25,.55)',.8);ellipse(c,x-w*.84,y-.5,1.8,2.3,look.skin)}}
 primateTempo(a){return ({gorilla:7.2,orangutan:6,chimpanzee:10.5,gibbon:8.8,capuchin:13,mandrill:10}[a.species]||7.2)*(window.ATSCommandAnimation?.tempo(a,this._commandGame,this.time)||1)}
 drawPrimateGeometry(c,a={},options={}){
  const king=!!options.king,look=this.primateLook(a,king),species=look.species,mini=!!options.mini,young=!!options.young,walk=options.walk||0,attack=options.attack||0,pose=options.pose,progress=options.progress??1,rest=!attack&&['rest','social','groom','sleep','resting','socializing','grooming','sleeping'].includes(a.activity),fur=furGradient(c,look,mini),cycle=this.reducedMotion?0:this.time*this.primateTempo(a)+(a.phase||0),stride=a.moving&&!rest&&!attack&&!this.reducedMotion?1:0,climbing=!!(a.siegeTransition&&!a.siegeTransition.stairs||a.climbingVehicleId&&a.climbUntil>this.time),bound=species==='gibbon'?4.8:species==='capuchin'?2.5:1.4,bob=rest?4:stride?-Math.abs(Math.sin(cycle))*bound:Math.abs(walk)*-1.1;
  const commandOrder=a._commandFallbackOrder||window.ATSCommandAnimation?.orderFor(a,this._commandGame,this.time),guard=!a.moving&&['hold','defend'].includes(commandOrder),cry=window.ATSCommandAnimation?.response(a,this._commandGame,this.time)?.order==='charge';
  c.save();c.translate(stride*Math.sin(cycle)*.6,bob);const crouch=stride&&!climbing&&['gorilla','chimpanzee','mandrill','capuchin'].includes(species);if(crouch){c.transform(1,0,-.12, .85,0,0)}
  if(!attack&&!climbing&&guard)c.scale(species==='gorilla'?1.06:1.03,species==='gorilla'?.92:.96);else if(!attack&&!climbing&&stride&&['charge','retreat','attack'].includes(commandOrder))c.transform(1,0,-.07,.98,0,0);
  if(species==='capuchin'){c.beginPath();c.moveTo(-8,-18);const sway=stride*Math.sin(cycle+.8)*7;c.bezierCurveTo(-31,-6+sway,-49,-12+sway,-46,-31+sway);c.bezierCurveTo(-43,-49+sway,-25,-44+sway,-30,-33+sway);c.strokeStyle=look.shade;c.lineWidth=6;c.lineCap='round';c.stroke();c.strokeStyle=look.fur;c.lineWidth=4;c.stroke();if(!mini){c.strokeStyle=look.light;c.lineWidth=1;c.stroke()}}
  else if(species==='mandrill'){c.beginPath();c.moveTo(-10,-19);c.quadraticCurveTo(-23,-21,-26,-10);c.strokeStyle=look.shade;c.lineWidth=5;c.lineCap='round';c.stroke();c.strokeStyle=look.fur;c.lineWidth=3;c.stroke()}
  const reach=stride?species==='gibbon'?7:5:2.6,lift=stride?Math.max(0,Math.cos(cycle))*5:0;const leftFoot={x:-7+walk*reach,y:1-lift},rightFoot={x:8-walk*reach,y:2-(stride?Math.max(0,-Math.cos(cycle))*5:0)};
  taperedLimb(c,-6,-17,leftFoot.x,leftFoot.y-2,-3,look.leg*.65,look.shade,look.shade);taperedLimb(c,7,-16,rightFoot.x,rightFoot.y-2,3,look.leg*.72,fur,look.shade);
  this.drawPrimateHand(c,leftFoot.x,leftFoot.y,look,mini,true);this.drawPrimateHand(c,rightFoot.x,rightFoot.y,look,mini,true);
  softShape(c,fur,look.shade,()=>{c.moveTo(-look.shoulder,-35);c.bezierCurveTo(-look.shoulder-4,-27,-look.waist-3,-14,-look.waist,-11);c.quadraticCurveTo(0,-6,look.waist+2,-13);c.bezierCurveTo(look.shoulder+5,-24,look.shoulder+3,-36,look.shoulder-3,-40);c.quadraticCurveTo(0,-49,-look.shoulder,-35)},1);
  if(king){softShape(c,'#8d9a9e',null,()=>{c.moveTo(-20,-34);c.bezierCurveTo(-21,-48,-5,-49,8,-40);c.quadraticCurveTo(17,-41,22,-29);c.lineTo(13,-27);c.quadraticCurveTo(-1,-42,-20,-34)});if(!mini)for(let i=0;i<7;i++)line(c,-16+i*4,-37-Math.sin(i*.55)*5,-13+i*4,-33-Math.sin(i*.55)*5,i%2?'#c1cacc':'#6f8289',1.2)}
  const chestColor=species==='gorilla'?king?'#65757a':look.chest:species==='orangutan'?look.chest:species==='gibbon'||species==='capuchin'?look.chest:look.light;
  softShape(c,chestColor,null,()=>{c.moveTo(-look.shoulder*.53,-34);c.quadraticCurveTo(4,-39,look.shoulder*.66,-29);c.quadraticCurveTo(look.waist+1,-17,3,-13);c.quadraticCurveTo(-8,-17,-look.shoulder*.53,-34)});
  if(species==='gorilla'){ellipse(c,4,-27,look.shoulder*.42,11,look.shade,-.1);line(c,-7,-25,1,-27,'rgba(169,186,187,.32)',1.1)}
  let left={x:-look.reach*.83,y:(species==='orangutan'||species==='gibbon'?5:0)+walk*3},right={x:look.reach*.9,y:(species==='orangutan'?5:0)-walk*3};
  if(stride&&!climbing){const swing=Math.sin(cycle),plant=Math.cos(cycle);if(species==='gibbon'){left={x:-look.reach*.85-swing*5,y:-28+plant*13};right={x:look.reach*.9+swing*5,y:-28-plant*13}}else{const span=species==='orangutan'?7:10;left={x:-look.reach*.83+swing*span,y:3-Math.max(0,plant)*9};right={x:look.reach*.9-swing*span,y:3-Math.max(0,-plant)*9}}}
  if(attack&&pose==='throw'){const t=progress*.8;right=t<.16?{x:16,y:-10}:t<.36?{x:-18,y:-65}:t<.46?{x:39,y:-57}:t<.64?{x:27,y:-21}:{x:look.reach*.9,y:0};left={x:-18,y:-14};if(t<.42)ellipse(c,right.x,right.y-2,3.2,2.5,'#b5ad92')}else if(attack&&pose==='rally'){left={x:-25,y:-22};right={x:25,y:-22};}else if(attack){if(pose==='overhead'||pose==='slam'){const lift=progress<.45?progress/.45:Math.max(0,1-(progress-.45)/.38);left={x:-14,y:-5-lift*59};right={x:18,y:-5-lift*60}}else if(pose==='uppercut')right={x:look.reach*.7+attack*.8,y:-7-attack*3.2};else if(pose==='backhand'){left={x:-15+attack*3.5,y:-6-attack*1.8};right={x:17,y:-16}}else if(pose==='tackle'){left={x:attack-18,y:-9-attack};right={x:24+attack*1.2,y:-8-attack}}else right={x:look.reach*.8+attack*1.7,y:-5-attack*1.6};}
  if(rest){left.x+=5;left.y-=8;right.x-=6;right.y-=8}if(!attack&&(climbing||a.climbingWallId&&a.wallClimbUntil>this.time)){left={x:-17-Math.sin(cycle)*4,y:-57-Math.sin(cycle)*11};right={x:19+Math.sin(cycle)*4,y:-57+Math.sin(cycle)*11}}else if(!attack&&(a.carrying==='wood'||a._carryingWood)){left={x:-17,y:-25};right={x:19,y:-21}}else if(!attack&&guard){left={x:-18,y:a.shield?.hp>0?-34:-18};right={x:20,y:a.shield?.hp>0?-29:-20}}else if(!attack&&cry&&!this.reducedMotion){left={x:-22,y:species==='gorilla'?-28:-53};right={x:24,y:species==='gorilla'?-34:-55}}
  taperedLimb(c,-look.shoulder+2,-34,left.x,left.y,-5,look.arm*.7,look.shade,look.shade);taperedLimb(c,look.shoulder-1,-34,right.x,right.y,6,look.arm*.74,fur,look.shade);
  softShape(c,look.fur,look.shade,()=>{c.moveTo(-look.shoulder-2,-39);c.quadraticCurveTo(-look.shoulder-look.arm*1.2,-35,-look.shoulder-look.arm*.8,-29);c.quadraticCurveTo(-look.shoulder-2,-22,-look.shoulder+look.arm*.4,-27);c.quadraticCurveTo(-look.shoulder+look.arm*.65,-34,-look.shoulder-2,-39)},.7);softShape(c,fur,look.shade,()=>{c.moveTo(look.shoulder-4,-39);c.quadraticCurveTo(look.shoulder+look.arm*.8,-39,look.shoulder+look.arm*.95,-30);c.quadraticCurveTo(look.shoulder+look.arm*.65,-25,look.shoulder-2,-27);c.quadraticCurveTo(look.shoulder-look.arm*.7,-30,look.shoulder-4,-39)},.7);if(!mini){c.beginPath();c.moveTo(look.shoulder-2,-36);c.quadraticCurveTo(look.shoulder+look.arm*.52,-35,look.shoulder+look.arm*.48,-31);c.strokeStyle=look.light;c.lineWidth=1.1;c.stroke()}
  if(!mini){line(c,look.shoulder+1,-31,(look.shoulder+right.x)*.5+4,(-34+right.y)*.5,look.light,1.4);const strands=species==='orangutan'?7:4;for(let i=0;i<strands;i++){const y=-33+i*3.4,x=-look.shoulder-1+Math.sin(i)*1.4;line(c,x,y,x-2+(i%2),y+(species==='orangutan'?8:3),i%2?look.light:look.fur,1.2)}for(let i=0;i<3;i++)line(c,2+i*3,-24+i*2,4+i*3,-20+i*2,'rgba(232,222,183,.2)',.85)}
  this.drawPrimateHand(c,left.x,left.y,look,mini);this.drawPrimateHand(c,right.x,right.y,look,mini);
  if(!mini){for(let i=0;i<6;i++){const x=-look.waist+i*look.waist*.36,y=-18-Math.sin(i*1.4)*3;line(c,x,y,x-1.5,y+(species==='orangutan'?7:3.5),i%2?look.light:look.shade,.85)}line(c,-look.shoulder+2,-37,-look.shoulder+7,-40,look.light,1.5);ellipse(c,5,-19,look.waist*.5,3,'rgba(10,22,22,.13)')}
  const hy=look.headY+walk*.35,hr=look.head*(young?1.08:1),cheeks=species==='orangutan'&&!young;
  if(cheeks)for(const side of [-1,1]){ellipse(c,side*11,hy+1,9,13,look.shade,side*.17);ellipse(c,side*12,hy,6.6,10,look.fur,side*.15);if(!mini)for(let i=0;i<3;i++)line(c,side*(12+i),hy-5+i*4,side*(15+i*.3),hy+1+i*4,look.light,.8)}
  if(species==='mandrill'){ellipse(c,-9,hy+4,10,14,look.chest,-.25);ellipse(c,10,hy+4,10,14,look.chest,.25)}else if(species==='chimpanzee'||species==='capuchin')for(const side of [-1,1]){ellipse(c,side*(hr*.92),hy+1,4.5,5,look.fur);ellipse(c,side*(hr*.96),hy+1,2.8,3.2,look.face)}
  softShape(c,fur,look.shade,()=>{c.moveTo(-hr,hy+4);c.bezierCurveTo(-hr-3,hy-8,-hr*.65,hy-hr-2,0,hy-hr-2);c.quadraticCurveTo(2,hy-hr-6,5,hy-hr-1);c.bezierCurveTo(hr+6,hy-hr+1,hr+4,hy+7,hr*.4,hy+11);c.quadraticCurveTo(-hr*.65,hy+13,-hr,hy+4)},.85);
  if(species==='gibbon'){ellipse(c,1,hy+1,hr*.93,hr*.95,look.chest);ellipse(c,2,hy+2,hr*.69,hr*.8,look.face);ellipse(c,3,hy+6,5,3.8,look.skin)}
  else if(species==='capuchin'){ellipse(c,1,hy+2,hr*.9,hr*.86,look.face);softShape(c,look.shade,null,()=>{c.moveTo(-10,hy-3);c.quadraticCurveTo(-12,hy-13,0,hy-14);c.quadraticCurveTo(11,hy-13,12,hy-3);c.quadraticCurveTo(7,hy-6,3,hy-3);c.quadraticCurveTo(0,hy-8,-3,hy-3);c.quadraticCurveTo(-6,hy-6,-10,hy-3)});ellipse(c,3,hy+6,5,3.5,look.skin)}
  else if(species==='mandrill'){ellipse(c,2,hy+5,8,12,look.shade);for(const side of [-1,1]){ellipse(c,2+side*5,hy+6,3.4,8.5,'#71a9ba',side*.13);if(!mini)for(let i=0;i<3;i++)line(c,2+side*3.7,hy+1+i*4,2+side*7,hy+2+i*4,'#b2d1cd',.8)}softShape(c,'#d96d54',null,()=>{c.moveTo(1,hy-3);c.quadraticCurveTo(5,hy+2,5,hy+13);c.quadraticCurveTo(2,hy+16,-1,hy+12);c.quadraticCurveTo(0,hy+3,1,hy-3)});ellipse(c,2,hy+17,5,5,look.chest)}
  else {softShape(c,look.face,null,()=>{c.moveTo(-hr*.68,hy-3);c.quadraticCurveTo(-4,hy-9,1,hy-3);c.quadraticCurveTo(8,hy-9,hr*.83,hy);c.quadraticCurveTo(hr,hy+10,4,hy+12);c.quadraticCurveTo(-hr*.72,hy+10,-hr*.68,hy-3)});ellipse(c,4,hy+6,species==='gorilla'?8:7,5.5,look.skin);ellipse(c,4,hy+5,species==='gorilla'?6:5.5,3.6,look.face)}
  const eyeY=hy-1,eyeColor=king?'#f0c976':species==='gibbon'||species==='capuchin'?'#f4e6c4':'#e5ccb0',blink=!mini&&!a._atlas&&!this.reducedMotion&&((this.time*.27+(idHash(a.id)>>>0)%29/29)%1)<.028;
  for(const x of [-3.5,6.5]){ellipse(c,x,eyeY,young?2.1:1.9,blink?.35:1.5,'#182829');if(!blink){ellipse(c,x+.3,eyeY-.1,1.05,1.15,eyeColor);ellipse(c,x+.55,eyeY-.2,.52,.8,'#26302a');if(!mini)ellipse(c,x+.25,eyeY-.6,.32,.35,'#fff7df')}}
  c.beginPath();c.moveTo(-6,hy-4);c.quadraticCurveTo(-2,hy-(attack?6:4.8),0,hy-3.5);c.moveTo(4,hy-3.8);c.quadraticCurveTo(8,hy-(attack?6:4.8),10,hy-3);c.strokeStyle=look.shade;c.lineWidth=species==='gorilla'?2.5:1.4;c.lineCap='round';c.stroke();
  if(species!=='mandrill'){ellipse(c,3.5,hy+5,2.8,1.8,look.skin);ellipse(c,2.3,hy+5.2,.85,.65,'#202b2a');ellipse(c,5.2,hy+5.2,.85,.65,'#202b2a')}else {ellipse(c,.7,hy+12,.85,.7,'#343834');ellipse(c,3.1,hy+12,.85,.7,'#343834')}
  const mouthY=hy+(species==='mandrill'?15:9);c.beginPath();c.moveTo(-.5,mouthY);c.quadraticCurveTo(4,mouthY+(young&&!attack?2.4:attack?-1:.6),8,mouthY-.2);c.strokeStyle='#263331';c.lineWidth=attack?2.3:1.1;c.stroke();if(attack&&!mini)line(c,1,mouthY,6,mouthY,'#e9d3a5',1);
  if(!mini){line(c,-7,hy+6,-10,hy+2,look.light,.9);line(c,11,hy+6,12,hy+2,look.light,.9);if(species==='orangutan')for(let i=0;i<3;i++)line(c,-5+i*4,hy-11,-3+i*4,hy-15,look.light,1)}
  if(a.state==='scout'){line(c,-9,-33,12,-14,'#b9aa7c',2.6);ellipse(c,12,-14,3,3,'#d5c493');c.beginPath();c.moveTo(-7,hy-hr);c.quadraticCurveTo(-14,hy-hr-15,-7,hy-hr-17);c.quadraticCurveTo(-3,hy-hr-11,-7,hy-hr);c.fillStyle='#9caf81';c.fill();line(c,-7,hy-hr-1,-7,hy-hr-13,'#d1d7a0',.8)}
  if(king){line(c,-11,-33,10,-33,'#ac925b',2);ellipse(c,2,-33,2.2,2.7,'#8cb9b1');this.drawCrown(c,1,hy-hr+1,1.05);if(a.hp<a.maxHp*.25)line(c,9,hy+4,11,hy+8,'#bd8f72',1.5)}c.restore();
 }
 drawApe(c,a,king=false,exposure=0){
  if(king&&a.hp>0&&!a.palisadeClimb&&!a.blastReaction)window.ATSBattlefield?.crownRing(c,this);
  const painted=!!this.usesPaintedPrimate?.(a,king),phase=painted?0:a.phase??hash(idHash(a.id))*TAU,young=a.state==='young'||a.age!=null&&a.age<20,size=king?1.36:young?.63:a.state==='scout'?1.1:.95,flip=Math.cos(a.dir||0)<-.15?-1:1,walk=painted||this.reducedMotion?0:a.moving?Math.sin(this.time*this.primateTempo(a)+phase):Math.sin(this.time*1.8+phase)*.1,progress=a.animation?clamp((this.time-a.animation.start)/(a.animation.duration||.3),0,1):.5,attack=(a.attackTimer||0)>0?(this.reducedMotion?6:Math.sin(Math.PI*progress)*14):0;
  if(!painted&&!a.palisadeClimb)ellipse(c,0,2,king?24:young?11:17,king?8:young?4:6,'rgba(0,5,8,.4)');if(king&&exposure>.1)ellipse(c,0,0,26,10,`rgba(220,91,53,${exposure*.2})`);
  if(!king&&(this.quality==='low'||this.camera.zoom<.65)&&!attack){c.save();c.scale(flip,1);this.drawApeMini(c,0,0,size,a);c.restore()}else {c.save();c.scale(size*flip,size);this.drawPrimateGeometry(c,a,{king,young,walk,attack,pose:a.animation?.kind,progress,mini:this.detailLevel>=3});c.restore()}
  if(king&&a.hp>0&&a.hp<a.maxHp*.35)this.health(c,a.hp/a.maxHp,-108,39,'#ea9b76');else if(!king&&a.hp>0&&a.maxHp&&a.hp<a.maxHp*.9)this.health(c,a.hp/a.maxHp,-73*size,24,'#b6cc92');
 }
 actorFrame(a,phase=0){if(!a.moving||this.reducedMotion)return 6;const dx=a.x-this.camera.x,dy=a.y-this.camera.y,frames=this.detailLevel>=2&&dx*dx+dy*dy>320*320?3:6;return Math.floor(((this.time*(a.species?this.primateTempo(a):10)+phase)%TAU+TAU)%TAU/TAU*frames)*(6/frames);}
 drawApeSprite(c,a){if(a.state==='young'||a.age!=null&&a.age<20||window.ATSCommandAnimation?.response(a,this._commandGame,this.time)){this.drawApe(c,a,false);return false}const look=this.primateLook(a),scout=a.state==='scout',order=window.ATSCommandAnimation?.orderFor(a,this._commandGame,this.time),phase=a.phase??hash(idHash(a.id))*TAU,frame=this.actorFrame(a,phase),key=look.species+':'+look.coatVariant+':'+scout+':'+frame+':'+(order||'idle');let sprite=this.apeSprites.get(key);
  if(!sprite){if(this.actorSpriteBudget<=0){this.drawApe(c,a,false);return false}this.actorSpriteBudget--;sprite=document.createElement('canvas');sprite.width=112;sprite.height=116;const sc=sprite.getContext('2d');sc.translate(56,100);const oldTime=this.time,oldQuality=this.quality,oldZoom=this.camera.zoom,oldReduced=this.reducedMotion,oldDetail=this.detailLevel;this.time=0;this.quality='high';this.camera.zoom=1;this.reducedMotion=false;this.detailLevel=0;this.drawApe(sc,{id:'cached',species:look.species,coatVariant:look.coatVariant,_atlas:true,_commandFallbackOrder:order,dir:0,phase:frame/6*TAU,moving:frame!==6,hp:100,maxHp:100,age:240,state:scout?'scout':order||'follow'},false);this.time=oldTime;this.quality=oldQuality;this.camera.zoom=oldZoom;this.reducedMotion=oldReduced;this.detailLevel=oldDetail;this.cacheSet(this.apeSprites,key,sprite,256)}
  c.save();c.scale((Math.cos(a.dir||0)<-.15?-1:1)*(a.bodyScale||1),a.bodyScale||1);c.drawImage(sprite,-56,-100);c.restore();if(a.hp>0&&a.maxHp&&a.hp<a.maxHp*.9)this.health(c,a.hp/a.maxHp,scout?-80:-68,24,'#b6cc92');return true}
 drawCrown(c,x,y,s=1){c.save();c.translate(x,y);c.scale(s,s);c.shadowColor='rgba(245,205,103,.4)';c.shadowBlur=3;softShape(c,'#c89b4b','#725c37',()=>{c.moveTo(-13,2);c.quadraticCurveTo(-15,-4,-14,-9);c.lineTo(-8,-5);c.lineTo(-6,-15);c.lineTo(0,-8);c.lineTo(5,-17);c.lineTo(9,-6);c.lineTo(15,-11);c.quadraticCurveTo(16,-4,13,3);c.quadraticCurveTo(0,7,-13,2)},1);softShape(c,'#f1d589',null,()=>{c.moveTo(-13,-2);c.quadraticCurveTo(0,2,14,-2);c.lineTo(13,3);c.quadraticCurveTo(0,6,-13,2)});line(c,-12,1,12,2,'#9b7540',1);for(const [u,v]of [[-6,-14],[5,-16],[15,-10],[-14,-8]])ellipse(c,u,v,1.8,1.8,'#f8df9a');ellipse(c,1,1,2.6,3,'#557f79');ellipse(c,1,.5,1.4,1.8,'#b4d9c5');ellipse(c,-8,0,1.3,1.6,'#b56550');ellipse(c,9,.4,1.3,1.6,'#b56550');c.restore();}
 drawHuman(c,a){const walk=a.moving&&!this.reducedMotion?Math.sin(this.time*10+idHash(a.id)):0,flip=Math.cos(a.dir||0)<0?-1:1,combat=a.state==='combat',radio=a.state==='radio';ellipse(c,0,2,12,5,'rgba(0,5,8,.4)');c.save();c.scale(flip,1);line(c,-5,-18,-6+walk*3,0,'#46534c',6);line(c,5,-18,7-walk*3,0,'#59645a',6);round(c,-10+walk*3,-2,9,4,2,'#1c302d');round(c,3-walk*3,-2,9,4,2,'#1c302d');round(c,-10,-33,20,21,4,a.kind==='pistol'?'#788270':'#61735e','#344d40');path(c,[[-8,-28],[8,-28],[7,-16],[-7,-16]],'#45584a');line(c,-2,-28,-2,-17,'#8c9678',1.5);round(c,-8,-24,5,6,1,'#849176');round(c,3,-24,5,6,1,'#849176');ellipse(c,0,-41,7,8,'#b5a68b');ellipse(c,-4,-41,2,2,'#a39479');path(c,[[-8,-43],[-7,-48],[4,-49],[9,-44],[8,-40],[-7,-41]],'#596f58','#304c3b',1.2);line(c,-7,-43,9,-43,'#7c8a6a',1.5);ellipse(c,4,-40,1,1,'#273b2f');line(c,2,-35,6,-35,'#84795e',1);
 if(radio){line(c,-8,-29,-13,-37,'#84917a',5);round(c,-15,-43,5,10,1,'#263e37');line(c,-12,-44,-12,-52,'#96a488',1.5);c.save();c.scale(flip,1);this.drawSignal(c,-15,-53,a.radioTimer||0);c.restore();}else{line(c,-7,-29,0,-22,'#9b9e82',5);line(c,8,-29,17,-26,'#9b9e82',5);const rifle=a.kind!=='pistol';round(c,1,-27,rifle?28:16,4,1,'#26372f','#788773');line(c,rifle?20:12,-27,rifle?38:23,-27,'#869680',2);path(c,[[8,-25],[13,-25],[10,-18],[7,-18]],'#3c4537');if(rifle){path(c,[[-5,-27],[4,-30],[5,-24],[-5,-23]],'#6b6552');line(c,25,-28,25,-31,'#9bac8d',1.5);}if(a.kind==='machine'){line(c,28,-25,22,-2,'#788b72',2);line(c,29,-25,36,-3,'#788b72',2);}}
 if(a.kind==='assault'||a.kind==='machine'){round(c,-14,-30,5,17,2,'#3e5346');line(c,-13,-30,-13,-45,'#819b79',1.3);}c.restore();if((a.suspicion||0)>.08||combat||radio)this.drawAwarenessIcon(c,a);if(a.hp>0&&a.maxHp&&a.hp<a.maxHp)this.health(c,a.hp/a.maxHp,-68,23,'#ddaf88');}
 drawAwarenessIcon(c,a){c.save();c.translate(0,-59);const combat=a.state==='combat',radio=a.state==='radio',color=combat?'#ed9678':radio?'#f0c178':'#dfd3a1';if(radio){for(let i=0;i<2;i++){c.beginPath();c.arc(0,0,4+i*4,-1.1,1.1);c.strokeStyle=color;c.lineWidth=1.5;c.stroke()}ellipse(c,0,0,1.6,1.6,color)}else if(combat){round(c,-1.5,-8,3,10,1,color);ellipse(c,0,6,1.7,1.7,color)}else{c.beginPath();c.moveTo(-4,-5);c.bezierCurveTo(-4,-12,7,-12,5,-5);c.quadraticCurveTo(1,-2,1,1);c.strokeStyle=color;c.lineWidth=2;c.stroke();ellipse(c,1,6,1.5,1.5,color)}c.restore();}
 drawSignal(c,x,y,t){for(let i=0;i<2;i++){c.beginPath();c.arc(x,y,6+i*5+(Math.sin(this.time*5)*1),-1.2,1.2);c.strokeStyle=`rgba(231,187,107,${.7-i*.2})`;c.lineWidth=1.4;c.stroke();}}
 drawVehicle(c,a){const armored=a.kind==='armored',flip=Math.cos(a.dir||0)<0?-1:1;c.save();c.scale(flip,1);ellipse(c,0,4,47,19,'rgba(0,6,9,.5)');for(const p of[[-27,0],[21,13],[33,-3],[-15,-17]]){ellipse(c,p[0],p[1],9,12,'#152a2c',-.3);ellipse(c,p[0]+1,p[1],4,6,'#6f8075',-.3);}
 path(c,[[-44,-17],[-15,-35],[42,-6],[35,12],[-11,15],[-44,-1]],armored?'#677161':'#647761','#2b4035',2);path(c,[[-44,-17],[-15,-35],[42,-6],[11,10]],armored?'#7c8271':'#8a947b','#3e5542',1.5);path(c,[[-15,-35],[-14,-56],[14,-47],[29,-26],[42,-6],[11,10]],'#5d7460','#293f34',2);path(c,[[-14,-56],[14,-47],[19,-33],[-11,-43]],'#273f3e','#9b9f83',1.5);path(c,[[19,-33],[29,-26],[36,-12],[25,-18]],'#2d4946','#8b957c',1);path(c,[[-12,-43],[19,-33],[11,-20],[-16,-29]],'#526d59');line(c,-14,-29,15,-19,'#84957d',1.5);round(c,-5,-25,5,2,1,'#b5b49a');
 if(armored){ellipse(c,1,-50,17,9,'#87917a');path(c,[[-13,-50],[-13,-59],[11,-53],[16,-45]],'#657d62');line(c,7,-52,39,-39,'#a1a58b',6);line(c,33,-42,40,-39,'#384f3a',6);}
 else{line(c,-13,-55,-13,-71,'#809177',1.5);round(c,-37,-23,15,9,2,'#8c9580');}
 ellipse(c,37,-2,3,4,'#f4e5a5');ellipse(c,22,7,3,4,'#f4e5a5');line(c,-44,-5,-11,9,'#b4b192',2);c.restore();if(a.hp>0&&a.maxHp&&a.hp<a.maxHp)this.health(c,a.hp/a.maxHp,-83,44,'#dcaf7e');}
 drawHeli(c,h){const p=this.renderPoint(h,125),ground=this.renderPoint(h);if(!this.visible(p,200))return;c.save();c.translate(ground.x,ground.y);c.scale(this.camera.zoom,this.camera.zoom);ellipse(c,0,0,40,17,'rgba(1,10,15,.25)');c.restore();c.save();c.translate(p.x,p.y+Math.sin(this.time*3+(h.phase||0))*2);c.scale(this.camera.zoom*(Math.cos(h.dir||0)<0?-1:1),this.camera.zoom);line(c,-40,-1,17,18,'#526c64',3);line(c,-33,8,24,27,'#8b9d8a',3);line(c,-29,4,-27,-6,'#8b9d8a',2);line(c,19,23,20,6,'#8b9d8a',2);
 path(c,[[-29,-12],[-4,-27],[30,-13],[41,5],[29,17],[-10,8]],'#536f65','#273f3a',2);path(c,[[9,-22],[29,-13],[36,1],[12,-5]],'#253f45','#9caf9b',1.5);path(c,[[-18,-12],[-85,-42],[-98,-38],[-95,-25],[-29,3]],'#5b7669','#243b35',2);path(c,[[-88,-38],[-96,-64],[-102,-55],[-99,-25]],'#7c8e77');line(c,-90,-30,-112,-22,'#9aa68a',3);line(c,-2,-25,-2,-41,'#819a87',4);const rot=this.time*39;line(c,-2-Math.cos(rot)*76,-40-Math.sin(rot)*12,-2+Math.cos(rot)*76,-40+Math.sin(rot)*12,'rgba(171,193,181,.64)',3);ellipse(c,-2,-40,72,11,'rgba(150,180,170,.10)');ellipse(c,32,9,5,4,'#c3dcd2');this.glow(c,32,9,16,'151,209,216',.2);if(h.armed){line(c,20,16,43,25,'#b1b69c',4);round(c,-16,-1,18,6,2,'#273c33');}c.restore();}
 drawSettlement(c,s){const level=clamp(Math.floor(s.level||1),1,10),r=Math.max(45,s.radius||70);ellipse(c,0,5,r*1.13,r*.59,'rgba(136,122,62,.10)');const wood='#685f46';if(level<=1){path(c,[[-29,4],[-24,-26],[0,-46],[31,-8],[24,13]],'#526b49','#273f31',2);path(c,[[-24,-26],[0,-46],[31,-8],[-5,-19]],'#748450');path(c,[[-18,7],[-9,-13],[4,-14],[13,14]],'#21352b');line(c,-28,5,-6,-41,wood,3);line(c,27,12,-6,-41,wood,3);}
 else{const w=29+level*6,h=33+level*5;path(c,[[-w,0],[-w,-h],[0,-h+15],[0,20]],'#665f45','#344a33',2);path(c,[[0,20],[0,-h+15],[w,-h],[w,0]],'#514f39','#2e4430',2);for(let i=-w+5;i<w;i+=9)line(c,i,i<0?-h+(i+w)*15/w:-h+15-i*15/w,i,i<0?(i+w)*20/w:20-i*20/w,'rgba(158,137,91,.45)',2);path(c,[[-w-9,-h],[0,-h-35-level*2],[w+9,-h],[0,-h+22]],'#7c8051','#394b32',2);path(c,[[-w-9,-h],[0,-h-35-level*2],[0,-h+22]],'#899366');for(let i=0;i<5;i++)line(c,-w+i*w/5,-h-i*6,-w+i*w/5+16,-h+6-i*4,'#a5a173',1.5);path(c,[[-14,9],[-14,-26],[4,-35],[14,-17],[14,16]],'#26392b');ellipse(c,5,-11,3,4,'#c5b571');if(level>=3){line(c,-w-4,1,-w-4,-h-14,'#bea46b',3);path(c,[[-w-4,-h-14],[-w+16,-h-12],[-w+13,-h+3],[-w-4,-h]],'#b2a26b');this.drawCrown(c,-w+5,-h-5,.48);}
 if(level>=5){for(const x of[-w-12,w+12]){round(c,x-6,-h+8,12,h+9,2,'#615c43','#8f8760');line(c,x,-h+12,x+12,-h+17,'#a79a6b',1.5);}}
 if(level>=6){for(let i=0;i<18;i++){const a=i/18*TAU;if(Math.sin(a)>.7&&Math.abs(Math.cos(a))<.3)continue;const x=Math.cos(a)*(w+30),y=Math.sin(a)*(w+30)*.45;line(c,x,y,x,y-27,'#8a7e51',5);path(c,[[x-3,y-27],[x,y-34],[x+3,y-27]],'#aaa06b');}}if(level>=8){for(const side of[-1,1]){const x=side*(w+22);line(c,x-8,-5,x-8,-65,'#717a57',5);line(c,x+8,-5,x+8,-65,'#717a57',5);path(c,[[x-17,-62],[x,-73],[x+17,-62],[x,-51]],'#a09362','#4b613d',2);path(c,[[x-19,-75],[x,-91],[x+19,-75]],'#6e8552');}}}
 const fx=-(25+level*6),fy=17;ellipse(c,fx,fy,12,5,'#766548');for(let i=0;i<5;i++)ellipse(c,fx+Math.cos(i*1.25)*11,fy+Math.sin(i*1.25)*4,4,3,'#829176');path(c,[[fx-7,fy],[fx-5,fy-14],[fx,fy-9],[fx+2,fy-22],[fx+6,fy-12],[fx+8,fy],[fx,fy+3]],'#e5a551');path(c,[[fx-3,fy],[fx,fy-12],[fx+4,fy],[fx,fy+2]],'#f8d47d');this.glow(c,fx,fy-4,35,'220,166,71',.2);if(s.food>0){for(let i=0;i<7;i++)ellipse(c,24+(i%3)*4,15-Math.floor(i/3)*3,3,2,'#c4aa68');}
 if(s.known){const y=-(45+level*8);line(c,-5,y-5,5,y+5,'#ed987c',2);line(c,-5,y+5,5,y-5,'#ed987c',2);}if(s.attack){this.glow(c,0,-20,90,'237,90,48',.17);c.font='700 10px system-ui';c.textAlign='center';c.fillStyle='#ecb397';c.fillText('UNDER ATTACK',0,-(68+level*8));}}
 drawHut(c,h){ellipse(c,0,3,27,11,h.hp>0?'rgba(2,12,9,.28)':'rgba(31,17,10,.45)');if(h.hp<=0){path(c,[[-24,4],[-8,-4],[16,0],[25,10],[0,13]],'#4a4233');line(c,-21,5,12,-2,'#8e7858',4);line(c,5,8,18,-7,'#69563f',4);line(c,-15,7,-15,-12,'#61513d',3);return}const hurt=h.hp<h.maxHp;path(c,[[-21,1],[-21,-22],[0,-13],[0,13]],hurt?'#756043':'#6c6a47','#354831',1.5);path(c,[[0,13],[0,-13],[22,-24],[22,0]],'#514f37','#2d432d',1.5);path(c,[[-28,-23],[0,-47],[29,-25],[0,-6]],hurt?'#88724c':'#7c8b50','#364b31',2);path(c,[[-28,-23],[0,-47],[0,-6]],hurt?'#a28a5a':'#96a05d');path(c,[[-9,7],[-9,-11],[0,-15],[8,-6],[8,11]],'#24392b');line(c,-21,0,-21,-21,'#9b8f61',2);if(hurt){line(c,8,-38,0,-24,'#3d3329',2.5);line(c,0,-24,7,-16,'#3d3329',2.5);this.health(c,h.hp/h.maxHp,-56,38,h.hp<h.maxHp*.3?'#e7a17a':'#b8c890')}if(this.time-(h.lastHit??-100)<.2){c.globalAlpha=.45;path(c,[[-28,-23],[0,-47],[29,-25],[0,-6]],'#f4c087')}}
 glow(c,x,y,r,color,alpha){let sprite=this.glowSprites.get(color);if(!sprite){sprite=document.createElement('canvas');sprite.width=sprite.height=128;const sc=sprite.getContext('2d'),g=sc.createRadialGradient(64,64,1,64,64,64);g.addColorStop(0,`rgba(${color},1)`);g.addColorStop(1,`rgba(${color},0)`);sc.fillStyle=g;sc.fillRect(0,0,128,128);this.cacheSet(this.glowSprites,color,sprite,24);}c.save();if(!this.busyScene)c.globalCompositeOperation='screen';c.globalAlpha*=alpha;c.drawImage(sprite,x-r,y-r,r*2,r*2);c.restore();}
 health(c,ratio,y,w,color){round(c,-w/2,y,w,4,2,'#152a29');round(c,-w/2,y,Math.max(0,w*clamp(ratio,0,1)),4,2,color);}
 drawBullets(c,bullets){c.save();c.globalCompositeOperation='screen';for(const b of bullets){const p=this.project(b.x,b.y,b.z??20),q=this.project(b.px??b.x,b.py??b.y,b.pz??20);if(!this.segmentVisible(p,q,12))continue;line(c,q.x,q.y,p.x,p.y,'rgba(255,212,129,.82)',1.6*this.camera.zoom);ellipse(c,p.x,p.y,2,1.4,'#fff1b5');}c.restore();}
 drawEffects(c,effects){const distantCells=new Set();for(const e of effects){if(e.type==='text')continue;const p=this.project(e.x,e.y),t=clamp(1-e.life/(e.maxLife||1),0,1),pad=(e.type==='wave'?(e.radius||e.range||e.r||240):e.type==='charge'?180:95)*this.camera.zoom;if(!this.visible(p,pad))continue;const dx=e.x-this.camera.x,dy=e.y-this.camera.y,distant=dx*dx+dy*dy>340*340;if(distant&&this.detailLevel>=1&&['hit','smoke','muzzle'].includes(e.type)){const key=e.type+':'+Math.floor(p.x/28)+','+Math.floor(p.y/22);if(distantCells.has(key))continue;distantCells.add(key);}c.save();c.translate(p.x,p.y);c.scale(this.camera.zoom,this.camera.zoom);c.globalAlpha=1-t;
 if(e.type==='wave'){const r=(e.radius||e.range||e.r||240)*(t*.9+.1),rx=r*.8*Math.SQRT2,ry=r*.42*Math.SQRT2;c.beginPath();c.ellipse(0,0,rx,ry,0,0,TAU);c.strokeStyle=e.color||'#d7c28a';c.lineWidth=3*(1-t)+1;c.stroke();c.beginPath();c.ellipse(0,0,rx*.82,ry*.82,0,0,TAU);c.strokeStyle='rgba(180,219,181,.22)';c.lineWidth=8;c.stroke();}
 else if(e.type==='charge'){const dir=e.dir??Math.atan2(e.dy||0,e.dx||1),d=65+t*100;const dx=Math.cos(dir),dy=Math.sin(dir),sx=(dx-dy)*.8,sy=(dx+dy)*.42,ang=Math.atan2(sy,sx);c.rotate(ang);path(c,[[12,-4],[d-18,-4],[d-18,-13],[d,0],[d-18,13],[d-18,4],[12,4]],e.color||'#e9c884');}
 else if(e.type==='muzzle'){this.glow(c,0,-22,34,'255,194,92',.7);path(c,[[0,-22],[11,-34],[8,-24],[22,-22],[9,-19],[12,-11]],'#ffe5a1');}
 else if(e.type==='smoke'){ellipse(c,Math.sin(t*5)*8+(this.reducedMotion?0:(this.campaignWeather?.wind||0)*t*22),-t*45,12+t*22,10+t*20,'rgba(109,120,112,.3)');}
 else{const col=e.color|| (e.type==='hit'?'#e3ac7e':'#b8ba8e'),particles=distant&&this.detailLevel>=1?4:7;for(let i=0;i<particles;i++){const a=i/particles*TAU+t;const d=8+t*28;line(c,Math.cos(a)*d*.55,Math.sin(a)*d*.35-17,Math.cos(a)*d,Math.sin(a)*d*.65-17,col,2*(1-t)+1);}}c.restore();}}
 drawAtmosphere(c,king,view,game){if(window.ATSBattlefield)window.ATSBattlefield.atmosphere(this,c,view,king);
 else{const p=this.project(king.x,king.y);c.save();c.translate(p.x,p.y);c.scale(1,.68);const r=view*.88*this.camera.zoom,g=c.createRadialGradient(0,0,r*.45,0,0,r);g.addColorStop(0,'rgba(5,14,18,0)');g.addColorStop(.75,'rgba(5,14,18,.15)');g.addColorStop(1,'rgba(5,14,18,.92)');c.fillStyle=g;c.fillRect(-this.w*2,-this.h*3,this.w*4,this.h*6);c.restore();
 const vign=c.createRadialGradient(this.w*.5,this.h*.5,Math.min(this.w,this.h)*.3,this.w*.5,this.h*.5,Math.max(this.w,this.h)*.75);vign.addColorStop(0,'rgba(2,8,13,0)');vign.addColorStop(1,'rgba(2,8,13,.72)');c.fillStyle=vign;c.fillRect(0,0,this.w,this.h);
 }
 for(let i=0;i<(this.quality==='low'||this.reducedMotion?6:18);i++){const xx=(hash(i,7)*this.w+Math.sin(this.time*.09+i)*26)%this.w,yy=hash(i,13)*this.h+Math.sin(this.time*.15+i)*12;c.globalAlpha=.14+.12*Math.sin(this.time*.8+i);ellipse(c,xx,yy,hash(i,9)>.8?1.8:1,.7,'#b8c5a0');}c.globalAlpha=1;
 if(king.hp>0&&king.maxHp&&king.hp/king.maxHp<.3){const wound=c.createRadialGradient(this.w/2,this.h/2,Math.min(this.w,this.h)*.4,this.w/2,this.h/2,Math.max(this.w,this.h)*.7);wound.addColorStop(0,'rgba(120,23,19,0)');wound.addColorStop(1,`rgba(165,43,29,${.22+Math.sin(this.time*4)*.06})`);c.fillStyle=wound;c.fillRect(0,0,this.w,this.h);}}
 drawMenu(time=0){if(this.reducedMotion)time=0;const c=this.ctx;this.time=time;c.setTransform(this.dpr,0,0,this.dpr,0,0);const g=c.createLinearGradient(0,0,0,this.h);g.addColorStop(0,'#102b34');g.addColorStop(.65,'#122c2d');g.addColorStop(1,'#071417');c.fillStyle=g;c.fillRect(0,0,this.w,this.h);const moonX=this.w*.76,moonY=this.h*.2;this.glow(c,moonX,moonY,180,'122,177,183',.12);ellipse(c,moonX,moonY,21,21,'#acc4b8');ellipse(c,moonX+8,moonY-5,19,19,'#193942');
 for(let layer=0;layer<3;layer++){const count=layer?10:16;for(let i=0;i<count;i++){const x=(i/(count-1))*this.w+(hash(i,layer)-.5)*80,y=this.h*(.43+layer*.2)+hash(i+3,layer)*70,s=.55+layer*.32+hash(i,layer)*.45;c.save();c.translate(x,y);c.scale(s,s);c.globalAlpha=.28+layer*.22;c.drawImage(this.trees[(i+layer*3)%10],-83,-186);c.restore();}}
 const bx=this.w*.82,by=this.h*.49;c.save();c.translate(bx,by);c.scale(1.15,1.15);this.drawTower(c,{id:'menu',dir:time*.15});c.restore();const ang=Math.PI*.68+Math.sin(time*.17)*.37;const x2=bx+Math.cos(ang)*this.w*.48,y2=by+Math.sin(ang)*this.h*.48;const beam=c.createLinearGradient(bx,by-125,x2,y2);beam.addColorStop(0,'rgba(210,224,170,.13)');beam.addColorStop(1,'rgba(210,224,170,0)');path(c,[[bx,by-128],[x2-80,y2-45],[x2+95,y2+45]],beam);
 const ax=this.w*.73,ay=this.h*.83,size=Math.min(3.8,this.w/350,this.h/200);c.save();c.translate(ax,ay);c.scale(size,size);this.drawRock(c,{r:45});c.translate(-3,-13);this.drawApe(c,{id:'king',tribeId:this.menuTribeId||'ironback',species:'gorilla',x:0,y:0,hp:100,maxHp:100,dir:Math.PI*.1,phase:0,fur:'#586a5d',crownTier:1,equipment:{armorLevel:1}},true);c.restore();
 for(let i=0;i<5;i++){const x=this.w*(.52+i*.075),y=this.h*.92+(i%2)*8;c.save();c.translate(x,y);c.scale(1.2,1.2);c.globalAlpha=.8;this.drawApe(c,{id:'menu-companion-'+i,species:['chimpanzee','orangutan','gibbon','mandrill','capuchin'][i],coatVariant:i%3,dir:.1},false);c.restore();}
 const fog=c.createLinearGradient(0,this.h*.7,0,this.h);fog.addColorStop(0,'rgba(31,66,62,0)');fog.addColorStop(.5,'rgba(40,77,72,.15)');fog.addColorStop(1,'rgba(4,14,17,.65)');c.fillStyle=fog;c.fillRect(0,this.h*.7,this.w,this.h*.3);for(let i=0;i<25;i++){const x=(hash(i,91)*this.w+time*(2+hash(i,1)*3))%this.w,y=hash(i,5)*this.h;c.globalAlpha=.1+Math.sin(time*.8+i)*.08;ellipse(c,x,y,1.5,1,'#f3d89a');}c.globalAlpha=1;const shade=c.createLinearGradient(0,0,this.w,0);shade.addColorStop(0,'rgba(4,13,17,.86)');shade.addColorStop(.35,'rgba(4,13,17,.6)');shade.addColorStop(.7,'rgba(4,13,17,0)');c.fillStyle=shade;c.fillRect(0,0,this.w,this.h);}
 drawMap(game,canvas){const c=canvas.getContext('2d'),rect=canvas.getBoundingClientRect(),w=rect.width||640,h=rect.height||420,dpr=Math.min(devicePixelRatio||1,2);if(canvas.width!==Math.round(w*dpr)||canvas.height!==Math.round(h*dpr)){canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);}c.setTransform(dpr,0,0,dpr,0,0);c.fillStyle='#0b1d22';c.fillRect(0,0,w,h);const world=game.world,cell=world.revealCellSize||192;
 // Discovery is append-only within a campaign. Rebuild the terrain layer on
 // discovery or a viewport change, while drawing live units and sites on top.
 const count=world.discovered?.size||0,version=world.terrainVersion||0;
 let map=this.mapTerrain;
 if(!map||map.world!==world||map.discovered!==world.discovered||map.count!==count||map.cell!==cell||map.version!==version){
   const cells=[];let left=Infinity,right=-Infinity,top=Infinity,bottom=-Infinity;
   for(const key of world.discovered||[]){
     const [x,y]=key.split(',').map(Number);if(!Number.isFinite(x)||!Number.isFinite(y))continue;
     left=Math.min(left,x);right=Math.max(right,x+1);top=Math.min(top,y);bottom=Math.max(bottom,y+1);
     const t=world.terrain((x+.5)*cell,(y+.5)*cell);
     const color=t.water?'#1c4653':t.road?'#61685a':t.biome==='rocky'?'#4a5e5b':t.biome==='farmland'?'#455a3c':'#2a4b42';
     cells.push({x,y,color});
   }
   map=this.mapTerrain={world,discovered:world.discovered,count,cell,version,cells,left,right,top,bottom,canvas:map?.canvas};
 }
 const minX=Math.min(game.king.x/cell-4,map.left),maxX=Math.max(game.king.x/cell+4,map.right),
   minY=Math.min(game.king.y/cell-4,map.top),maxY=Math.max(game.king.y/cell+4,map.bottom);
 const scale=Math.min((w-56)/((maxX-minX)*cell),(h-60)/((maxY-minY)*cell)),ox=(w-(maxX-minX)*cell*scale)/2-minX*cell*scale,oy=(h-(maxY-minY)*cell*scale)/2-minY*cell*scale;const point=(x,y)=>({x:ox+x*scale,y:oy+y*scale});
 const key=[w,h,dpr,scale,ox,oy].join('/'),cacheable=canvas.width*canvas.height<=3500000;
 if(!cacheable||map.key!==key){
   let target=c;
   if(cacheable){
     const layer=map.canvas||(map.canvas=document.createElement('canvas'));
     if(layer.width!==canvas.width||layer.height!==canvas.height){layer.width=canvas.width;layer.height=canvas.height}
     target=layer.getContext('2d');target.setTransform(1,0,0,1,0,0);target.clearRect(0,0,layer.width,layer.height);
     target.setTransform(dpr,0,0,dpr,0,0);map.key=key;
   }else{map.canvas=null;map.key=null}
   target.strokeStyle='rgba(125,153,125,.06)';target.lineWidth=.5;
   for(const {x,y,color} of map.cells){
     const p=point(x*cell,y*cell);target.fillStyle=color;
     target.fillRect(p.x,p.y,cell*scale+.5,cell*scale+.5);target.strokeRect(p.x,p.y,cell*scale,cell*scale);
   }
 }
 if(cacheable)c.drawImage(map.canvas,0,0,canvas.width/dpr,canvas.height/dpr);
 const sites=world.getSites(game.king.x,game.king.y,Math.max((maxX-minX)*cell,(maxY-minY)*cell)*2)||[];c.textAlign='center';for(const s of sites){if(!s.known&&!this.isExplored(world,s.x,s.y))continue;const p=point(s.x,s.y);const liberated=s.liberated||s.cleared||s.destroyed;round(c,p.x-4,p.y-4,8,8,2,liberated?'#9cba83':'#d3a179','#152c26');c.font='9px system-ui';c.fillStyle=liberated?'#b7cf9d':'#d7cbb0';c.fillText(s.name||s.type||'Camp',p.x,p.y+16);}
 for(const s of game.settlements||[]){const p=point(s.x,s.y);ellipse(c,p.x,p.y,Math.max(5,s.radius*scale),Math.max(5,s.radius*scale),'rgba(203,187,99,.18)');path(c,[[p.x-6,p.y+4],[p.x-6,p.y-3],[p.x,p.y-9],[p.x+6,p.y-3],[p.x+6,p.y+4]],'#e4c67d','#152c26',1);c.font='10px system-ui';c.fillStyle='#ead8a1';c.fillText(s.name||'Ape settlement',p.x,p.y+20);if(s.known){line(c,p.x-9,p.y-13,p.x+9,p.y+5,'#e98368',2);line(c,p.x+9,p.y-13,p.x-9,p.y+5,'#e98368',2);}}
 for(const a of game.apes||[]){if(a.state!=='scout')continue;const p=point(a.x,a.y);ellipse(c,p.x,p.y,2,2,'#bad4a0');}
 const kp=point(game.king.x,game.king.y);this.glow(c,kp.x,kp.y,16,'249,218,143',.35);c.save();c.translate(kp.x,kp.y-1);this.drawCrown(c,0,0,.7);c.restore();ellipse(c,kp.x,kp.y+7,2,2,'#f6e4ac');c.font='700 10px system-ui';c.textAlign='right';c.fillStyle='#8ca99b';c.fillText('N ↑',w-18,23);c.font='10px system-ui';c.textAlign='left';c.fillStyle='#91a79c';c.fillText('Your kingdom, as discovered',18,h-17);c.textAlign='right';c.fillText(Math.round(scale*cell)+' px / region',w-18,h-17);}
}
window.ATSRenderer=ATSRenderer;
})();
