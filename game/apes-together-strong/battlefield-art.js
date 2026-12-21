/* Field materials are painted in projected world space inside the existing
   chunk cache. Never move the navigation edges or change terrain samples. */
(()=>{
'use strict';
const art=window.ATSProvinceArt;
const TAU=Math.PI*2,clamp=(n,a,b)=>Math.max(a,Math.min(n,b));
function noise(x,y){
 let n=Math.imul(x,2654435761)^Math.imul(y,1597334677);
 n=Math.imul(n^n>>>16,2246822519);
 return ((n^n>>>13)>>>0)/4294967296;
}
function line(c,x,y,u,v,ink,w=1){
 c.strokeStyle=ink;c.lineWidth=w;c.beginPath();c.moveTo(x,y);c.lineTo(u,v);c.stroke();
}
function oval(c,x,y,w,h,ink){
 c.beginPath();c.ellipse(x,y,w,h,0,0,TAU);c.fillStyle=ink;c.fill();
}
function poly(c,points,ink){
 c.beginPath();for(const [x,y] of points)c.lineTo(x,y);
 c.closePath();if(ink){c.fillStyle=ink;c.fill()}
}
const washes=new Map();
function wash(c,x,y,w,h,ink){
 let mask=washes.get(ink);
 if(!mask){
  mask=document.createElement('canvas');mask.width=mask.height=92;
  const brush=mask.getContext('2d'),g=brush.createRadialGradient(46,46,0,46,46,46);
  g.addColorStop(0,ink);g.addColorStop(1,'#11250b00');
  brush.fillStyle=g;brush.fillRect(0,0,92,92);washes.set(ink,mask);
 }
 c.drawImage(mask,x-w,y-h,w*2,h*2);
}
function texture(c,name,cx,cy,span,repeat,alpha,aspect=.87){
 const w=span*.8+4,h=span*.42+3;
 c.save();c.translate(-w,-h);
 const ok=art.texture(c,name,w-(cx-cy)*.8,h-(cx+cy)*.42,2*w,2*h,repeat,alpha,aspect);
 c.restore();return ok;
}
function grass(c,cx,cy,span){
 if(!art?.source('river'))return false;
 c.fillStyle='#536632';c.fillRect(-span,-span,span*2,span*2);
 texture(c,'grass',cx,cy,span,394,.88,.76);
 texture(c,'earth',cx,cy,span,257,.12,.71);
 return true;
}
// A small library of projected silhouettes. Shadows share their images
// across all instances, including the small trees next to a watchtower.
const shadows=new Map();
function cast(c,name,w,h,base,alpha){
 if(!alpha)return;
 if(!shadows.has(name)){
  const im=art?.sprite(name,112);if(!im)return;
  const mask=document.createElement('canvas');
  mask.width=128;mask.height=128;
  const brush=mask.getContext('2d');
  brush.drawImage(im,0,0,128,128);brush.globalCompositeOperation='source-in';
  brush.fillStyle='#0b1516';brush.fillRect(0,0,128,128);
  shadows.set(name,mask);
 }
 c.save();c.globalAlpha*=alpha;
 c.transform(1,.02,-.62,-.29,0,1);
 c.drawImage(shadows.get(name),-w/2,-h*base,w,h);c.restore();
}
function tree(r,c,o,seed,habitat,s,focus){
 if(!art?.source('forest')||habitat==='Snow country'&&!art?.source('alpine'))return false;
 const k=noise(seed,3),lush=habitat==='Rainforest',wet=habitat==='Flooded marsh'||habitat==='Tidemill Delta';
 const bamboo=habitat==='Bamboo groves';
 const snow=habitat==='Snow country',valley=habitat==='Mountain valley',orchard=habitat==='Orchard meadows'||habitat==='Orchard Viaduct';
 const name=snow||valley&&k<.62?
   (k<.31?'fir':k<.55?'cedar':k<.78?'pine':'birch'):
   orchard&&k<.53?'citrus':orchard&&k<.69?'birch':
   bamboo&&k<.51?'cane':bamboo&&k<.74?'bamboo':wet&&k<.3?'coconuts':wet&&k<.63?'cypress':
   k<.12?'palm':k<.25?'fig':k<.45?'canopy':k<.61?'flowering':k<.77?'grove':'banyan';
 const width=(name==='pine'?151:name==='fir'?93:name==='birch'?121:name==='cedar'?186:
   name==='cane'?119:name==='citrus'?147:name==='palm'?146:name==='fig'?149:
   name==='canopy'?183:name==='bamboo'?143:194)*s*(.82+noise(seed,4)*.34);
 const height=width*(name==='fir'?1.76:name==='cedar'?.77:name==='cypress'?.91:
   name==='birch'||name==='pine'||name==='cane'?1.32:name==='palm'?1.24:
   name==='fig'?1.09:name==='bamboo'?1.2:1.02)*(lush?1.04:1);
 const root=name==='fir'?-.307:0;
 const quality=r.graphicsProfile,z=r.camera.zoom;
 c.save();
 c.globalAlpha*=window.ATSUnderstory?.shade(r,o,width,height)??1;
 for(const a of focus){
  const dx=((o.x-a.x)-(o.y-a.y))*.8,dy=((o.x-a.x)+(o.y-a.y))*.42;
  if(Math.abs(dx)<width*.46&&dy>0&&dy<height*.9){c.globalAlpha=Math.min(c.globalAlpha,.27);break}
 }
 if(quality.shadows&&r.detailLevel<3)cast(c,name,width,height,.92,quality.shadows>1?.34:.21);
 wash(c,1,-height*.022,width*.4,height*.108,'#071a11cb');
 const sway=quality.foliage&&!r.reducedMotion&&r.detailLevel<3;
 c.save();
 if(sway){
  const blow=r.campaignWeather?.kind,exposed=blow==='wind'||blow==='storm';
  const gust=exposed?(r.campaignWeather.wind||.4)*(.023+.018*Math.sin(r.time*2.21+o.x*.004+o.y*.008)):0;
  c.rotate(Math.sin(r.time*.68+k*TAU)*.008+gust+(r.time-(o.chopAt??-1)<.35?Math.sin(r.time*12)*.019:0));
 }
 const image=art.sprite(name,width*z*(r.dpr||1));
 if(noise(seed,5)>.5)c.scale(-1,1);
 if(root)c.translate(-width*root,0);
 if(image)c.drawImage(image,-width*.5,-height*.921,width,height);
 c.restore();
 if(!window.ATSUnderstory&&quality.foliage&&r.detailLevel<3&&noise(seed,6)>.28){
  const w=(36+noise(seed,8)*43)*s;
  art.draw(c,snow?'snowberry':valley?'slate':orchard?'poppy':wet?'rushes':k>.43?'ginger':'thicket',(k-.5)*width*.68,7,w,w*.74);
 }
 c.restore();return true;
}
function stream(c,world,cx,cy,span){
 if(!art?.source('river'))return false;
 const middle=world._riverInfo(cx,cy);
 if(middle.distance>span*.68+164)return true;
 const iso=(x,y)=>[(x-y-cx+cy)*.8,(x+y-cx-cy)*.42];
 const steps=[];
 // Use global sample indices. Adjacent cached diamonds meet on the same
 // vertices and share the same bank, wet rocks and texture phase.
 for(let i=Math.floor((cx-span/2-84)/9);i<=Math.ceil((cx+span/2+84)/9);i++){
  const x=i*9,r=world._riverInfo(x,cy);
  steps.push({x,i,y:r.centerY,w:r.width,n:noise(i,r.row+97)});
 }
 function channel(extra,material,repeat,opacity,base){
  const edge=side=>steps.map(p=>iso(p.x,p.y+side*extra(p.w,p.n)));
  c.save();poly(c,edge(-1).concat(edge(1).reverse()),base);c.clip();
  if(material)texture(c,material,cx,cy,span,repeat,opacity);
  c.restore();
 }
 channel((w,n)=>w+99+n*22,'earth',292,.68,'#544426');
 channel((w,n)=>w+85+n*11,'shoal',296,.74,'#99804e');
 channel((w,n)=>w+67+n*11,'shoal',310,.56,'#359586');
 channel((w,n)=>w+28+n*8,'current',330,.82,'#308877');
 channel((w,n)=>w*.78+n*5,'current',330,.75,'#075461');
 for(const {x,i,y,w,n} of steps){
  for(const side of [-1,1]){
   const m=noise(i,side+43),v=y+side*(w+m*68+20);
   if(world.crossingAt?.(x,v,15))continue;
   const [u,t]=iso(x,v);
   if(n>.28&&m>.14){
    const size=8+34*m*n;
    oval(c,u,t+1,size*.65,size*.18,'#161f15a5');
    art.draw(c,'crag',u,t,size,size*.65,.76);
   }
   if(m>.58&&(m<=.84||!window.ATSUnderstory)){
    const [a,b]=iso(x,y+side*(w+87+n*26)),size=19+39*n;
    art.draw(c,m>.84?'thicket':'crag',a,b,size,size*(m>.84?.7:.46));
   }
   if(m>.48){
    const [a,b]=iso(x,y+side*(w+65-n*6));
    line(c,a,b,a+5+n*11,b+2+m*4,'#d1fff0bd',m*1.55);
   }
  }
 }
 return true;
}
function ford(c,b,cx,cy){
 // A shallow seam of sand and stepping stones, level with the current.
 // The brightest bed follows the playable width between the two banks.
 const pt=(i,j)=>[(b.x-b.y-cx+cy+i-j)*.8,(b.x+b.y-cx-cy+i+j)*.42];
 const w=b.width,h=b.length+115;
 for(let j=-h/2;j<h/2;j+=13){
  const [x,y]=pt(0,j);
  wash(c,x,y,w*.62,23,'#c6c68b32');
 }
 for(let i=-3;i<=3;i++)for(let j=-7;j<=7;j++){
  const n=noise(i+83*b.column,j+b.row*7),m=noise(i+61,j-29),size=8+21*n;
  const [x,y]=pt((i+m-.5)*w/7,(j+.65*n)*h/15);
  const edge=Math.abs(i)>2||Math.abs(j)>5;
  if(m<.21&&!edge)continue;
  oval(c,x+1,y,size*.63,size*.17,'#164d43aa');
  c.save();c.globalAlpha=edge?.91:.41+m*.36;
  art.draw(c,n>.45?'slate':'crag',x,y+2,size,size*(edge?.54:.38),.72);
  c.restore();
  c.beginPath();c.ellipse(x,y+2,size*.56,size*.17,.06,.12,2.78);
  c.strokeStyle=edge?'#dbffe6af':'#e0fff8a1';c.lineWidth=.55+n;c.stroke();
 }
 return true;
}
function crossing(c,b,cx,cy,world){
 if(!art?.source('river'))return false;
 if(b.type==='ford')return ford(c,b,cx,cy);
 if(window.ATSBridgeArt?.paint(c,b,cx,cy,'all',world))return true;
 const timber=b.type==='wood',military=b.type==='military';
 const w=b.maxX-b.minX,len=b.maxY-b.minY;
 // The sloped aprons connect the two banks at ground level. Only the
 // original deck has railings. Both ramps are open to the bank paths.
 const apron=b.vehicleCompatible?66:24,h=timber?19:32;
 const ox=(b.minX-cx-b.minY+cy)*.8,oy=(b.minX-cx+b.minY-cy)*.42;
 const pt=(u,v,z=0)=>[ox+(u-v)*.8,oy+(u+v)*.42-z];
 const stroke=(a,d,color,size=1)=>line(c,...a,...d,color,size);
 c.save();c.lineJoin='round';
 poly(c,[pt(0,-2),pt(w+34,-12),pt(w+39,len-8),pt(19,len+4)],'#09181aa8');
 for(const v of [len*.18,len*.77]){
  const size=timber?7:13;
  const a=w-9;
  poly(c,[pt(a-size,v),pt(a,v),pt(a,v,-h),pt(a-size,v,-h)],'#594d3a');
  poly(c,[pt(a,v),pt(a,v+size),pt(a,v+size,-h),pt(a,v,-h)],timber?'#4a3524':'#857661');
  stroke(pt(a,v),pt(a,v,-h),'#dccda0',1.4);
  const [x,y]=pt(a-size/2,v+size/2,-h);
  oval(c,x,y+2,size*1.3,2.5,'#daffed70');
  if(!timber)for(let i=1;i<size-1;i+=5)stroke(pt(a,v+i,-h+7),pt(a,v+i+3,-h+2),'#2a241f',2.6);
 }
 const side=timber?'#46301b':'#574e41';
 poly(c,[pt(w,0),pt(w,len),pt(w,len,-10),pt(w,0,-10)],side);
 for(let v=0;v<len;v+=17)stroke(pt(w,v,-1),pt(w,v,-10),'#1b140d80',1);
 stroke(pt(w,0,-1),pt(w,len,-1),'#e5d8ae',2.5);
 stroke(pt(w,0,-8),pt(w,len,-8),'#312e25',2);
 c.save();c.translate(ox,oy);c.transform(.8,.42,-.8,.42,0,0);
 const l=-apron,height=len+2*apron;
 const gradient=c.createLinearGradient(0,l,0,l+height);
 gradient.addColorStop(0,'#635b49');gradient.addColorStop(.18,timber?'#a47943':'#82796c');
 gradient.addColorStop(.73,timber?'#835a32':'#70695f');gradient.addColorStop(1,'#635b49');
 c.fillStyle=gradient;c.fillRect(0,l,w,height);
 const grain=art.sprite('earth',256);
 if(grain){c.save();c.globalAlpha=.13;c.drawImage(grain,0,l,w,height);c.restore()}
 if(timber){
  for(let v=l;v<l+height;v+=9){
   line(c,0,v,w,v,'#402d1d',1.2);line(c,0,v+1.5,w,v+1.5,'#efc7869c',1.4);
   if(v<len)for(const u of [8,w-8])oval(c,u,v+4,1.2,1.2,'#39271b');
  }
 }else{
  for(const u of [0,w-8]){
   c.fillStyle='#c4b69c';c.fillRect(u,l,8,height);
   c.fillStyle='#423b32';c.fillRect(u+1,l,1.2,height);
   for(let v=l;v<l+height;v+=15)line(c,u,v,u+8,v,'#554d3e',.85);
  }
  for(const x of [12,w-12])line(c,x,l,x,l+height,'#f2e7c7',1.85);
  if(military)for(let v=l;v<l+height-10;v+=21)line(c,w/2,v,w/2,v+12,'#eee7ce',2.4);
  else for(const x of [w/2-1.8,w/2+1.8])line(c,x,l,x,l+height,'#f3c255',1.25);
  for(const v of [0,len]){
   line(c,8,v,w-8,v,'#28251fe5',2);
   line(c,8,v+2,w-8,v+2,'#e0d3b4ae');
  }
 }
 c.restore();
 for(const u of [2,w-2]){
  const bays=Math.max(4,Math.ceil(len/24));
  for(let k=0;k<=bays;k++){
   const v=k/bays*len;
   stroke(pt(u,v),pt(u,v,12),'#241e16',4.1);
   stroke(pt(u,v),pt(u,v,12),timber?'#987143':'#dfb75c',2.5);
   stroke(pt(u-1,v,12),pt(u+1,v,12),'#ffe0a4',2.5);
  }
  for(const h of [5,11]){
   stroke(pt(u,0,h),pt(u,len,h),'#352c21',3);
   stroke(pt(u,0,h+1),pt(u,len,h+1),timber?'#efbf77':'#f6e5b5',1.3);
  }
 }
 c.restore();return true;
}
// Keep the edge outside sight atmospheric. This is generic vegetation only,
// never an unobserved terrain query, structure, resource or actor.
function canopyEdge(r,c){
 const {w,h}=r;
 if(!art?.source('jungle')||r.graphicsProfile.atmosphere===0)return;
 const k=clamp(r.camera.zoom,.62,1.3);
 const x=w/2-(r.camera.x-r.camera.y)*.8*k,y=h*.53-(r.camera.x+r.camera.y)*.42*k;
 art.texture(c,'jungle',x,y,w,h,1370*k,.27,1.1);
}
function atmosphere(r,c,view,king){
 const p=r.project(king.x,king.y),z=r.camera.zoom;
 const reach=(view+68)*1.125*z;
 c.save();c.translate(p.x,p.y);c.scale(1,.53);
 const fog=c.createRadialGradient(0,0,reach*.4,0,0,reach);
 fog.addColorStop(0,'#07201b00');fog.addColorStop(.55,'#0d222008');
 fog.addColorStop(.82,'#10251c33');fog.addColorStop(.94,'#0c201bb0');
 fog.addColorStop(1,'#10221dc7');c.fillStyle=fog;
 c.fillRect(-r.w-p.x,-2*r.h-2*p.y,3*r.w,6*r.h);c.restore();
 c.save();
 const light=c.createLinearGradient(0,0,r.w,r.h);
 light.addColorStop(0,'#ffdf9026');light.addColorStop(.5,'#ffe39808');light.addColorStop(1,'#0022262a');
 c.fillStyle=light;c.fillRect(0,0,r.w,r.h);
 const vign=c.createRadialGradient(r.w*.5,r.h*.46,Math.min(r.w,r.h)*.26,r.w*.5,r.h*.46,Math.hypot(r.w,r.h)*.52);
 vign.addColorStop(0,'#02080d00');vign.addColorStop(.81,'#020e0c0c');vign.addColorStop(1,'#02101366');
 c.fillStyle=vign;c.fillRect(0,0,r.w,r.h);c.restore();
}
function crownRing(c,r){
 const k=1/clamp(r.camera.zoom,.63,1.6);
 c.save();c.beginPath();c.ellipse(0,1,42,14,0,0,TAU);
 c.lineWidth=4.2*k;c.strokeStyle='#062323c2';c.stroke();
 c.lineWidth=2.2*k;c.strokeStyle='#47e5da';c.stroke();
 c.fillStyle='#38e9e118';c.fill();c.restore();
}
const silhouettes=new Map();
function actorShadow(r,c,pose,geometry,image){
 if(!geometry||!image||r.graphicsProfile.shadows<2||r.detailLevel>=3||r.camera.zoom<.75)return;
 if(r.busyScene&&!pose.king)return;
 const dir=pose.mirror?-1:1,{f,x,y,width,height}=geometry;
 const id=pose.atlas+':'+pose.row+':'+pose.column;
 let stamp=silhouettes.get(id);
 if(!stamp){
  if(r._castBudget<=0)return;
  r._castBudget--;
  stamp=document.createElement('canvas');stamp.width=stamp.height=56;
  const b=stamp.getContext('2d');
  b.drawImage(image,f.x,f.y,f.w,f.h,0,0,56,56);
  b.globalCompositeOperation='source-in';b.fillStyle='#081317';b.fillRect(0,0,56,56);
  if(silhouettes.size>=192)silhouettes.delete(silhouettes.keys().next().value);
  silhouettes.set(id,stamp);
 }
 c.save();c.globalAlpha*=.24;c.translate(0,-geometry.plant);c.transform(1,0,-dir*.54,-.245,0,0);c.translate(0,geometry.plant);
 c.drawImage(stamp,x,y,width,height);c.restore();
}
function cage(r,c,o){
 const w=clamp((o.w||62)*1.69,90,145),h=w*.94;
 const sheet=art?.sprite('cage',w*r.camera.zoom);
 if(!sheet)return false;
 const count=clamp(Math.floor(Number(o.count??o.prisoners??3)||0),0,3);
 const champions=(o.championRemaining??o.championCount??0)+(o.recapturedApes||[]).filter(a=>a.champion?.prisonChampion).length;
 c.save();wash(c,2,3,w*.62,h*.24,'#090f14e9');
 if(r.graphicsProfile.shadows>1&&!r.busyScene)cast(c,'cage',w,h,.79,.23);
 c.translate(-w*.5,-h*.785);
 // Paint the straw first, then the prisoners, then the foreground bars.
 // The rear wall never occludes a face.
 c.drawImage(sheet,0,0,w,h);
 c.save();poly(c,[[w*.082,h*.205],[w*.38,h*.09],[w*.911,h*.33],[w*.91,h*.805],[w*.605,h*.931],[w*.08,h*.742]]);c.clip();
 const slots=count===1?[[.44,.797]]:count===2?[[.328,.733],[.691,.796]]:[[.293,.689],[.7,.746],[.464,.84]];
 for(let i=0;i<count;i++){
  const prisoner=o.recapturedApes?.[i],legend=i<champions||o.prisonReward==='champion'&&i===0;
  const species=prisoner?.species||o.captiveSpecies||(legend?'gorilla':['chimpanzee','orangutan','gorilla','gibbon'][i]);
  const actor={id:o.id+'-captive-'+i,species,dir:(i%2?.44:1.092)+(r.reducedMotion?0:.26*Math.sin(r.time*.87+i*2.76+o.x)),state:'captive',age:260,hp:1,maxHp:1,
   champion:legend?{prisonChampion:true}:undefined,outfit:prisoner?.outfit,regalia:prisoner?.regalia};
  if(!r.reducedMotion)actor.phase=i*3.5;
  const [x,y]=slots[i];
  r.drawApeMini(c,x*w,y*h,w/(count===1?99:count===2?126:142),actor);
 }
 c.restore();
 // Occlude only the front uprights and rails. The original floor is
 // opaque, so a second full draw would hide prisoners up to their necks.
 c.save();c.scale(w,h);c.beginPath();
 const face=points=>{c.moveTo(...points[0]);for(const p of points.slice(1))c.lineTo(...p);c.closePath()};
 face([[.026,.149],[.60,.414],[.97,.259],[.97,.388],[.60,.49],[.026,.226]]);
 face([[.017,.607],[.61,.886],[.98,.777],[.982,.991],[.57,.996],[.017,.723]]);
 for(const [x,d] of [[.041,.088],[.141,.027],[.201,.028],[.262,.028],[.326,.029],[.39,.031],[.458,.032],[.525,.032],[.567,.102],[.89,.076]]){
   const y=x>.6?.29:.172+x*.433;c.rect(x,y,d,.57);
 }
 c.rect(.658,.349,.232,.54);c.clip('nonzero');
 c.drawImage(sheet,0,0,1,1);c.restore();
 if(o.count>0&&!o.prisonUnlocked&&r.detailLevel<3){
  c.fillStyle='#27190c';c.fillRect(w*.76,h*.658,w*.055,h*.053);
  c.fillStyle=champions?'#ffd977':'#dea249';c.fillRect(w*.766,h*.658,w*.042,h*.044);
  c.fillStyle='#583111';c.fillRect(w*.785,h*.671,w*.009,h*.017);
 }
 c.restore();r.drawArtworkDamage?.(c,o,w*.73,h*.65);
 return true;
}
// A port works as a district. Commerce belongs by traffic, loading piers
// face the water and workshops flank motor yards. The grid offsets keep
// adjacent plots from repeating a facade, even on long straight avenues.
const docks=['freight','grain','pumps','repair','mill','containers','transit','firehouse',
 'depot','cafe','transformer','cargoCrane','shop','brick','freight','transit','deco'];
const fronts=['brick','shop','suites','cafe','terrace','deco','glass','awning','suites','brick','firehouse','terrace','shop','cafe'];
function streetscape(o,site,k){
 if(!site?.city||!window.ATSProvinceArt.source('port'))return null;
 const u=Math.floor((o.x-site.x)/124),v=Math.floor((o.y-site.y)/124);
 const n=Math.abs(4000+u*5+v*3+Math.floor(u/6)*2+site.tier);
 const pool=site.motorPool;
 if(o.repairBay)return pool&&o.y<site.y+pool.y?'garage':'repair';
 // Each side of a motor court has its own short row of support services.
 // Preserve the two open repair bays at the working end of the yard.
 if(pool){
  const bay=Math.floor((pool.side*(o.x-site.x)-pool.start)/124),row=Math.floor((o.y-site.y-pool.y)/124);
  if(bay>=0&&bay<=3){
   if(row===-2)return ['firehouse','freight','containers','transformer'][bay];
   if(row===1)return ['brick','pumps','transit','mill'][bay];
  }
 }
 if(o.borough==='industry'){
  const style=docks[n%docks.length];
  if(style==='cargoCrane'&&v<2)return 'transit';
  return style;
 }
 if(o.highRise)return null;
 if(o.borough==='residential'){
  if(o.cityArt===1)return n%3?'glass':'spire';
  if(o.cityArt===6&&n%5===0)return 'medical';
  return fronts[n%fronts.length];
 }
 if(o.cityArt===6)return n%4===0?'medical':n%3===0?'cafe':'brick';
 if(o.cityArt===11&&n%4===1)return 'cafe';
 if(o.cityArt===5&&k>.82)return 'pumps';
 return null;
}
function facade(r,c,o,kind,w,h){
 if(!art?.source('district'))return false;
 const site=r._structureWorld?.sites.get(o.siteId);
 const k=noise(o.x+21,o.y-7);
 const apartment=k<.18?'deco':k<.43?'terrace':k<.74?'suites':'brick';
 const name=kind==='radio'?'relay':kind==='generator'||o.powerGenerator?'diesel':
   o.securityStation?'guardhouse':o.workShelter?'kitchen':kind==='prison'?'checkpoint':
   kind==='tent'?(o.x>site?.x?'tent':'kitchen'):
   kind==='tower'&&(o.floodlight||site?.military&&k>.55||site?.type==='hunter')?'post':
   o.commandCenter?(site?.city?'townhall':'command'):
   (kind==='house'&&streetscape(o,site,k))|| (o.repairBay?'garage':
   o.highRise?(k<.49?'glass':'spire'):
   o.borough==='industry'?(k<.34?'transit':k<.62?'freight':k<.81?'depot':'garage'):
   kind==='tower'?'watch':kind==='barracks'?'barracks':
   kind==='depot'&&o.cityArt===5?'freight':
   ['depot','command','garage','tent','guardhouse','checkpoint'].includes(kind)?kind:
   o.cityArt===0?'townhall':o.cityArt===1?(k>.77?'spire':k>.47?'glass':apartment):
   o.cityArt===2?(k>.61?'awning':k>.38?'deco':'shop'):
   o.cityArt===3?apartment:o.cityArt===5?(k<.52?'transit':'freight'):
   o.cityArt===6?(k>.49?'medical':'brick'):o.cityArt===10?(k<.36?'shop':apartment):
   o.cityArt===11?(k<.48?'awning':'shop'):o.cityArt===15?'medical':
   kind==='house'&&!Number.isInteger(o.cityArt)?(site?.type==='checkpoint'?'checkpoint':'guardhouse'):null);
 if(!name)return false;
 const street=['firehouse','pumps','cargoCrane','grain','transformer','mill','repair','containers','cafe','terrace','awning','suites','spire','townhall','freight','shop','brick','transit','medical','glass','deco'].includes(name),tower=name==='watch';
 const width=name==='post'?Math.min(h*.757,103):name==='relay'?Math.min(h*.635,112):
   street?w*.91:tower?h*.62:name==='command'?w*1.04:name==='guardhouse'?w*.88:w;
 const ratio={firehouse:1.02,pumps:.84,cargoCrane:.92,grain:1.069,transformer:.88,mill:.94,repair:.86,containers:.78,cafe:.95,post:1.24,relay:1.5,kitchen:.95,diesel:.91,deco:1.12,shop:.87,transit:.87,medical:1.12,glass:1.38,brick:1.23,spire:1.676,suites:1.32,townhall:.998,freight:.85,terrace:1.43,awning:1.23,guardhouse:1.1,checkpoint:.88,command:.98,garage:.93,
   tent:.98,barracks:1.02,depot:.76};
 const height=tower?h*1.09:width*(ratio[name]||.95);
 const base=tower?.91:name==='post'?.848:name==='relay'?.881:street?.835:name==='command'?.83:.8;
 if(r.graphicsProfile.shadows&&r.detailLevel<3)cast(c,name,width,height,base,.32);
 oval(c,2,4,width*.46,width*.18,'#0b111250');
 art.draw(c,name,0,0,width,height,base);
 // Dress the occupied footprint only. Leave the street and firing lanes open.
 if(!o.borough&&r.detailLevel<3&&r.camera.zoom>.58&&o.hp>0){
  const workshop=name==='garage'||name==='depot';
  if(workshop||name==='tent'||(name==='guardhouse'&&k<.42)){
   const size=width*(workshop?.32:.36),x=(workshop?-.32:.308)*width,y=width*.133;
   oval(c,x,y,size*.49,size*.14,'#17130955');
   art.draw(c,'stores',x,y,size,size*.78,.81);
  }else if(name==='post'&&site?.military){
   const size=width*.59;
   art.draw(c,'sandbags',-width*.16,width*.14,size,size*.68,.86);
  }
 }
 if(name==='relay'&&o.powered!==false&&!(o.disabledUntil>r.time)){
  const alpha=r.reducedMotion?.44:Math.sin(r.time*5.64)*.38+.43;
  r.glow(c,-width*.023,-height*(base-.068),16,'255,56,20',alpha);
 }
 if(name==='post'&&o.powered!==false&&r.detailLevel<3){
  r.glow(c,-width*.4,-height*.48,12,'252,218,143',.46);
  r.glow(c,width*.06,-height*.39,14,'252,218,143',.38);
 }
 if(o.powered!==false&&tower&&r.detailLevel<3)r.glow(c,0,-height*.85,19,'247,211,131',.38);
 r.drawArtworkDamage?.(c,o,width*.83,height*.88);
 return true;
}
function street(c,x,y,step,n){
 c.save();c.translate(x,y);
 // Curbs and lane markings share the paving's world-aligned block origin.
 c.fillStyle='#363b3b8a';
 for(const t of [0,step-17]){
  c.fillRect(t,0,17,step);c.fillRect(0,t,step,17);
 }
 c.fillStyle='#e3d7b6cc';
 for(const t of [16,step-17]){
  c.fillRect(t,16,1,step-32);c.fillRect(16,t,step-32,1);
 }
 c.fillStyle='#f9ca74ca';
 for(let u=25;u<step-24;u+=18){
  c.fillRect(u,0,9,1);c.fillRect(0,u,1,9);
 }
 if(n>.35){
  c.fillStyle='#f1e3c9bc';
  for(let j=0;j<4;j++){
   c.fillRect(2+j*3.7,18,2,7);c.fillRect(18,2+j*3.7,7,2);
   c.fillRect(step-15+j*3.7,18,2,7);c.fillRect(18,step-15+j*3.7,7,2);
  }
 }
 c.restore();
}
window.ATSBattlefield={grass,tree,stream,crossing,canopyEdge,atmosphere,crownRing,actorShadow,cage,facade,street};
})();
