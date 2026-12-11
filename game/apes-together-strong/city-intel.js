/* City reports use existing discoveries. Looking for a city never loads its district. */
(()=>{
 const known=(g,s)=>s.known||s.cleared||g.world.discovered?.has(Math.floor(s.x/(g.world.revealCellSize||192))+','+Math.floor(s.y/(g.world.revealCellSize||192)));
 const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
 const direction=(a,b)=>['E','SE','S','SW','W','NW','N','NE'][(Math.round(Math.atan2(b.y-a.y,b.x-a.x)*4/Math.PI)+8)%8];
 const status=s=>s.cleared?'Liberated':window.ATSCityResponse?.labels?.[s.cityResponse?.stage||0]||'Patrol';
 function defenseReport(g,s){
  if(!s.gateFronts?.length)return '';
  const gates=s.gateFronts.length,ids=s.turretIds||[];
  const intact=ids.reduce((n,id)=>{
   const turret=g.world.objects.get(id);
   return n+(turret?.hp>0&&!turret.dead?1:0);
  },0);
  return gates+' fortified '+(gates===1?'approach':'approaches')+' · '+intact+' of '+ids.length+' turrets intact';
 }
 let cache,tracked,marker,next=0;
 function tick(g,renderer){
  if(!tracked)return;
  if(tracked.world!==g.world){tracked=null;if(marker)marker.hidden=true;return}
  if(g.time<next&&next-g.time<.3)return;
  next=g.time+.2;
  if(!marker){
   marker=document.createElement('button');marker.type='button';marker.title='Stop tracking this city';
   marker.style.cssText='position:absolute;bottom:22%;left:50%;transform:translateX(-50%);z-index:14;pointer-events:auto;border:1px solid #bc955a;background:#0d2424e8;color:#ffe5a6;padding:8px 14px;border-radius:20px;font:600 13px system-ui';
   marker.onclick=()=>{tracked=null;marker.hidden=true};document.getElementById('hud').append(marker);
  }
  const a=renderer.project(g.king.x,g.king.y),b=renderer.project(tracked.x,tracked.y),angle=Math.atan2(b.y-a.y,b.x-a.x);
  const arrow=['→','↘','↓','↙','←','↖','↑','↗'][(Math.round(angle/(Math.PI/4))+8)%8];
  const d=distance(g.king,tracked);
  marker.hidden=d<450;marker.textContent=arrow+'  City · '+Math.round(d)+' paces   ×';
  if(d<450)tracked=null;
 }
 function cities(g){
  if(cache?.world!==g.world||Math.abs(g.time-cache.time)>1)cache={world:g.world,time:g.time,list:Array.from(g.world.sites.values()).filter(s=>s.city&&known(g,s))};
  return cache.list;
 }
 function report(root,g,focus){
  root.replaceChildren();
  const add=(tag,text)=>{const el=document.createElement(tag);el.textContent=text;root.append(el);return el};
  const near=window.ATSHumanCities?.nearest(g.world,g.king.x,g.king.y);
  if(near&&Number.isFinite(near.x)&&Number.isFinite(near.y))add('p','Nearest city · '+direction(g.king,near)+' · about '+Math.round(distance(g.king,near)/100)*100+' paces');
  if(near){
   const track=add('button',tracked?'Stop tracking':'Track nearest city');
   track.type='button';track.onclick=()=>{tracked=tracked?null:{world:g.world,x:near.x,y:near.y};next=0;if(marker)marker.hidden=true;report(root,g,focus)};
  }
  const list=cities(g).slice().sort((a,b)=>distance(g.king,a)-distance(g.king,b));
  if(!list.length)add('p','Explore a city to see its districts and response here.');
  for(const s of list){
   const r=s.cityResponse;
   const b=add('button',s.name+' · '+Math.round(distance(g.king,s))+' paces');
   b.type='button';b.onclick=()=>focus(s);b.style.width='96%';
   add('div',status(s)+(r&&!s.cleared?' · '+r.remaining+' reserves remaining':''));
   if(s.frontierSize)add('p',s.frontierSize[0].toUpperCase()+s.frontierSize.slice(1)+' · '+s.frontierBanner+' banner');
   const defenses=defenseReport(g,s);
   if(defenses)add('p',defenses);
   add('p',(s.districts||[]).map(d=>d.name).join(' · '));
  }
 }
 function paint(c,g,project,z){
  c.save();
  if(tracked&&tracked.world===g.world){
   const p=project(tracked);window.ATSCityArt?.draw(c,0,p.x,p.y,42,42);c.textAlign='center';c.fillStyle='#ffce78';c.font='bold 13px system-ui';c.fillText('Tracked city',p.x,p.y+15);
  }
  for(const s of cities(g)){
   const p=project(s),r=Math.max(15,(s.radius||470)*z);
   if(p.x+r<0||p.y+r<0||p.x-r>innerWidth||p.y-r>innerHeight)continue;
   const color=s.cleared?'#9be1b9':s.cityResponse?.stage?'#ff9066':'#e4b792';
   c.fillStyle=color+'20';c.strokeStyle=color;c.lineWidth=1.5;c.beginPath();c.arc(p.x,p.y,r,0,Math.PI*2);c.fill();c.stroke();
   if(r>88)for(const [i,d] of (s.districts||[]).entries()){
    const q=project(d);window.ATSCityArt?.draw(c,d.art??[12,14,11,4][i%4],q.x,q.y,34,32);
    c.font='12px system-ui';c.textAlign='center';c.fillStyle='#fff5d4';c.fillText(d.name,q.x,q.y+14);
   }
   window.ATSCityArt?.draw(c,0,p.x,p.y+12,42,42);
   c.font='bold 14px system-ui';c.textAlign='center';const label=s.name+' · '+status(s),w=c.measureText(label).width;
   c.fillStyle='#0b171aee';c.fillRect(p.x-w/2-7,p.y-r-24,w+14,22);c.fillStyle=color;c.fillText(label,p.x,p.y-r-9);
  }
  c.restore();
 }
 window.ATSCityIntel={report,paint,tick,defenseReport};
})();

