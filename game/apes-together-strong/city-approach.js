/* Exterior approaches are chosen once per order. Local obstacle avoidance,
   crossings, streaming and damage remain in the ordinary movement engine.
   Waypoints live on the saved order. Each marcher has an independent cursor. */
(() => {
 'use strict';
 const finite=p=>p&&Number.isFinite(p.x)&&Number.isFinite(p.y);
 const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
 const normal={south:[0,1],north:[0,-1],east:[1,0],west:[-1,0]};
 const point=p=>({x:p.x,y:p.y});
 function facing(site,o){
  if(Object.hasOwn(normal,o.cityFortificationFacing))return o.cityFortificationFacing;
  const x=o.x-site.x,y=o.y-site.y;
  return Math.abs(x)>Math.abs(y)?x<0?'west':'east':y<0?'north':'south';
 }
 function bounds(s){
  if(s.metroVersion)return {left:s.x-s.footprintX,right:s.x+s.footprintX,
   top:s.y-124*s.northBlocks,bottom:s.y+124*s.southBlocks};
  const w=(s.cityCoreBlocks||s.cityHalfBlocks||0)*124;
  const side=(n,i)=>s.wardFacings?.includes(i)?s.cityHalfBlocks*124:w||n||s.radius||366;
  const x=s.boroughBlocks?124*s.boroughBlocks:0;
  return {left:s.x-Math.max(x,side(s.extentX||s.footprintX,3)),right:s.x+Math.max(x,side(s.extentX||s.footprintX,1)),
   top:s.y-side(s.extentY||s.footprintY,2),bottom:s.y+side(s.extentY||s.footprintY,0)};
 }
 // Return true only for a nonzero intersection with the interior. A segment
 // along an outside edge is legal, a shortcut through a corner is not.
 function enters(a,b,r){
  let lo=0,hi=1;
  for(const [v,d,min,max] of [[a.x,b.x-a.x,r.left,r.right],[a.y,b.y-a.y,r.top,r.bottom]]){
   if(!d){if(v<=min||v>=max)return false;continue}
   const u=(min-v)/d,w=(max-v)/d;
   lo=Math.max(lo,Math.min(u,w));hi=Math.min(hi,Math.max(u,w));
   if(lo>=hi)return false;
  }
  return true;
 }
 function nearDry(g,p,dx,dy,site,side){
  const r=bounds(site);
  const outer=q=>side==='south'?q.y>=r.bottom+51:side==='north'?q.y<=r.top-51:
    side==='east'?q.x>=r.right+51:side==='west'?q.x<=r.left-51:
    q.x<=r.left-51||q.x>=r.right+51||q.y<=r.top-51||q.y>=r.bottom+51;
  const w=g.world,touch=q=>w.waterBlocked?.(q.x,q.y,16)||
    (w.boundsReady?.(q.x-16,q.y-16,q.x+16,q.y+16)!==false&&g.navigation?.blocked?.(q.x,q.y,15,'ape'));
  const same=q=>!w.landRegionAt||w.landRegionAt(q.x,q.y)===w.landRegionAt(site.x,site.y);
  let spare=null;
  for(const k of [0,34,-34,68,-68,108,-108,145,-145,205,-205,265,-265]){
   for(const shift of [0,40,-40,80,-80]){
    const q={x:p.x+dx*k-dy*shift,y:p.y+dy*k+dx*shift};
    if(!outer(q)||touch(q))continue;
    if(same(q))return q;
    spare||=q;
   }
  }
  return spare||p;
 }
 function circuit(from,to,corners,r){
  // Small visibility graph. A force on the correct side can go straight
  // to its staging point. Otherwise compare both exterior approaches.
  const pts=[from,...corners,to],cost=pts.map(()=>Infinity),prev=[],seen=new Set();
  cost[0]=0;
  for(let pass=0;pass<pts.length;pass++){
   let u=-1;
   for(let i=0;i<pts.length;i++)if(!seen.has(i)&&(u<0||cost[i]<cost[u]))u=i;
   if(u<0||!Number.isFinite(cost[u]))break;
   seen.add(u);
   if(u===pts.length-1){
    const path=[];
    for(let j=u;j;j=prev[j])path.unshift(pts[j]);
    return path;
   }
   for(let v=1;v<pts.length;v++){
    if(seen.has(v)||enters(pts[u],pts[v],r))continue;
    const k=cost[u]+distance(pts[u],pts[v]);
    if(k<cost[v]){cost[v]=k;prev[v]=u}
   }
  }
  return null;
 }
 function plan(g,from,o){
  const s=g.world.sites?.get(o?.siteId);
  if(!s||!finite(from)||!finite(o)||!s.city&&!s.fortressVersion||
     !['gate','cityTurret'].includes(o.type)&&!(o.type==='wall'&&o.climbAccess)||o.defenseRing===3)return null;
  const r=bounds(s),side=facing(s,o),[dx,dy]=normal[side];
  const ex=s.city?142:115;
  // A recessed gate or ladder can be inside the city's bounding rectangle
  // while its approach is outdoors. Check the face before routing out.
  if((from.x-o.x)*dx+(from.y-o.y)*dy>0&&distance(from,o)<ex+83)return null;
  let start=from;
  const prefix=[];
  if(enters(from,from,r)){
   // A force already in the streets has no reason to leave and re-enter.
   if(!s.city||!window.ATSHumanCities||ATSHumanCities.inFootprint(s,from.x-s.x,from.y-s.y))return null;
   const options=[{x:r.left-ex,y:from.y},{x:r.right+ex,y:from.y},{x:from.x,y:r.top-ex},{x:from.x,y:r.bottom+ex}];
   start=options.sort((a,b)=>distance(a,from)-distance(b,from))[0];prefix.push(start);
  }
  const goal={x:dx?dx>0?r.right+ex:r.left-ex:o.x,y:dy?dy>0?r.bottom+ex:r.top-ex:o.y};
  const stage=nearDry(g,goal,dx,dy,s,side);
  const corners=[];
  for(const x of [-1,1])for(const y of [-1,1]){
   const c={x:x>0?r.right+ex:r.left-ex,y:y>0?r.bottom+ex:r.top-ex};
   const q=nearDry(g,c,0,y,s);
   corners.push(q);
   // On a riverside quay a second choice farther inland may be required.
   if(distance(c,q)>80)corners.push(nearDry(g,{x:c.x+123*x,y:c.y},0,y,s));
  }
  const outer={left:r.left-31,top:r.top-31,right:r.right+31,bottom:r.bottom+31};
  const path=circuit(start,stage,corners,outer)||circuit(start,stage,corners,r)||
    circuit(start,goal,[{x:r.left-ex,y:r.top-ex},{x:r.right+ex,y:r.top-ex},{x:r.left-ex,y:r.bottom+ex},{x:r.right+ex,y:r.bottom+ex}],r);
  if(!path)return null;
  const via=[],add=p=>{if(distance(p,via.at(-1)||from)>23)via.push(point(p))};
  for(const q of [...prefix,...path]){
   const a=via.at(-1)||from,skip={};
   for(let trial=0;trial<5;trial++){
    const b=g.world.crossingFor?.(a,q,'ape',skip);
    if(!b||b.approaches?.length!==2)break;
    const n=a.y<q.y?0:1,near=b.approaches[n],far=b.approaches[1-n];
    // Both connecting legs must also stay out of the protected footprint.
    // The navigator still chooses lanes within the traversable deck.
    if(!enters(a,near,r)&&!enters(near,far,r)&&!enters(far,q,r)){
     if(g.world.crossingAt?.(a.x,a.y)?.id!==b.id)add(near);
     add(far);break;
    }
    if(!b.id||skip[b.id])break;
    skip[b.id]=Infinity;
   }
   add(q);
  }
  return via.length?{side,via}:null;
 }
 function prepare(siege,species,orders,append){
  const g=siege.g;
  const perimeter=o=>(o.type==='attack'||o.type==='climb')&&o.targetKind==='object';
  if(!orders.some(perimeter))return orders;
  let from=append?siege.groups[species[0]]?.orders?.at(-1):null;
  return orders.map(o=>{
   const last=from;from=o;
   if(!perimeter(o))return o;
   const target=siege.resolve(o);
   if(!target||o.type!=='climb'&&!['gate','cityTurret'].includes(target.type))return o;
   const approach=plan(g,last||siege.center(species),target);
   return {...o,approach};
  });
 }
 function current(a,o){
  const via=o?.approach?.via;
  if(!Array.isArray(via)||via.length>32)return null;
  const i=a.armyOrder?.approachIndex||0;
  return Number.isInteger(i)&&i>=0&&finite(via[i])?via[i]:null;
 }
 function travel(siege,a,o,dt){
  let p=current(a,o);
  if(!p)return false;
  const g=siege.g;
  while(p&&distance(a,p)<42){
   a.armyOrder.approachIndex=(a.armyOrder.approachIndex||0)+1;
   delete a.siegeRoute;delete a._siegeProgress;delete a._orderStall;
   p=current(a,o);
  }
  if(!p)return false;
  a.routeStatus='Approaching '+o.approach.side+' flank';a.target=point(p);
  g.move(a,p.x-a.x,p.y-a.y,a.speed,dt);
  if(!a._siegeProgress||distance(a,a._siegeProgress)>12){
   a._siegeProgress={...point(a),at:g.time};delete a._orderStall;
  }else if(g.time-a._siegeProgress.at>12){
   const group=siege.groupFor(a);
   if(group)group.blocked='route';
   a._orderStall=true;delete a._siegeProgress;
  }
  return true;
 }
 window.ATSCityApproach={plan,prepare,travel,current,enters,bounds,facing};
})();
