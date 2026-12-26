import { localHouseId } from './house-control.mjs';
import { atWar } from './core.mjs';
import { armyArrivalTurns } from './movement-timing.mjs';
import { boardingArrival, boardingCount } from './naval.mjs';
import { fleetSpeed, troopCount } from './naval-state.mjs';
import { nodeTile } from './naval-graph.mjs';

export function fleetArrivalTurns(f,s=null) {
  const offset=s&&f.resolvedTurn===s.turn?1:0;
  const budget=(fleetSpeed(f)+(f.sailingCarry||0))*(offset?1:1-(s&&f.movementTurn===s.turn?f.movementSpent||0:0));
  return Math.max(0,Math.ceil(((f.path?.length||0)-budget)/fleetSpeed(f)))+offset;
}
export const arrivalText = turns => turns===null?'Route unavailable':turns===0?'this turn':`in ${turns} turn${turns===1?'':'s'}`;
const eta = turns => turns===null?'Uncertain':turns===0?'This turn':`${turns} turn${turns===1?'':'s'}`;

// Substitute only the order being considered. The filtered view remains the
// source of movement costs, visible contacts, transport capacity and timing.
export function mapOrders(s,owner=localHouseId(s),map={}) {
  const orders=[];
  const enemies=new Set((s.armies||[]).filter(a=>atWar(s,owner,a.owner)&&(!s.tiles[a.tile]?.fog||s.tiles[a.tile].fog==='visible')).map(a=>a.tile));
  for(const f of s.fleets||[]){
    if(f.owner!==owner||f.cargoUnknown)continue;
    const path=(f.path||[]).map(nodeTile),turns=fleetArrivalTurns(f,s);
    if(path.length||['attack','unload','blockade','intercept','escort'].includes(f.order)){
      const target=f.attackTile||f.landing||path.at(-1)||f.tile;
      // A contested landing follows the actual sailing route, never a second
      // straight red line through islands between the ship and its target.
      const hostile=f.order==='attack'||(f.order==='unload'&&enemies.has(target));
      const kind=hostile?'attack':f.order==='unload'?'unload':'sail';
      orders.push({id:f.id,kind,from:f.tile,target,path,turns,label:`${{attack:'ATTACK',unload:'UNLOAD',sail:'SAIL'}[kind]} ${arrivalText(turns)}`});
    }
    if(f.loadedTurn===s.turn)orders.push({id:f.id+'-loaded',kind:'load',from:f.tile,target:f.tile,path:[],turns:0,label:'LOADED THIS TURN'});
    if(f.unloadedTurn===s.turn)orders.push({id:f.id+'-unloaded',kind:'unload',from:f.tile,target:f.tile,path:[],turns:0,label:'UNLOADED THIS TURN'});
  }
  for(const army of s.armies||[]){
    if(army.owner!==owner)continue;
    const r=map.previewOrder,ids=map.previewPath;
    const preview=ids?.length>1&&(r?.id||map.armyId)===army.id&&ids[0]===army.tile&&
      (r?.turn==null||r.turn===s.turn)&&(!r?.owner||r.owner===owner);
    const boarding=map.previewBoarding?.army===army.id;
    const a=preview?{...army,order:r?.order||'move',target:ids.at(-1),path:ids.slice(1),embarkOrder:null}:army;
    const embark=boarding?map.previewBoarding:a.embarkOrder;
    if(embark){
      const f=s.fleets?.find(f=>f.id===embark.fleet&&f.owner===owner&&!f.cargoUnknown);
      if(!f||embark.status==='paused'||boardingCount(s,a,f)<Math.min(embark.count,troopCount(a)))continue;
      const route=boardingArrival(s,a,f);
      if(route)orders.push({id:a.id,kind:'load',from:a.tile,target:route.target,path:[...route.path,route.target],
        turns:route.turns,label:`BOARD ${arrivalText(route.turns)}`,preview:boarding,boarding:true});
      continue;
    }
    if(a.order==='ranged'||a.order==='bombard'){
      const turns=a.resolvedTurn===s.turn?1:0;
      orders.push({id:a.id,kind:'attack',from:a.tile,target:a.target,path:[],turns,clash:turns===0&&enemies.has(a.target),label:`FIRE ${arrivalText(turns)}`});
      continue;
    }
    if(!a.path?.length&&!a.structureTarget)continue;
    const route=[];
    let kind=a.order==='attack'?'attack':'march';
    for(const id of a.path||[]){
      if(!s.tiles[id])break;
      route.push(id);
      if(enemies.has(id)){kind='attack';break;}
    }
    const target=route.at(-1)||a.target,turns=armyArrivalTurns(s,a,route);
    orders.push({id:a.id,kind,from:a.tile,target,path:route,turns,preview:!!preview,
      clash:kind==='attack'&&turns===0&&enemies.has(target),
      label:`${kind==='attack'?'ARRIVE AT TARGET':'MARCH'} ${arrivalText(turns)}`});
  }
  return orders.filter(o=>s.tiles[o.from]&&s.tiles[o.target]);
}

const BLUE='#2189f3',RED='#ed3937',BROWN='#995021';
const color=o=>o.kind==='attack'?RED:o.kind==='load'?BROWN:o.kind==='march'&&o.preview?'#ffc733':BLUE;
const priority=(o,map)=>o.preview?3:o.id===map.armyId?2:o.from===map.selected?1:0;

// Work in screen pixels so foreshortening can't squash the dots or text.
function overlay(c,map){
  const z=map.zoom||1,sy=z*(map.pitch||1),x=map.x||0,y=map.y||0;
  c.save();c.translate(x,y);c.scale(1/z,1/sy);
  return p=>({x:(p.x-x)*z,y:(p.y-y)*sy});
}

function outsideTarget(points,zoom){
  // End at the near edge of the highlighted space, even when a sampled
  // road has dozens of short segments inside the destination hex.
  let trim=21.8*zoom+6;
  for(let i=points.length-1;i>0;i--){
    const b=points[i],a=points[i-1],length=Math.hypot(b.x-a.x,b.y-a.y);
    if(trim<length){
      const u=trim/length;
      return [...points.slice(0,i),{x:b.x+(a.x-b.x)*u,y:b.y+(a.y-b.y)*u}];
    }
    trim-=length;
  }
  return points;
}
function trail(c,points,o,zoom,focused,w=Infinity,h=Infinity){
  if(points.length<2)return;
  if(o.preview&&!o.boarding)points=outsideTarget(points,zoom);
  const size=Math.min(8,4+zoom)+(focused?1:0),step=(size+3)*1.55;
  c.save();c.lineCap='round';c.lineJoin='round';c.beginPath();
  c.moveTo(points[0].x,points[0].y);
  for(const p of points.slice(1))c.lineTo(p.x,p.y);
  // Round zero-length dashes give true dots. Stroke just the dots, never a
  // backing line. Two half-frequency strokes stay in phase across road bends.
  const dots=(ink,width,gap=step,offset=0)=>{
    c.setLineDash([0,gap]);c.lineDashOffset=offset;
    c.strokeStyle=ink;c.lineWidth=width;c.stroke();
  };
  dots('#0a242dcc',size+3);
  dots('#fff2c9',size+1.6);
  if(o.kind==='load'){
    dots(BROWN,size,2*step);
    dots(BLUE,size,2*step,step);
  }else dots(color(o),size);
  c.setLineDash([]);
  const b=points.at(-1),a=points.at(-2);
  if((a.x!==b.x||a.y!==b.y)&&Math.abs(b.x)<w+12&&Math.abs(b.y)<h+12){
    c.translate(b.x,b.y);c.rotate(Math.atan2(b.y-a.y,b.x-a.x));
    if(o.preview)c.scale(1.58,1.58);
    c.beginPath();c.moveTo(5,0);c.lineTo(-7,-6);c.lineTo(-4,0);c.lineTo(-7,6);c.closePath();
    c.lineWidth=3.2;c.strokeStyle='#0a242d';c.stroke();
    c.lineWidth=1.5;c.strokeStyle='#fff2c9';c.stroke();c.fillStyle=color(o);c.fill();
  }
  c.restore();
}

function projected(o,s,project,pixel){
  const sea=id=>pixel(s.tiles[id]);
  if(o.boarding&&project){
    const land=[o.from,...o.path.slice(0,-1)],points=project(land);
    return land.at(-1)===o.target?points:[...points,sea(o.target)];
  }
  const ids=[o.from,...o.path];
  if(ids.at(-1)!==o.target)ids.push(o.target);
  return project?project(ids):ids.map(sea);
}

// Sharing a road should leave two readable dotted lines, not an accidental
// solid stripe. Group samples in either travel direction and offset copies
// in screen space so the actual road and its route geometry never change.
function separateRoutes(orders,zoom){
  if(orders.length<2)return;
  const edges=new Map(),offsets=new Map();
  const key=p=>Math.round(p.x*100)+','+Math.round(p.y*100);
  for(const o of orders){
    const points=o.points;
    for(let i=1;i<points?.length;i++){
      const a=points[i-1],b=points[i],p=key(a),q=key(b);
      if(p===q)continue;
      const edge=p<q?p+'|'+q:q+'|'+p;
      if(!edges.has(edge))edges.set(edge,[]);
      edges.get(edge).push([a,b]);
    }
  }
  for(const group of edges.values()){
    if(group.length<2)continue;
    const [[a,b]]=group,dx=b.x-a.x,dy=b.y-a.y;
    const step=Math.min(13,8+zoom,28/(group.length-1))/Math.hypot(dx,dy);
    group.forEach((pair,index)=>{
      const d=(index-(group.length-1)/2)*step;
      for(const point of pair){
        const v=offsets.get(point)||{x:0,y:0,n:0};
        v.x-=dy*d;v.y+=dx*d;v.n++;offsets.set(point,v);
      }
    });
  }
  for(const [p,v] of offsets){p.x+=v.x/v.n;p.y+=v.y/v.n;}
}

// Draw every path before troops, ships and names. Land movement follows roads
// up to the shore, then the last boarding leg points directly at the transport.
export function drawLandOrders(c,s,project,map={},pixel) {
  const orders=mapOrders(s,localHouseId(s),map);
  if(!orders.length)return orders;
  const armies=new Set((s.armies||[]).map(a=>a.id));
  const screen=overlay(c,map);
  orders.sort((a,b)=>priority(a,map)-priority(b,map));
  for(const o of orders){
    if(!pixel&&(!armies.has(o.id)||o.boarding))continue;
    o.ground=projected(o,s,armies.has(o.id)?project:null,pixel);
    o.points=o.ground.map(screen);
  }
  separateRoutes(orders,map.zoom||1);
  for(const o of orders)if(o.points)trail(c,o.points,o,map.zoom||1,priority(o,map)>0);
  c.restore();
  return orders;
}

// Clip each segment independently so a label stays on the visible route
// even when the army and destination are both outside the viewport.
function visibleRoute(points,w,h){
  const segments=[];
  let total=0;
  for(let i=1;i<points.length;i++){
    const p=points[i-1],q=points[i],dx=q.x-p.x,dy=q.y-p.y;
    let lo=0,hi=1;
    for(const [v,d] of [[-dx,p.x+w],[dx,w-p.x],[-dy,p.y+h],[dy,h-p.y]]){
      if(v===0){if(d<0){hi=-1;break;}}
      else if(v<0)lo=Math.max(lo,d/v);
      else hi=Math.min(hi,d/v);
    }
    if(lo>=hi)continue;
    const length=(hi-lo)*Math.hypot(dx,dy);
    if(!length)continue;
    segments.push({x:p.x+dx*lo,y:p.y+dy*lo,dx:dx*(hi-lo),dy:dy*(hi-lo),length});
    total+=length;
  }
  return ratio=>{
    let d=ratio*total;
    for(const seg of segments){
      if(d<=seg.length)return {x:seg.x+seg.dx*d/seg.length,y:seg.y+seg.dy*d/seg.length,nx:seg.dy/seg.length,ny:-seg.dx/seg.length};
      d-=seg.length;
    }
    return null;
  };
}

function labelSpot(points,w,h,half,occupied,focused,zoom){
  const at=visibleRoute(points,w,h);
  // A river boat and its boarding army may legally share one tile.
  const stationary=points.every(p=>p.x===points[0].x&&p.y===points[0].y);
  let fallback=null;
  for(const ratio of [.5,.7,.3,.86,.14]){
    const p=stationary?{...points[0],nx:0,ny:-1}:at(ratio);
    if(!p||Math.abs(p.x)>w||Math.abs(p.y)>h)continue;
    const offset=half*Math.abs(p.nx)+12*Math.abs(p.ny)+11;
    const clear=offset+Math.max(14,zoom*17);
    for(const d of [offset,-offset,clear,-clear]){
      const dx=d*p.nx,dy=d*p.ny;
      const x=Math.max(half+5-w,Math.min(w-half-5,p.x+dx)),y=Math.max(16-h,Math.min(h-16,p.y+dy));
      const box={x,y,half,height:12};
      if(!occupied.some(b=>Math.abs(b.x-x)<b.half+half+4&&Math.abs(b.y-y)<b.height+15))return box;
      fallback??=box;
    }
    if(stationary)break;
  }
  return focused?fallback:null;
}

// Inset the light edge inside the red blade so the pair reads over both
// snow and pale sand. Keep the metalwork upright under camera pitch.
function clashMark(c,x,y,scale){
  c.save();c.translate(x,y);c.scale(scale,scale);c.lineJoin='round';c.lineCap='round';
  c.setLineDash([]);
  for(const direction of [-1,1]){
    c.save();c.rotate(direction*.78);
    c.beginPath();c.moveTo(-3.7,8);c.lineTo(-3.7,-14);c.lineTo(0,-22);
    c.lineTo(3.7,-14);c.lineTo(3.7,8);c.closePath();
    c.lineWidth=3.4;c.strokeStyle='#420e0a';c.stroke();
    c.lineWidth=1.5;c.strokeStyle='#ffdf9e';c.stroke();
    c.fillStyle='#f32720';c.fill();
    c.beginPath();c.moveTo(0,-20);c.lineTo(3,-13);c.lineTo(3,8);c.lineTo(0,8);c.closePath();
    c.fillStyle='#aa0a17';c.fill();
    c.beginPath();c.moveTo(-2,-12);c.lineTo(-2,5);c.lineWidth=.9;c.strokeStyle='#ff9b73';c.stroke();
    c.beginPath();c.moveTo(0,10);c.lineTo(0,18);
    c.lineWidth=5;c.strokeStyle='#381609';c.stroke();c.lineWidth=2;c.strokeStyle='#b34e33';c.stroke();
    c.beginPath();c.moveTo(-7,11);c.quadraticCurveTo(0,7,7,11);
    c.lineWidth=5;c.strokeStyle='#481a0b';c.stroke();c.lineWidth=2.5;c.strokeStyle='#ffcb56';c.stroke();
    c.beginPath();c.arc(0,18,2.5,0,Math.PI*2);c.lineWidth=1.3;c.strokeStyle='#431805';c.stroke();
    c.fillStyle='#ffca4f';c.fill();c.restore();
  }
  c.restore();
}

function markBattles(c,orders,map,screen,pixel,s,occupied){
  const shown=new Set();
  for(const o of orders){
    if(!o.clash)continue;
    const key=[o.from,o.target].sort().join('/');
    if(shown.has(key))continue;
    const a=screen(pixel(s.tiles[o.from])),b=screen(pixel(s.tiles[o.target]));
    const span=Math.hypot(a.x-b.x,a.y-b.y);
    if(span<21)continue;
    const scale=Math.min(1.62,span/68,Math.max(.55,map.zoom*.43));
    const x=(a.x+b.x)/2,y=(a.y+b.y)/2;
    clashMark(c,x,y,scale);
    shown.add(key);
    occupied.push({x,y,half:scale*18,height:scale*18});
  }
}

function badge(c,o,spot,label){
  const {x,y,half}=spot;
  const accent=o.kind==='attack'?'#ff7870':o.kind==='load'?'#8ee8ad':'#70bcff';
  c.save();c.translate(Math.round(x),Math.round(y));
  c.beginPath();c.roundRect(-half,-11,2*half,22,11);
  c.fillStyle='#08232af5';c.fill();
  c.strokeStyle='#071c24ba';c.lineWidth=3;c.stroke();
  c.strokeStyle=accent;c.lineWidth=1.4;c.stroke();
  c.fillStyle='#fff5d9';c.textAlign='center';c.textBaseline='middle';c.fillText(label,8,.5);
  c.translate(13-half,0);c.lineCap='round';c.lineWidth=1.7;
  if(o.kind==='attack'&&!o.clash){
    for(const sign of [-1,1]){
      c.save();c.rotate(sign*.75);c.beginPath();
      c.moveTo(0,7);c.lineTo(0,-7);c.moveTo(-2.7,3);c.lineTo(2.7,3);c.stroke();c.restore();
    }
  }else if(o.kind==='load'||o.kind==='unload'||o.kind==='sail'){
    c.beginPath();c.arc(0,-4.5,1.9,0,Math.PI*2);c.stroke();
    c.beginPath();c.moveTo(0,-2.5);c.lineTo(0,6);c.moveTo(-3,-.5);c.lineTo(3,-.5);c.stroke();
    if(o.kind==='load')c.strokeStyle='#dfa069';
    c.beginPath();c.moveTo(-6,1);c.quadraticCurveTo(0,11,6,1);c.stroke();
  }else{
    c.beginPath();c.arc(0,0,5.9,0,Math.PI*2);c.moveTo(0,-3.6);c.lineTo(0,0);c.lineTo(2.5,1.6);c.stroke();
  }
  c.restore();
}

// Very small insets only have room for the focused turn counter.
function compactBadge(c,order,spot,label){
  const {x,y,half}=spot;
  c.save();c.beginPath();c.roundRect(x-half,y-10,2*half,20,7);
  c.fillStyle='#08232af5';c.fill();
  c.strokeStyle=order.kind==='attack'?'#ff7870':order.kind==='load'?'#8ee8ad':'#84ddff';
  c.lineWidth=1.5;c.stroke();c.fillStyle='#fff5d9';c.textAlign='center';
  c.textBaseline='middle';c.fillText(label,x,y);c.restore();
}

export function drawOrderIndicators(map,c,s,pixel,inView,orders=mapOrders(s,localHouseId(s),map)) {
  if(!orders.length)return;
  const screen=overlay(c,map),w=(map.width??Infinity)/2,h=(map.height??Infinity)/2;
  const occupied=[];
  for(const hit of map.hits||[]){
    const p=screen({x:(hit.left+hit.right)/2,y:(hit.top+hit.bottom)/2});
    occupied.push({...p,half:(hit.right-hit.left)*map.zoom/2,height:(hit.bottom-hit.top)*map.zoom*(map.pitch||1)/2});
  }
  for(const a of s.armies||[]){
    const t=s.tiles[a.tile];if(!t)continue;
    const p=pixel(t);if(!inView(p))continue;
    const size=Math.max(14,17*map.zoom);
    const center=screen(p);
    // Reserve the mast and banner above the unit as well as its base.
    const rise=map.atlas?.miniatures?10*map.zoom:0;
    occupied.push({x:center.x,y:center.y-rise,half:size,height:size+rise});
  }
  markBattles(c,orders,map,screen,pixel,s,occupied);
  c.font='600 12px system-ui, sans-serif';
  // Claim space for the preview first. Suppress colliding secondary labels,
  // never the path. Fleet history and stationary patrols aren't future trips.
  for(const o of [...orders].reverse()){
    const focused=priority(o,map)>0;
    if(!o.path.length&&o.from===o.target&&o.kind!=='attack')continue;
    const points=o.points||(o.ground||projected(o,s,null,pixel)).map(screen);
    if(!o.ground)trail(c,points,o,map.zoom||1,focused,w,h);
    if(o.preview&&map.previewOrder?.eta)continue;
    const tiny=w<150&&map.zoom<=1;
    if(tiny&&!focused)continue;
    const label=tiny?String(o.turns??'?'):eta(o.turns),half=Math.ceil(c.measureText(label).width/2)+(tiny?8:17);
    let spot=labelSpot(points,w,h,half,occupied,focused,map.zoom||1);
    if(!spot&&tiny&&points.length){
      const end=points.at(-1),k=Math.max(1,Math.abs(end.x)/Math.max(1,w-half-4),Math.abs(end.y)/Math.max(1,h-14));
      spot={x:end.x/k,y:end.y/k,half,height:10};
    }
    if(spot){(tiny?compactBadge:badge)(c,o,spot,label);occupied.push(spot);}
  }
  c.restore();
}

