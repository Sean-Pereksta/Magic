// A road order still traverses one legal edge at a time. Several of those
// edges can share one physical lane, especially outside a crowded city gate.
const point=(x,y)=>({x,y});
const curve=(a,b,h,k)=>{
  const n=Math.max(4,Math.ceil((Math.hypot(b.x-a.x,b.y-a.y)+Math.hypot(h.x-k.x,h.y-k.y))/2));
  const points=[a];
  for(let j=1;j<n;j++){
    const t=j/n,u=1-t;
    const at=q=>u*u*u*a[q]+3*t*u*u*h[q]+3*t*t*u*k[q]+t*t*t*b[q];
    points.push(point(at('x'),at('y')));
  }
  points.push(b);
  return points;
};
const reverse=p=>p.slice().reverse();
const join=(a,b)=>a.concat(b.slice(1));
function between(a,b){
  let i=0;
  while(i+1<a.length&&i+1<b.length&&a[i+1]===b[i+1])i++;
  return join(reverse(a.slice(i)),b.slice(i));
}
const other=(r,id)=>r.from.id===id?r.to:r.from;

// Roads heading in the same direction leave the city on one common apron,
// pass the last rocks and only then fork. Side streets use that very fork.
// This also prevents a north road cutting through the front of a wall.
function cityApproaches(id,gate,near,byTile){
  const {x,y,width}=gate;
  const out=point(x-.8,y+Math.min(7.8,width*.095));
  const start=curve(point(x,y),out,point(x-1.2,y+2.7),point(x-1.4,out.y-2.3));
  const paths=new Map(),arms=new Map();
  for(const r of near){
    const city=r.from.id===id?r.from:r.to,t=other(r,id);
    if(r.shared||t.river||city.river||t.building==='city')continue;
    const end=r.from===city?r.points.at(-1):r.points[0];
    const side=Math.sign(t.q-city.q+(t.r-city.r)/2);
    const reach=Math.min(width*.395,38);
    let arm=arms.get(side);
    if(!arm){
      const fork=point(x+side*reach*.62,out.y-1.15),bend=point(x+side*(reach+6),y-6.1);
      const front=join(start,curve(out,fork,point(out.x+side*5,out.y+1.4),point(fork.x-side*6,fork.y+.93)));
      const flank=join(front,curve(fork,bend,point(fork.x+side*10,fork.y-1),point(bend.x-side*3,bend.y+9)));
      arm={front,flank,fork,bend};arms.set(side,arm);
    }
    const south=t.r>city.r;
    const {fork,bend}=arm;
    const path=south?join(arm.front,curve(fork,end,
      point(fork.x+side*2.8,fork.y+3.2),point(end.x+side*2.4,end.y-4))):
      join(arm.flank,curve(bend,end,
        point(bend.x+side*3.6,bend.y-8),point(end.x+side*(t.r===city.r?1:10),end.y+7)));
    paths.set(t.id,path);
    r.points=r.from===city?path:reverse(path);
    r.shared=true;
  }
  for(const [key,path] of paths)for(const road of byTile.get(key)||[]){
    if(road.shared||road.from.id!==key||!paths.has(road.to.id))continue;
    road.points=between(path,paths.get(road.to.id));
    road.shared=true;
  }
}

function branch(a,hub,seed){
  const dx=hub.x-a.x,dy=hub.y-a.y,s=(seed%9-4)*.025;
  return curve(a,hub,point(a.x+dx*.32+dy*s,a.y+dy*.32-dx*s),
    point(hub.x-dx*.32+dy*s,hub.y-dy*.32-dx*s));
}

// A single junction in a three-way meeting avoids a tiny triangular island.
// Do not shift an intersection across a river, settlement, or hidden tile.
function countryForks(roads,byTile,anchor){
  const clear=t=>!t.river&&!t.building&&t.terrain!=='coast'&&t.fog!=='unknown';
  for(const ab of roads){
    const a=ab.from,b=ab.to;
    if(ab.shared||!clear(a)||!clear(b))continue;
    for(const ac of byTile.get(a.id)){
      if(ac===ab||ac.shared)continue;
      const d=other(ac,a.id);
      if(!clear(d))continue;
      const bd=byTile.get(b.id).find(r=>other(r,b.id)===d&&!r.shared);
      if(!bd)continue;
      const p=[a,b,d].map(anchor),hub=point(...['x','y'].map(k=>(p[0][k]+p[1][k]+p[2][k])/3));
      const arms=new Map([a,b,d].map((t,i)=>[t,branch(p[i],hub,ab.seed+i*3)]));
      for(const r of [ab,ac,bd]){
        r.points=join(arms.get(r.from),reverse(arms.get(r.to)));
        r.shared=true;
      }
      break;
    }
  }
}

// The stone ramp on a tall harbour can end in the next road hex. Continuing
// via its exact centre would force an immediate U-turn. Slide that road's
// sample along the onward route while keeping it inside its own hex. March
// previews, paving, wheel tracks and planting share the same samples.
function harborApproaches(byTile,anchor,aprons){
  for(const [id,links] of byTile){
    const tile=links[0].from.id===id?links[0].from:links[0].to;
    if(!tile.building||tile.river)continue;
    const gate=anchor(tile),exit=gate.exit;
    if(!exit)continue;
    const span=Math.min(8,Math.max(4,exit.width));
    const start=point(gate.x+span*exit.x,gate.y+span*exit.y);
    const stem=curve({...gate,apron:start},start,gate,start);
    for(const first of links){
      const t=other(first,id);
      if(first.shared||t.river||t.building)continue;
      aprons.set(id,stem[0]);
      const next=byTile.get(t.id);
      const second=next.length===2&&next.find(r=>r!==first&&!r.shared);
      const end=second&&other(second,t.id);
      const raw=anchor(t);
      let mid=raw;
      if(end&&!end.river&&!end.building){
        const b=anchor(end);
        const dx=b.x-start.x,dy=b.y-start.y,len=Math.hypot(dx,dy)||1;
        const ratio=Math.max(.3,Math.min(.73,((raw.x-start.x)*dx+(raw.y-start.y)*dy)/(len*len)));
        const sx=start.x+dx*ratio-raw.x,sy=start.y+dy*ratio-raw.y;
        const k=Math.min(.78,15/(Math.hypot(sx,sy)||1));
        mid=point(raw.x+sx*k,raw.y+sy*k);
        aprons.set(t.id,mid);
        const reach=Math.min(12,Math.hypot(b.x-mid.x,b.y-mid.y)*.47)/len;
        const h=point(mid.x+dx*reach,mid.y+dy*reach);
        const k2=point(b.x+(mid.x-b.x)*.31,b.y+(mid.y-b.y)*.31);
        const onward=curve(mid,b,h,k2);
        second.points=second.from===t?onward:reverse(onward);
        second.shared=true;
      }
      const len=Math.hypot(mid.x-start.x,mid.y-start.y);
      const reach=Math.min(8,len*.42);
      const h=point(start.x+exit.x*reach,start.y+exit.y*reach);
      const b=mid===raw?mid:anchor(end);
      const strength=Math.min(len*.34,9)/(Math.hypot(b.x-start.x,b.y-start.y)||1);
      const k=point(mid.x-(b.x-start.x)*strength,mid.y-(b.y-start.y)*strength);
      const path=join(stem,curve(start,mid,h,k));
      first.points=first.from===tile?path:reverse(path);
      first.shared=true;
    }
  }
}

export function joinStreets(roads,byTile,gateways,anchor,aprons=new Map()){
  for(const [id,g] of gateways)cityApproaches(id,g,byTile.get(id)||[],byTile);
  harborApproaches(byTile,anchor,aprons);
  countryForks(roads,byTile,anchor);
  // Shared segments use the highest completed surface once, including
  // their wheel ruts. Never draw a seam through a junction.
  const edges=new Map(),strokes=[];
  const number=new Map();
  function index(p){if(!number.has(p))number.set(p,number.size);return number.get(p);}
  for(const r of roads){
    if(!r.shared){strokes.push(r);continue;}
    for(let i=1;i<r.points.length;i++){
      const a=r.points[i-1],b=r.points[i],x=index(a),y=index(b);
      const key=x<y?x+','+y:y+','+x;
      const old=edges.get(key);
      if(old){old.level=Math.max(r.level,old.level);continue;}
      edges.set(key,{a,b,owner:r,level:r.level});
    }
  }
  const degree=new Map();
  for(const {a,b} of edges.values()){
    degree.set(a,(degree.get(a)||0)+1);degree.set(b,(degree.get(b)||0)+1);
  }
  let last=null;
  for(const {a,b,owner,level} of edges.values()){
    if(!last||degree.get(a)>2||last.level!==level||last.points.at(-1)!==a){
      last={level,points:[a],seed:owner.seed};
      strokes.push(last);
    }
    last.points.push(b);
  }
  return strokes;
}
