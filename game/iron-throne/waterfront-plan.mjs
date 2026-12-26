import { maskEdges, neighborId, shorelineRuns } from './geography.mjs';
import { buildingLevel } from './economy.mjs';
import { spriteVisible } from './sprite-animations.mjs';
import { aspect, platforms, quays, quayFootprint, quayPoint } from './harbor-views.mjs';

const distance=(a,b)=>Math.hypot(a.x-b.x,a.y-b.y);
const port=t=>['town','city','shipyard','fishingDock'].includes(t.building);
const workshop=t=>t.building==='fishingDock'||t.building==='shipyard';
const axis=i=>({nx:Math.cos(i*Math.PI/3),ny:Math.sin(i*Math.PI/3)});

// Missing neighbours can form part of the map's perimeter surf but can never
// supply a landing. Treat opposite bays separately, including split lagoons.
export function shores(shore,s,t,p){
  const mask=maskEdges(shore.geography.get(t.id).coastMask).reduce((m,i)=>{
    const other=s.tiles[neighborId(t,i)];
    return spriteVisible(other)&&other.terrain==='water'?m|(1<<i):m;
  },0);
  if(!mask)return [];
  const points=shore.field.lines.get(t.id)?.flat()||[];
  const result=[];
  for(const run of shorelineRuns(mask)){
    const mid=run[0]+(run.length-1)*.5;
    const options=run.length===6?run:[mid,...run.filter(i=>i!==mid%6)];
    for(const bearing of options){
      const {nx,ny}=axis(bearing);
      const edge=run.find(i=>i===Math.floor(bearing)%6);
      const aim={x:p.x+nx*16,y:p.y+ny*16};
      let bank=null,best=Infinity;
      for(const a of points){
        const size=distance(aim,a);
        if(size<best){bank=a;best=size;}
      }
      if(!bank)continue;
      const priority=bearing===mid?Math.min(3,run.length)*13:0;
      result.push({x:bank.x,y:bank.y,nx,ny,edge,priority,river:false,count:run.length,mask});
    }
  }
  return result;
}

// A shipyard may use a river through this hex OR a river in the next hex.
// Use a tangent to the actual stream rather than a ray through the hex centre.
function streamShores(shore,s,t,p){
  const own=t.id,adjacent=new Set(maskEdges(63).map(i=>neighborId(t,i)));
  const candidates=[];
  for(const {tileId,points} of shore.runs){
    const bank=s.tiles[tileId];
    if(!spriteVisible(bank)||!(tileId===own||adjacent.has(tileId)))continue;
    for(let i=1;i<points.length-1;i+=3){
      const a=points[i-1],b=points[i+1],at=points[i];
      const len=distance(a,b)||1;
      for(const sign of [1,-1]){
        const nx=sign*(b.y-a.y)/len,ny=sign*(a.x-b.x)/len;
        const side=(at.x-p.x)*nx+(at.y-p.y)*ny;
        if(tileId!==own&&side<9)continue;
        const crossing=shore.crossingTiles.has(tileId);
        const x=at.x-nx*(crossing?8.6:6.45),y=at.y-ny*(crossing?8.6:6.45);
        const gap=distance(p,{x,y});
        if(gap>39)continue;
        const middle=Math.abs(i/(points.length-1)-.5);
        const priority=(tileId===own?16:5)-gap*.63-middle*4+(ny>0?3:0)-(crossing?10:0);
        candidates.push({x,y,nx,ny,edge:null,priority,river:true,bank:tileId});
      }
    }
  }
  for(const spring of shore.springs||[]){
    if(!spriteVisible(s.tiles[spring.id])||!(spring.id===own||adjacent.has(spring.id)))continue;
    const len=distance(spring,p);
    const nx=len?(spring.x-p.x)/len:0,ny=len?(spring.y-p.y)/len:1;
    candidates.push({x:spring.x-nx*9,y:spring.y-ny*9,nx,ny,edge:null,priority:-4,river:true,bank:spring.id});
  }
  return candidates.sort((a,b)=>b.priority-a.priority).slice(0,4);
}

function plan(t,bank,level,pitch){
  const {style,flip}=aspect(bank.nx,bank.ny),city=t.building==='city',town=t.building==='town';
  const harbor=buildingLevel(t,'harbor'),yard=buildingLevel(t,'shipyard');
  const arcade=(city||town&&(harbor||yard))&&!bank.river;
  const view=arcade?quays[style]:bank.river&&style==='north'?platforms.riverRear:
    platforms[style==='east'&&t.building==='fishingDock'&&bank.river?'net':style];
  const scale=city?Math.min(114,55+level*10+harbor*10+(yard?12:0))
    :town?42+5*level+5*harbor+(yard?6:0):30+level*4;
  // Leave a channel between the tip of a jetty and the opposite bank.
  const depth=Math.max(...view.posts.map(([x,y])=>Math.abs(bank.nx)*(x-view.anchor[0])+bank.ny*(y-view.anchor[1])/pitch));
  const size=bank.river?Math.min(31,scale*.75,9.05/Math.max(.1,view.scale*depth)):bank.count>=4?Math.min(bank.count===6?36:49,scale):scale;
  return {...bank,t,view,style,flip,level,pitch,city,town,arcade:!!arcade,harbor,yard,width:size*view.scale};
}
function costOf(c,obstacles,foot){
  let score=0;
  for(const item of obstacles){
    if(item.id===c.t.id)continue;
    const dx=Math.abs(foot.x-item.x),dy=Math.abs(foot.y-item.y);
    const overX=foot.rx+item.rx-dx,overY=foot.ry+item.ry-dy;
    if(overX>0&&overY>0)score+=Math.min(overX,overY)*item.cost;
  }
  return score;
}
function fit(shore,t,level,banks,pitch,obstacles){
  let best=null;
  for(const bank of banks){
    const d=plan(t,bank,level,pitch),base=d.width;
    for(const ratio of bank.river?[1,.86]:[1,.86,.73,.59,.45,.37,.32]){
      d.width=base*ratio;
      if(ratio<1&&d.width<17)break;
      const projection=bank.river?[0]:[.6,2.6,4.3,-1.35,-3.55,-6,-8.6,-11.75];
      for(const out of projection){
        d.x=bank.x+out*d.nx;d.y=bank.y+out*d.ny;
        const body=quayFootprint(d);
        let score=bank.priority+ratio*31-Math.abs(out-1.5)*.94-costOf(d,obstacles,body);
        if(best&&score<=best.score)continue;
        const dry=d.view.dry||[d.view.street];
        if(!d.river){
          const wet=point=>{
            const {x,y}=quayPoint(d,point);
            return shore.field.submerged(x,y);
          };
          // The central arches and posts must land in the sea. Keep the
          // entrance and most of the buildings on the dry side of the cut.
          for(const point of d.view.posts)if(!wet(point))score-=34;
          for(const point of d.view.lights)if(!wet(point))score-=d.ny<-.4?2:7;
          for(const point of dry)if(wet(point))score-=10;
          if(wet(d.view.street))score-=55;
        }
        if(!best||score>best.score)best={...d,body,score};
      }
    }
  }
  return best;
}

// Leave permanent masonry in place when a ship enters or leaves port.
// Only a nameplate can move to one side to make room for a sail.
function clearLabels(docks,s,pixel,zoom,pitch){
  if(!docks.size||zoom<1.02)return;
  const blocked=[];
  for(const f of s.fleets||[]){
    const t=s.tiles[f.tile];
    if(!spriteVisible(t))continue;
    const p=pixel(t);
    blocked.push({x:p.x,y:p.y-10/pitch,rx:18,ry:18/pitch,cost:9});
  }
  for(const d of docks.values()){
    const b=d.body,roof=d.hit?.top??b.y-b.ry;
    const rise=Math.max(0,b.y-b.ry-roof)/2;
    blocked.push({...b,id:d.t.id,ry:b.ry+rise,y:b.y-rise,cost:3});
  }
  for(const d of docks.values()){
    if(!d.city&&!d.town)continue;
    const font=Math.min(24,Math.max(13,zoom*(d.town?5.9:7.25)));
    const rx=(Math.min(142,font*(.82+.30*(d.t.name||'Town').length))+3)/zoom;
    const ry=(font*.81+3)/zoom/pitch;
    const start={...d.label,rx,ry};
    let score=costOf(d,blocked,start);
    if(score>0){
      for(const height of [0,1,2.25,3.5])for(const dx of [0,.35,-.35,.68,-.68,1,-1,1.24,-1.24]){
        const x=start.x+dx*rx,y=start.y-height*ry;
        const cost=Math.hypot(.86*rx*dx,ry*height)+costOf(d,blocked,{x,y,rx,ry});
        if(cost<score){d.label={x,y};score=cost;}
      }
    }
    blocked.push({...d.label,rx,ry,cost:14});
  }
}

// Decoration only. Do not alter naval access, construction checks, the map
// topology or hidden information. The chosen street is shared by road art.
export function waterfronts(shore,s,visible,places,pixel,zoom,pitch){
  const docks=new Map();
  if(zoom<.7||!shore.field)return docks;
  const obstacles=[];
  for(const r of shore.mouths)obstacles.push({...r.points.at(-1),rx:6,ry:6,cost:1.09});
  for(const t of visible){
    if(!t.building||!spriteVisible(t)||t.knownCapital)continue;
    obstacles.push({...pixel(t),id:t.id,rx:12,ry:14,cost:1.48});
  }
  const sites=visible.filter(t=>port(t)&&!t.knownCapital&&spriteVisible(t))
    .sort((a,b)=>Number(b.building==='city')-Number(a.building==='city')||
      Number(b.building==='town')-Number(a.building==='town')||a.id.localeCompare(b.id));
  for(const t of sites){
    const p=pixel(t),spot=places.get(t.id);
    let banks=shores(shore,s,t,p);
    if(!banks.length&&(workshop(t)||t.shipyard||t.harbor))banks=streamShores(shore,s,t,p);
    if(!banks.length)continue;
    const d=fit(shore,t,buildingLevel(t,t.building),banks,pitch,obstacles);
    if(!d)continue;
    d.house=s.kingdoms.find(h=>h.id===t.owner);
    d.working=!!(d.yard&&s.shipQueues?.some(q=>q.tile===t.id));
    d.street=quayPoint(d,d.view.street);
    // These two views include a short painted cobbled ramp in front of
    // the gate. Continue its tangent and taper its width into the road.
    if(d.arcade&&(d.style==='north'||d.style==='inlet')){
      const diagonal=d.style==='inlet';
      d.street.exit={x:diagonal?(d.flip?.37:-.37):0,y:1,
        width:d.width*(diagonal?.108:.124)};
    }else if(!d.river&&d.view===platforms.east){
      d.street.exit={x:d.flip?1:-1,y:0,width:d.width*.117};
    }else if(!d.river&&d.view===platforms.north){
      d.street.exit={x:0,y:1,width:d.width*.19};
    }else if(!d.river&&d.view===platforms.inlet){
      d.street.exit={x:d.flip?.48:-.48,y:1,width:d.width*.145};
    }
    d.posts=d.view.posts.map(point=>quayPoint(d,point));
    d.lights=d.view.lights.map(point=>quayPoint(d,point));
    const top=d.body.y-d.body.ry;
    const plot=d.view.plot;
    if(plot&&workshop(t)){
      const center=quayPoint(d,plot),r=d.width*plot[2];
      d.hit={tile:t.id,left:center.x-r*.39,right:center.x+r*.39,
        top:center.y-r*.6/pitch,bottom:center.y+r*.05/pitch};
    }
    // Approximate the actual silhouette including flags above the roofline.
    const rise=d.arcade?d.style==='east'?.07:0:Math.max(0,.824*plot[2]-plot[1],.649-plot[1]);
    const halfPlate=Math.min(24,Math.max(13,zoom*(d.town?5.9:7.25)))*.81/zoom;
    d.label={x:d.body.x,y:top-(halfPlate+1.49+d.width*rise)/pitch};
    d.street.quay=true;
    if(spot)spot.gate=d.street;
    docks.set(t.id,d);
    obstacles.push({...d.body,id:t.id,cost:2.1});
  }
  clearLabels(docks,s,pixel,zoom,pitch);
  return docks;
}
