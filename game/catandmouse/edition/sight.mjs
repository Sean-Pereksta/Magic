// Fog is shared by the team. Walls reveal their near faces, not the room behind them.
const rays = new Map();
function raysFor(radius) {
  if (rays.has(radius)) return rays.get(radius);
  const lines = [];
  for (let end = -radius; end <= radius; end++) {
    for (const [x,y] of [[end,radius],[end,-radius],[radius,end],[-radius,end]]) {
      const line = [];
      for (let d=1; d<=radius; d++) {
        const dx=Math.round(x*d/radius), dy=Math.round(y*d/radius);
        if (dx*dx+dy*dy>radius*radius) break;
        line.push([dx,dy]);
      }
      lines.push(line);
    }
  }
  rays.set(radius, lines);
  return lines;
}

export function createSight(map) {
  const n=map.size, visible=new Uint8Array(n*n), explored=visible.slice();
  const idx=p=>Math.round(p.y)*n+Math.round(p.x);
  let signature='', lastCat=null;
  const rooms=new Set();
  function update(players,structures,allies) {
    const origins=new Map();
    function eye(unit,r) {
      if (!unit.hp) return;
      const i=idx(unit);
      origins.set(i,Math.max(r,origins.get(i)||0));
    }
    for (const p of players) eye(p,11);
    for (const a of allies) eye(a,a.type==='scoutmouse'?12:5);
    for (const s of structures) eye(s,s.type==='lookout'?20:s.type==='watchtower'?15:4);
    const key=Array.from(origins).join(';');
    if (key===signature) return;
    signature=key;
    visible.fill(0);
    for (const [i,r] of origins) {
      const x=i%n,y=Math.floor(i/n);
      visible[i]=explored[i]=1;
      const room=map.roomAt(x,y);
      if(room)rooms.add(room.id);
      for (const ray of raysFor(r)) {
        let px=x,py=y;
        for (const [dx,dy] of ray) {
          const u=x+dx,v=y+dy;
          if (u<0||v<0||u>=n||v>=n) break;
          if(u!==px&&v!==py&&map.tiles[py][u]==='#'&&map.tiles[v][px]==='#') break;
          visible[v*n+u]=explored[v*n+u]=1;
          if(map.tiles[v][u]==='#') break;
          px=u;py=v;
        }
      }
    }
  }
  function show(state) {
    update(state.players,state.structures,state.allies);
    const cat=state.enemies.find(e=>e.type==='cat'&&visible[idx(e)]);
    if(cat) lastCat={x:cat.x,y:cat.y,time:state.time};
    Object.assign(state,{visible,explored,lastCat:lastCat&&state.time-lastCat.time<10000?lastCat:null});
    return state;
  }
  const sees=p=>!!visible[idx(p)];
  return {update,show,sees,visible,explored,rooms};
}

// Record only aggregates and a bounded trail, even after hours on the same map.
export function journal(map,actors,team) {
  const stats={built:0,destroyed:0,kills:0,catDamage:0,cheese:0,army:0,peak:0,discovered:0,
    detections:0,escapes:0,abandoned:0,topBuilding:'',topEnemy:'',trail:[]};
  const damage=new Map(),danger=new Map(),contacts=new Set(),visited=new Set();
  const top=table=>Array.from(table).sort((a,b)=>b[1]-a[1])[0]?.[0]||'';
  const tally=(table,key,value)=>table.set(key,(table.get(key)||0)+value);
  function record(type,src,f) {
    if(type==='collect'||(type==='discovery'&&f.kind==='crate')) stats.cheese+=f.value||0;
    if(type==='defeat'&&f.entityId.startsWith('enemy-')&&src.type!=='cat')stats.kills++;
    if(type==='build')stats.built++;
    if(type==='destroy')stats.destroyed++;
    if(type==='dismantle')stats.abandoned++;
    if(type==='damage'){
      const source=actors.get(f.sourceId);
      if(src.type==='cat') stats.catDamage+=f.value||0;
      if(source?.id.startsWith('structure-'))tally(damage,source.type,f.value||0);
      if(source?.id.startsWith('enemy-')&&team.has(f.entityId))tally(danger,source.type,f.value||0);
    }
    if(type==='build'||type==='destroy'||(type==='defeat'&&team.has(f.entityId))||type==='report'){
      const trail=stats.trail;
      if(trail.length>=64)trail.shift();
      trail.push({x:Math.round(src.x),y:Math.round(src.y),kind:type});
    }
  }
  let previous=new Set();
  function step(allies,structures){
    const active=new Set();
    for(const a of allies.values()) {active.add(a.id);if(!previous.has(a.id))stats.army++;}
    previous=active;
    stats.peak=Math.max(stats.peak,structures.size);
    for(const p of team.values()){
      const room=map.roomAt(Math.round(p.x),Math.round(p.y));
      if(room)visited.add(room.id);
      if(p.hp&&p.detection==='chased'&&!contacts.has(p.id)){contacts.add(p.id);stats.detections++;}
      if(!p.hp)contacts.delete(p.id);
      else if(p.detection==='hidden'&&contacts.delete(p.id))stats.escapes++;
    }
    stats.discovered=visited.size;
  }
  function read(final){
    return {...stats,topBuilding:top(damage),topEnemy:top(danger),trail:final?stats.trail.slice():[]};
  }
  return {record,step,read};
}
