import { ITEMS } from "./hearthmouse-kingdom-core.mjs";
import { SITES } from "./hearthmouse-kingdom-routes.mjs";
import { atlasStyle } from "./hearthmouse-atlas-style.mjs";
import { ROOM_LAYOUTS, DOORWAY_CORRIDORS, openTunnelLinks, roomForPoint } from "./hearthmouse-circulation-layout.mjs";
import { roomUnlocked } from "./hearthmouse-expansion-core.mjs";
import { HOUSES } from "./hearthmouse-giant-campaign-core.mjs";

// Snapshot only when the journal opens. Use the built stair landings, not a
// second list of world coordinates that would drift as house plans change.
export function atlasSnapshot(engine) {
  const { world, playerPosition, playerElevation, snapshot } = engine;
  const ground = ROOM_LAYOUTS.map(room => ({
    ...room, open: (room.id==="dining" && !!world.kingdomDining) || roomUnlocked(room.id, snapshot.night, engine.__expansion?.temporaryRoomId),
  }));
  const open = new Set(ground.filter(r => r.open).map(r => r.id));
  const blocked = new Set();
  for (const door of engine.__expansion?.roomDoors ?? []) {
    if (door.collider?.active) blocked.add(door.id);
  }
  for (const edge of engine.__expansion?.navEdges ?? []) {
    if (edge.doorId && edge.dynamicProp && engine.__expansion.dynamicProps?.get(edge.dynamicProp)?.collider?.active) {
      blocked.add(edge.doorId);
    }
  }
  const doors = DOORWAY_CORRIDORS.filter(d => !blocked.has(d.id) && d.rooms.every(id => open.has(id)));
  const tunnels = [...openTunnelLinks(snapshot.night),...world.kingdomLinks??[]].filter(({ a, b }) => open.has(a.roomId) && open.has(b.roomId));
  const solids = world.giantSolids.filter(c => c.active !== false);
  const boards = solids.filter(c => c.name?.startsWith("loft-board-"));
  const deck = boards[0].maxY;
  const top = {
    open: true, minZ: Math.min(...boards.map(c => c.minZ)), maxZ: Math.max(...boards.map(c => c.maxZ)),
  };
  const upper = [
    { ...top, id: "attic", name: "Attic", minX: Math.min(...boards.map(c => c.minX)), maxX: 0 },
    { ...top, id: "greenhouse", name: "Greenhouse", minX: 0, maxX: Math.max(...boards.map(c => c.maxX)) },
  ];
  for (const room of [...ground, ...upper]) {
    if (room.open) room.hunter = engine.regionalHint?.(room.id);
  }
  const stairs = world.giantRoutes.filter(r => boards.includes(r.collider)).map(end => {
    const first = world.giantRoutes.find(r => r.room === end.room && r.label === end.label && r.base === 0);
    return { label:end.label,lift:end.kind==="lift",from: end.room, to: end.top.x < 0 ? "attic" : "greenhouse", bottom: first?.start ?? end.start, top: end.top };
  });
  const { x, z } = playerPosition;
  const upstairs = playerElevation >= deck && z >= top.minZ - .02 && z <= top.maxZ + .02;
  const room = upstairs ? (x < 0 ? "attic" : "greenhouse") : z > 6.4 && x < 0 ? "backyard" : roomForPoint(x, z);
  const k=engine.kingdom;
  const knowAll=!k || k.rooms?.includes("maps");
  const known=new Set([room,...(k?.visited??[])]);
  const knownRoutes=new Set(engine.__livingHouse?.discoveredRoutes??[]);
  const occupants=[];
  const locate=p=>p.y>=deck && Math.abs(p.z)<=6.4 ? (p.x<0?"attic":"greenhouse") :
    p.z>6.4&&p.x<0?"backyard":roomForPoint(p.x,p.z);
  for(const m of engine.mice??[]) {
    const pos=m.rig?.root?.position;
    if(!pos||!m.member?.alive)continue;
    occupants.push({x:pos.x,z:pos.z,room:locate(pos),name:m.member.name,trip:m.trip?.site,
      scout:engine.__giantCampaign?.roles?.[m.member.id]==="scout",stranded:!!m.trip?.stranded,back:!!m.trip?.back});
  }
  const threats=[];
  for(const t of engine.__regionalHunters?.sightings?.values()??[]) {
    const age=engine.time-t.time;
    if(age>=0 && age<=14) threats.push({...t,age,room:locate(t)});
  }
  const supplies=[],projects=[];
  for(const r of [...ground,...upper]){
    r.charted=knowAll||known.has(r.id);
    if(!r.charted)continue;
    for(const s of engine.gathering??engine.allSources??[]) if(r.open && s.room===r.id&&!s.taken) supplies.push(s);
    const spider=engine.__regionalHunters?.rooms?.get(r.id);
    if(r.open&&spider?.site&&!spider.cleared) supplies.push({
      room:r.id,area:"Web · creep slowly",item:"silk",x:spider.site.wx,y:spider.floor,z:spider.site.wz,web:true
    });
    for(const site of SITES) if(site.room===r.id&&r.open)projects.push({...site,built:k?.built?.includes(site.id)});
  }
  for(const {route,a,b} of tunnels) if(knowAll||route.id.startsWith("made-")||known.has(a.roomId)&&known.has(b.roomId))
    knownRoutes.add(route.id);
  return {
    knownRoutes,occupants,threats,supplies,projects,pinned:k?.pinned,
    ground, upper, doors, tunnels, stairs, upstairs, room,
    furniture: solids.filter(c => c.minY >= deck && c.maxY > deck && !(c.name === "timber-upper" && c.minY > deck)),
    landmarks: solids.filter(c => c.maxY > .24 && (c.minY ?? 0) < 1 && c.maxX - c.minX > .48 && c.maxZ - c.minZ > .4 &&
      open.has(roomForPoint((c.minX + c.maxX) / 2, (c.minZ + c.maxZ) / 2))),
    nest: world.nestCenter, player: { x, z, degrees: -engine.yaw * 180 / Math.PI },
  };
}

const names = {
  "basement-access": "Stairs", children: "Kids", dining: "Dining",
  utility: "Utility", bathroom: "Bath", bedroom: "Bed", laundry: "Laundry", basement: "Cellar",
};
const nameOf = id => ROOM_LAYOUTS.find(r => r.id === id)?.name ?? (id === "attic" ? "Attic" : "Greenhouse");
function svg(parent, tag, attrs, label) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (label) node.textContent = label;
  parent.append(node);
  return node;
}
function html(parent, tag, label) {
  const el = document.createElement(tag);
  if (label) el.textContent = label;
  parent.append(el);
  return el;
}
const rect = o => ({ x: o.minX, y: o.minZ, width: o.maxX - o.minX, height: o.maxZ - o.minZ });

const layerNames={ground:"Ground",upper:"Upstairs",cellar:"Cellar",garden:"Garden",walls:"Walls",pipes:"Underground"};
const underpass=route=>route.family==="pipe"||route.family==="plumbing"||route.id==="made-tunnel";
const center=r=>({x:(r.minX+r.maxX)/2,z:(r.minZ+r.maxZ)/2});
const distance=(a,b)=>Math.hypot(a.x-b.x,a.z-b.z);

// Route between actual doorposts, stair landings and mouse holes. Walking
// within one room is an estimate. A tunnel's protected leg has no attack risk.
export function atlasRoute(data,destination,safe=false,point=null) {
  const rooms=new Map([...data.ground,...data.upper].filter(r=>r.open).map(r=>[r.id,r]));
  if(!rooms.has(data.room)||!rooms.has(destination)) return null;
  const nodes=[];
  const stop=(room,p)=>{
    const node={room,x:p.x,z:p.z,cost:Infinity,links:[]};
    nodes.push(node);
    return node;
  };
  function crossing(id,from,to,a,b,duration,label,oneWay=false,protectedLeg=false) {
    if(!rooms.has(from)||!rooms.has(to))return;
    const first=stop(from,a),second=stop(to,b);
    const time=duration || .25;
    const cost=safe&&!protectedLeg ? time+4 : time;
    first.links.push({stop:second,cost,id,label});
    if(!oneWay) second.links.push({stop:first,cost,id,label});
  }
  for(const door of data.doors) crossing(door.id,...door.rooms,door,door);
  for(const {route,a,b} of data.tunnels) {
    if(!data.knownRoutes.has(route.id))continue;
    crossing(route.id,a.roomId,b.roomId,a,b,route.duration,route.label,route.oneWay,true);
  }
  for(const s of data.stairs) crossing(s.label,s.from,s.to,s.bottom,s.top,s.lift?2.1:4.5,s.lift?"Lift":"Climb");
  const wall=data.furniture.filter(c=>c.name==="timber-upper"&&c.minX<0&&c.maxX>0).sort((a,b)=>a.minZ-b.minZ);
  for(let i=1;i<wall.length;i++) {
    if(wall[i].minZ-wall[i-1].maxZ<.12) continue;
    const gap={x:0,z:(wall[i].minZ+wall[i-1].maxZ)/2};
    crossing("gallery","attic","greenhouse",gap,gap);
  }
  const start=stop(data.room,data.player),finish=stop(destination,point??center(rooms.get(destination)));
  start.cost=0;
  for(;;) {
    let next;
    for(const n of nodes) if(!n.done&&n.cost<(next?.cost??Infinity)) next=n;
    if(!next) return null;
    if(next===finish)break;
    next.done=true;
    function visit(n,cost,id=null,label=null) {
      if(!n.done&&next.cost+cost<n.cost) {
        n.cost=next.cost+cost;
        n.previous=next; n.id=id;n.label=label;
      }
    }
    for(const edge of next.links) visit(edge.stop,edge.cost,edge.id,edge.label);
    const r=rooms.get(next.room);
    const seen=data.threats.some(t=>t.room===r.id);
    const exposure=safe?1+(1-(r.gameplay?.cover??.5))*.55+Number(!!r.hunter)+Number(seen)*2:1;
    for(const n of nodes) if(n.room===next.room&&!n.done) visit(n,distance(next,n)*exposure);
  }
  const stops=[];
  for(let n=finish;n;n=n.previous) stops.push({x:n.x,z:n.z,room:n.room,label:n.label,id:n.id});
  stops.reverse();
  const steps=[names[data.room]??nameOf(data.room)];
  for(let i=1;i<stops.length;i++) {
    const n=stops[i];
    if(n.label) steps.push(n.label==="Climb"&&data.upper.some(r=>r.id===stops[i-1].room)?"Descend":n.label);
    if(n.room!==stops[i-1].room) steps.push(names[n.room]??nameOf(n.room));
  }
  if(point && point.y>(data.upper.some(r=>r.id===destination)?3.14:.06)) steps.push("Climb to "+point.area);
  return {steps,stops};
}

function drawFloor(map,layer,data,choose) {
  const upstairs=layer==="upper", network=layer==="pipes"||layer==="walls";
  const rooms=upstairs?data.upper:layer==="garden"?data.ground.filter(r=>r.id==="backyard"):
    layer==="cellar"?data.ground.filter(r=>r.id.startsWith("basement")||r.id==="pantry"):data.ground;
  const focus=rooms.find(r=>r.id===data.room)??rooms[0];
  let initial;
  const minX = Math.min(...rooms.map(r => r.minX)), minZ = Math.min(...rooms.map(r => r.minZ));
  const w = Math.max(...rooms.map(r => r.maxX)) - minX, h = Math.max(...rooms.map(r => r.maxZ)) - minZ;
  const unit = Math.max(w,h)/32;
  map.setAttribute("viewBox", [minX - 1, minZ - 1, w + 2, h + 2].join(" "));
  map.replaceChildren();
  const pins = data.stairs.map(s => upstairs ? s.top : s.bottom);
  const labels = [];
  const markers = [];
  let selected;
  for (const room of rooms) {
    const bounds = rect(room);
    const current = data.room === room.id;
    const key = room.open ? (current ? "here" : room.charted ? "open" : "unseen") : "locked";
    const group = svg(map, "g", { role: "button", tabindex: "0", "aria-label": room.name + (room.open ? "" : " opens night " + room.unlockNight), class: key });
    const area = svg(group, "rect", { ...bounds, rx: .16 * unit, "data-surface": room.id === "backyard" ? "garden" : room.surface ?? room.id });
    const inspect = () => {
      selected?.removeAttribute("data-selected");
      selected = area;
      area.setAttribute("data-selected", "true");
      const exits = data.stairs.filter(s => upstairs ? s.to === room.id : s.from === room.id);
      const others = exits.map(s => nameOf(upstairs ? s.from : s.to));
      const destinations = [];
      for (const { group, a, b } of markers) {
        const linked = a.roomId === room.id || b.roomId === room.id;
        group.setAttribute("data-linked", String(linked));
        if (!linked) continue;
        const id = a.roomId === room.id ? b.roomId : a.roomId;
        if (id !== room.id) destinations.push(names[id] ?? nameOf(id));
      }
      choose(room,others,destinations);
    };
    if(room===focus)initial=inspect;
    group.addEventListener("click", inspect);
    group.addEventListener("keydown", event => {
      if (event.key !== "Enter" && event.key !== " ") return;
      event.preventDefault();
      inspect();
    });
    const label = room.open ? (names[room.id] ?? room.name) : "N" + room.unlockNight;
    const x = bounds.x + bounds.width / 2, center = bounds.y + bounds.height / 2;
    const crowded = current && Math.abs(center - data.player.z) < unit * 1.45;
    const y = crowded ? center + (data.player.z > center ? -1 : 1) * unit * 1.25 : center;
    const size = Math.min(1.08 * unit, (bounds.width - .42) / (label.length * .59));
    labels.push({ x, y, label, size, locked: !room.open });
  }
  // All ink above a room is pointer-transparent, keeping the entire room selectable.
  const ink = svg(map, "g", { "pointer-events": "none", "aria-hidden": "true" });
  if (upstairs) {
    for (const c of data.furniture) {
      svg(ink, "rect", { ...rect(c), fill: c.name === "timber-upper" ? "#110f0e" : "#ca9563", opacity: .69 });
    }
  } else {
    const compass = svg(ink, "g", { transform: "translate(18 -9.5)" });
    svg(compass, "circle", { r: 2.5, fill: "none", stroke: "#bc9f70", "stroke-width": .08 });
    svg(compass, "path", { d: "M0 -3.25 .45 -.45 3 0 .45 .45 0 3 -.45 .45 -3 0 -.45 -.45Z", fill: "#937955" });
    svg(compass, "path", { d: "M0 -3.25 .45 -.45 0 0 -.45 -.45Z", fill: "#f8d49f" });
    svg(compass, "text", { y: -4.1, fill: "#f8d49f", "font-size": 1.25, "stroke-width": 0 }, "N");
    for (const c of data.landmarks) svg(ink, "rect", { ...rect(c), rx: .12, fill: "#0f161a", opacity: .39 });
    for (const door of data.doors) {
      const dx = door.travelAxis === "x" ? 0 : door.width / 2;
      const dz = door.travelAxis === "z" ? 0 : door.width / 2;
      svg(ink, "line", { x1: door.x - dx, x2: door.x + dx, y1: door.z - dz, y2: door.z + dz, stroke: "#f2d396", "stroke-width": .41 });
    }
    for (const { bottom, top } of data.stairs) {
      svg(ink, "line", { x1: bottom.x, y1: bottom.z, x2: top.x, y2: top.z,
        stroke: "#f4c97f", "stroke-width": .52, "stroke-dasharray": ".12 .16" });
    }
    // Always show the openings, but ink only the inspected room's routes.
    // This keeps long pipe runs from crisscrossing every room label.
    for (const { a, b,route } of data.tunnels) {
      if(!data.knownRoutes.has(route.id)||(network&&underpass(route)!==(layer==="pipes")))continue;
      const group = svg(ink, "g", { class: "gj-tunnel"+(network?" gj-network":"")+(route.id.startsWith("made-")?" gj-built":"") });
      svg(group, "line", { x1: a.x, y1: a.z, x2: b.x, y2: b.z });
      for (const end of [a, b]) {
        svg(group, "path", { d: "M0 -.38 .38 0 0 .38 -.38 0Z", transform: `translate(${end.x} ${end.z})` });
      }
      markers.push({ group, a, b });
    }
    const { x, z } = data.nest;
    svg(ink, "path", { d: "M-1 0 0 -1 1 0 .78 0 .78 .82H-.78V0Z", fill: "#ffe0b7", stroke: "#272327", "stroke-width": .15, transform: "translate(" + x + " " + z + ")" });
  }
  const paths=svg(ink,"g",{class:"gj-paths"});
  const inLayer=pos=>rooms.some(r=>r.id===pos.room);
  const marker=(point,shape,color,size=1)=>{
    if(!inLayer(point))return;
    const m=svg(ink,"g",{transform:"translate("+point.x+" "+point.z+") scale("+unit*size+")"});
    svg(m,"path",{d:shape,fill:color,stroke:"#251c14","stroke-width":.1});
    return m;
  };
  if(!network) {
    for(const s of data.supplies) {
      const pin=data.pinned===s.item;
      marker(s,"M0 .37Q-.72 -.41 .38 -.46Q.59 .09 0 .37Z",pin?"#fff9ad":"#efd16d",pin?1.65:1);
    }
    for(const s of data.projects) marker(s,"M-.27 -.27H.27V.27H-.27Z",s.built?"#85ffe1":"#c09e73");
  }
  for(const m of data.occupants) marker(m,"M-.33 0Q-.32 -.35 .03 -.31L.41 0 .03 .31Q-.32 .35 -.33 0Z",m.stranded?"#ff8339":m.trip?"#8ce7ff":"#ccb7fe");
  for(const t of data.threats) {
    const icon=marker(t,"M0 -.66 .62 .49H-.62Z","#ff6454");
    icon?.setAttribute("opacity",String(1-t.age/22));
  }
  function routeTo(target) {
    paths.replaceChildren();
    if(!target?.stops)return;
    for(let i=1;i<target.stops.length;i++) {
      const a=target.stops[i-1],b=target.stops[i];
      if(!inLayer(a)||!inLayer(b))continue;
      svg(paths,"line",{x1:a.x,y1:a.z,x2:b.x,y2:b.z,stroke:"#f9ffbf","stroke-width":unit*.17,
        "stroke-linecap":"round","stroke-dasharray":unit*.23+" "+unit*.23});
    }
    const dest=target.stops.at(-1);
    if(inLayer(dest)) svg(paths,"circle",{cx:dest.x,cy:dest.z,r:unit*.79,fill:"none",stroke:"#fff690","stroke-width":unit*.12});
  }
  for (const { x, y, label, size, locked } of labels) {
    svg(ink, "text", { x, y, "font-size": size, fill: locked ? "#b0a694" : "#ffedca", "stroke-width": .31 * unit }, label);
  }
  for (const { x, z } of pins) {
    const pin = svg(ink, "g", { transform: "translate(" + x + " " + z + ") scale(" + unit + ")" });
    svg(pin, "circle", { r: .89, fill: "#f9c774", stroke: "#372817", "stroke-width": .12 });
    svg(pin, "path", { d: "M-.46 .04 0 -.43 .46 .04M0 -.43V.5", fill: "none", stroke: "#392922", "stroke-width": .23, transform: upstairs ? "rotate(180)" : "" });
  }
  if (data.upstairs === upstairs) {
    const { x, z, degrees } = data.player;
    const pointer = svg(ink, "g", { transform: "translate(" + x + " " + z + ") rotate(" + degrees + ") scale(" + unit + ")" });
    svg(pointer, "circle", { r: 1.09, fill: "#152827", stroke: "#6ad3be", "stroke-width": .1 });
    svg(pointer, "path", { d: "M0 -.92 .73 .65 0 .37 -.73 .65Z", fill: "#9efde0" });
  }
  return {initial,routeTo};
}
export function houseAtlas(engine) {
  const data = atlasSnapshot(engine);
  const pane = document.createElement("section");
  pane.className = "gj-atlas";
  html(pane,"style",atlasStyle);
  const map = svg(pane,"svg",{role:"group","aria-label":"Choose a destination on the house map"});
  const panel = html(pane,"aside");
  html(panel,"h3",HOUSES[engine.__giantCampaign.layout]);
  const nav=html(panel,"div");
  nav.className="gj-layers";
  const prefs=html(panel,"div");
  const fast=html(prefs,"button","Fastest");
  const cautious=html(prefs,"button","Safest");
  const summary=html(panel,"div");
  summary.className="gj-route";
  summary.setAttribute("role","status");
  const intel=html(panel,"div");
  intel.className="gj-intel";
  html(panel,"small","▲ You   ·   ◆ Tunnel   ·   ■ Project\nGold leaf = supply   ·   Blue = expedition\nRed = recent sighting   ·   N = opening night");
  const layers=new Map();
  let selected,drawRoute,safe=false,destination=null,layer;
  function showRoute() {
    fast.setAttribute("aria-pressed",String(!safe));
    cautious.setAttribute("aria-pressed",String(safe));
    const route=selected?.open?atlasRoute(data,selected.id,safe,destination):null;
    drawRoute(route);
    if(!selected?.open)summary.textContent=selected?"Opens on night "+selected.unlockNight:"Choose a destination";
    else if(!route)summary.textContent="No known route from here.";
    else summary.textContent=(destination?"To "+destination.area+" · ":"")+route.steps.join(" → ");
  }
  function inspect(room,exits,links) {
    selected=room;destination=null;
    intel.replaceChildren();
    html(intel,"strong",room.name);
    if(room.open) {
      if(!room.charted) html(intel,"p","Explore here or build a map room to reveal supplies.");
      if(room.hunter)html(html(intel,"p"),"em",room.hunter);
      for(const t of data.threats.filter(t=>t.room===room.id)) html(intel,"p",t.name+" · "+t.observer+" saw it "+Math.floor(t.age)+"s ago");
      const workers=data.occupants.filter(m=>m.room===room.id||m.trip?.room===room.id);
      for(const m of workers.filter(m=>m.trip)) {
        html(intel,"p",m.name+(m.scout?" (scout)":"")+" · "+(m.stranded?"Needs rescue":m.back?"Returning":"Heading to")+" · "+m.trip.area);
      }
      const others=workers.filter(m=>!m.trip);
      if(others.length)html(intel,"p",others.map(m=>m.name).join(", "));
      const supply=html(intel,"div");
      supply.className="gj-sources";
      const buttons=[];
      for(const s of data.supplies.filter(s=>s.room===room.id)) {
        const b=html(supply,"button",ITEMS[s.item]+" · "+s.area);
        b.setAttribute("aria-pressed",String(data.pinned===s.item));buttons.push([b,s.item]);
        b.onclick=()=>{
          const on=destination!==s||data.pinned!==s.item;
          destination=on?s:null;
          data.pinned=on?s.item:null;
          if(engine.kingdom)engine.kingdom.pinned=data.pinned;
          for(const [control,item] of buttons)control.setAttribute("aria-pressed",String(data.pinned===item));
          showRoute();
        };
      }
      if(buttons.length)html(intel,"small","Tap a supply to trace its route and track that material.");
      const sites=data.projects.filter(s=>s.room===room.id);
      if(sites.length)html(intel,"p",sites.map(s=>(s.built?"✓ ":"+ ")+s.name).join("  ·  "));
      if(exits.length)html(intel,"p","Stairs · "+exits.join(", "));
      if(links.length)html(intel,"p","Tunnels · "+links.join(", "));
    }
    showRoute();
  }
  function select(key) {
    layer=key;
    for(const [id,b] of layers)b.setAttribute("aria-pressed",String(id===layer));
    const view=drawFloor(map,key,data,inspect);
    drawRoute=view.routeTo;
    view.initial();
  }
  fast.onclick=()=>{safe=false;showRoute();};
  cautious.onclick=()=>{safe=true;showRoute();};
  for(const [key,name] of Object.entries(layerNames)) {
    const b=html(nav,"button",name);
    layers.set(key,b);
    b.onclick=()=>select(key);
  }
  select(data.upstairs?"upper":data.room==="backyard"?"garden":data.room==="basement"?"cellar":"ground");
  return pane;
}
