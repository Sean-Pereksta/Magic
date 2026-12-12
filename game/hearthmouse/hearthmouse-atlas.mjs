import { ROOM_LAYOUTS, DOORWAY_CORRIDORS, openTunnelLinks, roomForPoint } from "./hearthmouse-circulation-layout.mjs";
import { roomUnlocked } from "./hearthmouse-expansion-core.mjs";
import { HOUSES } from "./hearthmouse-giant-campaign-core.mjs";

// Snapshot only when the journal opens. Use the built stair landings, not a
// second list of world coordinates that would drift as house plans change.
export function atlasSnapshot(engine) {
  const { world, playerPosition, playerElevation, snapshot } = engine;
  const ground = ROOM_LAYOUTS.map(room => ({
    ...room, open: roomUnlocked(room.id, snapshot.night, engine.__expansion?.temporaryRoomId),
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
  const tunnels = openTunnelLinks(snapshot.night).filter(({ a, b }) => open.has(a.roomId) && open.has(b.roomId));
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
    return { from: end.room, to: end.top.x < 0 ? "attic" : "greenhouse", bottom: first?.start ?? end.start, top: end.top };
  });
  const { x, z } = playerPosition;
  const upstairs = playerElevation >= deck && z >= top.minZ - .02 && z <= top.maxZ + .02;
  const room = upstairs ? (x < 0 ? "attic" : "greenhouse") : z > 6.4 && x < 0 ? "backyard" : roomForPoint(x, z);
  return {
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

function drawFloor(map, upstairs, data, info) {
  const rooms = upstairs ? data.upper : data.ground;
  const minX = Math.min(...rooms.map(r => r.minX)), minZ = Math.min(...rooms.map(r => r.minZ));
  const w = Math.max(...rooms.map(r => r.maxX)) - minX, h = Math.max(...rooms.map(r => r.maxZ)) - minZ;
  const unit = w / 35;
  map.setAttribute("viewBox", [minX - 1, minZ - 1, w + 2, h + 2].join(" "));
  map.replaceChildren();
  const pins = data.stairs.map(s => upstairs ? s.top : s.bottom);
  const labels = [];
  const markers = [];
  let selected;
  for (const room of rooms) {
    const bounds = rect(room);
    const current = data.room === room.id;
    const key = room.open ? (current ? "here" : "open") : "locked";
    const group = svg(map, "g", { role: "button", tabindex: "0", "aria-label": room.name + (room.open ? "" : " opens night " + room.unlockNight), class: key });
    const area = svg(group, "rect", { ...bounds, rx: .16 * unit, "data-surface": room.id === "backyard" ? "garden" : room.surface ?? room.id });
    const inspect = () => {
      selected?.removeAttribute("data-selected");
      selected = area;
      area.setAttribute("data-selected", "true");
      const exits = data.stairs.filter(s => upstairs ? s.to === room.id : s.from === room.id);
      const others = exits.map(s => nameOf(upstairs ? s.from : s.to)).join(" and ");
      const destinations = [];
      for (const { group, a, b } of markers) {
        const linked = a.roomId === room.id || b.roomId === room.id;
        group.setAttribute("data-linked", String(linked));
        if (!linked) continue;
        const id = a.roomId === room.id ? b.roomId : a.roomId;
        if (id !== room.id) destinations.push(names[id] ?? nameOf(id));
      }
      const surface = exits.length ? (upstairs ? "↓ " : "↑ ") + others : room.surface + " floor";
      info.textContent = room.name + " · " + (room.open ? surface : "Opens on night " + room.unlockNight);
      if (destinations.length) html(info, "span", "◆ " + destinations.join(", "));
      if (room.hunter) html(info, "em", room.hunter);
    };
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
    for (const { a, b } of data.tunnels) {
      const group = svg(ink, "g", { class: "gj-tunnel" });
      svg(group, "line", { x1: a.x, y1: a.z, x2: b.x, y2: b.z });
      for (const end of [a, b]) {
        svg(group, "path", { d: "M0 -.38 .38 0 0 .38 -.38 0Z", transform: `translate(${end.x} ${end.z})` });
      }
      markers.push({ group, a, b });
    }
    const { x, z } = data.nest;
    svg(ink, "path", { d: "M-1 0 0 -1 1 0 .78 0 .78 .82H-.78V0Z", fill: "#ffe0b7", stroke: "#272327", "stroke-width": .15, transform: "translate(" + x + " " + z + ")" });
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
}

export function houseAtlas(engine) {
  const data = atlasSnapshot(engine);
  const pane = document.createElement("section");
  pane.className = "gj-atlas";
  const map = svg(pane, "svg", { role: "group", "aria-label": "Select a room for details" });
  const panel = html(pane, "aside");
  html(panel, "h3", HOUSES[engine.__giantCampaign.layout]);
  const nav = html(panel, "div");
  const ground = html(nav, "button", "Ground");
  const upper = html(nav, "button", "Upstairs");
  const info = html(panel, "p");
  info.setAttribute("role", "status");
  const legend = html(panel, "small");
  const select = upstairs => {
    upper.setAttribute("aria-pressed", String(upstairs));
    ground.setAttribute("aria-pressed", String(!upstairs));
    const current = data.room ? nameOf(data.room) : "Passage";
    info.textContent = current + " · Select a room for details.";
    const locked = !upstairs && data.ground.some(r => !r.open);
    legend.textContent = (upstairs === data.upstairs ? "▲ You   ·   " : "") +
      (upstairs ? "↓ Descend" : "⌂ Nest   ·   ↑ Climb\n◆ Tunnel entrances") + (locked ? "\nN = opening night" : "");
    drawFloor(map, upstairs, data, info);
  };
  ground.onclick = () => select(false);
  upper.onclick = () => select(true);
  select(data.upstairs);
  return pane;
}
