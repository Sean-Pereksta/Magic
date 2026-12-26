import { TOWERS, MAPS, ENEMIES, DIFFICULTIES, hasEightBuildings, normalizeLoadout, SOLID_WALLS, wallCount, STARTER_LOADOUT } from './battlefield.mjs';
import { generateWorld } from './worlds.mjs';
import { HUNT_RULES } from './hunters.mjs';

const html = value => String(value ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
const glyphs = {
  play:'M7 4v16l13-8z',
  mouse:'M5 13A4 4 0 1 1 10 7L12 6 14 7A4 4 0 1 1 19 13Q12 28 5 13ZM8 12v.5M16 12v.5M10 16h4M2 16l4-1M22 16l-4-1',
  squad:'M4 19v-2a5 5 0 0 1 10 0v2H4ZM6 7a3 3 0 1 0 6 0a3 3 0 1 0-6 0M16 5q5 2 0 6M17 13q4 1 4 6h-4',
  compass:'M3 12a9 9 0 1 0 18 0a9 9 0 1 0-18 0M8 16l2-6 6-2-2 6z',
  shield:'M12 2l8 3v7q0 6-8 10-8-4-8-10V5L12 2ZM9 11l2 2 4-5',
  crown:'M3 7l5 4 4-7 4 7 5-4-2 10H5zM6 20h12',
  book:'M12 6Q6 2 2 5v14q4-3 10 0 6-3 10 0V5q-4-3-10 1v13',
  tower:'M5 21h14L17 9l2-2V3h-3v2h-2V3h-4v2H8V3H5v4l2 2-2 12ZM10 21v-4q2-4 4 0v4M7 9h10',
  record:'M5 3h14M7 3v5l5 4 5-4V3M7 16a5 5 0 1 0 10 0a5 5 0 1 0-10 0M10 16h4M12 14v4',
  paw:'M7 20q-4-1 0-6l3-3q2-2 4 0l3 3q4 5 0 6L12 19zM4 8q-3 0-1 3t1-3M20 8q3 0 1 3t-1-3M8 3q-2 0-1 4t1-4M16 3q2 0 1 4t-1-4',
  tools:'M3 6h11M19 6h2M3 12h3M11 12h10M3 18h9M17 18h4M14 4h5v4h-5zM6 10h5v4H6zM12 16h5v4h-5z',
  arrow:'M4 12h16M14 6l6 6-6 6',
};

// Explicit coordinates keep the artwork stable if the catalog is reordered.
export const buildingCells = Object.freeze([
  'wall','turret','generator','rocket','repair','acorn','web','rabbit',
  'flea','barricade','ultra-wall','tesla','laser','shield','slime','drum',
  'farm','gate','watchtower','alarm','diffuser','decoy','storage','tunnel',
  'barracks','medical','command','workshop','canopy','lookout','depot','burrow',
]);
export function buildingIcon(id) {
  const cell = buildingCells.indexOf(id);
  if (cell<0) return '';
  const tier = SOLID_WALLS.indexOf(id)+1;
  return `<span class="kit-art" aria-hidden="true" data-building="${id}" data-role="${TOWERS[id].role}" style="--tile-x:${cell%8*100/7}%;--tile-y:${Math.floor(cell/8)*100/3}%">${tier?`<i>${['','I','II','III'][tier]}</i>`:''}</span>`;
}
export function wallSummary(kit) {
  return `<div class="wall-summary"><b>${wallCount(kit)} wall types</b><span>Keep at least two. Gates are extra.</span></div>`;
}
export const icon = id => `<svg class="hunt-icon" aria-hidden="true" width="22" height="22" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" fill="none"><path d="${glyphs[id] || glyphs.tower}"/></svg>`;
const uiButton = (action,id,label,style='') => `<button type="button" class="secondary ${style}" data-action="${action}">${icon(id)}<span>${label}</span></button>`;
export const home = () => `<canvas id="title-scene" aria-hidden="true" hidden></canvas>
  <section class="title-view">
    <div class="brand"><h1>Cat <em>&amp;</em> Mouse</h1><strong>THE GREAT HUNT</strong></div>
    <nav class="title-actions" aria-label="Play">
      <button type="button" data-action="solo-setup" class="play-now">${icon('play')}<span>Play Survival<small>Singleplayer</small></span>${icon('arrow')}</button>
      ${uiButton('multiplayer','squad','Multiplayer')}

      ${uiButton('live-join','compass','Live Join')}
      <a href="https://www.catnmice.com/hub/ranked.html?game=catandmouse" target="_top" class="secondary button">${icon('crown')}Ranked Challenge</a>
      ${uiButton('armory','tower','Armory')}
    </nav>
    <nav class="book-tabs" aria-label="Field guide">
      ${uiButton('bestiary','paw','Bestiary')}${uiButton('records','record','Records')}
      ${uiButton('guide','book','How to play')}${uiButton('settings','tools','Settings')}
    </nav>
    <p id="view-status" role="status"></p>
  </section>`;

export const presets = {
  'Starter': [...STARTER_LOADOUT],
  'The Fortress': ['wall','gate','turret','ultra-wall','generator','repair','shield','rocket'],
  'The Ghost': ['wall','turret','generator','canopy','diffuser','decoy','barricade','burrow'],
  'The Commander': ['gate','rabbit','wall','barracks','generator','command','medical','barricade'],
  'The Industrialist': ['turret','wall','generator','farm','storage','workshop','depot','barricade'],
  'The Trapper': ['wall','web','generator','slime','turret','barricade','acorn','decoy'],
  'The Hunter': ['turret','generator','wall','laser','rocket','ultra-wall','web','repair'],
};
export function choices(saved,classic) {
  const custom=saved.filter(s=>hasEightBuildings(s?.kit)).map(s=>[s.name,normalizeLoadout(s.kit)]);
  return [...Object.entries(presets),...custom].filter(([,kit])=>!classic||!kit.some(id=>TOWERS[id].hunt));
}
export function presetMenu(saved,classic) {
  return `<label class="preset-line">Load a preset<select id="kit-preset"><option value="">Choose a kit…</option>${choices(saved,classic).map(([name],i)=>`<option value="${i}">${html(name)}</option>`).join('')}</select></label>`;
}
export const mapLabel = map => `${map.name} · ${map.size} × ${map.size}`;
const regions = {
  'grand-mill':['#233942','#c28647','Pale flour holds fresh pawprints.', 'M66 95V52l25-17 25 17v43zM62 52l29-24 29 24zM9 95V70h46v25zM8 71l22-19 28 19z'],
  pantry:['#4b2336','#eb8947','Rich stores draw hungry patrols.', 'M8 94V48h8V37h10v11h9V37h9v24h43V29h9v-9h9v9h8v-9h8v74zM46 61l20-28 19 28z'],
  manor:['#202344','#8275a5','Move quietly over rugs. Listen for creaking boards.', 'M8 94V49l17-26 16 26v14h35V44L94 9l19 35v50zM41 63l19-29 17 29zM54 69v-9h6v9z'],
  underground:['#102f39','#3d8d7b','Wade through the shallows to wash away scent.', 'M0 0h140v87l-11-54-12 23-12-30-14 11-9-22-9 48-20-42-17 8-11 25-9-11L0 85zM0 94l23-23 15 14 8-28 8 37z'],
  winter:['#1b3f61','#a5c7d1','Fresh snow preserves tracks between barns.', 'M3 94l18-31H9l13-21h-7l12-21 12 21h-7l13 21H34l18 31zM60 94V64l27-24 27 24v30zM52 64l35-31 35 31z'],
  classic:['#303c25','#8e9654','The original painted battlefield with four approaches.', 'M15 94V60l19-13 21 13v34zM57 94V49l27-17 28 17v45z'],
};
export function regionCards(current) {
  return Object.values(MAPS).filter(m=>m.size===160||!m.theme).sort((a,b)=>b.size-a.size).map(m=>{
    const t=m.theme||'classic', [sky,glow,,landmark]=regions[t];
    return `<button type="button" data-realm="${m.id}" aria-pressed="${(current.theme||'classic')===t}">
      <svg viewBox="0 0 140 100" aria-hidden="true"><defs><linearGradient id="sky-${t}" x2="0%" y2="100%"><stop stop-color="${sky}"/><stop offset="1" stop-color="${glow}"/></linearGradient></defs>
      <rect width="140" height="100" fill="url(#sky-${t})"/><circle cx="49" cy="31" r="17" fill="#fff3c5" opacity=".82"/>
      <path d="M0 54L37 44l24 7 32-17 47 20v46H0Z" fill="${sky}" opacity=".6"/><path d="${landmark}" fill="#131d23"/>
      <path d="M0 93Q69 80 140 87V100H0Z" fill="#111c1e"/>
      ${t==='grand-mill'?'<circle cx="69" cy="72" r="19" fill="none" stroke="#fbd185" stroke-width="3"/><path d="M50 72h38M69 53v38M55 58l28 28M55 86l28-28" stroke="#fbd185" stroke-width="2"/>':''}
      ${[19,28,85,95,104].map(x=>`<rect x="${x}" y="69" width="3" height="6" fill="#ffd886" opacity=".85"/>`).join('')}</svg>
      <span>${t==='classic'?'Classic Mill':html(m.name.replace(/^The /,''))}</span>
    </button>`;
  }).join('');
}
export const regionNote = m => regions[m.theme||'classic'][2];

const enemies = {
  cat:['The Cat','On Normal and above, the Cat can outsprint you and aims ahead. Dodge sideways when the marker appears. Turn twice to break sight. At 35% health it goes into a frenzy.'],
  rat:['Common Rat','Sneak behind it. Break sight before it recognizes you, or interrupt its call with damage.'],
  runner:['Runner','Carries building sightings to a nest. Slow the messenger with a web or slime.'],
  stink:['Stink Rat','Spread your defenses out to limit local disruption.'],
  ox:['Ox','A heavy breacher. Put a second line behind the entrance.'],
  vulture:['Vulture','Watch for incoming airborne enemies around open areas.'],
  king:['Rat King','A major siege leader. Concentrate your fire when it approaches.'],
  sapper:['Sapper','Avoid packing fragile buildings against outer walls.'],
  mender:['Mender','Supports nearby enemies. Separate it from the attack group.'],
  scout:['Scout','Hit it before it squeaks. Stop it reaching a nest with news of your buildings.'],
  tracker:['Tracker','Follows old scent. Change course or cross shallow water.'],
  armored:['Armored Rat','A durable front line. Slow it down while dealing with the rest.'],
  thief:['Thief','Guard the cheese supply and watch the side doors.'],
  burrow:['Burrow Rat','Digs at a barricade before dealing extra damage. Watch for the digging cue.'],
  captain:['Rat Captain','Organizes nearby rats. A lone patrol can become a siege.'],
};
export const foeName = id => enemies[id]?.[0]||id;
export function displayCase(category, id) {
  const building = category==='building', def = (building?TOWERS:ENEMIES)[id];
  const stats = building ? [[def.cost,'Cheese'],[def.hp,'Health'],[def.range,'Range']]
    : id==='cat' ? [
      [(def.hp*DIFFICULTIES.normal.catHpMultiplier*HUNT_RULES.normal.hp).toLocaleString('en-US'),'Normal HP'],
      [HUNT_RULES.normal.sprint,'Sprint'],[Math.ceil(def.damage*HUNT_RULES.normal.power),'Claw'],
    ] : [[def.hp,'Base health'],[def.speed,'Speed'],[def.damage,'Damage']];
  return `<div class="specimen"><div class="turntable"><canvas id="specimen"></canvas><span class="static-model">${building?buildingIcon(id):icon('paw')}</span></div>
    <div><span class="eyebrow">${html(def.role||'FIELD NOTES')}</span>
    <h2>${html(building?def.name:foeName(id))}</h2>
    <p>${html(building?def.description:enemies[id]?.[1])}</p>
    <div class="fact-row">${stats.filter(([v])=>v!=null).map(([v,k])=>`<div><b>${v}</b><small>${k}</small></div>`).join('')}</div>
    ${Object.values(def.upgrades||{}).map(b=>`<p><b>${html(b.name)} · ${b.cost} cheese</b><br>${html(b.description)}</p>`).join('')}</div></div>`;
}
export function cabinet(category, id) {
  const building=category==='building';
  const entries=building ? [...SOLID_WALLS,'gate',...buildingCells.filter(k=>!SOLID_WALLS.includes(k)&&k!=='gate')] : Object.keys(ENEMIES);
  return `<div class="cabinet${building?' buildings':''}"><div class="book-list" role="group" aria-label="${building?'Buildings':'Enemies'}">
    ${entries.map(key=>`<button type="button" data-spec="${key}" class="secondary" aria-pressed="${id===key}">${building?buildingIcon(key):icon('paw')}<span>${html(building?TOWERS[key].name:foeName(key))}</span></button>`).join('')}
    </div><div id="specimen-wrap">${displayCase(category,id)}</div></div>`;
}

export const guide = `<div class="survival-guide">
  <details open><summary>01 &nbsp; Scout two exits</summary><p>Move with WASD or tap the floor. Run into a friendly wall or building to climb over it. To stop on a roof, tap your building and choose Climb. Gates are faster. Keep a second exit in sight because the Cat can tear down your perch.</p></details>
  <details><summary>02 &nbsp; Start a settlement</summary><p>Spend your first cheese on a Generator and a Turret. Place walls in front of your defenses. Select a building from Build or use 1–8, then click a tile. On touch, confirm with Place.</p></details>
  <details><summary>03 &nbsp; Lose the trail</summary><p>Hold Shift or use Sneak. Hide behind corners, cross the shallows and avoid leaving a trail in snow. New construction and working machinery can draw the search parties. Stop scouts before they finish signaling.</p></details>
  <details><summary>04 &nbsp; Defend or relocate</summary><p>Tap a building to manage it. Dismantling returns part of its cost. Place a Rabbit Den to defend a side door, or try a Barracks to train specialists. Losing your base doesn’t end the hunt.</p></details>
  <details><summary>05 &nbsp; Defeat the Cat</summary><p>Rat waves never end. Lure the Cat into overlapping tower ranges. Space out towers to limit its tail sweep and dodge sideways after it marks a pounce or charge. The Cat recovers if you give it a long break. Defeat it with a mouse alive to win.</p></details>
  <details><summary>06 &nbsp; Take command</summary><p>Select a troop or double-tap to group that type. Choose Troops for the whole army. Select an order, then tap the destination if prompted. Use M for the tactical map, Q or E to rotate, and Space to sprint.</p></details>
  </div>
  <h2>A scout at the door</h2>
  <p>The scout is signaling. Your nearest tower can’t reach it. You have time to leave before the horde arrives. What will you do?</p>
  <div class="stack">
    <button class="secondary" data-lesson="0">Sprint down the flour trail</button>
    <button class="secondary" data-lesson="1">Sneak out the other door and cross the shallows</button>
    <button class="secondary" data-lesson="2">Finish a new generator by the entrance</button>
  </div><p role="status" id="lesson-note"></p>`;
export const lessons=[
  'Fast, but risky. Flour holds prints and sprinting makes noise. Look for another surface.',
  'Good escape. Leave the attackers investigating the old room and wash away your trail in water.',
  'The new machinery will keep drawing attention. Start building again after you lose the hunters.',
];
const duration = time => `${Math.floor(time/60000)}:${String(Math.floor(time/1000)%60).padStart(2,'0')}`;
export function huntRecord(next) {
  const stats = next.stats||{};
  const cat = next.enemies.find(e=>e.type==='cat')||next.catHp;
  const rooms=[];
  if (next.seed!=null && MAPS[next.mapId]?.theme && next.explored) {
    const map=generateWorld(next.mapId,next.seed);
    for (const r of map.rooms) {
      let seen=false;
      for (let y=r.y;y<r.y+r.h&&!seen;y++) for (let x=r.x;x<r.x+r.w;x++) {
        if (next.explored[y*map.size+x] && map.tiles[y][x]!=='#') { seen=true; break; }
      }
      if (seen) rooms.push([r.x,r.y,r.w,r.h]);
    }
  }
  return { result:next.status, map:next.mapId, wave:next.wave, startingWave:next.startingWave,
    date:new Date().toISOString(), difficulty:next.difficulty, time:next.time,
    rooms, hp: next.status==='won'?0:Math.ceil(cat?.hp??NaN)||null,
    stats:{...stats, trail:stats.trail?.slice(-140)??[]} };
}
export function recap(row) {
  const s=row.stats||{}, map=MAPS[row.map];
  const facts=[
    [row.time==null?null:duration(row.time),'Survival'],[row.wave,'Wave'],[row.hp,'Cat health'],[s.catDamage,'Cat damage'],
    [s.kills,'Enemies down'],[s.cheese,'Cheese'],[s.built,'Buildings'],[s.destroyed,'Lost buildings'],
    [s.peak,'Peak buildings'],[s.army,'Recruits'],[s.discovered,'Rooms found'],[s.detections,'Detections'],[s.escapes,'Escapes'],[s.abandoned,'Dismantled'],
    [TOWERS[s.topBuilding]?.name,'Top structure'],[foeName(s.topEnemy)||null,'Main threat'],
  ];
  const points = Array.isArray(s.trail)&&map?s.trail.filter(p=>Number.isFinite(p.x)&&Number.isFinite(p.y)):[];
  return `<p>${html(map?.name)} · ${html(DIFFICULTIES[row.difficulty]?.name||'Survival')} · Started on wave ${html(row.startingWave??1)}</p>
    <div class="fact-row report">${facts.filter(([v])=>v!=null).map(([value,key])=>`<div><b>${html(value)}</b><small>${html(key)}</small></div>`).join('')}</div>
    ${map&&(points.length||row.rooms?.length)?`<details class="journey"><summary>Map of the hunt</summary><svg viewBox="-4 -4 ${map.size+8} ${map.size+8}" role="img" aria-label="Discovered rooms and events">
      ${(Array.isArray(row.rooms)?row.rooms:[]).filter(r=>Array.isArray(r)&&r.every(Number.isFinite)).map(([x,y,w,h])=>`<rect x="${x}" y="${y}" width="${w}" height="${h}" fill="#1b363b" stroke="#526455" stroke-width=".5"/>`).join('')}
      ${points.map(p=>`<circle cx="${p.x}" cy="${p.y}" r="${p.kind==='defeat'?2.6:1.5}" fill="${p.kind==='build'?'#71d4b5':p.kind==='report'?'#ffd17d':'#fc7967'}"><title>${html(p.kind)}</title></circle>`).join('')}</svg><p>Green marks construction, gold marks scout reports and red marks losses.</p></details>`:''}`;
}
export function history(matches) {
  const list=Object.values(matches).sort((a,b)=>Date.parse(b.date)-Date.parse(a.date));
  if(!list.length)return '<p>Your completed matches will appear here on this device. Defeat the Cat or see how long you can survive.</p>';
  return `<p>${list.filter(r=>r.result==='won').length} wins · ${list.length} matches · Best wave ${list.reduce((n,r)=>Math.max(n,r.wave||1),1)}</p>
  <div class="survival-guide">${list.slice(0,100).map(row=>`<details><summary>${row.result==='won'?'Victory':'Defeat'} · ${html(MAPS[row.map]?.name)} · Wave ${html(row.wave)}<small>${new Date(row.date).toLocaleDateString()}</small></summary>${recap(row)}</details>`).join('')}</div>`;
}
