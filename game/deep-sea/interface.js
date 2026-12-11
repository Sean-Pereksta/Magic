(() => {
  'use strict';

  const atlas = [
    { id: 'reef', name: 'Coral Gardens', label: 'Reef', ink: '#de8c73', water: [65, 119, 114] },
    { id: 'kelp', name: 'Giant Kelp Forest', label: 'Kelp', ink: '#a9c983', water: [70, 107, 79] },
    { id: 'wreck', name: 'Sable Wrecks', label: 'Wrecks', ink: '#d6b07f', water: [107, 91, 69] },
    { id: 'cathedral', name: 'Glass Sponge Cathedral', label: 'Cathedral', ink: '#bcade3', water: [96, 84, 118] },
    { id: 'vents', name: 'Black Smoker Field', label: 'Vents', ink: '#ffa779', water: [118, 81, 73] },
    { id: 'trench', name: 'Lantern Trench', label: 'Trench', ink: '#8bbfe5', water: [55, 84, 115] }
  ];
  const offshoreZones = [
    {id:'brine', label:'Brine Hollows', ink:'#99e1d5', water:[51,113,112]},
    {id:'ossuary', label:'Ossuary', ink:'#e7d3a9', water:[102,95,82]},
    {id:'rift', label:'Basalt Rift', ink:'#f3ac96', water:[111,73,81]}
  ];
  const byId = new Map([...atlas, ...offshoreZones].map(zone => [zone.id, zone]));
  const shelfRadius = 2350;
  const cardinals = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW'];
  const tau = Math.PI * 2;
  let dom, latest, chartBed;

  function element(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text) node.textContent = text;
    return node;
  }

  function put(node, value) {
    if (node.textContent !== value) node.textContent = value;
  }

  function initialize() {
    if (dom || !document.querySelector || !document.body) return;
    const menu = document.querySelector('#menu .card');
    const pause = document.querySelector('#pausePanel .card');
    const dead = document.querySelector('#dead .card');
    if (!menu || !pause || !dead) return;

    const title = menu.querySelector('h1');
    title.replaceChildren(document.createTextNode('Deep '), element('i', '', 'Sea'));
    menu.querySelector('.eyebrow')?.remove();
    menu.querySelector('.subtitle').textContent = 'Feeding Frenzy';
    menu.querySelector('.subtitle + p').textContent = 'Grow from a reef hatchling. Swim past Lantern Trench into an endless ocean of brine pools, ancient bones, and roaming giants.';
    const guide = element('details', 'seaGuide');
    const summary = element('summary', '', 'How to dive');
    guide.append(summary);
    const rules = menu.querySelector('.seaRules');
    const items = [
      ['Feed', 'Swim into smaller fish to grow and refill your food reserve.'],
      ['Evolve', 'Chain meals and choose mutations. Larger jaws can take larger prey.'],
      ['Navigate', 'Track your next hunt on the compass. Open the dive chart from pause.']
    ];
    rules.replaceChildren(...items.map(([heading, copy]) => {
      const entry = element('div');
      entry.append(element('strong', '', heading), document.createTextNode(copy));
      return entry;
    }));
    const start = document.getElementById('startBtn');
    const fullscreen = document.getElementById('fullscreenBtn');
    const controls = document.getElementById('controlsText');
    guide.append(rules, controls);
    const actions = element('div', 'diveActions');
    start.textContent = 'Begin dive';
    actions.append(start, fullscreen);
    menu.append(actions, guide);

    const mission = element('aside', 'diveMission');
    mission.id = 'diveMission';
    mission.setAttribute('aria-label', 'Survival and navigation');
    mission.hidden = true;
    const habitat = element('div', 'missionHabitat');
    const frontier = element('div', 'frontierReadout');
    const titleRow = element('div', 'reserveTitle');
    const stage = element('span', 'fishLifeStage');
    const reserveLabel = element('span', 'reserveLabel');
    const reserveValue = element('b', '', '100%');
    reserveLabel.append('Food reserve ', reserveValue);
    titleRow.append(stage, reserveLabel);
    const track = element('div', 'foodTrack');
    const fill = element('div', 'foodFill');
    track.append(fill);
    const objective = element('strong', 'missionObjective');
    const detail = element('div', 'missionDetail');
    const course = element('div', 'missionCourse');
    const compass = element('span', 'courseCompass');
    compass.setAttribute('aria-hidden', 'true');
    const needle = element('span', 'courseNeedle');
    compass.append(needle);
    const courseText = element('span', 'courseText');
    const target = element('span', 'courseTarget');
    const bearing = element('span', 'courseBearing');
    courseText.append(target, bearing);
    course.append(compass, courseText);
    const message = element('div', 'missionMessage');
    message.setAttribute('role', 'status');
    const giant = element('div', 'giantReadout');
    const giantName = element('strong');
    const encounterText = element('span');
    giant.append(giantName, encounterText);
    mission.append(habitat, frontier, titleRow, track, objective, detail, course, message, giant);
    document.body.append(mission);

    pause.querySelector('.eyebrow')?.remove();
    pause.querySelector('p')?.remove();
    const chart = element('details', 'diveChart');
    const chartToggle = element('summary', '', 'Dive chart');
    const chartLocation = element('div', 'chartLocation');
    const chartTarget = element('div', 'chartTarget');
    const map = element('canvas', 'diveMap');
    map.width = 480;
    map.height = 292;
    map.setAttribute('role', 'img');
    map.setAttribute('aria-label', 'Seafloor chart');
    const key = element('div', 'mapKey');
    const sitesKey = element('span', 'sitesKey', 'Seafloor site');
    key.append(element('span', 'positionKey', 'Your heading'), element('span', 'courseKey', 'Hunt location'), sitesKey);
    chart.append(chartToggle, chartLocation, map, key, chartTarget);
    pause.insertBefore(chart, document.getElementById('resumeBtn'));
    chart.addEventListener('toggle', () => {
      if (chart.open && latest) drawChart();
    });
    const log = element('dl', 'diveLog');
    const logValues = ['Growth stage', 'Home habitats hunted', 'Hunts finished', 'Farthest tier', 'Offshore hunts'].map(label => {
      const pair = element('div');
      const value = element('dd');
      pair.append(element('dt', '', label), value);
      log.append(pair);
      return value;
    });
    dead.insertBefore(log, document.getElementById('restartBtn'));
    dom = {mission, habitat, frontier, stage, reserveValue, fill, objective, detail, course, needle, target, bearing,
      message, giant, giantName, encounterText, chart, chartLocation, chartTarget, sitesKey, map, logValues};
  }

  function distanceLabel(meters) {
    return meters >= 1000 ? (meters / 1000).toFixed(1) + ' km' : Math.round(meters) + ' m';
  }

  function courseInfo(player, waypoint) {
    const dx = waypoint.x - player.pos.x;
    const dy = waypoint.y - player.pos.y;
    const dz = waypoint.z - player.pos.z;
    const angle = Math.atan2(dx, dz);
    const compassPoint = cardinals[(Math.round(angle / tau * 8) + 8) % 8];
    const distance = distanceLabel(Math.hypot(dx, dy, dz));
    const height = Math.abs(dy) < 8 ? 'level' : `${distanceLabel(Math.abs(dy))} ${dy > 0 ? 'above' : 'below'}`;
    return {angle: angle - player.yaw, text: `${compassPoint} · ${distance} · ${height}`};
  }

  // Rasterize the actual seeded field and depth contours once, when the player opens the chart.
  function bathymetry(seed, habitats, area) {
    const key = [seed,area.x,area.z,area.radius].join(',');
    if (chartBed?.key === key) return chartBed.map;
    const n = 100;
    const map = element('canvas');
    map.width = map.height = n;
    const ctx = map.getContext('2d');
    const pixels = ctx.createImageData(n, n);
    const contours = new Float64Array(n * n);
    for (let row = 0; row < n; row++) {
      for (let col = 0; col < n; col++) {
        const dx = ((col + .5) / n * 2 - 1) * area.radius;
        const dz = (1 - (row + .5) / n * 2) * area.radius;
        if (dx*dx + dz*dz > area.radius * area.radius) continue;
        const x = area.x + dx, z = area.z + dz;
        const index = row * n + col;
        const depth = -habitats.floorHeight(x, z, seed);
        const zone = byId.get(habitats.biomeAt(x, z, seed).id) || atlas[0];
        const contour = Math.floor(depth / (area.offshore ? 80 : 160));
        const shade = .95 - Math.min(1, depth / 1600) * .32;
        const edge = (col && contours[index - 1] !== contour) || (row && contours[index - n] !== contour);
        const color = zone.water;
        for (let k = 0; k < 3; k++) pixels.data[index * 4 + k] = color[k] * shade + (edge ? 15 : 0);
        pixels.data[index * 4 + 3] = 255;
        contours[index] = contour;
      }
    }
    ctx.putImageData(pixels, 0, 0);
    chartBed = {key, map};
    return map;
  }

  function chartLabels(habitats, seed, area) {
    if (!area.offshore) return atlas.map(zone => ({zone, site:habitats.landmark(zone.id,seed)}));
    // Give each visible biome one label anchored to sampled ground inside that biome.
    const labels = new Map();
    for (const radius of [0,.45,.75]) {
      for (let i = 0; i < (radius ? 12 : 1); i++) {
        const x = area.x + Math.sin(i*tau/12) * area.radius * radius;
        const z = area.z + Math.cos(i*tau/12) * area.radius * radius;
        const zone = byId.get(habitats.biomeAt(x,z,seed).id);
        if (zone && !labels.has(zone.id)) labels.set(zone.id, {zone, site:{x,z}});
      }
    }
    return [...labels.values()];
  }

  function offshoreSites(habitats, seed, pos, tier) {
    const sites = new Map();
    const bearing = Math.atan2(pos.x,pos.z);
    const spread = Math.min(.25, 520 / Math.max(1,Math.hypot(pos.x,pos.z)));
    for (let ring = Math.max(1,tier-1); ring <= tier+1; ring++) {
      for (const offset of [-spread,0,spread]) {
        const site = habitats.offshoreSite(ring,seed,bearing+offset);
        if (site) sites.set(site.x+','+site.z,site);
      }
    }
    return [...sites.values()];
  }

  function drawChart() {
    const { state, waypoint, biome, survival } = latest;
    const habitats = globalThis.DeepSeaHabitats;
    if (!habitats?.landmark) return;
    const map = dom.map;
    const ctx = map.getContext('2d');
    if (!ctx) return;
    const seed = state.worldSeed;
    const pos = state.player.pos;
    const district = habitats.frontier?.(pos.x,pos.z,seed);
    const offshore = !!district?.tier;
    const area = offshore
      ? {x:Math.round(pos.x/240)*240,z:Math.round(pos.z/240)*240,radius:1100,offshore}
      : {x:0,z:0,radius:shelfRadius,offshore};
    const w = map.width, h = map.height, radius = h / 2 - 17;
    const point = ({x,z}) => [w/2 + (x-area.x)/area.radius*radius, h/2 - (z-area.z)/area.radius*radius];
    ctx.clearRect(0,0,w,h);
    ctx.drawImage(bathymetry(seed,habitats,area), w/2-radius,h/2-radius,2*radius,2*radius);
    ctx.lineWidth = 1;
    ctx.strokeStyle = 'rgba(159,214,195,.30)';
    ctx.beginPath(); ctx.arc(w/2,h/2,radius,0,tau); ctx.stroke();
    ctx.font = 'bold 11px system-ui';
    ctx.fillStyle = '#d2efe2';
    ctx.textAlign = 'center';
    ctx.fillText('N',w/2,11);
    const [px,py] = point(pos);
    dom.sitesKey.hidden = !offshore;
    put(dom.chartLocation, offshore ? `Tier ${district.tier} · ${district.name}` : 'Home waters');
    if (offshore) {
      const leg = 500/area.radius*radius;
      ctx.strokeStyle = '#acbeb4'; ctx.lineWidth = 1.5;
      ctx.beginPath(); ctx.moveTo(12,h-16); ctx.lineTo(12+leg,h-16); ctx.stroke();
      ctx.textAlign='left'; ctx.fillText('500 m',12,h-20);
      for (const site of offshoreSites(habitats,seed,pos,district.tier)) {
        const [x,y] = point(site);
        if (Math.hypot(x-w/2,y-h/2) > radius-5) continue;
        ctx.strokeStyle = '#c4d9cd'; ctx.lineWidth = 1;
        ctx.strokeRect(x-2,y-2,4,4);
      }
    }
    const labels = [[], []];
    for (const {zone,site} of chartLabels(habitats,seed,area)) {
      if (!site) continue;
      const [x,y] = point(site);
      labels[x < w/2 ? 0 : 1].push({zone,x,y});
      ctx.fillStyle = zone.ink;
      ctx.beginPath(); ctx.arc(x,y,2.5,0,tau); ctx.fill();
    }
    dom.chartTarget.hidden = !waypoint;
    if (waypoint) {
      let [tx,ty] = point(waypoint);
      // Intersect the hunt course with the visible chart circle for distant offshore stops.
      const vx = tx-px, vy = ty-py;
      if (Math.hypot(tx-w/2,ty-h/2) > radius-4) {
        const ox = px-w/2, oy = py-h/2;
        const aa = vx*vx+vy*vy, bb = ox*vx+oy*vy;
        const cc = ox*ox+oy*oy-(radius-4)*(radius-4);
        const alpha = aa ? Math.max(0,(-bb+Math.sqrt(Math.max(0,bb*bb-aa*cc)))/aa) : 0;
        tx = px+alpha*vx; ty = py+alpha*vy;
      }
      const course = courseInfo(state.player,waypoint);
      const tier = survival?.targetTier ? `Tier ${survival.targetTier} · ` : '';
      put(dom.chartTarget,`${tier}${waypoint.name} · ${course.text} · ${distanceLabel(Math.abs(waypoint.y))} depth`);
      ctx.strokeStyle = '#ffd39a';
      ctx.setLineDash([4,4]);
      ctx.beginPath(); ctx.moveTo(px,py); ctx.lineTo(tx,ty); ctx.stroke();
      ctx.setLineDash([]);
      ctx.lineWidth = 2;
      ctx.beginPath(); ctx.arc(tx,ty,6,0,tau); ctx.stroke();
    }
    // The inner shelf landmarks sit close together. Space their labels in the chart margins.
    for (const [side, group] of labels.entries()) {
      const left = side === 0;
      const elbow = w/2 + (left ? -1 : 1) * (radius + 4);
      ctx.textAlign = left ? 'right' : 'left';
      let baseline = 12;
      for (const {zone,x,y} of group.sort((a,b) => a.y-b.y)) {
        baseline = Math.max(y+4,baseline+17);
        ctx.strokeStyle = 'rgba(194,216,199,.45)'; ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(x + (left ? -3 : 3),y); ctx.lineTo(elbow,baseline-4); ctx.stroke();
        ctx.fillStyle = zone.ink; ctx.fillText(zone.label,elbow + (left ? -5 : 5),baseline);
      }
    }
    ctx.save(); ctx.translate(px,py); ctx.rotate(state.player.yaw);
    ctx.beginPath(); ctx.moveTo(0,-7); ctx.lineTo(4.7,5); ctx.lineTo(0,3); ctx.lineTo(-4.7,5); ctx.closePath();
    ctx.fillStyle = '#f8fff6'; ctx.strokeStyle='#14352c'; ctx.lineWidth=1.5; ctx.stroke(); ctx.fill(); ctx.restore();
    map.setAttribute('aria-label', `Dive chart. You are in ${biome?.name || 'open water'}. ${dom.chartLocation.textContent}. ${waypoint ? dom.chartTarget.textContent : ''}`);
  }

  function update(state, biome, survival, waypoint) {
    initialize();
    if (!dom || !state?.player) return;
    const previousMode = latest?.mode;
    latest = {state, biome, survival, waypoint, mode:state.mode};
    if (previousMode !== state.mode) document.body.dataset.diveMode = state.mode;
    const show = state.mode === 'play' && Boolean(survival);
    dom.mission.hidden = !show;
    if (state.mode === 'paused' && previousMode !== 'paused' && dom.chart.open) drawChart();
    if (state.mode === 'dead' && survival) {
      put(dom.logValues[0], survival.stage);
      put(dom.logValues[1], `${survival.surveyed} / ${atlas.length}`);
      put(dom.logValues[2], String(survival.completed));
      const venturedOffshore = survival.highestTier > 0;
      dom.logValues[3].parentElement.hidden = !venturedOffshore;
      dom.logValues[4].parentElement.hidden = !venturedOffshore;
      if (venturedOffshore) {
        put(dom.logValues[3], String(survival.highestTier));
        put(dom.logValues[4], String(survival.offshoreHunts || 0));
      }
    }
    if (!show) return;
    const meter = Math.max(0, Math.min(100, Math.round(survival.reserve)));
    const color = byId.get(biome?.id)?.ink || '#afe7ce';
    if (dom.mission.dataset.biome !== biome?.id) {
      dom.mission.style.setProperty('--habitat-ink', color);
      dom.mission.dataset.biome = biome?.id || '';
    }
    put(dom.habitat, biome?.name || 'Open water');
    dom.frontier.hidden = !(survival.tier > 0);
    dom.mission.classList.toggle('offshore', !dom.frontier.hidden);
    if (!dom.frontier.hidden) put(dom.frontier,`Tier ${survival.tier} · ${survival.region || biome?.name}`);
    put(dom.stage, survival.stage);
    put(dom.reserveValue, `${meter}%`);
    dom.fill.style.width = meter + '%';
    dom.mission.classList.toggle('lowFood', meter <= 25);
    put(dom.objective, survival.objective || '');
    put(dom.detail, survival.detail || '');
    const encounter = state.giantEncounter;
    const name = encounter?.name || survival.sighting;
    dom.giant.hidden = !name;
    if (name) {
      put(dom.giantName,name);
      const range = Number.isFinite(encounter?.range) ? ` · ${Math.round(encounter.range)} m` : '';
      const phase = String(encounter?.phase || '').replace(/[-_]/g,' ');
      put(dom.encounterText,`${phase || 'Giant sighting'}${range}`);
      dom.giant.classList.toggle('threatening', ['warning','windup','surge','lunge'].includes(phase));
    }
    const warning = survival.warning || (typeof encounter?.warning === 'string' ? encounter.warning : '');
    const message = warning || survival.notice || '';
    put(dom.message,message);
    dom.message.hidden = !message;
    dom.message.classList.toggle('warning', Boolean(warning));
    dom.course.hidden = !waypoint;
    if (waypoint) {
      const course = courseInfo(state.player,waypoint);
      dom.needle.style.transform = `rotate(${course.angle}rad)`;
      put(dom.target, waypoint.name);
      put(dom.bearing, course.text);
    }
  }

  initialize();
  globalThis.DeepSeaInterface = {update};
})();
