const SVG = 'http://www.w3.org/2000/svg';
const COLORS = ['#f6b96b', '#86dbea', '#c6e085', '#f4a5ad'];
const CRESTS = ['✦', '❖', '▲', '●'];
const WATER_ROUTES = new Set(['sea', 'river', 'ford', 'canoe']);

function node(tag, attrs = {}, value) {
  const element = document.createElementNS(SVG, tag);
  for (const [key, attr] of Object.entries(attrs)) element.setAttribute(key, attr);
  if (value !== undefined) element.textContent = value;
  return element;
}

function attr(element, name, value) {
  if (element.getAttribute(name) !== String(value)) element.setAttribute(name, value);
}

function data(element, name, value) {
  if (element.dataset[name] !== String(value)) element.dataset[name] = String(value);
}

export function text(element, value) {
  if (element.textContent !== String(value)) element.textContent = String(value);
}

export function faction(seats, seatId, chapter) {
  const index = seats.findIndex(seat => seat.id === seatId);
  return {seat:seats[index], historical:chapter?.factions?.[index], tone:COLORS[index] ?? '#ecdbab', crest:CRESTS[index] ?? '◆'};
}

export function routeBetween(map, from, to) {
  return map.routes.find(route => (route.from === from && route.to === to) ||
    (route.to === from && route.from === to));
}

export function mountMap(svg, map, {onTap, onDrag, canDrag}) {
  const viewBox = Array.isArray(map.viewBox) ? map.viewBox : [0, 0, 1000, 650];
  const [left, top, width, height] = viewBox;
  svg.setAttribute('viewBox', viewBox.join(' '));
  svg.setAttribute('aria-label', 'Territory map · ' + map.name);
  const defs = node('defs');
  const background = node('image', {href:map.artUrl, x:left, y:top, width, height, preserveAspectRatio:'none', 'aria-hidden':'true'});
  const land = node('g');
  const decorative = {'aria-hidden':'true', 'pointer-events':'none'};
  const links = node('g', decorative);
  const labels = node('g', decorative);
  const moving = node('g', decorative);
  const dragGuide = node('line', {class:'drag-guide', visibility:'hidden', ...decorative});
  svg.replaceChildren(defs, background, land, links, labels, moving, dragGuide);

  const territory = new Map(map.territories.map(region => [region.id, region]));
  const neighbors = new Map(map.territories.map(region => [region.id, []]));
  const patterns = new Map();
  const marchIcons = new Map();
  const routes = [];
  const regions = new Map();
  const ownerByRegion = new Map();
  const captureAt = new Map();
  const pulseAt = new Map();
  const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
  let lastPulse;
  let roving = map.territories[0].id;
  let pointer = null;
  const events = new AbortController();
  const listen = {signal:events.signal};

  for (const route of map.routes) {
    const from = territory.get(route.from);
    const to = territory.get(route.to);
    if (!from || !to) continue;
    neighbors.get(from.id).push(to);
    neighbors.get(to.id).push(from);
    const line = node('line', {class:'route-link', x1:from.x, y1:from.y, x2:to.x, y2:to.y});
    data(line, 'water', WATER_ROUTES.has(route.kind));
    links.append(line);
    routes.push({route, line});
  }

  function focusRegion(id) {
    attr(regions.get(roving).group, 'tabindex', '-1');
    roving = id;
    const {group} = regions.get(id);
    attr(group, 'tabindex', '0');
    group.focus({preventScroll:true});
  }

  function arrowTarget(region, key) {
    const horizontal = key === 'ArrowRight' || key === 'ArrowLeft';
    const sign = key === 'ArrowRight' || key === 'ArrowDown' ? 1 : -1;
    const direction = neighbor => sign * (horizontal ? neighbor.x - region.x : neighbor.y - region.y);
    const surrounding = neighbors.get(region.id);
    return surrounding.filter(neighbor => direction(neighbor) > 0)
      .sort((one, two) => direction(two) / Math.hypot(two.x - region.x, two.y - region.y)
        - direction(one) / Math.hypot(one.x - region.x, one.y - region.y))[0] ?? surrounding[0];
  }

  for (const region of map.territories) {
    const group = node('g', {class:'territory', role:'button', tabindex:region.id === roving ? 0 : -1, 'data-territory':region.id});
    group.setAttribute('aria-label', region.name);
    const points = region.polygon.map(point => point.join(',')).join(' ');
    const shape = node('polygon', {class:'land', points});
    const contested = node('polygon', {class:'contest-mask', points, visibility:'hidden'});
    group.append(shape, contested);
    const name = node('text', {class:'map-name', x:region.x, y:region.y - 14, 'text-anchor':'middle'}, region.name);
    const marker = node('circle', {class:'troop-mark', cx:region.x, cy:region.y + 5, r:9});
    const troops = node('text', {class:'troop-count', x:region.x, y:region.y + 5}, '0');
    const symbol = node('text', {class:'map-symbol', x:region.x + 19, y:region.y + 5}, '');
    labels.append(name, marker, troops, symbol);
    land.append(group);
    group.addEventListener('click', event => {
      if (event.detail === 0) onTap(region.id);
    });
    group.addEventListener('keydown', event => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        onTap(region.id);
      } else if (event.key.startsWith('Arrow')) {
        const following = arrowTarget(region, event.key);
        if (following) {
          event.preventDefault();
          focusRegion(following.id);
        }
      }
    });
    regions.set(region.id, {group, contested, marker, troops, symbol});
  }

  function hitRegion(element) {
    const group = element?.closest?.('[data-territory]');
    return group && svg.contains(group) ? group.dataset.territory : null;
  }

  function clearPointer() {
    if (!pointer) return;
    const {id, from, target} = pointer;
    pointer = null;
    if (svg.hasPointerCapture(id)) svg.releasePointerCapture(id);
    data(regions.get(from).group, 'dragging', false);
    if (target) data(regions.get(target).group, 'drop', false);
    attr(dragGuide, 'visibility', 'hidden');
  }

  svg.addEventListener('pointerdown', event => {
    if (pointer || !event.isPrimary || event.button !== 0) return;
    const from = hitRegion(event.target);
    if (!from) return;
    pointer = {id:event.pointerId, from, x:event.clientX, y:event.clientY, moved:false, target:null};
    svg.setPointerCapture(event.pointerId);
  }, listen);

  svg.addEventListener('pointermove', event => {
    if (pointer?.id !== event.pointerId) return;
    if (!pointer.moved && Math.hypot(event.clientX - pointer.x, event.clientY - pointer.y) < 8) return;
    pointer.moved = true;
    if (!canDrag(pointer.from)) return;
    const hit = hitRegion(document.elementFromPoint(event.clientX, event.clientY));
    const target = hit && neighbors.get(pointer.from).some(neighbor => neighbor.id === hit) ? hit : null;
    if (pointer.target && pointer.target !== target) data(regions.get(pointer.target).group, 'drop', false);
    pointer.target = target;
    if (target) data(regions.get(target).group, 'drop', true);
    data(regions.get(pointer.from).group, 'dragging', true);
    const start = territory.get(pointer.from);
    const matrix = svg.getScreenCTM();
    if (!matrix) return;
    const end = target ? territory.get(target) : new DOMPoint(event.clientX, event.clientY).matrixTransform(matrix.inverse());
    attr(dragGuide, 'x1', start.x);
    attr(dragGuide, 'y1', start.y);
    attr(dragGuide, 'x2', end.x);
    attr(dragGuide, 'y2', end.y);
    data(dragGuide, 'valid', Boolean(target));
    attr(dragGuide, 'visibility', 'visible');
  }, listen);

  svg.addEventListener('pointerup', event => {
    if (pointer?.id !== event.pointerId) return;
    const {from, moved, x, y} = pointer;
    const to = hitRegion(document.elementFromPoint(event.clientX, event.clientY));
    clearPointer();
    if (moved || Math.hypot(event.clientX - x, event.clientY - y) >= 8) {
      if (from !== to && canDrag(from)) onDrag(from, to);
    } else if (from === to) {
      focusRegion(from);
      onTap(from);
    }
  }, listen);

  for (const type of ['pointercancel', 'lostpointercapture']) {
    svg.addEventListener(type, event => {
      if (pointer?.id === event.pointerId) clearPointer();
    }, listen);
  }

  function contestPattern(seats, forces) {
    const ids = Object.keys(forces ?? {}).filter(id => forces[id] > 0).sort();
    if (!ids.length) return '';
    const key = ids.map(id => seats.findIndex(seat => seat.id === id)).join('-');
    if (patterns.has(key)) return patterns.get(key);
    const id = 'contest-pattern-' + patterns.size;
    const stripe = 5;
    const width = ids.length * stripe + stripe;
    const pattern = node('pattern', {id, width, height:width, patternUnits:'userSpaceOnUse', patternTransform:'rotate(45)'});
    for (const [index, factionId] of ids.entries()) {
      pattern.append(node('rect', {x:index * stripe, width:stripe, height:width, fill:faction(seats, factionId).tone}));
    }
    defs.append(pattern);
    const value = 'url(#' + id + ')';
    patterns.set(key, value);
    return value;
  }

  function paintMarches(view, now) {
    const current = new Set(view.marches.map(march => march.id));
    for (const [id, icon] of marchIcons) {
      if (!current.has(id)) { icon.group.remove(); marchIcons.delete(id); }
    }
    for (const march of view.marches) {
      const from = territory.get(march.from);
      const to = territory.get(march.to);
      if (!from || !to) continue;
      if (!marchIcons.has(march.id)) {
        const group = node('g', {class:'march-marker', 'data-march':march.id});
        group.style.setProperty('--team', faction(view.seats, march.seatId).tone);
        const water = WATER_ROUTES.has(routeBetween(map, march.from, march.to)?.kind);
        group.append(node('circle', {r:10}), node('path', {d:water ? 'M -6 3 H 6 L 3 6 H -3 Z M 0 2 V -6 L 4 0' : 'M -4 1 L 0 -3 L 4 1 M -4 5 L 0 1 L 4 5'}));
        const count = node('text', {class:'march-count', x:0, y:17}, march.troops);
        group.append(count);
        moving.append(group);
        marchIcons.set(march.id, {group, count});
      }
      const progress = reducedMotion.matches ? .5 : Math.max(0, Math.min(1, (now - march.startedAt) / Math.max(1, march.arrivesAt - march.startedAt)));
      const {group, count} = marchIcons.get(march.id);
      attr(group, 'transform', 'translate(' + (from.x + (to.x - from.x) * progress).toFixed(1) + ' ' + (from.y + (to.y - from.y) * progress).toFixed(1) + ')');
      text(count, march.troops);
    }
  }

  function draw(view, {selected, origin, seatId, now}) {
    const queued = view.orders[seatId];
    const byCapital = new Set(view.seats.filter(seat => seat.capital).map(seat => seat.capital));
    const legal = new Set((neighbors.get(origin) ?? []).map(neighbor => neighbor.id));
    if (lastPulse !== undefined && lastPulse !== view.nextPulseAt) {
      for (const [id, state] of Object.entries(view.territories)) {
        if (state.supplied) pulseAt.set(id, now);
      }
    }
    lastPulse = view.nextPulseAt;

    for (const [id, artwork] of regions) {
      const state = view.territories[id];
      if (!state) continue;
      const {group, contested, marker, troops, symbol} = artwork;
      const owner = faction(view.seats, state.owner);
      const priorOwner = ownerByRegion.get(id);
      if (priorOwner !== state.owner) {
        group.style.setProperty('--team', owner.tone);
        marker.style.setProperty('--team', owner.tone);
        if (priorOwner !== undefined && state.owner !== null) captureAt.set(id, now);
        ownerByRegion.set(id, state.owner);
      }
      const capital = byCapital.has(id);
      const cut = Boolean(state.owner && !state.supplied);
      const conflict = view.contests[id];
      const blocked = state.recruitmentBlockedUntil > now;
      data(group, 'selected', selected === id);
      data(group, 'origin', origin === id);
      data(group, 'target', legal.has(id));
      data(group, 'owner', Boolean(state.owner));
      data(group, 'you', Boolean(seatId && state.owner === seatId));
      data(group, 'capital', capital);
      data(group, 'cut', cut);
      data(group, 'recruitingPaused', blocked);
      data(group, 'capture', captureAt.has(id) && now - captureAt.get(id) < 850);
      data(marker, 'pulse', pulseAt.has(id) && now - pulseAt.get(id) < 700);
      attr(group, 'aria-pressed', selected === id);
      attr(group, 'aria-label', [territory.get(id).name, owner.seat?.name ?? 'Neutral', state.troops + ' troops',
        capital ? 'capital' : '', cut ? 'supply cut' : '', conflict ? 'contested' : '',
        blocked ? 'recruiting paused for ' + Math.ceil((state.recruitmentBlockedUntil - now) / 1000) + ' seconds' : ''].filter(Boolean).join(', '));
      const pattern = conflict ? contestPattern(view.seats, conflict.forces) : '';
      attr(contested, 'visibility', pattern ? 'visible' : 'hidden');
      if (pattern) attr(contested, 'fill', pattern);
      text(troops, state.troops);
      text(symbol, conflict ? '⚔' : capital ? '✧' : cut ? '×' : state.owner ? owner.crest : '');
    }
    for (const {route, line} of routes) {
      const from = view.territories[route.from];
      const to = view.territories[route.to];
      data(line, 'queued', Boolean(queued) && (queued.from === route.from && queued.to === route.to || queued.to === route.from && queued.from === route.to));
      data(line, 'cut', Boolean(from.owner && from.owner === to.owner && from.supplied !== to.supplied));
    }
    paintMarches(view, now);
  }
  return {
    draw, focusRegion,
    destroy() {
      clearPointer();
      events.abort();
    }
  };
}
