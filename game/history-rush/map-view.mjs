import { createTerrain } from './terrain3d.mjs';
import { drawMiniatures } from './miniatures.mjs';
import { QUIZ_RECRUITMENT_BLOCK_MS, territoryQuizAvailability } from './engine.mjs';

const SVG = 'http://www.w3.org/2000/svg';
const COLORS = ['#efb64d', '#49bbd8', '#a3c75f', '#e97578'];
const CRESTS = ['◆', '●', '▲', '✦'];
const WIDTH = 1000;
const HEIGHT = 650;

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
  const historical = chapter?.factions?.[index];
  return {seat:seats[index], historical, tone:COLORS[index] ?? '#cabd98', crest:CRESTS[index] ?? '◇'};
}

export function routeBetween(map, from, to) {
  return map.routes.find(route => (route.from === from && route.to === to) || (route.to === from && route.from === to));
}

export function mountMap(svg, map, {onTap, onDrag, canDrag}) {
  const events = new AbortController();
  const listen = {signal:events.signal};
  const motion = matchMedia('(prefers-reduced-motion: reduce)');
  const stage = svg.parentElement;
  const scroller = stage.parentElement;
  const controls = stage.closest('.battle-frame');
  const zoomOut = controls?.querySelector('#board-zoom-out');
  const zoomIn = controls?.querySelector('#board-zoom-in');
  const names = controls?.querySelector('#board-labels');
  const canvas = document.createElement('canvas');
  canvas.className = 'board-surface';
  canvas.setAttribute('aria-hidden','true');
  stage.insertBefore(canvas, svg);
  const ctx = canvas.getContext('2d', {alpha:false});
  svg.setAttribute('viewBox', '0 0 1000 650');
  svg.setAttribute('aria-label', map.name + ' territory board');

  let previous;
  let active = true;
  let zoom = 1;
  let roving = map.territories[0].id;
  let pointer = null;
  let pendingTap = null;
  let pan = null;
  let hover = null;
  const contacts = new Map();
  const scene = createTerrain(map, () => { if (active && previous) draw(previous.view, previous.options); });
  const groups = new Map();
  const neighbors = new Map(map.territories.map(region => [region.id, []]));
  const land = node('g');
  const labels = node('g', {'pointer-events':'none','aria-hidden':'true',class:'board-labels'});
  const routes = node('g', {'pointer-events':'none','aria-hidden':'true'});
  const movements = node('g', {class:'movement-summary'});
  const dragGuide = node('line', {class:'drag-guide', visibility:'hidden','pointer-events':'none'});
  svg.replaceChildren(land, routes, movements, labels, dragGuide);
  const links = [];
  for (const route of map.routes) {
    neighbors.get(route.from).push(route.to);
    neighbors.get(route.to).push(route.from);
    const start = scene.center(route.from), end = scene.center(route.to);
    const points = scene.routePoint ? Array.from({length:17}, (_, i) => scene.routePoint(route.from, route.to, i/16)) : [start,end];
    const link = node('polyline', {class:'board-route',fill:'none',points:points.map(p=>p.x+','+p.y).join(' ')});
    routes.append(link);
    links.push({route,link});
  }

  function focusRegion(id) {
    if (!groups.has(id)) return;
    attr(groups.get(roving).group,'tabindex',-1);
    roving = id;
    const group = groups.get(id).group;
    attr(group,'tabindex',0);
    group.focus({preventScroll:true});
    if (zoom > 1) group.scrollIntoView({block:'nearest',inline:'nearest'});
  }

  function arrowTarget(id, key) {
    const a = scene.center(id);
    const horizontal = key === 'ArrowLeft' || key === 'ArrowRight';
    const sign = key === 'ArrowLeft' || key === 'ArrowUp' ? -1 : 1;
    let best, bestDot = 0;
    for (const next of neighbors.get(id)) {
      const b = scene.center(next);
      const dx = b.x-a.x, dy = b.y-a.y;
      const dot = sign * (horizontal ? dx : dy) / Math.hypot(dx, dy);
      if (dot > bestDot) { bestDot = dot; best = next; }
    }
    return best ?? neighbors.get(id)[0];
  }

  // Overlap the same way as the near edges of the projected relief.
  const ordered = [...map.territories].sort((a,b) => scene.center(a.id).y - scene.center(b.id).y);
  for (const region of ordered) {
    const {id} = region;
    const group = node('g', {class:'territory', role:'button', tabindex:id===roving ? 0 : -1, 'data-territory':id});
    const points = scene.polygon(id).map(p => p.join(',')).join(' ');
    const center = scene.center(id);
    group.append(node('polygon',{class:'land', points}));
    const ring = node('g',{class:'recruit-marker',transform:'translate('+center.x+' '+(center.y+3)+')','aria-hidden':'true','pointer-events':'none'});
    ring.append(node('ellipse',{class:'recruit-halo',cx:0,cy:0,rx:19,ry:6.3}));
    const seal = node('g',{class:'recruit-seal'});
    const dial = node('circle',{class:'recruit-progress',r:10,pathLength:100,transform:'rotate(-90)'});
    const clock = node('text',{class:'recruit-clock','text-anchor':'middle',y:3.35});
    seal.append(node('circle',{class:'recruit-disc',r:10}),dial,node('text',{class:'recruit-question','text-anchor':'middle',y:4.1},'?'),clock);
    ring.append(seal);
    group.append(ring);
    land.append(group);
    const label = node('g', {class:'board-label', transform:'translate(' + center.x + ' ' + (center.y + 14) + ')'});
    const name = node('text', {class:'region-name','text-anchor':'middle',y:7}, region.name);
    const badge = node('g', {class:'board-count'});
    const badgePlate = node('rect', {x:-10,y:10,width:20,height:13,rx:5});
    const number = node('text', {'text-anchor':'middle',y:20});
    badge.append(badgePlate, number);
    label.append(name,badge);
    labels.append(label);
    groups.set(id,{group,label,badge,number,dial,clock});
    group.addEventListener('click', e => { if (e.detail === 0) onTap(id); }, listen);
    group.addEventListener('keydown', e => {
      if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onTap(id); }
      if (e.key.startsWith('Arrow')) {
        const next = arrowTarget(id,e.key);
        if (next) { e.preventDefault(); focusRegion(next); }
      }
    }, listen);
  }

  function hit(clientX,clientY) {
    const matrix = svg.getScreenCTM();
    if (!matrix) return null;
    const screenPoint = new DOMPoint(clientX,clientY).matrixTransform(matrix.inverse());
    if (screenPoint.x < 0 || screenPoint.y < 0 || screenPoint.x > WIDTH || screenPoint.y > HEIGHT) return null;
    return scene.hitTest(screenPoint.x,screenPoint.y);
  }
  function mark(id,key,val) { if (groups.has(id)) data(groups.get(id).group,key,val); }
  function clearDrag() {
    if (pointer) {
      mark(pointer.from,'dragging',false);
      mark(pointer.target,'drop',false);
    }
    pointer = null;
    attr(dragGuide,'visibility','hidden');
  }
  function centroid() {
    const points = [...contacts.values()];
    return {x:points.reduce((s,p)=>s+p.x,0)/points.length,y:points.reduce((s,p)=>s+p.y,0)/points.length};
  }
  function startPan() {
    clearDrag();
    const p = centroid();
    pan = {x:p.x,y:p.y,left:scroller.scrollLeft,top:scroller.scrollTop};
  }
  svg.addEventListener('pointerdown', e => {
    if (e.button !== 0) return;
    pendingTap = null;
    const from = hit(e.clientX,e.clientY);
    if (!from && zoom === 1 && !contacts.size) return;
    contacts.set(e.pointerId,{x:e.clientX,y:e.clientY});
    svg.setPointerCapture(e.pointerId);
    if (contacts.size > 1 || !from) { startPan(); return; }
    pointer = {id:e.pointerId,from,x:e.clientX,y:e.clientY,moved:false,target:null};
  }, listen);
  svg.addEventListener('pointermove', e => {
    if (!contacts.has(e.pointerId)) {
      if (e.pointerType === 'mouse') {
        const next = hit(e.clientX,e.clientY);
        if (next !== hover) { mark(hover,'hover',false); hover=next; mark(hover,'hover',true); }
      }
      return;
    }
    contacts.set(e.pointerId,{x:e.clientX,y:e.clientY});
    if (pan) {
      const p = centroid();
      scroller.scrollLeft = pan.left + pan.x-p.x;
      scroller.scrollTop = pan.top + pan.y-p.y;
      return;
    }
    if (!pointer || pointer.id !== e.pointerId) return;
    if (!pointer.moved && Math.hypot(e.clientX-pointer.x,e.clientY-pointer.y)<8) return;
    pointer.moved = true;
    if (!canDrag(pointer.from)) return;
    const id = hit(e.clientX,e.clientY);
    const target = neighbors.get(pointer.from).includes(id) ? id : null;
    mark(pointer.target,'drop',false);
    pointer.target=target;
    mark(target,'drop',true);
    mark(pointer.from,'dragging',true);
    const a=scene.center(pointer.from);
    const b=target ? scene.center(target) : new DOMPoint(e.clientX,e.clientY).matrixTransform(svg.getScreenCTM().inverse());
    for (const [key,value] of Object.entries({x1:a.x,y1:a.y,x2:b.x,y2:b.y,visibility:'visible'})) attr(dragGuide,key,value);
    data(dragGuide,'valid',Boolean(target));
  }, listen);
  svg.addEventListener('pointerleave', () => {mark(hover,'hover',false); hover=null;},listen);
  function endPointer(e, canceled) {
    if (!contacts.delete(e.pointerId)) return;
    if (pan) {
      if (contacts.size) startPan(); else pan=null;
    } else if (pointer?.id === e.pointerId) {
      const {from,moved,x,y} = pointer;
      clearDrag();
      if (!canceled) {
        const to=hit(e.clientX,e.clientY);
        if (moved || Math.hypot(e.clientX-x,e.clientY-y)>=8) {
          if (from !== to && canDrag(from)) onDrag(from,to);
        } else if (from === to) pendingTap = from;
      }
    }
    if (svg.hasPointerCapture(e.pointerId)) svg.releasePointerCapture(e.pointerId);
  }
  svg.addEventListener('pointerup', e=>endPointer(e,false),listen);
  function activatePendingTap(e) {
    if (!pendingTap) return;
    const id=pendingTap;
    pendingTap=null;
    e.preventDefault();
    focusRegion(id);
    onTap(id);
  }
  // Consume the touch before opening a modal. Browsers may synthesize a click on
  // the new dialog, or omit it entirely after a drag.
  svg.addEventListener('touchend',activatePendingTap,{...listen,passive:false});
  svg.addEventListener('click',e=>{if (e.detail) activatePendingTap(e);},listen);
  svg.addEventListener('pointercancel', e=>endPointer(e,true),listen);
  svg.addEventListener('lostpointercapture', e=>endPointer(e,true),listen);

  function changeZoom(next) {
    const x=(scroller.scrollLeft+scroller.clientWidth/2)/(stage.offsetWidth||1);
    const y=(scroller.scrollTop+scroller.clientHeight/2)/(stage.offsetHeight||1);
    zoom=Math.min(2.5,Math.max(1,next));
    stage.style.width=zoom*100+'%';
    scroller.scrollLeft=stage.offsetWidth*x-scroller.clientWidth/2;
    scroller.scrollTop=stage.offsetHeight*y-scroller.clientHeight/2;
    if (zoomIn) zoomIn.disabled=zoom>=2.5;
    if (zoomOut) zoomOut.disabled=zoom<=1;
  }
  zoomIn?.addEventListener('click',()=>changeZoom(zoom+.5),listen);
  zoomOut?.addEventListener('click',()=>changeZoom(zoom-.5),listen);
  data(svg,'names',names?.getAttribute('aria-pressed') !== 'false');
  names?.addEventListener('click',()=>{
    const enabled=names.getAttribute('aria-pressed')!=='true';
    attr(names,'aria-pressed',enabled);
    data(svg,'names',enabled);
  },listen);
  changeZoom(1);
  const marchNodes = new Map();

  function draw(view, options) {
    previous = {view, options};
    const {selected,origin,seatId,now} = options;
    const ratio = Math.min(2, Math.max(.75, stage.clientWidth * (window.devicePixelRatio || 1) / WIDTH));
    const w = Math.round(WIDTH*ratio), h = Math.round(HEIGHT*ratio);
    if (canvas.width!==w || canvas.height!==h) { canvas.width=w; canvas.height=h; }
    ctx.setTransform(w/WIDTH,0,0,h/HEIGHT,0,0);
    const chapter = map.chapters.find(item=>item.id===view.chapterId) ?? map.chapters[0];
    const tones = new Map(view.seats.map(seat=>[seat.id, faction(view.seats,seat.id,chapter).tone]));
    const colors = {};
    const byCapital=new Set(view.seats.map(seat=>seat.capital));
    const legal = neighbors.get(pointer?.moved ? pointer.from : origin) ?? [];
    for (const region of map.territories) {
      const id=region.id, state=view.territories[id];
      if (!state) continue;
      const {group,label,badge,number,dial,clock}=groups.get(id);
      const owner=view.seats.find(seat=>seat.id===state.owner);
      const conflict=view.contests[id];
      const tone=tones.get(state.owner);
      if (tone) colors[id]=tone;
      const capital=byCapital.has(id), cut=Boolean(state.owner && !state.supplied), blocked=state.recruitmentBlockedUntil>now;
      const mine = Boolean(seatId && state.owner===seatId && view.phase==='playing');
      const secondsLeft = blocked ? Math.ceil((state.recruitmentBlockedUntil-now)/1000) : 0;
      const ready = mine && territoryQuizAvailability(view,seatId,id,now).ok;
      data(group,'quizState',ready ? 'ready' : mine && blocked ? 'cooldown' : 'idle');
      if (mine && blocked) {
        text(clock,secondsLeft+'s');
        attr(dial,'stroke-dasharray',Math.min(100,100*secondsLeft/(QUIZ_RECRUITMENT_BLOCK_MS/1000))+' 100');
      }
      for (const [key,val] of Object.entries({selected:id===selected,origin:id===origin,target:legal.includes(id),owner:Boolean(owner),you:Boolean(owner && state.owner===seatId),capital,cut,recruitingPaused:blocked,contest:Boolean(conflict)})) data(group,key,val);
      attr(group,'aria-pressed',id===selected);
      attr(group,'aria-label',[region.name,region.nation,owner?.name ?? 'Neutral',state.troops+' troops',capital?'capital':'',cut?'supply cut':'',conflict?'contested':'',ready?'ready for a question':'',blocked?'recruiting paused, '+secondsLeft+' seconds':''].filter(Boolean).join(', '));
      const team=tone ?? '#e9d8b0';
      if (label.style.getPropertyValue('--team')!==team) label.style.setProperty('--team',team);
      data(label,'selected',id===selected);
      const present=Boolean(owner || conflict);
      attr(badge,'visibility',present?'visible':'hidden');
      const total=conflict ? Object.values(conflict.forces).reduce((a,b)=>a+b,0) : state.troops;
      text(number,(conflict ? '⚔ ' : capital ? '♛ ' : '')+total);
      attr(badge.firstChild,'width',conflict || capital ? 32 : 20);
      attr(badge.firstChild,'x',conflict || capital ? -16 : -10);
    }
    for (const {route,link} of links) {
      const queued=view.orders[seatId];
      const ordered=queued && ((route.from===queued.from&&route.to===queued.to)||(route.to===queued.from&&route.from===queued.to));
      const from=pointer?.moved ? pointer.from : origin;
      data(link,'lit',from===route.from || from===route.to);
      data(link,'queued',Boolean(ordered));
    }
    scene.draw(ctx,{colors,selected,origin,reachable:legal,hover});
    drawMiniatures(ctx,map,view,scene,{now,reducedMotion:motion.matches,toneForSeat:id=>tones.get(id) ?? '#cabd98'});
    for (const [id,element] of marchNodes) {
      if (!view.marches.some(m=>m.id===id)) {element.remove(); marchNodes.delete(id);}
    }
    for (const m of view.marches) if (!marchNodes.has(m.id)) {
      const marker=node('desc',{'data-march':m.id},m.troops+' troops marching from '+m.from+' to '+m.to);
      movements.append(marker);
      marchNodes.set(m.id,marker);
    }
  }
  return {
    draw, scene, focusRegion,
    destroy() { active=false; events.abort(); canvas.remove(); scene.destroy?.(); previous=null; stage.style.width=''; }
  };
}
