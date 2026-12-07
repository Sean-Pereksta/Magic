(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const canvas = $('arena'), ctx = canvas.getContext('2d');
  const online = /^\/r\/[a-f0-9]{16}\/(?:index\.html)?$/.test(location.pathname);
  const endpoint = online ? new URL('./', location.href).href : '';
  const key = 'orbit-seat-' + location.pathname.split('/')[2];
  const colors = ['#a9f4e3', '#ffac90', '#d6b4ff', '#ffe191', '#92c7ff', '#e895ca', '#a9e595', '#f2f4f7'];
  let seat = null, state = null, previous = null, received = 0, active = false, inFlight = false;
  let target = null, pending = null, moving = false, roundSeen = 0, best = 0, newestSnapshot = 0;
  let soloStart = 0, soloTick = 0, soloGoal = null;
  const keys = new Set(), stars = [];
  for (let i = 0; i < 160; i++) stars.push([(i * 173 + 83) % 999, (i * i * 17 + i * 31 + 23) % 599, .45 + (i % 4) * .32]);
  function saved(k) { try { return localStorage.getItem(k); } catch (_) { return null; } }
  function save(k, v) { try { localStorage.setItem(k, v); } catch (_) {} }
  $('name').value = saved('orbit-pilot') || 'Pilot';
  $('mode').textContent = online ? 'MULTIPLAYER • PRIVATE ROOM' : 'SOLO FLIGHT';
  $('status').textContent = online ? 'Phone-hosted room' : 'Solo flight';
  best = Number(saved('orbit-best')) || 0;
  async function request(route, data, token) {
    const headers = {'X-Orbit-Client':'1'};
    if (token) headers['X-Orbit-Seat'] = token;
    const controller = new AbortController(), timeout = setTimeout(() => controller.abort(), route === 'join' ? 20000 : 5000);
    try {
      const response = await fetch(endpoint + route, {method:data === undefined ? 'GET':'POST', headers, body:data, signal:controller.signal, cache:'no-store'});
      if (!response.ok) throw new Error(response.status === 409 ? 'This room is full.' : response.status === 403 ? 'Reopen the room to claim a seat.' : 'The room is unavailable.');
      return await response.json();
    } catch (error) {
      if (route === 'join' && controller.signal.aborted) {
        throw new Error('The host took too long to respond. Check that the room is still running, then tap Enter arena to try again. You can also join a PC-hosted lobby from the launcher.');
      }
      throw error;
    } finally { clearTimeout(timeout); }
  }
  function bloom() { return [35 + Math.random()*930, 35 + Math.random()*530]; }
  function startSolo(name) {
    seat = {id:1}; soloStart = soloTick = performance.now();
    state = {round:1,left:90,score:0,players:[{id:1,name,x:500,y:300,score:0}],blooms:Array.from({length:8}, bloom)};
  }
  $('crew').addEventListener('submit', async event => {
    event.preventDefault(); if (active || $('launch').disabled) return;
    $('launch').disabled = true; $('error').textContent = '';
    if (online) $('launch').textContent = 'Joining room…';
    const name = $('name').value.trim() || 'Pilot'; save('orbit-pilot', name);
    try {
      if (online) { seat = await request('join',name,saved(key)); save(key,seat.token); }
      else startSolo(name);
      active = true; $('panel').hidden = true; canvas.focus();
      if (online) await poll(); else updateHud();
    } catch (e) { $('error').textContent = e.message || 'Could not reach the host.'; }
    finally { $('launch').textContent = 'Enter arena'; $('launch').disabled = false; }
  });
  function updateHud() {
    if (!state) return;
    if (roundSeen && state.round !== roundSeen) { best = Math.max(best, newestSnapshot); save('orbit-best', String(best)); }
    roundSeen = state.round; newestSnapshot = state.score;
    $('time').textContent = Math.floor(state.left / 60) + ':' + String(state.left % 60).padStart(2,'0');
    $('score').textContent = state.score;
    const you = state.players.find(p => p.id === seat.id);
    $('pilots').textContent = (you ? 'You ' + you.score + '  ·  ' : '') + (online ? 'Crew ' + state.players.length + '/8' : 'Best ' + best);
    $('status').textContent = 'Round ' + state.round + '  ·  Tap a bloom';
  }
  async function poll() {
    if (!online || !active || inFlight || document.hidden) return;
    inFlight = true;
    try {
      const next = await request('state',undefined,seat.token);
      previous = state; state = next; received = performance.now(); updateHud();
    } catch (_) { $('status').textContent = 'Reconnecting to the host…'; }
    finally { inFlight = false; }
  }
  setInterval(poll, 220);
  document.addEventListener('visibilitychange', () => { keys.clear(); if (!document.hidden) { poll(); if (pending) flushMove(); } });
  window.addEventListener('blur', () => keys.clear());
  async function flushMove() {
    if (moving || !pending) return;
    moving = true;
    const point = pending; pending = null;
    try { await request('move',point[0] + ',' + point[1],seat.token); }
    catch (_) { $('status').textContent = 'Move could not reach the host'; }
    finally { moving = false; if (pending) flushMove(); }
  }
  function go(x,y) {
    if (!active) return;
    target = [Math.round(Math.max(15,Math.min(985,x))), Math.round(Math.max(15,Math.min(585,y)))];
    if (online) { pending = target; flushMove(); } else soloGoal = target;
  }
  function pointer(event) { const b = canvas.getBoundingClientRect(); go((event.clientX-b.left)*1000/b.width,(event.clientY-b.top)*600/b.height); }
  canvas.addEventListener('pointerdown', e => { canvas.setPointerCapture(e.pointerId); pointer(e); });
  let dragAt = 0;
  canvas.addEventListener('pointermove', e => { if (canvas.hasPointerCapture(e.pointerId) && performance.now()-dragAt>85) { dragAt=performance.now(); pointer(e); } });
  const directions = ['arrowleft','arrowright','arrowup','arrowdown','w','a','s','d'];
  window.addEventListener('keydown', e => { const k=e.key.toLowerCase(); if(active && directions.includes(k)){keys.add(k); e.preventDefault();} });
  window.addEventListener('keyup', e => keys.delete(e.key.toLowerCase()));
  setInterval(() => {
    if(!keys.size || !state) return;
    const p=state.players.find(s => s.id===seat.id);
    if(!p) return;
    const dx=(keys.has('arrowright')||keys.has('d')?1:0)-(keys.has('arrowleft')||keys.has('a')?1:0);
    const dy=(keys.has('arrowdown')||keys.has('s')?1:0)-(keys.has('arrowup')||keys.has('w')?1:0);
    if(dx||dy) go(p.x+76*dx,p.y+76*dy);
  },130);
  function advanceSolo(now) {
    const dt=Math.min(.08,(now-soloTick)/1000); soloTick=now;
    if(now-soloStart>=90000){state.round++; state.score=state.players[0].score=0; soloStart=now; state.blooms=Array.from({length:8},bloom);}
    state.left=Math.max(0,90-Math.floor((now-soloStart)/1000));
    const p=state.players[0];
    if(soloGoal){const dx=soloGoal[0]-p.x,dy=soloGoal[1]-p.y,d=Math.hypot(dx,dy); if(d>1){const f=Math.min(1,240*dt/d);p.x+=dx*f;p.y+=dy*f;}}
    state.blooms.forEach((b,i)=>{if(Math.hypot(b[0]-p.x,b[1]-p.y)<24){state.score++;p.score++;state.blooms[i]=bloom();}});
    updateHud();
  }
  const nebula=ctx.createRadialGradient(570,240,5,530,260,570);
  nebula.addColorStop(0,'#304458');nebula.addColorStop(.48,'#172c43');nebula.addColorStop(1,'#0b1228');
  function draw(now) {
    if(active && !online) advanceSolo(now);
    ctx.fillStyle=nebula;ctx.fillRect(0,0,1000,600);
    for(const [x,y,r] of stars){ctx.fillStyle='rgba(220,239,236,'+(.4+.25*Math.sin(x+now/1800))+')';ctx.beginPath();ctx.arc(x,y,r,0,Math.PI*2);ctx.fill();}
    ctx.strokeStyle='#b4e4dd13';ctx.lineWidth=1;
    for(let i=0;i<5;i++){ctx.beginPath();ctx.ellipse(460,320,155+i*112,60+i*56,-.32,0,Math.PI*2);ctx.stroke();}
    for(const b of (state?state.blooms:[[135,170],[320,400],[810,180],[760,420]])) {
      ctx.save();ctx.translate(...b);ctx.rotate(now/3000+b[0]);ctx.fillStyle='#ffcc83';
      for(let i=0;i<5;i++){ctx.rotate(Math.PI*2/5);ctx.beginPath();ctx.ellipse(0,-7,4.5,8.5,0,0,2*Math.PI);ctx.fill();}
      ctx.fillStyle='#fff1cb';ctx.beginPath();ctx.arc(0,0,4,0,Math.PI*2);ctx.fill();ctx.restore();
    }
    if(target){ctx.strokeStyle='#aaeee288';ctx.setLineDash([3,4]);ctx.beginPath();ctx.arc(target[0],target[1],16,0,Math.PI*2);ctx.stroke();ctx.setLineDash([]);}
    for(const p of (state?state.players:[])) {
      const old=previous && previous.players.find(s=>s.id===p.id), f=Math.min(1,(now-received)/200);
      const x=old?old.x+(p.x-old.x)*f:p.x, y=old?old.y+(p.y-old.y)*f:p.y;
      let heading=-Math.PI/2;
      if(old && (p.x!==old.x || p.y!==old.y)) heading=Math.atan2(p.y-old.y,p.x-old.x);
      else if(p.id===seat.id && target) heading=Math.atan2(target[1]-y,target[0]-x);
      const color=colors[(p.id-1)%colors.length];ctx.save();ctx.translate(x,y);ctx.rotate(heading);
      ctx.fillStyle=color;ctx.beginPath();ctx.moveTo(16,0);ctx.lineTo(-11,-9);ctx.lineTo(-7,0);ctx.lineTo(-11,9);ctx.closePath();ctx.fill();
      ctx.fillStyle='#25364c';ctx.beginPath();ctx.arc(0,0,3,0,2*Math.PI);ctx.fill();ctx.restore();
      ctx.fillStyle=color;ctx.font='600 14px system-ui';ctx.textAlign='center';ctx.fillText(p.name,x,Math.min(592,y+26));
    }
    requestAnimationFrame(draw);
  }
  $('launch').disabled = false;
  requestAnimationFrame(draw);
})();
