import { localDisplays } from './displays.mjs?v=12';

// A room link always takes precedence over local launch shortcuts.
export function launchOptions(search) {
  const params = new URLSearchParams(search);
  const online = params.has('gameId');
  const requested = online ? '' : params.get('practice');
  const practice = ['repairs','slingshot','asteroid','arcadia','plasma','signal','coop','coop-windows','bounty','hunt','destroy','hunt-split','hunt-windows'].includes(requested) ? requested : '';
  return { online, roomId: params.get('gameId'), practice, scenario: practice ? ['--', '--' + practice] : [] };
}

// Request only from a pilot gesture. Godot already receives movementX/Y.
// If the browser owns Escape it may never deliver that key to the canvas,
// so the game also observes lock loss and returns to its pause menu.
export function flightMouse(canvas, doc = document) {
  let mode = 'free', generation = 0, requestedAt = 0;
  const locked = () => doc.pointerLockElement === canvas;
  function denied(id) {
    if (id === generation && mode === 'pending' && !locked()) mode = 'fallback';
  }
  function changed() {
    if (locked()) {
      if (mode === 'free' || mode === 'released') doc.exitPointerLock?.();
      else mode = 'locked';
    } else if (mode === 'locked') mode = 'released';
  }
  doc.addEventListener('pointerlockchange', changed);
  doc.addEventListener('pointerlockerror', () => denied(generation));
  return Object.freeze({
    capture() {
      if (mode === 'locked' || mode === 'pending') return;
      const id = ++generation;
      if (!canvas.requestPointerLock) { mode = 'fallback'; return; }
      mode = 'pending';
      requestedAt = performance.now();
      try {
        const request = canvas.requestPointerLock();
        request?.catch(() => denied(id));
      } catch { denied(id); }
    },
    state() {
      if (mode === 'pending' && performance.now() - requestedAt > 1800) denied(generation);
      return mode;
    },
    release() {
      generation++;
      mode = 'free';
      if (locked()) doc.exitPointerLock?.();
    }
  });
}

// Keep solo and local co-op independent of sign-in, Firestore and ICE infrastructure.
export async function boot(connect) {
  const $=id=>document.getElementById(id);
  const canvas=$('canvas'), gate=$('gate'), bar=$('bar'), status=$('progressText');
  const {online,roomId,practice,scenario}=launchOptions(location.search);
  const coop=practice==='coop' || practice==='coop-windows', bounty=practice==='bounty';
  const pursuit=['hunt','destroy','hunt-split','hunt-windows'].includes(practice);
  const windows=practice.endsWith('-windows');
  if(pursuit){
    $('sectorName').textContent='FIRST TO THREE';
    $('flight').textContent=(windows?'TWO WINDOWS':practice==='hunt-split'?'SPLIT SCREEN':'SOLO')+'  /  HUNT AND DESTROY';
    $('description').textContent='Three minutes. Find a gold pack by sight. Pickup adds 30 seconds and reveals the Hunter.';
    canvas.setAttribute('aria-label','False Wake. Hunt and Destroy. Use Left or Right to swap roles, Enter to launch or Escape for setup.');
  }
  if(bounty){
    $('sectorName').textContent='WANTED';
    $('flight').textContent='SOLO BOUNTY  /  THREE SHIPS';
    $('description').textContent='Study all three ships before launch. Match the hull, paint and refit in traffic.';
    canvas.setAttribute('aria-label','False Wake solo bounty. Click a portrait or use Left and Right to inspect each ship. Press Enter to start the hunt.');
  }
  if(coop){
    $('sectorName').textContent='TWO PILOTS';
    $('flight').textContent='LOCAL CO-OP  /  '+(windows?'TWO WINDOWS':'SPLIT SCREEN');
    $('description').textContent='Inspect the ship together. Find it in traffic before it notices the tail.';
    canvas.setAttribute('aria-label','False Wake local co-op. Use Left and Right to choose a target, Enter to start the hunt or Escape for setup.');
  }
  if (windows) {
    $('description').textContent='Keep Pilot 1 here. Move Pilot 2 to the second monitor before starting the clock.';
    canvas.setAttribute('aria-label','False Wake. Two windows. Enter opens Pilot 2. Move it to another display, then confirm here.');
  }
  const hints=$('controls'), keyboard=hints.cloneNode(true), keyboardLabel=canvas.getAttribute('aria-label');
  function devices() {
    let controller;
    try { controller=Array.from(navigator.getGamepads?.()||[]).find(pad=>pad?.connected); } catch { /* Controller API may require a gesture. */ }
    if(!controller) {
      hints.replaceChildren(...keyboard.cloneNode(true).childNodes);
      canvas.setAttribute('aria-label',keyboardLabel);
      return;
    }
    const sony=/054c|sony|playstation|dualshock|dualsense/i.test(controller.id);
    const nintendo=/057e|nintendo|switch|joy-con/i.test(controller.id);
    const [a,lb,rb,menu]=sony?['Cross','L1','R1','Options']:nintendo?['B','L','R','Plus']:['A','LB','RB','Menu'];
    hints.replaceChildren();
    for(const [key,action] of [['LS','Move / speed'],['RS','Turn'],[a,'Boost'],[lb,'Sensors'],[rb,'Fire']]) {
      const b=document.createElement('b'); b.textContent=key;
      hints.append(b,' '+action+'   ');
    }
    canvas.setAttribute('aria-label',windows ? 'Two windows. Select the launch button in Pilot 1 to open the second window.' : pursuit ? `Hunt and Destroy. Use ${lb} or ${rb} to swap roles. Press ${a} to launch.` : bounty ? `False Wake bounty. Use ${lb} and ${rb} to inspect the ships and press ${a} to start the hunt.` : coop ? `False Wake local co-op. Use ${lb} and ${rb} to choose a target and press ${a} to start the hunt.` : `False Wake. Press ${a} to launch. Use the left stick to move and set speed, the right stick to turn and ${menu} for the flight menu.`);
  }
  devices();
  window.addEventListener('gamepadconnected',devices);
  window.addEventListener('gamepaddisconnected',devices);
  const rooms=$('rooms').href, home=$('home').href;
  if(practice==='arcadia') $('sectorName').textContent='CALDERA';
  let stopped=false, leaving=false, room=null, started=false;
  function fail(message){
    if(stopped || leaving)return;
    stopped=true;
    room?.radio.stop();
    gate.hidden=false;
    bar.hidden=true;
    status.textContent=started?'Flight ended':'Launch interrupted';
    if(started){
      $('description').textContent='Choose a new crew in Waiting rooms or return to the game hub.';
      $('manifest').hidden=true;
    }
    $('percent').textContent='';
    $('problem').textContent=message;
    $('problem').hidden=false;
    $('retry').hidden=false;
    $('reload').hidden=online;
  }
  async function leave(url){
    if(leaving)return;
    leaving=true;
    if(room) await Promise.race([room.leave().catch(()=>{}),new Promise(resolve=>setTimeout(resolve,2200))]);
    location.replace(url);
  }
  for(const id of ['home','rooms','rejoin']) $(id).addEventListener('click',e=>{
    e.preventDefault();
    void leave(id==='home'?home:rooms);
  });
  $('reload').addEventListener('click',()=>location.reload());
  canvas.addEventListener('contextmenu',e=>e.preventDefault());
  function arrive(){
    if(stopped || started)return;
    started=true;
    gate.hidden=true;
    canvas.focus({preventScroll:true});
  }
  if(typeof Engine==='undefined')return fail('The flight engine could not load. Check your connection and reload this page.');
  if (Engine.getMissingFeatures({threads:false}).length) return fail('This browser needs WebGL 2 and WebAssembly. Open the game on a desktop with hardware acceleration enabled.');
  if(online) {
    if (!window.RTCPeerConnection) return fail('This browser does not support direct WebRTC connections.');
    status.textContent='Checking your seat';
    try{
      room=await connect(roomId,fail);
      if(stopped||leaving){room.radio.stop();return}
    }catch(e){
      return fail(e?.code || e instanceof TypeError?'Your seat could not be verified. Check your connection and sign in through the Catnmice lobby.':e?.message||'Rejoin from the lobby.');
    }
    const {crew}=room;
    $('sectorName').textContent=crew.sector===1?'CALDERA':'MERIDIAN';
    $('flight').textContent='ONLINE  /  '+crew.label.toUpperCase()+'  /  '+crew.traffic+' SHIPS';
    $('description').textContent=crew.id===1?'You are hosting. Keep this tab in front during the flight.':'All pilots launch together when the sector is ready.';
    if(crew.mode===5){
      const role=crew.id===crew.hunter+1?'Hunter':'Destroyer';
      $('description').textContent='You are the '+role+'. Three minutes per round. First to three wins.'+(crew.id===1?' Keep the host tab active.':'');
      canvas.setAttribute('aria-label','Hunt and Destroy. You are the '+role+'.');
    }
    for(const [i,name] of crew.pilots.entries()){
      const item=document.createElement('span');
      if(i+1===crew.id)item.className='mine';
      item.textContent=name+(i===0?' · Host':'');
      $('manifest').append(item);
    }
    $('manifest').hidden=false;
  }
  let info=JSON.stringify(room?.crew||{});
  window.FalseWakeMouse=flightMouse(canvas);
  if (!online) window.FalseWakeDisplays=localDisplays(canvas);
  window.FalseWakeBridge=Object.freeze({
    info:()=>info,
    ready:()=>{if(!online)arrive()},
    post:(id,json)=>room?.radio.post(id,json),
    next:()=>room?.radio.next()||'',
    flying:()=>room?.release(),
    launched:arrive,
    progress:(number,total)=>{
      if(stopped||started)return;
      status.textContent=number===total?'Synchronising traffic':'Connecting pilots';
      $('percent').textContent=number+' / '+total;
      bar.value=number*100/total;
    },
    rooms:()=>void leave(rooms),home:()=>void leave(home),failed:fail
  });
  window.addEventListener('pagehide',()=>{
    window.FalseWakeMouse.release();
    room?.radio.stop();
  },{once:true});
  window.addEventListener('pageshow',event=>{if(event.persisted && online)void leave(rooms)});
  status.textContent=pursuit?'Loading Hunt and Destroy':coop||bounty?'Loading contract briefing':'Loading '+(room?.crew.sector===1 || practice==='arcadia'?'Caldera':'Meridian');
  try {
    const response=await fetch(new URL('./build.json',import.meta.url),{cache:'no-cache'});
    if(!response.ok)throw Error('Missing game package');
    const sizes=await response.json();
    const pack='flight.pck?v=12-'+sizes['flight.pck'];
    const engine=new Engine({
      executable:'flight',
      canvas,canvasResizePolicy:online?2:0,focusCanvas:true,ensureCrossOriginIsolationHeaders:false,
      fileSizes:{...sizes,[pack]:sizes['flight.pck']},args:['--main-pack','flight.pck',...scenario],gdextensionLibs:[],
      onExit:()=>{if(!leaving)fail('The flight engine closed. Return to the hub to play again.')},
      onProgress:(loaded,total)=>{
        if(stopped||started||!total)return;
        const value=Math.max(0,Math.min(100,Math.floor(100*loaded/total)));
        bar.value=value;
        $('percent').textContent=value+'%';
        if(value===100)status.textContent='Opening flight deck';
      }
    });
    await Promise.all([engine.init('flight'),engine.preloadFile(pack,'flight.pck')]);
    await engine.start();
  } catch {
    fail('Loading failed. Check your connection, close other 3D games and reload False Wake.');
  }
}
