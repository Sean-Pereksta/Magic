// A room link always takes precedence over local launch shortcuts.
export function launchOptions(search) {
  const params = new URLSearchParams(search);
  const online = params.has('gameId');
  const requested = online ? '' : params.get('practice');
  const practice = ['repairs','slingshot','asteroid','arcadia','plasma','signal','coop'].includes(requested) ? requested : '';
  return { online, roomId: params.get('gameId'), practice, scenario: practice ? ['--', '--' + practice] : [] };
}

// Keep solo and local co-op independent of sign-in, Firestore and ICE infrastructure.
export async function boot(connect) {
  const $=id=>document.getElementById(id);
  const canvas=$('canvas'), gate=$('gate'), bar=$('bar'), status=$('progressText');
  const {online,roomId,practice,scenario}=launchOptions(location.search);
  const coop=practice==='coop';
  if(coop){
    $('sectorName').textContent='TWO PILOTS';
    $('flight').textContent='LOCAL CO-OP  /  SPLIT SCREEN';
    $('description').textContent='Inspect the ship together. Find it in traffic before it notices the tail.';
    canvas.setAttribute('aria-label','False Wake local co-op. Use Left and Right to choose a target, Enter to start the hunt or Escape for setup.');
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
    const [a,rt,lb,rb,menu]=sony?['Cross','R2','L1','R1','Options']:nintendo?['B','ZR','L','R','Plus']:['A','RT','LB','RB','Menu'];
    hints.replaceChildren();
    for(const [key,action] of [['LS','Steer'],[rt,'Thrust'],[a,'Boost'],[lb,'Sensors'],[rb,'Fire']]) {
      const b=document.createElement('b'); b.textContent=key;
      hints.append(b,' '+action+'   ');
    }
    canvas.setAttribute('aria-label',coop ? `False Wake local co-op. Use ${lb} and ${rb} to choose a target and press ${a} to start the hunt.` : `False Wake. Press ${a} to launch. Use the left stick to steer and ${menu} for the flight menu.`);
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
    for(const [i,name] of crew.pilots.entries()){
      const item=document.createElement('span');
      if(i+1===crew.id)item.className='mine';
      item.textContent=name+(i===0?' · Host':'');
      $('manifest').append(item);
    }
    $('manifest').hidden=false;
  }
  let info=JSON.stringify(room?.crew||{});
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
  window.addEventListener('pagehide',()=>room?.radio.stop(),{once:true});
  window.addEventListener('pageshow',event=>{if(event.persisted && online)void leave(rooms)});
  status.textContent=coop?'Loading contract briefing':'Loading '+(room?.crew.sector===1 || practice==='arcadia'?'Caldera':'Meridian');
  try {
    const response=await fetch(new URL('./build.json',import.meta.url),{cache:'no-cache'});
    if(!response.ok)throw Error('Missing game package');
    const sizes=await response.json();
    const pack='flight.pck?v=7-'+sizes['flight.pck'];
    const engine=new Engine({
      executable:'flight',
      canvas,canvasResizePolicy:2,focusCanvas:true,ensureCrossOriginIsolationHeaders:false,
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
