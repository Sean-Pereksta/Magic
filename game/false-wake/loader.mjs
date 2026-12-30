// Keep solo play independent of sign-in, Firestore and ICE infrastructure.
export async function boot(connect) {
  const $=id=>document.getElementById(id);
  const canvas=$('canvas'), gate=$('gate'), bar=$('bar'), status=$('progressText');
  const rooms=$('rooms').href, home=$('home').href;
  const params=new URLSearchParams(location.search);
  const online=params.has('gameId');
  const roomId=params.get('gameId');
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
  status.textContent='Loading Meridian';
  try {
    const response=await fetch(new URL('./build.json',import.meta.url),{cache:'no-cache'});
    if(!response.ok)throw Error('Missing game package');
    const sizes=await response.json();
    const engine=new Engine({
      executable:'flight',
      canvas,canvasResizePolicy:2,focusCanvas:true,ensureCrossOriginIsolationHeaders:false,
      fileSizes:sizes,args:[],gdextensionLibs:[],
      onExit:()=>{if(!leaving)fail('The flight engine closed. Return to the hub to play again.')}
    });
    await engine.startGame({
      onProgress:(loaded,total)=>{
        if(stopped||started||!total)return;
        const value=Math.max(0,Math.min(100,Math.floor(100*loaded/total)));
        bar.value=value;
        $('percent').textContent=value+'%';
        if(value===100)status.textContent='Opening flight deck';
      }
    });
  } catch {
    fail('Loading failed. Check your connection, close other 3D games and reload False Wake.');
  }
}
