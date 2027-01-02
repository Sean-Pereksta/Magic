import {boardFor, difficulties, better, format, checkpoint, expectedLaunch} from './standings.mjs?v=82';

const $=id=>document.getElementById(id);
const url=new URL(location.href), params=url.searchParams;
const playBase='https://sean-pereksta.github.io/The-Institute-Play/';
const origin=new URL(playBase).origin;
const viewer=params.has('scores');
const online=params.has('online') || new URLSearchParams(url.hash.slice(1)).has('code');
const expected=expectedLaunch();
const dialog=$('standings');
const preAuth=new Map();
let frame, profiles, failed=false, request=0, current=boardFor(params.get('board')) || boardFor(online?'coop1':'solo1');
let lastBoard, lastSignal;
function send(data){frame?.contentWindow?.postMessage(data,origin);}
function summary(){
  const {name,best,state,pending}=profiles?.describe(current)||{state:failed?'offline':'waiting'};
  const text={
    waiting:'Checking your Cat’N Mice profile…',
    ready:'Best run for this difficulty',
    saving:pending?'Saving your run…':'Best run for this difficulty',
    saved:'Best run for this difficulty',
    guest:'Sign in at the Cat’N Mice lobby before starting to save a run.',
    changed:'Profile changed. Reopen the game from your lobby to save.',
    offline:'Profile service unavailable. You can still play.',
    retry:'Save pending. Reconnecting…'
  };
  $('handle').textContent=name||({waiting:'Last Stand',changed:'Saving stopped',offline:'Offline'}[state]||'Guest');
  $('note').textContent=text[state]||'';
  $('best').textContent=name?(best?format(best):'No runs yet'):'';
  // No account ID, handle, token or profile data crosses the frame boundary.
  const status=profiles?.describe(lastBoard||current);
  const signal=status?.state||state;
  if (signal!==lastSignal) {
    send({type:'institute-status',state:signal});
    lastSignal=signal;
  }
}
async function refresh() {
  const id=++request;
  const b=current;
  $('level').value=String(b.skill);
  $('solo').setAttribute('aria-pressed',String(b.seats===1));
  $('coop').setAttribute('aria-pressed',String(b.seats===2));
  $('rows').replaceChildren();
  $('message').textContent=failed?'Score service unavailable. Try again later.':'Loading standings…';
  summary();
  if (!profiles) return;
  try {
    const rows=await profiles.board(b);
    if (id!==request || !dialog.open) return;
    if (!rows) {
      $('message').textContent='Can’t connect to the leaderboard. Try ↻ or sign in at the game lobby.';
      return;
    }
    $('message').textContent=rows.length?'':'No records yet. Hold the hall to claim the first place.';
    const me=profiles.describe(b).name;
    for (const item of rows) {
      const row=$('rows').insertRow();
      if (item.place<=3) row.classList.add('podium');
      if (item.name===me) row.classList.add('mine');
      for (const cell of [item.place,item.name,item.waves.toLocaleString(),item.defeated.toLocaleString()]) {
        row.insertCell().textContent=String(cell);
      }
    }
  } catch {
    if (id===request) $('message').textContent='Couldn’t load this leaderboard. Use ↻ to try again.';
  }
}
function open() {
  if (!dialog.open) dialog.showModal();
  void refresh();
}
for (const [i,name] of difficulties.entries()) $('level').add(new Option(name,String(i)));
function choose(team) {current=boardFor(team+$('level').value);void refresh();}
$('solo').onclick=()=>choose('solo');
$('coop').onclick=()=>choose('coop');
$('level').onchange=()=>choose(current.seats===1?'solo':'coop');
$('refresh').onclick=refresh;
$('close').onclick=()=>dialog.close();
dialog.addEventListener('close',()=>{
  request++;
  if (viewer) {location.assign('/lobby/lobby.html#rankings');return;}
  frame.focus();
  send({type:'institute-resume'});
});
function connect(){
  import('./profiles.mjs?v=82').then(({connect})=>{
    profiles=connect(expected,(update=false)=>{
      summary();
      if (dialog.open && update) void refresh();
    });
    for(const m of preAuth.values()) profiles.record(m);
    preAuth.clear();
    if (dialog.open) void refresh();
  }).catch(()=>{
    failed=true; summary();
    if (dialog.open) void refresh();
  });
}
if (viewer) {
  $('start').hidden=true;
  open();
} else {
  const target=new URL(online?'lobbies/':'./',playBase);
  // Only game options, never the account ticket, may travel to the public host.
  for (const key of ['play','duel','stand','conqueror','meter']) if (params.has(key)) target.searchParams.set(key,'1');
  target.searchParams.set('hub','1');
  if (online) target.hash=url.hash;
  frame=document.createElement('iframe');
  frame.title='The Institute';
  frame.allow='autoplay; fullscreen; gamepad; clipboard-write';
  frame.allowFullscreen=true;
  frame.referrerPolicy='origin';
  frame.onload=()=>{$('start').hidden=true;lastSignal=null;summary();if(!dialog.open) frame.focus();};
  addEventListener('message',event=>{
    if (event.origin!==origin || event.source!==frame.contentWindow) return;
    const data=event.data;
    if (!data || typeof data!=='object') return;
    if (data.type==='institute-scores') {
      current=boardFor(data.board)||lastBoard||current;
      open();
      return;
    }
    if (data.type!=='institute-score') return;
    const e=checkpoint(data);
    if (!e) return;
    lastBoard=e.b;
    if (!dialog.open) current=e.b;
    if (!e.defeated) return;
    const {waves,defeated,ended,b}=e;
    const value={waves,defeated,ended,seats:b.seats,skill:b.skill};
    if (profiles) profiles.record(value);
    else if (better(value,preAuth.get(b.id))) preAuth.set(b.id,value);
  });
  frame.src=target.href;
  document.body.append(frame);
}
connect();
