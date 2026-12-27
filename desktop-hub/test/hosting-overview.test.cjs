'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const source=fs.readFileSync(require.resolve('../ui/hub.js'),'utf8');
const {snapshot}=require('../desktop/official.cjs');
function harness() {
  let finish;
  const timers=new Map(),storage=new Map(),slot={innerHTML:'',querySelector:()=>null};
  const c=vm.createContext({
    document:{querySelector:()=>({addEventListener(){}}),querySelectorAll:()=>[],addEventListener(){},getElementById:()=>slot},
    window:{
      addEventListener(){},
      localStorage:{getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v)},
      hub:{invoke:async(action)=>action==='state'?new Promise(()=>{}):new Promise(resolve=>{finish=resolve;})},
    },
    icon:()=>'',setTimeout:callback=>timers.set(1,callback),clearTimeout:()=>timers.clear()
  });
  const api=vm.runInContext(source+`
    state.catalog.games=[{id:'cat',title:'Cat & Mouse'}];
    state.servers=[{id:'cat',running:true,status:'online',visibility:'code',name:'<room>',installed:true}];
    page='Server Manager';
    ({state,hostHistory,roomReport,serverManager,fleetSummary,monitorServers,stopMonitor,invitation});
  `,c);
  return {...api,slot,timers,resolve:v=>finish(v)};
}
const reading=(count,t=5000)=>({
  diagnosticsState:'live',uptimeSeconds:t/1000,
  metrics:{phase:'waiting',playerCount:count,maxPlayers:10,queuedPlayers:0,sampledAt:t,
    players:[{name:'<Sample>',host:true,ready:true,connected:true},{name:'Other',connected:false}]}
});

test('managed sessions show escaped server and player names, readiness and connection state',()=>{
  const ui=harness();
  assert.match(ui.serverManager(),/&lt;room&gt;.*Private code/);
  const html=ui.roomReport('cat',reading(2));
  assert.match(html,/2 \/ 10/);
  assert.match(html,/&lt;Sample&gt;/);
  assert.match(html,/Host · Connected · Ready/);
  assert.match(html,/Reconnecting/);
  assert.doesNotMatch(html,/<Sample>|0 ms/);
  assert.match(ui.invitation(),/Continue as guest/);
});
test('Pixel Shooter explains the manual start and identifies the current lobby leader',()=>{
  const ui=harness();
  const id='pixelshooter';
  ui.state.catalog.games=[{id,title:'Pixel Shooter'}];
  ui.state.servers[0].id=id;
  assert.match(ui.serverManager(),/vote for a map.*Start match.*2–8 players.*next player takes over/);
  const report=reading(2);
  report.metrics.players[0].rttMs=41;
  const html=ui.roomReport(id,report);
  assert.match(html,/Lobby leader · Connected/);
  assert.match(html,/41 ms/);
  assert.doesNotMatch(html,/Host · Connected/);
});
test('fleet totals do not silently count unavailable games as empty',()=>{
  const ui=harness();
  assert.match(ui.fleetSummary(2,4,[reading(2),reading(3)]),/Occupied seats<\/dt><dd>5</);
  assert.match(ui.fleetSummary(2,4,[reading(2),{diagnosticsState:'delayed'}]),/Occupied seats<\/dt><dd>—</);
  assert.match(ui.fleetSummary(0,4),/Occupied seats<\/dt><dd>0</);
});
test('history retains anonymous samples only and excludes stale data after a restart',()=>{
  const ui=harness();
  ui.roomReport('cat',reading(4));
  const graph=ui.roomReport('cat',reading(3,8000));
  assert.match(graph,/Peak 4/);
  assert.doesNotMatch(JSON.stringify(ui.hostHistory.get('cat')),/Sample|Other/);
  assert.doesNotMatch(ui.roomReport('cat',reading(2,1000)),/Peak/);
  assert.doesNotMatch(ui.roomReport('cat',{...reading(3),diagnosticsState:'delayed'}),/Sample|Peak/);
  assert.equal(ui.hostHistory.size,0);
});
test('leaving the manager while IPC is pending drops late responses and does not reschedule polling',async()=>{
  const ui=harness();ui.monitorServers();ui.stopMonitor();ui.resolve(reading(2));
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(ui.timers.size,0);
  assert.equal(ui.slot.innerHTML,'');
});
test('the account snapshot accepts the shared numeric portrait and frame only on the official page',async()=>{
  const data={nexusPortrait:'0',nexusBorder:'5'};
  const wc={
    getURL:()=>'https://www.catnmice.com/lobby/lobby.html#profile',
    executeJavaScript:async code=>vm.runInNewContext(code,{
      localStorage:{getItem:key=>key==='gh.username'?'Sample':'[]'},
      document:{getElementById:()=>({textContent:'Sample'}),querySelector:key=>key==='#profileAvatar'?{dataset:data}:null}
    })
  };
  const result=await snapshot(wc);
  assert.equal(result.portrait,0);
  assert.equal(result.border,5);
  data.nexusPortrait='15';data.nexusBorder='x';
  const invalid=await snapshot(wc);
  assert.equal(invalid.portrait,undefined);
  assert.equal(invalid.border,undefined);
  wc.getURL=()=>'https://example.com/lobby/lobby.html';
  assert.equal(await snapshot(wc),null);
});

