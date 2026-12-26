// Functional UI checks only; no screenshots or generated HTML previews.
import assert from 'node:assert/strict';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';
import { createGame } from './fixtures/legacy-game.mjs';
import { emptyUnits } from '../economy.mjs';
import { refreshKnowledge } from '../fog.mjs';
const require=createRequire(import.meta.url),{chromium}=require('playwright');
const root=path.resolve(fileURLToPath(new URL('../../../',import.meta.url)));
const server=http.createServer(async(req,res)=>{
  try{const file=path.resolve(root,'.'+new URL(req.url,'http://localhost').pathname);if(!file.startsWith(root+path.sep))throw Error('path');const body=await readFile(file);res.writeHead(200,{'Content-Type':{'.html':'text/html','.mjs':'text/javascript','.js':'text/javascript','.css':'text/css','.svg':'image/svg+xml'}[path.extname(file)]||'application/octet-stream'});res.end(body);}catch{res.writeHead(404);res.end();}
});
await new Promise(r=>server.listen(0,'127.0.0.1',r));const base=`http://127.0.0.1:${server.address().port}`;

const blue='#2189f3',brown='#995021',red='#ed3937';
async function campaign(browser,viewport,s){
  const context=await browser.newContext({viewport,hasTouch:viewport.width<700,reducedMotion:'reduce'});
  await context.addInitScript(s=>{
    localStorage.setItem('catnmice.iron-throne.v1',JSON.stringify(s));
    window.__dots={};window.__times=[];
    const c=CanvasRenderingContext2D.prototype,stroke=c.stroke,fill=c.fillText;
    c.stroke=function(...args){
      const [dash,gap]=this.getLineDash();
      if(this.canvas.id==='map'&&dash===0&&gap>0&&this.lineCap==='round')window.__dots[this.strokeStyle]={gap,offset:this.lineDashOffset};
      return stroke.apply(this,args);
    };
    c.fillText=function(text,...args){
      if(this.canvas.id==='map'&&/^(This turn|\d+ turns?)$/.test(text))window.__times=[text];
      return fill.call(this,text,...args);
    };
  },s);
  await context.route('https://pub-*.r2.dev/**',route=>route.fulfill({status:404,body:''}));
  await context.route('**/game/iron-throne/config.json',route=>route.fulfill({json:{}}));
  const page=await context.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(`${base}/game/iron-throne/index.html`);
  // Observe the actual camera after responsive layout, pitch and zoom. All orders
  // still go through user controls and pointer hit testing.
  await page.evaluate(async()=>{
    const {WorldMap,hexPixel}=await import('./map.mjs');
    const render=WorldMap.prototype.render;
    WorldMap.prototype.render=function(){
      if(this.canvas.id==='map')window.__at=id=>{
        const p=hexPixel(this.getState().tiles[id]),box=this.canvas.getBoundingClientRect();
        return {x:box.left+this.width/2+(p.x-this.x)*this.zoom,y:box.top+this.height/2+(p.y-this.y)*this.zoom*this.pitch};
      };
      return render.call(this);
    };
  });
  await page.locator('#resume').click();
  page.setDefaultTimeout(15000);
  await page.locator('#welcome').waitFor({state:'hidden'});
  const saved=()=>page.evaluate(()=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')));
  const click=selector=>page.locator(selector).click();
  const army=s.armies[0].id;
  const realm=async selector=>{await click('#dock [data-value="realm"]');await click(selector);};
  const goArmy=()=>realm(`#panel [data-goto][data-army="${army}"]`);
  const goPort=()=>realm('#panel [data-goto="6,6"]:not([data-army])');
  // Keep the two-hex ranged target visible on narrow screens.
  await page.locator('#map').press('-');
  await page.locator('#map').press('-');
  const target=async id=>{
    await page.evaluate(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve))));
    const {x,y}=await page.evaluate(id=>window.__at(id),id);
    const top=await page.evaluate(({x,y})=>document.elementFromPoint(x,y)?.id,{x,y});
    assert.equal(top,'map',`Target ${id} at ${x},${y} covered by ${top}`);
    await page.evaluate(()=>{window.__dots={};window.__times=[];});
    await page.mouse.click(x,y);
  };
  const route=async color=>{
    await page.waitForFunction(color=>window.__dots[color]&&window.__times.length,color);
    if(color===brown){
      const dots=await page.evaluate(()=>window.__dots);
      assert.equal(dots[blue].gap,dots[brown].gap);
      assert.equal(dots[blue].offset-dots[brown].offset,dots[blue].gap/2);
    }
  };
  const advance=async turn=>{
    await click('#end-turn');
    await page.waitForFunction(turn=>JSON.parse(localStorage.getItem('catnmice.iron-throne.v1')).turn===turn,turn,{timeout:30000});
    await page.locator('#end-turn:enabled').waitFor();
  };
  const finish=async()=>{assert.deepEqual(errors,[]);await context.close();};
  return {page,saved,click,goArmy,goPort,target,route,advance,finish};
}
let browser;
try{
  browser=await chromium.launch({headless:true,executablePath:process.env.IRON_THRONE_CHROMIUM||undefined,args:['--no-sandbox','--disable-dev-shm-usage','--use-gl=angle','--use-angle=swiftshader','--enable-unsafe-swiftshader']});
  for(const viewport of [{width:1280,height:850},{width:390,height:844}]){
    // One hex of separation makes the boarding path visible before loading.
    const s=createGame(),port=s.tiles['6,6'];port.building='shipyard';port.levels={shipyard:1};s.armies[0].tile='7,6';s.tiles['7,6'].terrain=s.tiles['8,6'].terrain='plains';
    for(const id of ['1,6','2,6','3,6','4,6','5,6','6,6'])s.tiles[id].river=true;
    s.armies[0].units={...emptyUnits(),levy:70};s.kingdoms[0].resources.wood=500;
    const f={id:`fleet-${s.nextId++}`,owner:'ashen',tile:port.id,node:`river:${port.id}`,ships:[{id:`ship-${s.nextId++}`,type:'transport',hp:70,crew:6,cargo:[]}],cargo:[],morale:1,path:[],target:null,order:'hold',landing:null,movementTurn:1,movementSpent:0,resolvedTurn:0};s.fleets.push(f);refreshKnowledge(s);

    const {page,saved,click,goArmy,goPort,target,route,advance,finish}=await campaign(browser,viewport,s);
    const march=()=>click(`[data-order="${s.armies[0].id}"]`);
    const hold=()=>click(`[data-hold="${s.armies[0].id}"]`);
    await goArmy();await march();await target('8,6');
    // A tentative land march uses gold. Its arrival time lives beside
    // the confirm button. Committed sailing routes retain their blue dots.
    await page.waitForFunction(()=>window.__dots['#ffc733']&&
      /^This turn|^\d+ turns?/.test(document.querySelector('.march-card dd')?.textContent));
    assert.equal((await saved()).armies[0].path.length,0);
    await click('[data-board="commit"]');
    assert.equal((await saved()).turn,1);assert.equal((await saved()).armies[0].tile,'7,6');
    assert.deepEqual((await saved()).armies[0].path,['8,6']);
    await goArmy();await hold();await goPort();
    const sheet=page.locator('#panel .fleet-actions');
    assert.equal(await sheet.locator('button').count(),6);
    const bounds=await sheet.locator('button').evaluateAll(items=>items.map(b=>({
      width:b.offsetWidth,height:b.offsetHeight,visible:b.scrollWidth<=b.clientWidth+1
    })));
    assert(bounds.every(b=>b.visible&&b.width>=100&&b.height>=40),'All six fleet orders must fit without breaking words.');
    assert.equal(await page.locator('#panel .naval-build .naval-portrait').count(),3);
    const prior=(await saved()).fleets[0];
    await click('[data-naval-action="move"]');
    assert(await page.isVisible('#cancel-target'));
    assert(!await page.isVisible('#sheet-close'));
    await click('#cancel-target');
    assert(!await page.isVisible('#order-hint'));
    assert.deepEqual((await saved()).fleets[0],prior,'Cancelling a target must not issue an order.');
    await goPort();
    assert.equal(await page.locator('[data-naval-action="embark"]').isDisabled(),false);
    assert.match(await page.locator('#panel').textContent(),/70 troops ashore .*25 can board .*45 stay ashore/);
    await goArmy();await march();await target(port.id);
    await page.locator('#boarding-preview[open]').waitFor();
    assert.match(await page.locator('#boarding-preview-counts').textContent(),/70 troops selected .*25 will board .*45 will remain/);
    assert.equal((await saved()).armies[0].embarkOrder,undefined);
    await route(brown);
    await click('#boarding-preview-confirm');
    assert.equal((await saved()).armies[0].embarkOrder.count,25);assert.equal((await saved()).fleets[0].cargo.length,0);
    await goArmy();await hold();await goPort();
    for(let i=0;i<2;i++)await click('[data-naval-action="build"][data-ship="transport"]');
    assert.equal((await saved()).shipQueues.length,2);assert.equal((await saved()).kingdoms[0].population,68);
    await advance(2);await advance(3);
    assert.equal((await saved()).fleets[0].ships.length,3);
    await goPort();assert.match(await page.locator('#panel').textContent(),/0\/75 troops aboard/);
    await goArmy();await march();await target(port.id);
    let next=await saved();assert.equal(next.armies[0].embarkOrder.count,70);assert.equal(next.fleets[0].cargo.length,0);
    await route(brown);await advance(4);
    next=await saved();assert.equal(next.fleets[0].cargo[0].units.levy,70);assert.equal(next.armies.some(a=>a.id===s.armies[0].id),false);
    await goPort();await click('[data-naval-action="move"]');await target('4,6');
    assert.equal((await saved()).fleets[0].order,'move');await route(blue);
    await goPort();await click('[data-naval-action="unload"]');await target('7,6');
    assert.equal((await saved()).fleets[0].order,'unload');await route(blue);
    await advance(5);
    next=await saved();assert.equal(next.fleets[0].node,`river:${port.id}`);assert.equal(next.fleets[0].cargo.length,0);
    assert.equal(next.armies.find(a=>a.id===s.armies[0].id).tile,'7,6');
    assert.equal(await page.locator('#panel').evaluate(el=>el.scrollWidth<=el.clientWidth+1),true);
    await finish();console.log(`PASS partial boarding, 75-seat ferry, marching, sailing and landing ${viewport.width}`);
    // Exercise actual ranged target selection, not only simulation helpers.
    const ranged=createGame(),shore=ranged.tiles['6,6'];ranged.armies[0].tile=shore.id;ranged.armies[0].units={...emptyUnits(),archer:20};
    for(const id of ['4,6','5,6','6,6'])ranged.tiles[id].river=true;
    ranged.wars.push('ashen:wintermere');
    const addFleet=(owner,tile)=>{const f={id:`fleet-${ranged.nextId++}`,owner,tile,node:`river:${tile}`,ships:[{id:`ship-${ranged.nextId++}`,type:'warship',hp:150,crew:10,cargo:[]}],cargo:[],morale:1,path:[],target:null,order:'hold',landing:null,movementTurn:1,movementSpent:0,resolvedTurn:0};ranged.fleets.push(f);return f;};
    const friendly=addFleet('ashen',shore.id),enemy=addFleet('wintermere','4,6');refreshKnowledge(ranged);

    const combat=await campaign(browser,viewport,ranged);
    await combat.goArmy();await combat.click('[data-naval-action="attack"]');await combat.target(enemy.tile);
    await combat.route(red);
    let orders=await combat.saved();assert.equal(orders.fleets.find(f=>f.id===friendly.id).attackTile,enemy.tile);
    await combat.goArmy();assert.equal(await combat.page.locator('[data-ranged-order]').count(),0);
    await combat.target(enemy.tile);await combat.route(red);
    orders=await combat.saved();assert.equal(orders.armies[0].order,'ranged');assert.equal(orders.armies[0].target,enemy.tile);
    await combat.advance(2);
    orders=await combat.saved();assert.ok(orders.militaryEvents.filter(e=>e.attacker==='ashen'&&e.ranged).length>=2);
    await combat.finish();console.log(`PASS warship and contextual land ranged targeting, timed attack orders and end-turn fire ${viewport.width}`);
  }
}finally{await browser?.close();await new Promise(r=>server.close(r));}

