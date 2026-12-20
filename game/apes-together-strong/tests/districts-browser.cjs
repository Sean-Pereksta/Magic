/* Exercise the shipped game, including the touch path and the real depth pass. */
'use strict';
const {chromium}=require('playwright');
const assert=require('node:assert/strict');
const {pathToFileURL}=require('node:url');
const path=require('node:path');
async function test(browser,mobile){
 const page=await browser.newPage({viewport:mobile?{width:375,height:812}:{width:1360,height:800},isMobile:mobile,hasTouch:mobile});
 page.setDefaultTimeout(10000);page.setDefaultNavigationTimeout(90000);
 const errors=[];page.on('pageerror',e=>errors.push(e.stack||e.message));
 const press=target=>mobile?target.tap():target.click();
 const click=id=>press(page.locator(id));
 const action=(root,name)=>press(root.getByRole('button',{name,exact:true}));
 try{
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href);
  await page.waitForFunction(()=>ATSVisualAssets.status==='ready',null,{timeout:90000});
  await click('#newRun');await page.waitForFunction(()=>ATS.screen==='play');
  await page.evaluate(()=>{
   const g=ATS.game,w=g.world;
   g.update=()=>{};g.apes=[];g.humans=[];g.vehicles=[];g.helis=[];g.settlements=[];g.effects=[];
   w.objects.clear();w._spatial.clear();w.sites.clear();w.ensure=w.stream=()=>{};
   w.terrain=()=>({biome:'forest',water:false});w.waterBlocked=()=>false;w.getSites=()=>[];
   w.settlementPlot=()=>({valid:true,trees:[],rocks:[],blocked:[]});
   g.king.x=g.king.y=0;g.time=120;g.progression.tier=2;g.progression.acknowledged=2;
   const s={id:'east',name:'Pear Hill',x:0,y:0,population:160,level:4,food:6000,wood:6500,livingFounding:true};
   g.settlements.push(s);
   for(let i=0;i<160;i++)g.makeApe(i,6,'settled',s.id);
   g.syncIndexes();g.refreshSettlements();g.colonies.init(s);
  });
  if(mobile)await click('#mobileSettlementButton');else await page.keyboard.press('b');
  const local=page.locator('#buildResources');
  await action(local,'Districts');
  await local.getByLabel('District type',{exact:true}).selectOption('market');
  const map=local.locator('canvas'),rect=await map.boundingBox();
  const position={x:rect.width*.81,y:rect.height*.5};
  if(mobile)await map.tap({position});else await map.click({position});
  assert.equal(await local.getByLabel('Prefer a side').inputValue(),'2');
  await action(local,'Found district');
  assert.equal(await page.evaluate(()=>ATS.game.settlements[0].projects.length),2);
  await click('#closeBuild');await page.waitForFunction(()=>ATS.screen==='play');
  await click('#rvCrown');await click('#rvOrders');await click('#rvNav [data-tab="build"]');
  const panel=page.locator('#rvPanel');
  await panel.getByLabel('Tower priority').selectOption('armor');
  await panel.getByLabel('District',{exact:true}).selectOption('');
  await panel.getByLabel('District type').selectOption('bastion');
  await action(panel,'Found district');
  const details=await page.evaluate(()=>{
   const g=ATS.game,s=g.settlements[0],c=g.colonies;
   const finish=()=>{
    for(let i=0;i<30&&s.projects.some(p=>p.awaitingPlot);i++)c.locateCommissions(s);
    for(const p of s.projects)c.complete(s,p);
    s.projects=[];c.invalidate(s);
   };
   finish();
   for(const [kind,plan] of Object.entries(ATSDistricts.plans)){
    let id=s.districts.find(d=>d.kind===kind)?.id;
    for(let n=id?1:0;n<3;n++){
     const r=ATSDistricts.act(g,s,{type:'build',kind,sector:plan.sector,id});
     if(!r.ok)throw Error(r.reason);
     id=r.id;finish();
    }
   }
   const restored=ATSGame.fromJSON(JSON.parse(JSON.stringify(g.serialize()))),v=restored.settlements[0];
   return [v.districts[0].sector,v.towerPriority,ATSDistricts.summary(restored,v).active];
  });
  assert.deepEqual(details,[2,'armor',7]);
  await click('#rvNav [data-tab="build"]');
  await action(panel,'Guard this district');
  assert.ok(await page.evaluate(()=>ATS.game.settlements[0].guardDistrict));
  assert.ok(await panel.evaluate(el=>el.scrollWidth<=el.clientWidth+1));
  await click('#rvLeave');await page.waitForFunction(()=>ATS.screen==='play');
  await page.evaluate(()=>ATS.renderer.draw(ATS.game,0));
  assert.deepEqual(errors,[]);
  console.log((mobile?'Touch':'Desktop')+' district orders, site selection, tower priorities, reserves, saves and field rendering passed.');
 }finally{
  if(errors.length)console.error(errors);
  await page.close();
 }
}
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});
 try{for(const mobile of [false,true])await test(browser,mobile)}
 finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
