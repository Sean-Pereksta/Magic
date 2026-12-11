'use strict';
const assert=require('node:assert/strict');
const path=require('node:path');
const {pathToFileURL}=require('node:url');
const {chromium}=require('playwright');

async function checkGame(browser) {
 const page=await browser.newPage({viewport:{width:900,height:700}}), errors=[];
 page.on('pageerror',err=>errors.push(err.message));
 const url=process.env.ATS_GAME_URL||pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href;
 await page.goto(url,{waitUntil:'domcontentloaded',timeout:120000});
 await page.locator('#newRun').click();
 await page.waitForFunction(()=>window.ATS?.game?.time>.1);
 await page.keyboard.press('Escape');
 await page.evaluate(()=>{
  const g=ATS.game;
  let clearing;
  for(let x=-768;x<=768&&!clearing;x+=96)for(let y=-768;y<=768;y+=96){
   if(!g.world.terrain(x,y).water&&!g.world.getSites(x,y,240).some(site=>!site.cleared&&site.guards>0)){
    clearing=g.findOpen(x,y,12);break;
   }
  }
  if(!clearing)throw Error('No dry village clearing in test seed');
  Object.assign(g.king,clearing);
  for(let i=0;i<18;i++)g.makeApe(clearing.x,clearing.y,'follow');
  g.food=200;g.commandCD=0;
  if(!g.command('settleAll'))throw Error('Could not found the test village');
  const s=g.settlements[0];g.refreshSettlements();g.colonies.init(s);
  const home=(g.settlementMembers.get(s.id)||[]).filter(a=>a.hp>0);
  for(const a of home){a.job='wood';a.x=s.x;a.y=s.y;}
  s.governorId=home[0].id;s.attack=false;
 });
 await page.locator('#resumeRun').click();
 await page.keyboard.press('m');
 const overview=page.locator('#overview');
 await overview.getByRole('button',{name:'Frontier',exact:true}).click();
 await overview.getByRole('button',{name:'Raids & expeditions',exact:true}).click();
 await overview.getByLabel('Objective',{exact:true}).selectOption('recon');
 const size=overview.getByLabel('Party size',{exact:true});await size.fill('2');await size.press('Tab');
 await overview.getByRole('button',{name:'Dispatch party',exact:true}).click();
 assert.equal(await page.evaluate(()=>ATS.game.settlements[0].frontierParties[0]?.members.length),2);
 const recall=overview.getByRole('button',{name:'Recall party',exact:true});await recall.click();
 assert.ok(await page.evaluate(()=>!ATS.game.settlements[0].frontierParties.length||
  ['debrief','return'].includes(ATS.game.settlements[0].frontierParties[0].phase)));
 await overview.getByRole('button',{name:'Village life',exact:true}).click();
 assert.equal(await overview.getByRole('heading',{name:'Discovered human cities'}).count(),1);
 assert.deepEqual(errors,[]);
 await page.close();
 console.log('Normal game path passed: found village → overview → frontier → dispatch and recall two real residents.');
}

async function run(){
 const browser=await chromium.launch({headless:true,channel:process.env.ATS_BROWSER_CHANNEL||undefined,
  executablePath:process.env.CHROMIUM_PATH||undefined});
 try{
  const page=await browser.newPage({viewport:{width:375,height:760}});
  await page.addScriptTag({path:path.join(__dirname,'..','frontier-ui.js')});
  await page.evaluate(()=>{
   const people=[{id:0,label:'Luma',guard:true},{id:15,label:'Pip'},{id:'B3',label:'Cedar'}];
   const g={world:{sites:new Map([
    ['seen',{id:'seen',city:true,name:'Wheelwater Port',known:true,x:2,y:2,districts:[{name:'Ferry sheds'}]}],
    ['hidden',{city:true,name:'Undiscovered city',known:false,x:2000,y:2000}]
   ])}}, s={id:'stilt',name:'Stilt Village',governorId:4,x:0,y:0};
   const state={available:3,guardsHome:4,minReserve:2,reserve:2,candidates:people,
    objectives:[{id:'raid-supplies',label:'Recover supplies'},{id:'recon',label:'Reconnoiter'}],
    targets:[{id:90,label:'Ferry sheds',kinds:['raid-supplies']},{id:91,label:'North observatory',kinds:['recon']}],
    missions:[],history:[]};
   const war={campaign:{city:'Wheelwater Port',banner:'Blue heron',phase:'contest',chapter:1,chapters:3,
    objective:'Crossing',target:'Stilt Village',active:8,progress:.67,seconds:22},defense:{gate:6,reserve:4,shelter:2,aid:0},
    claims:[],policy:'balanced',canReinforce:true,canReclaim:false,canAid:true};
   window.actionLog=[];let reject=false;
   window.ATSFrontierWar={summary:()=>war,policy:(g,s,key)=>{war.policy=key;return {ok:true}},
    reinforce:()=>{actionLog.push('reinforce');return {ok:true}},requestAid:()=>{actionLog.push('aid');return {ok:true}}};
   window.ATSFrontierGovernance={options:()=>state,send:(g,s,order)=>{
    if(reject)return {ok:false,reason:'Party is no longer free.'};
    actionLog.push(order);state.missions=[{id:'party',label:'Pip’s expedition',phase:'outbound',alive:order.count,total:order.count,captain:'Pip'}];return {ok:true};
   },recall:(g,s,id)=>{actionLog.push('recall '+id);state.missions[0].phase='returning';return {ok:true}},
   setReserve:(g,s,n)=>{state.reserve=n;return {ok:true,reason:'Reserve saved.'}}};
   window.ATSFrontierLand={at:()=>({name:'Tidemill Delta',specialty:'resin'}),themes:{}};
   window.ATSFrontierLife={overview:()=>({resting:3,heading:2,activity:'Sharing fruit',secondsLeft:26,alarm:false})};
   window.simulateStale=()=>{reject=true};
   const mount=document.createElement('main');mount.className='vc';document.body.append(mount);
   function refresh(){mount.replaceChildren(ATSFrontierUI.panel(g,s,refresh,()=>{}))}
   refresh();
  });
  const button=n=>page.getByRole('button',{name:n,exact:true});
  const label=n=>page.getByLabel(n,{exact:true});
  assert.equal(await page.locator('progress').getAttribute('aria-label'),'Human control of the objective');
  await label('Defense policy').selectOption('shelter');
  assert.equal(await label('Defense policy').inputValue(),'shelter');
  await button('Send plaza reserve').click();await button('Request regional aid').click();
  assert.deepEqual(await page.evaluate(()=>actionLog),['reinforce','aid']);
  await label('Guards to retain').fill('3');await label('Guards to retain').press('Tab');await button('Set home reserve').click();
  assert.equal(await label('Guards to retain').inputValue(),'3');
  await button('Raids & expeditions').click();
  await label('Objective').selectOption('recon');
  assert.equal(await label('Destination').inputValue(),'91');
  await label('Party selection').selectOption('named');
  assert.ok(await button('Dispatch party').isDisabled());
  await page.getByRole('checkbox',{name:'Luma · Guard'}).check();
  await page.getByRole('checkbox',{name:'Pip'}).check();
  await label('Captain').selectOption('15');
  await page.getByText('Return conditions',{exact:true}).click();
  await label('Maximum time away').selectOption('120');
  await button('Dispatch party').click();
  assert.deepEqual(await page.evaluate(()=>actionLog.at(-1)),{
   kind:'recon',targetId:91,captainId:15,count:2,maxAway:120,readiness:.4,memberIds:[0,15]});
  await button('Recall party').click();assert.ok(await button('Recall party').isDisabled());
  await page.evaluate(()=>simulateStale());await button('Dispatch party').click();
  assert.equal(await page.getByRole('status').textContent(),'Party is no longer free.');
  await button('Village life').click();
  assert.equal(await page.getByText('Sharing fruit',{exact:true}).count(),1);
  assert.equal(await page.getByText(/Wheelwater Port/).count(),1);
  assert.equal(await page.getByText('Undiscovered city').count(),0);
  for(const width of [320,980]) {
   await page.setViewportSize({width,height:760});
   for(const tab of ['Raids & expeditions','Village life','Campaign & defense']){
    await button(tab).click();
    assert.ok(await page.evaluate(()=>document.body.scrollWidth<=window.innerWidth),tab+' fits '+width+'px');
   }
  }
  console.log('Frontier council interactions passed in Chromium at 320, 375 and 980 px.');
  if(process.argv.includes('--game'))await checkGame(browser);
 }finally{await browser.close()}
}
run().catch(e=>{console.error(e);process.exitCode=1});
