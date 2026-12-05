'use strict';
// Run after node build.cjs, with Playwright and optionally CHROMIUM_PATH.
const assert=require('node:assert/strict'),{chromium}=require('playwright');
const path=require('node:path'),{pathToFileURL}=require('node:url');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});
 try{
  const page=await browser.newPage({viewport:{width:1280,height:800}}),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href);
  await page.click('#newRun');await page.waitForFunction(()=>ATS.screen==='play');await page.keyboard.press('Escape');
  await page.evaluate(()=>{
   const g=ATS.game,w=g.world;
   g.apes=[];g.humans=[];g.vehicles=[];g.helis=[];w.objects.clear();w._spatial.clear();w.sites.clear();
   w.ensure=()=>{};w.getSites=()=>[];w.terrain=()=>({biome:'forest',water:false,road:false});
   w.settlementPlot=()=>({valid:true,trees:[],rocks:[],blocked:[]});w.waterBlocked=()=>false;
   g.spawnSites=()=>{};g.nextCoronation=()=>null;g.nextDirectorAt=g.nextConvoyAt=g.heliTimer=1e9;
   g.king.x=g.king.y=0;g.commandCD=0;
   for(let i=0;i<10;i++)g.makeApe(i*4,20,'follow');
   g.syncIndexes();g.command('settle');
   const s=g.settlements[0];s.wood=0;s.food=500;s.attack=false;g.king.x=s.x;g.king.y=s.y;
  });

  await page.evaluate(()=>{const g=ATS.game;g.king.x=650;for(const a of g.apes)a.veteran=true;g.syncIndexes();g.refreshSettlements()});
  await page.click('#resumeRun');await page.keyboard.press('m');
  const list=page.locator('#settlementList');
  await list.getByRole('button',{name:'Council',exact:true}).click();
  await list.getByText('Quick appointment',{exact:true}).click();
  await list.getByLabel(/^Governor /).selectOption({index:1},{timeout:5000});
  await list.getByRole('button',{name:'Defense',exact:true}).click();
  await list.getByLabel('Wall construction').selectOption('ring');
  await list.getByLabel('Automatic upgrade target').selectOption('3');
  await list.getByRole('button',{name:'Save governor orders'}).click();
  assert(await page.evaluate(()=>{const s=ATS.game.settlements[0];return !!s.governorId&&s.wallPolicy.mode==='ring'&&s.wallPolicy.tier===3&&!!s.perimeter}));
  assert.deepEqual(errors,[]);console.log('PASS remote governor assignment, policy and survey');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
