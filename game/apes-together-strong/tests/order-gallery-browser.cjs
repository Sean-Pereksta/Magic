'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');
const {pathToFileURL} = require('node:url');
const {chromium} = require('playwright');
const url = pathToFileURL(path.resolve(__dirname, '../../apes-together-strong.html')).href;
const output = process.env.QA_ARTIFACT_DIR;
if (output) fs.mkdirSync(output, {recursive:true});

async function openWorkshop(page) {
  await page.goto(url);
  await page.click('#newRun');
  await page.waitForFunction(() => ATS.screen === 'play');
  await page.evaluate(() => {
    const g = ATS.game;
    // Freeze the staged economy. All orders below still use real controls and game logic.
    g.update = () => {};
    const s = {id:'grove', name:'Emerald Grove', x:g.king.x, y:g.king.y-70, level:7,
      radius:250, population:46, food:380, age:200, birthTimer:0, starveTimer:0,
      lastRaid:0, nextWarn:0, known:false, attack:false, scouts:0, children:0};
    g.settlements.push(s);
    for (let i=0; i<46; i++) {
      const t=i*2.4, r=65+3.4*i;
      const a=g.makeApe(s.x+r*Math.cos(t),s.y+r*Math.sin(t),'settled',s.id);
      a.activity=['social','rest','gathering','patrolling','guarding'][i%5];
    }
    g.syncIndexes();
    g.refreshSettlements();
    g.colonies.init(s);
    g.kingdom.ensure(s);
    Object.assign(s,{cityTech:1,wood:420,developmentTier:3,monument:null,specialization:'orchard'});
    for(let i=0;i<6;i++)g.colonies.addHut(s);
  });
  await page.keyboard.press('m');
  await page.getByRole('button',{name:'Orders',exact:true}).first().click();
  await page.getByRole('button',{name:'Weapons & armor',exact:true}).first().click();
  await page.locator('#equipmentCouncil').waitFor();
}
async function capture(page, name) {
  await page.evaluate(async () => {
    await document.fonts.ready;
    await Promise.all([...document.querySelectorAll('#equipmentCouncil img')].map(img=>img.decode()));
    const d=document.querySelector('#build .dialog'),p=document.querySelector('#equipmentCouncil');
    d.scrollTop+=p.getBoundingClientRect().top-d.getBoundingClientRect().top-76;
  });
  await page.waitForTimeout(250);
  if(output) await page.screenshot({path:path.join(output,'orders-'+name+'.png'),animations:'disabled',clip:await page.locator('#build .dialog').boundingBox()});
}

async function check(browser, mobile) {
  const page = await browser.newPage({viewport:mobile?{width:390,height:844}:{width:1440,height:1200},hasTouch:mobile,isMobile:mobile});
  const errors=[];
  page.on('pageerror',err=>errors.push(err.message));
  page.setDefaultTimeout(9000);
  await openWorkshop(page);
  const panel=page.locator('#equipmentCouncil');
  const cards=panel.locator('[data-armor-id]:visible');
  const tab=async name=>{
    const target=panel.getByRole('button',{name:new RegExp(name,'i')}).first();
    if(mobile)await target.tap();else await target.click();
  };
  for(const [name,first] of [['Weapons','club'],['Armor','basicArmor'],['Shields','buckler'],['Utility','camo']]){
    await tab(name);
    await panel.locator('[data-armor-id="'+first+'"]').waitFor();
    const n=await cards.count();
    assert(n>0,name);
    if(!mobile||name==='Weapons')await capture(page,mobile?'mobile':name.toLowerCase());
    if(output&&mobile&&name==='Weapons'){
      await panel.locator('.equipment-tabs').evaluate(t=>{
        const d=document.querySelector('#build .dialog');
        d.scrollTop+=t.getBoundingClientRect().top-d.getBoundingClientRect().top-80;
      });
      await page.screenshot({path:path.join(output,'orders-mobile-items.png'),animations:'disabled',clip:await page.locator('#build .dialog').boundingBox()});
    }
    const missing=await cards.evaluateAll(nodes=>nodes.filter(card=>{
      const art=card.querySelector('.og-art img,.og-art canvas');
      if(!art)return true;
      if(art.tagName==='IMG')return !art.complete||art.naturalWidth<1;
      return !art.getContext('2d').getImageData(0,0,art.width,art.height).data.some(n=>n);
    }).map(card=>card.dataset.armorId));
    assert.deepEqual(missing,[],name+' missing artwork');
    const overflow=await page.evaluate(()=>['#build .dialog','#equipmentCouncil'].map(sel=>{
      const node=document.querySelector(sel);return node.scrollWidth-node.clientWidth;
    }));
    assert(overflow.every(x=>x<=1),'Overflow in '+name+' '+overflow);
    console.log(mobile?'phone':'desktop',name,n,'cards');
  }
  await tab('Weapons');
  const filter=panel.getByRole('checkbox').first(),total=await cards.count();
  await filter.check();
  const filtered=await cards.count();
  assert(filtered>0&&filtered<total,'Ready filter must hide unavailable equipment');
  await filter.uncheck();
  assert.equal(await cards.count(),total);
  const club=panel.locator('[data-armor-id="club"]');
  const order=club.locator('.og-order');
  await panel.getByLabel('Quantity',{exact:true}).selectOption('5');
  const before=await page.evaluate(()=>{const s=ATS.game.settlements[0];return [s.wood,s.food]});
  if(mobile)await order.tap();else await order.click();
  const after=await page.evaluate(()=>{const g=ATS.game,s=g.settlements[0],b=g.equipment.batches[0];return [b?.item,b?.ids.length,s.wood,s.food]});
  assert.deepEqual(after,['club',5,before[0]-25,before[1]-15]);
  assert.deepEqual(errors,[]);
  await page.close();
}
(async()=>{
  const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
  try{await check(browser,false);await check(browser,true)}finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
