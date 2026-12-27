const fs=require('node:fs');
const path=require('node:path');
const http=require('node:http');
const assert=require('node:assert/strict');
const {chromium}=require(process.env.BRAMBLEBOUND_PLAYWRIGHT||'playwright');
const root=path.resolve(__dirname,'../../..'),KEY='bramblebound.profile.v1',shots=process.env.BRAMBLEBOUND_SCREENSHOTS;
const server=http.createServer((req,res)=>{
  try{
    let file=path.resolve(root,'.'+decodeURIComponent(new URL(req.url,'http://localhost').pathname));
    if(!file.startsWith(root+path.sep)||file.includes(path.sep+'.git'))throw Error('Outside fixture');
    if(fs.statSync(file).isDirectory())file=path.join(file,'index.html');
    res.setHeader('Content-Type',({'.html':'text/html','.js':'text/javascript','.css':'text/css','.svg':'image/svg+xml','.webp':'image/webp'})[path.extname(file)]||'application/octet-stream');
    fs.createReadStream(file).on('error',()=>res.end()).pipe(res);
  }catch{res.writeHead(404).end();}
});
async function main(){
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  const origin='http://127.0.0.1:'+server.address().port,options={headless:true};
  if(process.env.BRAMBLEBOUND_BROWSER)options.executablePath=process.env.BRAMBLEBOUND_BROWSER;
  const edge='C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe';
  if(!options.executablePath&&process.platform==='win32'&&fs.existsSync(edge))options.executablePath=edge;
  const browser=await chromium.launch(options),results=[];
  const capture=async(page,name)=>{if(shots){fs.mkdirSync(shots,{recursive:true});await page.screenshot({path:path.join(shots,name+'.png'),fullPage:true});}};
  try{
    for(const width of [1366,360]){
      const context=await browser.newContext({viewport:{width,height:width===360?800:768},hasTouch:width===360,reducedMotion:'reduce'}),page=await context.newPage(),errors=[],missing=[];
      context.setDefaultTimeout(12000);
      page.on('pageerror',e=>errors.push(e.message));page.on('response',r=>{if(r.status()>=400)missing.push(r.status()+' '+r.url());});
      await context.addInitScript(({KEY})=>{const pending=sessionStorage.getItem('bramblebound.test.pending');if(pending){localStorage.setItem(KEY,pending);sessionStorage.removeItem('bramblebound.test.pending');}},{KEY});
      await page.goto(origin+'/game/bramblebound/');await page.locator('#title-kit').waitFor();
      const fixture=await page.evaluate(()=>{
        const E=GameEngine,C=Catalog,p=E.freshProfile();E.start(p);const r=p.run;
        const relic=(id,slot,uid)=>({id,slot,uid,level:1,cd:0});
        r.active=['torch','shard','thorn','shell'].map((id,i)=>relic(id,i,i+1));
        const filler=Object.values(C.items).find(d=>!d.recipe&&d.element!=='storm'&&!E.previewPair(relic('coil',0,100),relic(d.id,2,102)).ok);
        r.pack=Array.from({length:400},(_,i)=>relic(i===0||i===399?'coil':i===1?'bell':filler.id,i,100+i));
        r.nextUid=500;p.seenItems=[...new Set([...p.seenItems,...r.active.concat(r.pack).map(it=>it.id)])];
        return {game:'bramblebound',format:1,profile:E.validate(JSON.parse(JSON.stringify(p))),settings:{audio:false,motion:false}};
      });
      const install=async save=>{
        await page.evaluate(save=>sessionStorage.setItem('bramblebound.test.pending',JSON.stringify(save)),save);
        await page.reload();await page.locator('#title-kit').click();
      };
      await install(fixture);
      const slot=uid=>'.gear-slot[data-uid="'+uid+'"]';
      const press=selector=>page.locator(selector)[width===360?'tap':'click']();
      const stored=()=>page.evaluate(key=>GameEngine.validate(JSON.parse(localStorage.getItem(key)).profile).run,KEY);
      const snapshot=await stored();
      await page.selectOption('#pack-element','storm');await page.selectOption('#pack-effect','shock');
      assert.equal(await page.locator('#pack [data-uid]').count(),2);
      await press(slot(100));await press('[data-selection="partners"]');
      assert.equal(await page.locator(slot(499)).count(),1);
      await press(slot(499));assert.match(await page.innerText('#dialog-body'),/Uses Copper Coil/);
      await press('#close-btn');await press('[data-selection="partners"]');
      assert.equal(await page.inputValue('#pack-element'),'storm');
      assert.equal(await page.inputValue('#pack-effect'),'shock');
      await press(slot(4));await page.waitForSelector('[data-commit-exchange]');
      const summary=await page.innerText('.exchange-sets');
      assert.match(summary,/Bramble Circuit/);assert.match(summary,/Off → II/);assert.match(summary,/Keep II/);
      assert.match(await page.innerText('.exchange-stats'),/Faster · 2.45s/);
      assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth||document.querySelector('dialog').scrollWidth>document.querySelector('dialog').clientWidth),false);
      await capture(page,'exchange-'+width);
      await page.keyboard.press('Escape');await page.locator('#modal').waitFor({state:'hidden'});
      assert.deepEqual(await stored(),snapshot);
      await press(slot(4));await press('[data-commit-exchange]');
      assert.equal(await page.inputValue('#pack-element'),'storm');
      assert.equal(await page.locator('#pack [data-uid]').count(),1);
      const saved=await stored();
      assert.equal(saved.pack.length,400);assert.equal(saved.pack.find(i=>i.uid===4).slot,0);
      assert.equal(saved.active.find(i=>i.slot===3).uid,100);
      await page.reload();await press('#title-kit');
      assert.deepEqual(await stored(),saved);
      await press(slot(100));await press(slot(101));
      assert.match(await page.innerText('.exchange-sets'),/II → III/);
      assert.match(await page.innerText('.exchange-sets'),/II → Off/);
      await press('#close-btn');await press('[data-selection="clear"]');
      await page.selectOption('#pack-effect','shock');await press(slot(499));await press(slot(100));
      assert.ok(await page.isVisible('[data-preview-fusion]'));await press('#close-btn');
      await press(slot(1));await press('[data-commit-exchange]');
      assert.ok(await page.isVisible('.pack-miss'));await press('#clear-filters');
      assert.equal(await page.inputValue('#pack-effect'),'all');
      fixture.profile.run.active.pop();
      await install(fixture);await press(slot(100));await press('[data-equip-here="3"]');
      await press('[data-commit-exchange]');assert.equal((await stored()).active.find(i=>i.slot===3).uid,100);
      assert.deepEqual(errors,[]);assert.deepEqual(missing,[]);
      results.push(width+'px: 400 slots, filters, distant partner, both selection orders, cancel, set tiers, swap/reload and empty-slot equip');
      await context.close();
    }
    console.log(results.join('\n'));
  }finally{await browser.close();}
}
main().catch(error=>{console.error(error);process.exitCode=1;}).finally(()=>server.close());
