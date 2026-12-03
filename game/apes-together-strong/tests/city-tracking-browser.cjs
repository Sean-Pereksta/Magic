const {chromium}=require('playwright'),assert=require('node:assert/strict');
(async()=>{const b=await chromium.launch({executablePath:process.env.CHROMIUM_PATH});try{
const p=await b.newPage({viewport:{width:1280,height:850}});p.setDefaultTimeout(8000);const errors=[];p.on('pageerror',e=>errors.push(e.message));
await p.goto(require('url').pathToFileURL(require('path').resolve(__dirname,'../../apes-together-strong.html')).href);await p.click('#newRun');await p.waitForFunction(()=>ATS.screen==='play');
await p.locator('#fieldTools button').first().click();await p.getByText('Human cities',{exact:true}).click();
await p.getByText('Track nearest city',{exact:true}).click();
const marker=p.locator('[title="Stop tracking this city"]');await marker.waitFor();console.log(await marker.innerText());
await p.locator('#fieldTools button').first().click();await marker.click();assert(await marker.isHidden());assert.deepEqual(errors,[]);
}finally{await b.close()}})();
