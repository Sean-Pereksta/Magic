const {chromium}=require('playwright'),assert=require('node:assert/strict');
(async()=>{
 const b=await chromium.launch({executablePath:process.env.CHROMIUM_PATH,headless:true});
 try{for(const touch of [false,true]){
 const p=await b.newPage({viewport:touch?{width:412,height:850}:{width:1400,height:900},hasTouch:touch,isMobile:touch});
 p.setDefaultTimeout(7000);const errors=[];p.on('pageerror',e=>{errors.push(e.message);console.log(e.stack.slice(0,350))});
 await p.goto(require('url').pathToFileURL(require('path').resolve(__dirname,'../../apes-together-strong.html')).href);
 await p.waitForFunction(()=>window.ATSVisualAssets?.status==='ready',null,{timeout:60000});
 await p.click('#newRun');await p.waitForFunction(()=>ATS.screen==='play');
 const [x,y,id]=await p.evaluate(()=>{let g=ATS.game;g.update=()=>{};let a=g.makeApe(g.king.x+30,g.king.y,'follow');g.syncIndexes();let q=ATS.renderer.project(a.x,a.y);return [q.x,q.y,a.id]});
 const click=async l=>touch?l.tap():l.click();
 await click(p.locator('#fieldTools button').first());await click(p.getByText('Drag select',{exact:true}));
 if(touch){const c=await p.context().newCDPSession(p);for(const [type,d] of [['touchStart',-40],['touchMove',40],['touchEnd',0]])await c.send('Input.dispatchTouchEvent',{type,touchPoints:d?[{x:x+d,y:y+d}]:[]})}
 else {await p.mouse.move(x-40,y-40);await p.mouse.down();await p.mouse.move(x+40,y+40,{steps:4});await p.mouse.up()}
 const ids=await p.evaluate(()=>ATS.game.siege.unitIds);console.log({touch,x,y,id,ids});assert(ids?.includes(id));assert.deepEqual(errors,[]);await p.close()
 }}finally{await b.close()}
})()
