const fs=require('node:fs'), os=require('node:os'), path=require('node:path'), assert=require('node:assert/strict');
const {spawn}=require('node:child_process');
const {setTimeout:delay}=require('node:timers/promises');
const Module=require('node:module');
const smoke=path.resolve('game/history-rush/tests/browser-smoke.cjs');
const mod=new Module(smoke);mod.filename=smoke;mod.paths=Module._nodeModulePaths(path.dirname(smoke));
mod._compile(fs.readFileSync(smoke,'utf8').split('async function main()')[0]+'module.exports = {chromium,connect,newPage,territoryPoints,mapGesture};', smoke);
const {chromium,connect,newPage,territoryPoints,mapGesture}=mod.exports;
async function run(){
 const profile=fs.mkdtempSync(path.join(os.tmpdir(),'hr-war-art-'));
 const child=spawn(chromium(),['--headless','--no-sandbox','--disable-gpu','--disable-background-networking','--disable-crash-reporter','--no-first-run','--remote-debugging-pipe','--user-data-dir='+profile],{windowsHide:true,stdio:['ignore','ignore','ignore','pipe','pipe']});
 const boards=[];
 try{
  const debug=connect(child);await debug.send('Browser.getVersion');
  for(const id of ['american-revolution','greco-persian-wars']){
   const tab=await newPage(debug);
   try {
    await tab.send('Emulation.setDeviceMetricsOverride',{width:1640,height:1100,deviceScaleFactor:2,mobile:false});
    await tab.click('#open-solo');await tab.visible('#solo-setup');
    await tab.evaluate(id=>{const selector=document.querySelector('#solo-map');selector.value=id;if(selector.value!==id)throw Error('Missing map '+id);selector.dispatchEvent(new Event('change',{bubbles:true}));},id);
    await tab.click('#start-solo');await tab.visible('#battle-map [data-you=true]');await tab.visible('.battle-frame canvas');
    const gesture=await territoryPoints(tab);
    if(gesture)await mapGesture(tab,false,gesture.from,gesture.to);
    await delay(1300);
    await tab.send('Input.dispatchMouseEvent',{type:'mouseMoved',x:2,y:2});
    const info=await tab.evaluate(()=>{
      const stage=document.querySelector('.battle-stage');const rect=stage.getBoundingClientRect();
      document.querySelector('.board-tools').style.visibility='hidden';
      return {name:document.querySelector('#arena-map-name').textContent,chapter:document.querySelector('#arena-chapter').textContent,territories:document.querySelectorAll('#battle-map [data-territory]').length,clip:{x:rect.left+scrollX,y:rect.top+scrollY,width:rect.width,height:rect.height,scale:1}};
    });
    assert(info.territories>=20);
    const take=async suffix=>{const shot=await tab.send('Page.captureScreenshot',{format:'png',clip:info.clip,captureBeyondViewport:true,fromSurface:true});fs.writeFileSync(path.join(__dirname,id+suffix+'.png'),Buffer.from(shot.data,'base64'));};
    await take('');
    await tab.evaluate(()=>{const button=document.querySelector('#board-labels');if(button.getAttribute('aria-pressed')==='true')button.click();});
    await delay(150);await take('-clean');
    assert.deepEqual(tab.problems,[]);
    boards.push({id,...info});console.log(id,info.name,info.territories);
   }finally{await tab.close();}
  }
  fs.writeFileSync(path.join(__dirname,'info.json'),JSON.stringify(boards));
 }finally{child.kill();}
}
run().catch(e=>{console.error(e);process.exitCode=1;});
