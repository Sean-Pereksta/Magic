// Exercise the production page and Android adapter against simulated JNI callbacks.
// Run after extracting the APK to verify the actual bundled resources.
import {createRequire} from 'node:module';
import {readFile} from 'node:fs/promises';
import {resolve,extname} from 'node:path';
import assert from 'node:assert/strict';
const require=createRequire(import.meta.url);
const {chromium}=require('playwright');
const browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH,args:['--no-sandbox','--disable-dev-shm-usage']});
const root=resolve(process.env.RADIO_ASSETS||'.');
const base='https://appassets.androidplatform.net';
try{
 const page=await browser.newPage({viewport:{width:360,height:800}});
 page.setDefaultTimeout(5000);
 const errors=[];
 page.on('pageerror',error=>{errors.push(error);console.error(error);});
 await page.route('**/*',async route=>{
  const u=new URL(route.request().url());
  if(u.origin!==base)return route.fulfill({json:[]});
  const file=resolve(root,'.'+u.pathname);
  const type={'.html':'text/html','.mjs':'text/javascript','.js':'text/javascript','.css':'text/css','.json':'application/json'}[extname(file)];
  const headers=type==='text/html'?{'Content-Security-Policy':"default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; worker-src 'self'; connect-src 'self' https:; img-src 'self' https: data:; style-src 'self' 'unsafe-inline'; frame-src 'none'; base-uri 'none'; form-action 'none'"}:{};
  return route.fulfill({body:await readFile(file),contentType:type,headers});
 });
 await page.addInitScript(()=>{
  const save=(key,value)=>localStorage.setItem('nfl-dial:'+key,JSON.stringify(value));
  const team={id:'8',abbreviation:'DET',displayName:'Detroit Lions'};
  const other={id:'9',abbreviation:'GB',displayName:'Green Bay Packers'};
  const players=['Jahmyr Gibbs','Jared Goff','Other Runner'].map((name,i)=>({name,id:String(i+1),team:'DET'}));
  if(!localStorage.getItem('nfl-dial:player-groups')){
   save('rotation',['old-week']);
   save('player-groups',{known:players,individual:['3'],groups:[
    {id:'watch',name:'Watchlist',players:['1']},{id:'b',name:'Starters',players:['1','2']} ]});
   save('livePlayByPlay',{mode:'every',modeByGame:{'123':'every'},selectedPlayersByGame:{'123':[players[2]]}});
  }
  const plays=[{id:'10',text:'Other Runner runs for 9 yards.'}];
  window.calls=[];window.sessions=[];
  const start=Date.now();
  let elapsed=0;
  Date.now=()=>start+elapsed;
  window.minute=()=>{elapsed+=61000;RadioDevice.receive('tick');};
  window.addPlay=(id,who,text)=>{plays.push({id,text,participants:[{athlete:{id:who}}]});RadioDevice.receive('tick');};
  window.CatnmiceAndroid={
    playback:(radio,voice)=>sessions.push({radio,voice}),
    voices:()=>JSON.stringify([{name:'Announcer',voiceURI:'device1',localService:true,lang:'en-US'}]),
    speak(id,text,voice){
      calls.push({text,voice});
      queueMicrotask(()=>{RadioDevice.receive('voice',id,'start');RadioDevice.receive('voice',id,'end');});
    },
    cancelSpeech(){},
    fetchGame(id,url){
      const event={id:'123',date:'2026-12-27T18:00:00Z',status:{type:{state:'in'}},competitions:[{competitors:[{homeAway:'home',team},{homeAway:'away',team:other}],situation:{lastPlay:plays.at(-1)}}]};
      const result=url.endsWith('/scoreboard')?{events:[event]}:url.includes('summary?')?{plays}:
        {athletes:url.includes('/8/')?players.map(p=>({id:p.id,displayName:p.name})):[]};
      const encoded=JSON.stringify(result);
      const respond=()=>RadioDevice.receive('data',id,encoded);
      if(window.holdBoard&&url.endsWith('/scoreboard'))window.resumeBoard=respond;
      else queueMicrotask(respond);
    }
  };
 });
 await page.goto(base+'/game/nfl-radio.html');
 const listen=()=>page.locator('[data-go=listen]').click();
 await listen();
 assert.equal(await page.locator('.installRadio:visible').count(),0);
 await page.locator('#changeVoice').click();
 await page.selectOption('#voiceSelect','device1');
 await page.click('#closePlayByPlay');
 await page.check('[data-mix="watch"]');await page.check('[data-mix="b"]');
 await page.click('#mixPlay');
 await page.waitForFunction(()=>window.sessions.at(-1)?.voice&&JSON.parse(localStorage.getItem('nfl-dial:rotation')).includes('123'));
 await page.reload();await listen();
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='1');
 assert.equal(await page.locator('#mixChoices input:checked').count(),2);
 assert.match(await page.textContent('#mixStatus'),/2 unique players/);
 const add=(id,who,text)=>page.evaluate(args=>window.addPlay(...args),[id,who,text]);
 await add('11','3','Other Runner runs for 5 yards.');
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='2');
 await add('12','1','J.Gibbs left tackle for 4 yards.');
 await page.waitForFunction(()=>calls.length>0);
 await page.evaluate(()=>RadioDevice.receive('tick'));
 await page.waitForFunction(()=>document.querySelector('#transcriptCount').textContent==='3');
 const heard=await page.evaluate(()=>calls);
 assert.equal(heard.length,1);
 assert.equal(heard[0].voice,'device1');
 assert.match(heard[0].text,/Jahmyr Gibbs.*4 yards/);
 await page.fill('#command','Play list Starters');await page.press('#command','Enter');
 assert.equal(await page.locator('#mixChoices input:checked').count(),1);
 const stop=()=>page.evaluate(()=>{
  const before=sessions.length;
  RadioDevice.receive('device-stop');
  return sessions.slice(before);
 });
 await page.click('#gameRecapShortcut');
 await page.check('#updatesEnabled');
 assert.deepEqual(await stop(),[{radio:false,voice:false}]);
 assert.equal(await page.isChecked('#updatesEnabled'),false);
 // A recap-only session uses the native clock, even without live calls.
 await page.check('#updatesEnabled');
 const count=await page.evaluate(()=>{const count=calls.length;minute();return count;});
 await page.waitForFunction(count=>calls.length>count,count);
 assert.match(await page.evaluate(()=>calls.at(-1).text),/Lions/);
 // Even a manually requested recap must not speak after device Stop.
 await page.evaluate(()=>{window.holdBoard=true;});
 await page.click('#speakUpdateNow');
 await page.waitForFunction(()=>!!window.resumeBoard);
 assert.deepEqual(await stop(),[{radio:false,voice:false}]);
 await page.evaluate(async()=>{
   window.holdBoard=false;resumeBoard();
   await new Promise(r=>setTimeout(r,0));
   minute();
   await new Promise(r=>setTimeout(r,0));
 });
 assert.equal(await page.evaluate(()=>calls.length),count+1);
 await page.reload();
 assert.equal(await page.isChecked('#updatesEnabled'),false);
 assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('nfl-dial:spokenUpdates')).enabled),false);
 assert.equal(await page.evaluate(()=>sessions.some(s=>s.voice||s.radio)),false);
 assert.deepEqual(errors,[]);
 console.log('Android adapter passed. Heard once:',heard[0].text);
}finally{await browser.close();}
