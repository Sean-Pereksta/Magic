// Browser checks for the solo hub and short challenges. No live auth or profile writes.
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
import {resolve} from 'node:path';
import {verses} from './bible-roguelike/test-fixtures.mjs';
const require=createRequire(import.meta.url),{chromium}=require('playwright');
const root=fileURLToPath(new URL('../',import.meta.url));
const csv=process.env.BIBLE_TEST_CSV ? await readFile(process.env.BIBLE_TEST_CSV,'utf8') : 'VerseID,BookName,Chapter,Verse,Text\n'+verses.map(v=>`${v.id},${v.book},${v.chapter},${v.verse},"${v.text.replace(/"/g,'""')}"`).join('\n');

const browser=await chromium.launch({headless:true,executablePath:process.env.BIBLE_TEST_CHROMIUM||undefined});
const page=await browser.newPage({viewport:{width:1280,height:820}});
const errors=[];
page.setDefaultTimeout(15000);
page.on('pageerror',err=>errors.push(err.message));
await page.route('**/*',async route=>{
  const url=new URL(route.request().url());
  if(url.hostname==='raw.githubusercontent.com')return route.fulfill({contentType:'text/csv',body:csv});
  if(url.hostname==='www.gstatic.com')return route.fulfill({contentType:'application/javascript',body:`
    export const initializeApp=getEmpty,getFirestore=getEmpty,doc=getEmpty,getDoc=getEmpty,setDoc=getEmpty,
      onSnapshot=getEmpty,serverTimestamp=getEmpty,runTransaction=getEmpty,getAuth=getEmpty,
      signInAnonymously=getEmpty,onAuthStateChanged=getEmpty;
    function getEmpty(){return {}}
  `});
  if(url.pathname==='/hub/play-signal.mjs')return route.fulfill({contentType:'application/javascript',body:''});
  if(url.hostname==='test.invalid')return route.fulfill({path:resolve(root,'.'+url.pathname)});
  await route.abort();
});
const start=mode=>page.click('[data-mode="'+mode+'"]:enabled');
const home=()=>page.click('[data-return]');
const answer=()=>page.locator('.answer').first().click();
const texts=()=>page.locator('.answer').allTextContents();
const prompt=()=>page.locator('blockquote').textContent();
const next=()=>page.waitForSelector('.answer:enabled');
const fits=async()=>assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
try{
  await page.goto('https://test.invalid/game/biblegame.html?username=Test');
  await page.waitForSelector('[data-mode=book]:enabled');
  await page.click('#audio');
  assert.equal(await page.getAttribute('#audio','aria-pressed'),'false');
  await page.click('#records');
  await page.keyboard.press('Escape');
  await page.click('#guide');
  await page.keyboard.press('Escape');
  await start('daily');
  const first=[await prompt(),await texts()];
  await answer();
  assert.equal(await page.locator('.answer:enabled').count(),0);
  await home();
  await start('daily');
  assert.deepEqual([await prompt(),await texts()],first);
  for(let i=0;i<7;i++){
    await next();await answer();
    await page.waitForFunction(()=>document.querySelector('.answer.right'));
  }
  await page.waitForSelector('#again');
  assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('bibleSolo:test:daily')).score>=0),true);
  if(await page.locator('#practice').count()){
    await page.click('#practice');
    assert.match(await page.textContent('#rules'),/Untimed/);
    await next();await answer();
  }
  await home();
  console.log('PASS daily seed, double-submit lock, score persistence and review');
  for(const width of [320,390,768,1280]){
    await page.setViewportSize({width,height:800});
    await fits();
    await start('book');await fits();
    await page.keyboard.press('1');
    assert.equal(await page.locator('.answer.right').count(),1);
    await home();
    await start('reference');await fits();
    await page.selectOption('#deck','all');
    assert.equal(await page.inputValue('#deck'),'all');
    await page.selectOption('#deck','classic');
    await page.fill('#ref','bad input');
    await page.press('#ref','Enter');
    assert.match(await page.textContent('#feedback'),/not found/i);
    await page.click('#skip');
    assert.ok(await page.isDisabled('#ref'));
    await home();
    await start('word');await fits();
    await page.fill('#ref','John 3:16');
    await page.press('#ref','Enter');
    assert.ok((await page.textContent('#feedback')).length);
    await page.click('#reroll');
    await home();
  }
  console.log('PASS keyboard, answer feedback, reroll and viewport checks');
  await page.clock.install();
  for(const mode of ['reference','word','book']){
    await start(mode);
    await page.clock.fastForward(92000);
    await page.waitForSelector('#again');await page.click('#again');
    if(mode==='book')await next();
    else assert.equal(await page.isEnabled('#ref'),true);
    await home();
  }
  assert.deepEqual(errors,[]);
  console.log('PASS timed finish, replay and no uncaught errors');
}finally{await browser.close()}

