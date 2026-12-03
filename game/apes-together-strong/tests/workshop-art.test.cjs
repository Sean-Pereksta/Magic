'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
test('workshop ships a distinct painted image for each non-armor catalog item',()=>{
 const c=require('./performance-harness.cjs').loadEngine(),art=require('../assets/visual/order-art.json');
 const ids=Object.values(c.ATSOutfitItems).filter(i=>['shield','weapon','utility'].includes(i.slot)).map(i=>i.id);
 assert.equal(new Set(ids.map(id=>art.icons[id])).size,ids.length);
 for(const url of [art.banner,...ids.map(id=>art.icons[id])]){
  assert.match(url,/^data:image\/webp;base64,/);
  assert.equal(Buffer.from(url.split(',')[1],'base64').toString('ascii',8,12),'WEBP');
 }
});
test('city art provides sixteen independent bounded footprints',()=>{
 const c={window:{}};
 vm.runInNewContext(fs.readFileSync(__dirname+'/../city-art.js','utf8'),c);
 const f=c.window.ATSCityArt.frames;
 assert.equal(f.length,16);
 for(const [x,y,w,h] of f)assert(x>=0&&y>=0&&w>0&&h>0&&x+w<=1254&&y+h<=1254);
});
