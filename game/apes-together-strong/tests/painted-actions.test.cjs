'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const root=path.resolve(__dirname,'..'),visual=path.join(root,'assets/visual');
const sheets=require('../assets/visual/march/manifest.json').atlases;
test('every dressed turnaround contains movement, impact and collapse frames with registered grips',()=>{
 const expected=new Set(['human0','human1','human2','human3']);
 for(const species of ['gorilla','chimpanzee','orangutan','gibbon','mandrill','capuchin']){
  expected.add(species);
  for(const style of ['tier1','tier2','tier3','ironwood','glacier','sovereign'])expected.add('armor-'+species+'-'+style);
 }
 for(const tribe of ['ironback','shadowhand','emberwood']){
  expected.add(tribe);
  for(const style of ['age1','age2','command','power','shadow'])expected.add('armor-'+tribe+'-'+style);
 }
 for(const s of sheets){
  assert.ok(expected.delete(s.id.replace(/^characters-march-/,'')),s.id);
  assert.equal(s.columns,34);assert.equal(s.rows,5);assert.equal(s.frameCount,170);
  assert.equal(s.width/s.columns,s.height/s.rows);
  assert.equal(s.hands.length,170);assert.equal(s.origins.length,105);
  for(const grip of s.hands)assert.ok(grip.length===4&&grip.every(Number.isFinite));
  for(const [x,y,k] of s.origins)assert.ok(Number.isFinite(x+y)&&k>0&&k<=1);
  const bytes=fs.readFileSync(path.join(visual,s.file));
  assert.equal(crypto.createHash('sha256').update(bytes).digest('hex'),s.sha256);
 }
 assert.equal(expected.size,0);
 assert.equal(new Set(sheets.map(s=>s.sha256)).size,sheets.length,'Each appearance needs its own painted sheet');
});
test('the playable bundle only embeds current character sheets',()=>{
 const html=fs.readFileSync(path.join(root,'../apes-together-strong.html'),'utf8');
 const start=html.indexOf('window.ATS_VISUAL_BUNDLE=');
 assert.ok(start>=0);
 const end=html.indexOf(';</script>',start);
 const ids=Array.from(html.slice(start,end).matchAll(/"(characters-[^"]+)":"data:image\//g),m=>m[1]);
 assert.deepEqual(ids.sort(),[...sheets.map(s=>s.id),'characters-march-compact'].sort());
});
test('compact atlas indexes every suit exactly once for cold draws',()=>{
 const {compact}=require('../assets/visual/march/manifest.json');
 assert.deepEqual([...compact.ids].sort(),sheets.filter(s=>s.upgrade).map(s=>s.id).sort());
 const bytes=fs.readFileSync(path.join(visual,compact.file));
 assert.equal(crypto.createHash('sha256').update(bytes).digest('hex'),compact.sha256);
});

