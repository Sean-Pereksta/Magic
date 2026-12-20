/* Exercise the same compact atlases, anchors and fallback policy as the game.
 * UI helpers such as ATSKingdomUI are also used by source module wrappers. */
'use strict';
const {parts,visualBundle}=require('../build.cjs');
const fs=require('node:fs'),path=require('node:path');
module.exports=async function renderFixture(page){
 const {manifest,sources}=visualBundle();
 await page.evaluate(manifest=>window.ATS_VISUAL_BUNDLE={manifest,sources:{}},manifest);
 // Bound each Playwright message, including on devices without shared memory.
 for(const [key,src] of Object.entries(sources)){
  await page.evaluate(([key,src])=>{window.ATS_VISUAL_BUNDLE.sources[key]=src},[key,src]);
 }
 for(const name of parts)if(name!=='app'){
  await page.addScriptTag({content:fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8')});
 }
 await page.evaluate(()=>ATSVisualAssets.ready);
 return manifest;
};
