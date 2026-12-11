'use strict';
const fs=require('node:fs');
const path=require('node:path');

// All eleven animations remain available in the self-contained game. Serve
// the larger directional sheets as optional upgrades beside the game page.
module.exports=function registerFrontierArmor(root,manifest,sources){
  const dir=path.join(root,'frontier');
  const data=JSON.parse(fs.readFileSync(path.join(dir,'manifest.json'),'utf8'));
  manifest.frontierArmor=data;
  sources['frontier-armor-compact']='data:image/webp;base64,'+fs.readFileSync(path.join(dir,'compact.webp')).toString('base64');
  for(const sheet of data.sheets){
    if(sources[sheet.id]||path.basename(sheet.file)!==sheet.file||path.extname(sheet.file)!=='.webp')throw Error('Invalid frontier armor atlas: '+sheet.id);
    if(!fs.statSync(path.join(dir,sheet.file)).size)throw Error('Missing frontier armor: '+sheet.file);
    sources[sheet.id]='apes-together-strong/assets/visual/frontier/'+sheet.file+'?v='+data.version;
  }
};
