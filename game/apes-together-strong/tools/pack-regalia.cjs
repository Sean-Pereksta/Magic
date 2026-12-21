/* Full-size backups for players who save the published HTML without
 * its sibling asset directory. Web play and the complete offline build
 * use the original painted WebPs. Run after bake-monarchs --regalia. */
'use strict';
const fs=require('node:fs'),path=require('node:path'),sharp=require('sharp'),crypto=require('node:crypto');
const root=path.join(__dirname,'../assets/visual'),target=path.join(root,'march/fitted');
const manifest=require('../assets/visual/march/manifest.json');
const hash=b=>crypto.createHash('sha256').update(b).digest('hex');
(async()=>{
 const files={};let total=0;
 fs.mkdirSync(target,{recursive:true});
 for(const s of manifest.atlases){
  if(!/^characters-march-armor-(ironback|shadowhand|emberwood)-/.test(s.id))continue;
  const name=path.basename(s.file,'.webp')+'.avif',src=fs.readFileSync(path.join(root,s.file));
  if(hash(src)!==s.sha256)throw Error('Refresh '+s.file);
  const bytes=await sharp(src).avif({quality:36,effort:5,chromaSubsampling:'4:2:0'}).toBuffer();
  fs.writeFileSync(path.join(target,name),bytes);
  files[s.id]={file:name,original:s.sha256,sha256:hash(bytes)};
  total+=bytes.length;console.log(name,bytes.length,total);
 }
 fs.writeFileSync(path.join(target,'index.json'),JSON.stringify(files,null,2)+'\n');
})().catch(e=>{console.error(e);process.exitCode=1});
