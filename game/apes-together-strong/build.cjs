const fs=require('node:fs'),path=require('node:path');
const parts=['visual-assets','world','navigation','audio','settlements','forces','ape-tactics','city-approach','siege','sim','arsenal','champions','kingdom','prisons','weather','nearest-orders','progression','equipment','palisade-traversal','settlement-combat','horde-commands','tribes','infiltration','garrisons','elite-prisons','movement-facing','outfitting','armor-progression','attack-command-input','command-animation','render','standards','render-details','siege-render','arsenal-render','champions-render','prisons-render','weather-render','settlement-render','progression-render','equipment-render','palisade-render','graphics','environment-art','coat-art','character-art','equipment-art','held-item-art','outfit-art','structure-art','vehicle-art','interface-art','tribal-render','living-art','siege-ui','champions-ui','kingdom-ui','order-gallery','equipment-ui','mobile-commands','tribal-ui','command-visuals','command-ui','habitats','lineage','cities','squads','painted','metropolis','frontiers','frontier-actions','village-console','city-art','frontier-land','human-cities','motor-pools','city-response','city-defenses','city-defense-art','city-intel','wall-art','village-towers','capital','regalia','realm','grand-battles','regions','regional-forces','governor','frontier-governance','frontier-war','frontier-life','frontier-ui','human-fronts','districts','district-art','trade-routes','village-orders','village-orders-ui','field-armies','field-armies-ui','province-art','bridge-art','battlefield-art','fortification-art','primate-climb','primate-light','watch-art','compound-art','jungle-motion','terrain-art','ruler-landscape','ruler-miniatures','ruler-atlas','ruler','reign-storage','app'];
const assetRoot=path.join(__dirname,'assets','visual');
function visualBundle(){
const manifest={},sources={};
const sharedArt=JSON.parse(fs.readFileSync(path.join(assetRoot,'frontier/shared/index.json'),'utf8'));
for(const family of ['characters','environment','equipment','held-items','settlements','vehicles','outfits','armor-sprites','march']){
 const data=JSON.parse(fs.readFileSync(path.join(assetRoot,family,'manifest.json'),'utf8'));
 if(family==='outfits'){data.atlases=data.atlases.filter(a=>['outfits-shields-tools','outfits-tribal-structures'].includes(a.id));data.characterFrames={};data.frames=Object.fromEntries(Object.entries(data.frames).filter(([id])=>['shields-tools','tribal-structures'].includes(id)))}
 // Only the new directional bodies ship. Keep historical source assets
 // available to the source artwork tests without embedding them in the game.
 if(family==='characters'){manifest.characters={version:4,atlases:[],frames:{}};continue}
 if(family==='armor-sprites')continue;
 manifest[family]=data;
 for(const atlas of data.atlases){
  if(sources[atlas.id])throw new Error('Duplicate atlas: '+atlas.id);
  const packedArt=sharedArt[atlas.file];
  const packedMatches=packedArt && require('node:crypto').createHash('sha256').update(fs.readFileSync(path.join(assetRoot,atlas.file))).digest('hex')===packedArt.originalSha256;
  const file=path.resolve(assetRoot,packedMatches ? packedArt.file : atlas.file);
  if(!file.startsWith(assetRoot+path.sep))throw new Error('Invalid asset path: '+atlas.file);
  const ext=path.extname(file).slice(1).toLowerCase();
  if(!['png','webp'].includes(ext))throw new Error('Atlas must be PNG or WebP: '+atlas.file);
  sources[atlas.id]='data:image/'+ext+';base64,'+fs.readFileSync(file).toString('base64');
 }
}
for(const id of ['climates','alpine','treeline','village-court','specialists','landmarks','ridges','jungle','portraits','river','district','forest','groves','garrison','bulwark','causeway','spans','outpost','sentries','watchmen','aiming','honors','skyline','highcanopy','courtyards','promenade','port','lineages','canopy-homes','canopy-services']){
 const bytes=fs.readFileSync(path.join(assetRoot,'province',id+'.webp'));
 sources['province-'+id]='data:image/webp;base64,'+bytes.toString('base64');
}
const compact=manifest.march.compact;
const contacts=JSON.parse(fs.readFileSync(path.join(assetRoot,'province/contacts.json'),'utf8'));
manifest.contacts={};
for(const [name,record] of Object.entries(contacts)){
 const key=name.replace(/-compact$/,'');
 const sheet=manifest.march.atlases.find(s=>s.id==='characters-'+key);
 const file=sheet?(key===name?sheet.file:compact.file):'frontier/'+(key===name?key+'.webp':'compact.webp');
 const bytes=fs.readFileSync(path.join(assetRoot,file));
 if(require('node:crypto').createHash('sha256').update(bytes).digest('hex')!==record.hash)
  throw Error('Refresh painted foot contacts with node tools/measure-contacts.cjs for '+file);
 manifest.contacts[name]=record.data;
}
const packed=fs.readFileSync(path.join(assetRoot,compact.file));
if(require('node:crypto').createHash('sha256').update(packed).digest('hex')!==compact.sha256)throw Error('Rebuild armor artwork with tools/compact-armor.py');
sources['characters-march-compact']='data:image/webp;base64,'+packed.toString('base64');
manifest.boots=JSON.parse(fs.readFileSync(path.join(assetRoot,'province/boots.json'),'utf8'));
manifest.ascendant=JSON.parse(fs.readFileSync(path.join(assetRoot,'ascendant.json'),'utf8'));
sources.ascendant='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'ascendant.webp')).toString('base64');
sources.paving='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'paving.webp')).toString('base64');
sources.urban='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'urban.webp')).toString('base64');
for(const id of ['banner','auto','growth','supply','defense','industry']){
 sources['governor-'+id]='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'governor',id+'.webp')).toString('base64');
}
require('./frontier-armor-build.cjs')(assetRoot,manifest,sources);
return {manifest,sources};
}
module.exports={parts,visualBundle};
if(require.main===module){
const shell=fs.readFileSync(path.join(__dirname,'shell.html'),'utf8');
const {manifest,sources}=visualBundle();
// The repository build loads larger optional frontier sheets from its
// neighbouring directory. A portable copy can also embed those 36 files.
const standalone=process.argv.indexOf('--offline');
const regalia={};
if(standalone>=0){
 for(const {id,file} of manifest.frontierArmor.sheets){
  sources[id]='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'frontier',file)).toString('base64');
 }
}else{
 // The online game streams only the selected royal outfit at full quality.
 // Include a same-dimension backup for a detached copy of the game page.
 const dir=path.join(assetRoot,'march/fitted');
 const backups=JSON.parse(fs.readFileSync(path.join(dir,'index.json'),'utf8'));
 for(const sheet of manifest.march.atlases){
  if(!/^characters-march-armor-(ironback|shadowhand|emberwood)-/.test(sheet.id))continue;
  const copy=backups[sheet.id];
  if(copy?.original!==sheet.sha256||path.basename(copy.file)!==copy.file)throw Error('Run tools/pack-regalia.cjs for '+sheet.id);
  const bytes=fs.readFileSync(path.join(dir,copy.file));
  if(require('node:crypto').createHash('sha256').update(bytes).digest('hex')!==copy.sha256)throw Error('Invalid '+copy.file);
  sources[sheet.id]='data:image/avif;base64,'+bytes.toString('base64');
  regalia[sheet.id]='apes-together-strong/assets/visual/'+sheet.file+'?v='+sheet.sha256.slice(0,12);
 }
}
const bundle='<script>window.ATS_VISUAL_BUNDLE='+JSON.stringify({manifest,sources,regalia}).replace(/</g,'\\u003c')+';</script>\n';
const commandRoot=path.join(__dirname,'assets','command-sounds');
const commandSounds=JSON.parse(fs.readFileSync(path.join(commandRoot,'manifest.json'),'utf8')).map(file=>{
 const ext=path.extname(file).toLowerCase(),target=path.resolve(commandRoot,file);
 if(!target.startsWith(commandRoot+path.sep)||!['.wav','.mp3'].includes(ext))throw new Error('Invalid command sound: '+file);
 return{id:path.parse(file).name,src:'data:audio/'+(ext==='.wav'?'wav':'mpeg')+';base64,'+fs.readFileSync(target).toString('base64')};
});
const commandBundle='<script>window.ATS_COMMAND_SOUNDS='+JSON.stringify(commandSounds).replace(/</g,'\\u003c')+';</script>\n';
const orderArt=JSON.parse(fs.readFileSync(path.join(assetRoot,'order-art.json'),'utf8'));
orderArt.css=fs.readFileSync(path.join(__dirname,'order-gallery.css'),'utf8');
const wallArt={frames:JSON.parse(fs.readFileSync(path.join(assetRoot,'village-walls.json'),'utf8')),src:'data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'village-walls.webp')).toString('base64')};
const scripts=bundle+commandBundle+'<script>window.ATS_WALL_ART='+JSON.stringify(wallArt)+'</script>\n'+'<script>window.ATS_ORDER_ART='+JSON.stringify(orderArt)+'</script>\n'+parts.map(name=>'<script>\n'+fs.readFileSync(path.join(__dirname,name+'.js'),'utf8')+'\n</script>').join('\n');
const tracks=['underpowered-king','ceremonial-tom','primal-roar'];
const music='<audio id="campaignMusic" loop preload="none"></audio>'+tracks.map(id=>'<script type="text/plain" id="music-source-'+id+'">data:audio/mpeg;base64,'+fs.readFileSync(path.join(__dirname,'assets',id+'.mp3')).toString('base64')+'</script>').join('\n');
const governorStyle=fs.readFileSync(path.join(__dirname,'governor.css'),'utf8');
const wood='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'province','panel.webp')).toString('base64');
const banner='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'province','council.webp')).toString('base64');
const steward='data:image/webp;base64,'+fs.readFileSync(path.join(assetRoot,'province','steward.webp')).toString('base64');
const villageStyle=fs.readFileSync(path.join(__dirname,'village-orders.css'),'utf8').replace('/* COUNCIL_ART */',':root{--council-art:url("'+banner+'");--steward:url("'+steward+'")}');
const rulerStyle=fs.readFileSync(path.join(__dirname,'ruler.css'),'utf8').replace('/* PROVINCE_PANEL */',':root{--kingdom-panel:url("'+wood+'")}');
// The distribution file has no lobby. Do not request its play signal from
// the filesystem when a player opens a standalone copy without a server.
const page=standalone<0?shell:shell.replace('<script type="module" src="/hub/play-signal.mjs" data-catnmice-game="apestogetherstrong"></script>','');
const output=page.replace('</head>','<style>'+governorStyle+rulerStyle+villageStyle+'</style></head>').replace('<!-- CAMPAIGN_MUSIC -->',music).replace('</body>',scripts+'\n</body>');
const repositoryPage=path.join(__dirname,'../apes-together-strong.html');
const target=standalone<0?repositoryPage:path.resolve(process.argv[standalone+1]||'');
if(standalone>=0&&(path.extname(target).toLowerCase()!=='.html'||target.toLowerCase()===repositoryPage.toLowerCase()))
 throw new Error('Choose a separate HTML file for --offline.');
if(process.argv.includes('--check')){if(!fs.existsSync(target)||fs.readFileSync(target,'utf8')!==output){console.error('Build is stale. Run node game/apes-together-strong/build.cjs');process.exit(1)}}else{fs.writeFileSync(target,output);console.log('Built '+path.relative(process.cwd(),target)+' ('+Buffer.byteLength(output)+' bytes)')}
}
