/* Offline artwork with one decoded image per shared atlas. Base appearances
 * load at startup; armor variants decode on demand with a bounded LRU. */
(() => {
 'use strict';
 const config=window.ATS_VISUAL_BUNDLE||{manifest:{},sources:{}},outfits=config.manifest.outfits,armor=config.manifest['armor-sprites'];
 const cm=config.manifest.characters;
 if(outfits&&cm){cm.atlases.push(...outfits.atlases.filter(a=>a.id.startsWith('characters-')));Object.assign(cm.frames,outfits.characterFrames)}
 if(armor&&cm){cm.atlases.push(...armor.atlases);Object.assign(cm.frames,armor.characterFrames);cm.version=String(cm.version)+':armor3'}
 if(outfits&&config.manifest['held-items'])Object.assign(config.manifest['held-items'].frames,outfits.heldFrames);
 // Expand the uniform sheets once. Body, equipment and shadows all read
 // the same frame and the same origin, including mirrored views.
 const compact=config.manifest.march?.compact,smallNames=new Map(),frontier=config.manifest.frontierArmor;
 const frontierCosts=new Map(),compactSources=new Map();
 function register(sheet,id,cell,x=0,y=0){
   const s=sheet.width/sheet.columns,k=cell/s;
   cm.atlases.push(id===sheet.id?sheet:{id,width:cell*sheet.columns,height:cell*sheet.rows,columns:sheet.columns,rows:sheet.rows});
   const name=id.slice('characters-'.length),frames=cm.frames[name]={};
   const encoded=config.manifest.contacts?.[name];
   const feet=encoded&&typeof atob==='function'?atob(encoded):null;
   let cursor=0;
   for(let row=0;row<sheet.rows;row++)for(let col=0;col<sheet.columns;col++){
     const [lx,ly,rx,ry]=sheet.hands[row*sheet.columns+col];
     const origin=sheet.kind==='supplemental'?sheet.origins[row*sheet.columns+col]:
       col>=13&&sheet.origins?sheet.origins[row*(sheet.columns-13)+col-13]:null;
     const [anchorX,anchorY,scale]=origin||[s/2,s*100/112,1];
     let floor=null,top=null,groundContacts=[{x:anchorX*k,width:cell*.54*scale}];
     if(feet){
       floor=feet.charCodeAt(cursor++);top=feet.charCodeAt(cursor++);
       const n=feet.charCodeAt(cursor++);
       groundContacts=[];
       for(let i=0;i<n;i++)groundContacts.push({x:feet.charCodeAt(cursor++),y:feet.charCodeAt(cursor++),width:feet.charCodeAt(cursor++)});
     }
     frames[row+':'+col]={x:x+col*cell,y:y+row*cell,w:cell,h:cell,anchorX:anchorX*k,anchorY:anchorY*k,scale,
       hands:{left:{x:lx*k,y:ly*k},right:{x:rx*k,y:ry*k}},groundContacts,floor,top};
   }
 }
 if(cm)for(const sheet of config.manifest.march?.atlases||[]){
   register(sheet,sheet.id,sheet.width/sheet.columns);
   const index=compact?.ids.indexOf(sheet.id)??-1;
   if(index<0)continue;
   const name=sheet.id.slice('characters-'.length),small=name+'-compact';
   smallNames.set(name,small);
   register(sheet,'characters-'+small,compact.cell,
     index%compact.across*sheet.columns*compact.cell,
     Math.floor(index/compact.across)*sheet.rows*compact.cell);
 }
 if(cm&&frontier)for(const sheet of frontier.sheets){
   const name=sheet.id.slice('characters-'.length),small=name+'-compact';
   register(sheet,sheet.id,sheet.width/sheet.columns);
   register(sheet,'characters-'+small,frontier.compactCell,...sheet.compactXY);
   frontierCosts.set(sheet.id,sheet.width*sheet.height*4);
   smallNames.set(name,small);
   compactSources.set('characters-'+small,'frontier-armor-compact');
 }
 const images=Object.create(null),failures=[],listeners=new Set(),pending=new Map(),lru=new Map(),lazyLimit=24;
 const lazy=id=>frontierCosts.has(id)||id.startsWith('characters-march-armor-')||id.startsWith('characters-armor-')&&!id.endsWith('-base'),entries=Object.entries(config.sources),initial=entries.filter(([id])=>!lazy(id));
 const frontierLimit=(Number(globalThis.navigator?.deviceMemory||4)<=4?40:64)*1024*1024;
 const denied=new Set();let frontierBytes=0,frontierLoading=0;
 // Keep every visible armor sheet resident. Otherwise a mixed army can
 // evict its own artwork on each frame and flicker back to bare bodies.
 let visible,previousVisible,crown;
 const royal=id=>/^characters-march-armor-(ironback|shadowhand|emberwood)-/.test(id);
 function protect(id){
  if(!id.endsWith('-compact')&&royal(id))crown=id;
 }
 function evict(id){
   lru.delete(id);delete images[id];frontierBytes-=frontierCosts.get(id)||0;
 }
 function reserveFrontier(id){
   const bytes=frontierCosts.get(id);
   if(!bytes)return true;
   if(denied.has(id)||frontierLoading>=2)return false;
   if(frontierBytes+bytes>frontierLimit){
     const victims=[];let spare=frontierLimit-frontierBytes;
     for(const key of lru.keys()){
       if(!frontierCosts.has(key)||visible?.has(key)||previousVisible?.has(key))continue;
       victims.push(key);spare+=frontierCosts.get(key);
       if(spare>=bytes)break;
     }
     if(spare<bytes){denied.add(id);return false}
     for(const key of victims)evict(key);
   }
   frontierBytes+=bytes;frontierLoading++;return true;
 }
 function trim(){
  if(lru.size<=lazyLimit)return;
  for(const id of lru.keys()){
   if(id===crown||visible?.has(id)||frontierCosts.has(id)&&previousVisible?.has(id))continue;
   evict(id);
   if(lru.size<=lazyLimit)break;
  }
 }
 const assets=window.ATSVisualAssets={images,manifest:config.manifest,failures,status:'loading',total:initial.length,loaded:0,completed:0,progress:0,lazyLimit,
  beginFrame(){trim();const next=previousVisible||new Set();previousVisible=visible;visible=next;visible.clear();denied.clear()},
  compactFor(name){const alias=smallNames.get(name);return alias&&images[compactSources.get('characters-'+alias)||'characters-march-compact']?alias:null},
  get(id){
   const image=images[id];
   if(image){
    // Mark a shared sheet on first use in a frame. A column of identical
    // guards must not thrash the recency list on both pose and paint passes.
    if(lru.has(id)&&!visible?.has(id)){
     protect(id);visible?.add(id);lru.delete(id);lru.set(id,true);
    }
    return image;
   }
   if(id.endsWith('-compact'))return images[compactSources.get(id)||(id==='frontier-armor-compact'?id:'characters-march-compact')]||null;
   if(lazy(id)){protect(id);visible?.add(id)}
   if(config.sources[id]&&!pending.has(id)&&!failures.includes(id)&&!(frontierCosts.has(id)&&(denied.has(id)||frontierLoading>=2)))decode(id);
   return null;
  },
  preload(ids){
   // A requested full-size sheet must survive the eviction pass that runs
   // when it decodes, including during a change of outfit in a full crowd.
   for(const id of ids){protect(id);if(lazy(id))visible?.add(id)}
   return Promise.all(ids.map(decode));
  },
  onProgress(fn){listeners.add(fn);report(fn);return()=>listeners.delete(fn)},ready:null,
  cacheStats(){return{decoded:Object.keys(images).length,lazy:lru.size,pending:pending.size,limit:lazyLimit,frontierBytes,frontierLimit,frontierLoading}}
 };
 const report=fn=>{try{fn(assets)}catch(e){console.error('Artwork progress callback failed',e)}},notify=()=>{for(const fn of listeners)report(fn)};
 function decode(id){
  if(images[id])return Promise.resolve(images[id]);if(pending.has(id))return pending.get(id);if(!config.sources[id]||failures.includes(id))return Promise.resolve(null);
  if(!reserveFrontier(id))return Promise.resolve(null);
  const promise=new Promise(resolve=>{const im=new Image();let finished=false;
   const finish=ok=>{if(finished)return;finished=true;clearTimeout(timer);im.onload=im.onerror=null;
    if(frontierCosts.has(id))frontierLoading--;
    if(ok&&im.naturalWidth&&im.naturalHeight){images[id]=im;if(lazy(id)){lru.set(id,true);trim()}else assets.loaded++}
    else{frontierBytes-=frontierCosts.get(id)||0;failures.push(id);if(!frontierCosts.has(id))assets.status='degraded'}
    if(!lazy(id)){assets.completed++;assets.progress=assets.completed/Math.max(1,assets.total)}pending.delete(id);resolve(ok&&im.naturalWidth&&im.naturalHeight?im:null);notify();
   };
   // Keep the fitted backup at the same dimensions. Grips and ground
   // contacts remain valid if the original sheet is missing or offline.
   // A neighbouring file:// image taints a local canvas even on the same
   // disk. Local downloads must always use the bundled contact-matched sheet.
   let preferred=/^https?:$/.test(window.location?.protocol)?config.regalia?.[id]:null;
   const retry=()=>{
    if(!preferred){finish(false);return}
    preferred=null;clearTimeout(timer);
    timer=setTimeout(()=>finish(false),20000);im.src=config.sources[id];
   };
   let timer=setTimeout(retry,preferred?6500:20000);
   im.onload=()=>finish(true);im.onerror=retry;
   im.src=preferred||config.sources[id];
  });pending.set(id,promise);return promise;
 }
 assets.ready=Promise.all(initial.map(([id])=>decode(id))).then(()=>{assets.status=failures.some(id=>!frontierCosts.has(id))?'degraded':'ready';assets.progress=1;delete window.ATS_VISUAL_BUNDLE;notify();return assets});
})();


