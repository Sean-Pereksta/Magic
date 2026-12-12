/* Preserve the v1 JSON save for small runs. A large explored world can exceed
   the browser's synchronous storage limit, even with no new residents. */
(() => {
'use strict';
function create(key){
 const marker=JSON.stringify({largeReign:1});
 let pending,revision=0;
 function open(){
  if(pending)return pending;
  pending=new Promise((resolve,reject)=>{
   const request=indexedDB.open('ats-reign',1);
   request.onupgradeneeded=()=>request.result.createObjectStore('saves');
   request.onsuccess=()=>{
    const db=request.result;
    db.onversionchange=()=>{db.close();pending=null};
    resolve(db);
   };
   request.onerror=()=>reject(request.error);
  });
  pending.catch(()=>{pending=null});
  return pending;
 }
 async function transaction(mode,operation){
  const db=await open();
  return new Promise((resolve,reject)=>{
   const tx=db.transaction('saves',mode);
   const request=operation(tx.objectStore('saves'));
   tx.oncomplete=()=>resolve(request.result);
   tx.onabort=()=>reject(tx.error);
  });
 }
 async function read(){
  const json=await transaction('readonly',store=>store.get(key));
  return JSON.parse(json);
 }
 function remove(){
  revision++;
  try{
   const large=localStorage.getItem(key)===marker;
   localStorage.removeItem(key);
   if(large||pending)transaction('readwrite',store=>store.delete(key)).catch(()=>{});
  }catch{}
 }
 function write(data){
  const version=++revision,json=JSON.stringify(data);
  if(json.length<2000000){
   try{
    const large=localStorage.getItem(key)===marker;
    localStorage.setItem(key,json);
    if(large)transaction('readwrite',store=>store.delete(key)).catch(()=>{});
    return true;
   }catch{} // Other games on this origin may already use the quota.
  }
  // Snapshot the JSON before the first await. Only publish a pointer after
  // the write is durable and if a new reign or death has not superseded it.
  return transaction('readwrite',store=>store.put(json,key)).then(()=>{
   if(revision!==version)return null;
   localStorage.setItem(key,marker);
   return true;
  }).catch(()=>{
   if(revision!==version)return null;
   try{localStorage.setItem(key,json);return true}catch{return false}
  });
 }
 return {read,write,remove};
}
window.ATSReignStorage={create};
})();
