'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
function setup(){
 const draws=[],loaded=new Set(),waiters=new Map(),frames=new Proxy({},{
  get:()=>({'0:0':{x:0,y:0,w:112,h:112}})
 });
 const canvas=()=>({style:{},isConnected:true,setAttribute(){},getContext:()=>({
  createRadialGradient:()=>({addColorStop(){}}),fillRect(){},clearRect(){},
  drawImage:im=>draws.push(im)
 })});
 const marchBase=(a,o)=>'march-'+(o.king?o.tribeId:a.species);
 const marchFor=(a,o)=>a.outfit?.royal?'march-armor-'+o.tribeId+'-command':
  a.outfit?.body?'march-armor-'+a.species+'-tier2':marchBase(a,o);
 const context=vm.createContext({ATSRenderer:class{},document:{createElement:canvas},
  ATSOutfitArt:{marchFor,marchBase},ATSVisualAssets:{
   manifest:{characters:{frames}},
   get(id){assert.match(id,/^characters-march-/);return loaded.has(id)?id:null},
   preload([id]){return new Promise(resolve=>waiters.set(id,()=>{loaded.add(id);resolve()}))}
  }});
 context.window=context;
 for(const name of ['interface-art','equipment-ui'])
  vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),context);
 return {context,draws,loaded,waiters,canvas};
}
test('a late royal portrait cannot overwrite a new campaign tribe',async()=>{
 const {context,draws,loaded,waiters,canvas}=setup(),c=canvas();
 loaded.add('characters-march-shadowhand');loaded.add('characters-march-emberwood');
 context.ATSInterfaceArt.portrait(c,'gorilla',true,{tribe:{id:'shadowhand'},king:{outfit:{royal:'commandRoyal'}}});
 context.ATSInterfaceArt.portrait(c,'gorilla',true,{tribe:{id:'emberwood'},king:{}});
 waiters.get('characters-march-armor-shadowhand-command')();
 await new Promise(resolve=>setImmediate(resolve));
 assert.deepEqual(draws,['characters-march-shadowhand','characters-march-emberwood']);
});
test('the workshop shows the matching species while its fitted armor loads',async()=>{
 const {context,draws,loaded,waiters}=setup();
 loaded.add('characters-march-mandrill');
 context.ATSEquipmentUI.prototype.preview.call({scope:'species:mandrill'},{append(){}},
  {tribe:{id:'ironback'},king:{}},{standardArmor:true,id:'reinforcedArmor',label:'Reinforced'});
 waiters.get('characters-march-armor-mandrill-tier2')();
 await new Promise(resolve=>setImmediate(resolve));
 assert.deepEqual(draws,['characters-march-mandrill','characters-march-armor-mandrill-tier2']);
});
