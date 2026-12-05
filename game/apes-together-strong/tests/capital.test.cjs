const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const path=require('node:path');

function load(){
 const scope={ATSRenderer:class{drawSettlementGround(){}},ATSMetropolis:{info:s=>({tier:s.cityTech})}};
 scope.window=scope;
 vm.createContext(scope);
 for(const name of ['settlements','capital']){
  vm.runInContext(fs.readFileSync(path.join(__dirname,'..',name+'.js'),'utf8'),scope);
 }
 return scope;
}
const site=(id,kind,x,y)=>({id,kind,x,y,hp:100,stage:4});
const village=()=>({id:'home',x:0,y:0,cityTech:3,huts:[site('first','hut',160,0)],
 structures:[site('store','storage',200,220)],facilities:[site('yard','training',-210,100)]});

test('district surveys reorder every original plot once and leave unrelated kinds alone',()=>{
 const {ATSCapital}=load();
 for(const slots of [5,6,17,30]){
  const seed=581,base=seed/997*2*Math.PI;
  const indices=Array.from({length:slots},(_,slot)=>{
   const angle=ATSCapital.plotAngle({},'garden',{slot},slots,seed);
   return Math.round((angle-base)*slots/(2*Math.PI));
  });
  assert.deepEqual(indices.sort((a,b)=>a-b),Array.from({length:slots},(_,i)=>i));
 }
 assert.equal(ATSCapital.plotAngle({},'barrier',{slot:0},5,10),undefined);
});

test('real surveys prefer different neighborhoods and retry pending terrain at the same point',()=>{
 const {ATSSettlements}=load(),s=village();
 s.huts=[];s.structures=[];s.facilities=[];
 let pending=true,first;
 const world={settlementPlot(x,y){
  if(pending){first={x,y};return {pending:true}}
  return {valid:true};
 }};
 const colonies=new ATSSettlements({world,settlements:[s]});
 const cursor={ring:1,slot:0};
 assert.equal(colonies.surveyPlot(s,'garden',cursor),null);
 pending=false;
 const garden=colonies.surveyPlot(s,'garden',cursor);
 assert.deepEqual({x:garden.x,y:garden.y},first);
 const forge=colonies.surveyPlot(s,'workShelter',{ring:1,slot:0});
 assert.ok(Math.hypot(garden.x-forge.x,garden.y-forge.y)>150);
});

test('districts follow real buildings, deduplicate and preserve original positions',()=>{
 const {ATSCapital}=load(),s=village();
 s.facilities.push(s.structures[0],{...site('lost','orchard',30,45),hp:0},
  {...site('building','workShelter',90,45),stage:2});
 const before=JSON.stringify(s),layout=ATSCapital.plan(s);
 assert.deepEqual([...layout.groups.keys()],['homes','market','muster']);
 assert.equal(layout.groups.get('market').length,1);
 assert.ok(layout.blocks.size>1);
 assert.equal(JSON.stringify(s),before);
});

test('street blocks skip water, respect the per-frame budget and reuse cached paving',()=>{
 const scope=load(),s=village(),paint=[];
 scope.ATSVisualAssets={get:()=>({})};
 scope.document={createElement:()=>({getContext:()=>({translate(){},transform(){},drawImage(){paint.push(1)}})})};
 const r=new scope.ATSRenderer();
 Object.assign(r,{camera:{zoom:1},w:1000,h:900,project:()=>({x:400,y:300}),
  ctx:{globalAlpha:1,save(){},restore(){},drawImage(){}}});
 const g={time:1,king:s,settlements:[s],world:{waterBlocked:()=>true}};
 r.drawSettlementGround(g,1000);
 assert.equal(r.capitalBlocks.size,2);
 assert.equal(paint.length,0);
 g.world.waterBlocked=()=>false;
 for(let i=0;i<10;i++)r.drawSettlementGround(g,1000);
 const count=paint.length;
 assert.ok(count>0);
 r.drawSettlementGround(g,1000);
 assert.equal(paint.length,count);
});
