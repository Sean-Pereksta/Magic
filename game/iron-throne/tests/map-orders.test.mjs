import test from 'node:test';
import assert from 'node:assert/strict';
import { drawLandOrders, drawOrderIndicators, mapOrders } from '../map-orders.mjs';

const ids=(...qs)=>qs.map(q=>`${q},0`);
const army=(id,q,path=[],order='move')=>({id,owner:'ashen',tile:ids(q)[0],units:{levy:10},order,path,target:path.at(-1)});
function board(){
  const tiles={};
  for(let q=0;q<20;q++){
    const id=ids(q)[0];
    tiles[id]={id,q,r:0,terrain:q>=9?'water':'plains'};
  }
  const ship={id:'boat',owner:'ashen',tile:'9,0',node:'sea:9,0',ships:[{type:'transport'}],cargo:[],order:'hold',path:[]};
  return {turn:7,tiles,armies:[army('a',0,ids(1,2,3,4))],fleets:[ship],wars:['ashen:wintermere'],treaties:[]};
}

// Record native canvas dashes before the indicator pass, including the phase
// of the second color. There must be no solid stripe joining the dots.
function draw(s,opts={}){
  const map={width:1300,height:420,x:500,y:0,zoom:1,pitch:.83,...opts};
  const text=[],strokes=[],positions=[];
  const c=new Proxy({
    setLineDash(dash){this.dash=dash;},
    stroke(){if(this.dash?.length)strokes.push({dash:this.dash,ink:this.strokeStyle,offset:this.lineDashOffset,cap:this.lineCap});},
    fillText(str){text.push(str);},
    measureText(str){return {width:str.length*7};},
    translate(x,y){positions.push({x,y});}
  },{get:(target,key)=>target[key]??(()=>{})});
  const pixel=t=>({x:t.q*50,y:t.r*40});
  const project=line=>line.map(id=>pixel(s.tiles[id]));
  const orders=drawLandOrders(c,s,project,map,pixel);
  positions.length=0;
  drawOrderIndicators(map,c,s,pixel,()=>true,orders);
  return {orders,strokes,text,positions};
}

test('a live route preview substitutes for the committed march without changing it',()=>{
  const s=board(),before=structuredClone(s);
  const march=draw(s);
  assert.deepEqual(march.text,['1 turn']);
  assert.ok(march.strokes.every(v=>v.cap==='round'&&v.dash[0]===0&&v.dash[1]>0));
  assert.equal(march.strokes.at(-1).ink,'#2189f3');
  const opts={previewOrder:{id:'a',turn:7,owner:'ashen',order:'attack'},previewPath:ids(0,1,2)};
  const preview=draw(s,opts);
  assert.equal(preview.orders.length,1);
  assert.equal(preview.orders[0].kind,'attack');
  assert.equal(preview.strokes.at(-1).ink,'#ed3937');
  assert.deepEqual(preview.text,['This turn']);
  opts.previewOrder.turn--;
  assert.equal(draw(s,opts).orders[0].kind,'march');
  assert.deepEqual(s,before);
});

test('contact truncates the displayed route and only the viewing House sees its orders',()=>{
  const s=board();
  s.armies.push({...army('e',2,ids(3,4)),owner:'wintermere'});
  const [o]=mapOrders(s);
  assert.deepEqual(o.path,ids(1,2));
  assert.equal(o.kind,'attack');
  assert.equal(o.target,'2,0');
  assert.equal(o.turns,1); // The enemy zone of control ends movement one hex short.
  s.viewHouseId='wintermere';
  assert.deepEqual(draw(s,{previewOrder:{id:'a'},previewPath:ids(0,1)}).orders.map(o=>o.id),['e']);
});

test('boarding preview and queued boarding use alternating brown and blue dots to the fleet',()=>{
  const s=board(),request={army:'a',fleet:'boat',count:10};
  const preview=draw(s,{previewBoarding:request});
  assert.deepEqual(preview.text,['2 turns']);
  assert.equal(preview.orders[0].target,'9,0');
  assert.equal(preview.orders[0].ground.at(-1).x,450);
  const [brown,blue]=preview.strokes.slice(-2);
  assert.equal(brown.ink,'#995021');assert.equal(blue.ink,'#2189f3');
  assert.deepEqual(brown.dash,blue.dash);
  assert.equal(blue.offset-brown.offset,blue.dash[1]/2);
  s.armies[0].embarkOrder={...request,status:'active'};
  assert.deepEqual(draw(s,{armyId:'a'}).strokes,preview.strokes);
  s.armies[0].embarkOrder.status='paused';
  assert.deepEqual(draw(s).orders,[]);
  s.armies[0].embarkOrder.status='active';
  s.fleets[0].ships[0].type='warship';
  assert.deepEqual(draw(s).orders,[]);
});

test('sailing, contested landings and bombardments get one timed course along the actual nodes',()=>{
  const s=board(),f=s.fleets[0];
  s.armies=[];
  Object.assign(f,{order:'move',path:ids(10,11,12,13,14,15,16,17).map(id=>'sea:'+id)});
  assert.deepEqual(draw(s).text,['1 turn']);
  f.sailingCarry=.5;
  assert.deepEqual(draw(s).text,['This turn']);
  Object.assign(f,{tile:'11,0',order:'unload',landing:'8,0',path:['sea:10,0','sea:9,0']});
  s.armies.push({...army('e',8),owner:'wintermere'});
  const {orders,strokes}=draw(s);
  assert.equal(orders.length,1);
  assert.deepEqual(orders[0].ground.map(p=>p.x),[550,500,450,400]);
  assert.equal(strokes.at(-1).ink,'#ed3937');
  Object.assign(f,{order:'attack',attackTile:'10,0',path:[],landing:null});
  assert.deepEqual(draw(s).text,['This turn']);
  f.cargoUnknown=true;
  assert.deepEqual(draw(s).orders,[]);
});

test('a shared river hex still has a boarding time without leaving a phantom course',()=>{
  const s=board();
  s.tiles['0,0'].river=true;
  Object.assign(s.fleets[0],{tile:'0,0',node:'river:0,0'});
  Object.assign(s.armies[0],{path:[],target:null,embarkOrder:{fleet:'boat',count:10,status:'active',embarkPosition:'0,0'}});
  const {text,orders,strokes}=draw(s,{x:0,hits:[{left:-25,right:25,top:-8,bottom:38}]});
  assert.deepEqual(text,['This turn']);
  assert.deepEqual(strokes,[]);
  assert.equal(orders[0].from,orders[0].target);
});

test('opposing paths sharing a road separate visually while preserving their original geometry',()=>{
  const s=board();
  s.armies.push(army('b',4,ids(3,2,1,0),'attack'));
  const {orders:[a,b]}=draw(s);
  assert.deepEqual(a.ground,b.ground.toReversed());
  assert.ok(a.points.every((p,i)=>Math.abs(p.y-b.points.at(-1-i).y)>=8));
});

test('an offscreen army and destination retain a readable time on the visible portion',()=>{
  const s=board();
  const opts={armyId:'a',width:110,height:110,x:100,zoom:3};
  const {text,positions}=draw(s,opts);
  assert.deepEqual(text,['1 turn']);
  assert.ok(Math.abs(positions[1].x)<12);
  assert.deepEqual(draw(s,{...opts,x:600}).text,[]);
});

test('crossed blades mark only visible opposing armies due to fight this turn',()=>{
  const s=board();
  s.armies[0].order='attack';
  assert.equal(mapOrders(s)[0].clash,false);
  s.armies.push({...army('e',1),owner:'wintermere'});
  assert.equal(mapOrders(s)[0].clash,true);
  assert.ok(draw(s).positions.some(p=>p.x===-475&&p.y===0),'centered between the two armies');
  s.tiles['1,0'].fog='explored';
  assert.equal(mapOrders(s)[0].clash,false);
  s.tiles['1,0'].fog='visible';
  s.armies[0].resolvedTurn=s.turn;
  assert.equal(mapOrders(s)[0].clash,false);
  s.armies[0].resolvedTurn=0;s.wars=[];
  assert.equal(mapOrders(s)[0].clash,false);
});
