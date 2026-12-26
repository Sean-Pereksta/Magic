import test from 'node:test';
import assert from 'node:assert/strict';
import { hexPixel } from '../map.mjs';
import { buildGeography, neighborId } from '../geography.mjs';
import { CoastField } from '../coast-field.mjs';
import { riverCurrents } from '../currents.mjs';
import { waterfronts } from '../waterfront-plan.mjs';
import { FRAMES } from '../painted.mjs';
import { spanView } from '../span-art.mjs';
import { roadNetwork, routePoints } from '../roads.mjs';
import { districts } from '../districts.mjs';
import { BUILDINGS } from '../data.mjs';
import { readFileSync } from 'node:fs';

function site(sea){
  const tiles={},s={tiles,kingdoms:[{id:'ashen',color:'#f1b325'}],fleets:[],shipQueues:[]};
  for(let q=-4;q<=4;q++)for(let r=-4;r<=4;r++){
    const tile=tiles[q+','+r]={id:q+','+r,q,r,terrain:'plains',fog:'visible'};
    if(typeof sea==='function'&&sea(hexPixel(tile),tile))tile.terrain='water';
  }
  const t=tiles['0,0'];
  t.terrain='coast';t.owner='ashen';t.road=true;
  if(typeof sea==='number')for(let i=0;i<6;i++)if(sea&1<<i)tiles[neighborId(t,i)].terrain='water';
  function prepare(){
    const visible=Object.values(tiles),geography=buildGeography(tiles);
    const field=new CoastField(tiles,geography,hexPixel),runs=riverCurrents(tiles,geography,visible,hexPixel);
    const shore={geography,field,runs,mouths:runs.filter(r=>r.mouth),crossingTiles:new Set()};
    function draw(zoom=5,pitch=.77){
      const spot=hexPixel(t),places=new Map([[t.id,spot]]);
      const docks=waterfronts(shore,s,visible,places,hexPixel,zoom,pitch),d=docks.get(t.id);
      if(d)assert.deepEqual(spot.gate,d.street);
      return d;
    }
    return {field,draw,shore};
  }
  function build(building='city',level=2,harbor=0,yard=0){
    Object.assign(t,{building,harbor:!!harbor,shipyard:!!yard,levels:{harbor,shipyard:yard,[building]:level}});
  }
  build();
  return {t,s,tiles,build,prepare};
}
const options=[];
for(const type of ['city','town','fishingDock','shipyard']){
  for(const spec of BUILDINGS[type].levels)options.push([type,spec.level]);
}
for(const type of ['city','town'])for(const level of [1,2,3]){
  options.push([type,type==='city'?2:1,level],[type,type==='city'?3:1,level,level]);
}

test('all 63 coast masks and all construction tiers put pilings in water and the gate on land',()=>{
  for(let mask=1;mask<64;mask++){
    const {t,s,tiles,build,prepare}=site(mask),{field,draw}=prepare();
    for(const args of options){
      build(...args);
      const before=JSON.stringify(t);
      const d=draw();
      const msg=JSON.stringify([mask,args,d?.style,d?.width]);
      assert(d,msg);
      assert.equal(tiles[neighborId(t,d.edge)].terrain,'water',msg);
      assert.equal(d.posts.every(({x,y})=>field.submerged(x,y)),true,'posts '+msg);
      assert.equal(field.submerged(d.street.x,d.street.y),false,'gate '+msg);
      assert.equal(JSON.stringify(t),before,'rendering mutated a building');
      assert.equal(d.house,s.kingdoms[0]);
    }
  }
});
test('a visible continuous coastline determines the view even with no fleet present',()=>{
  const views=['east','gulf','south','gulf','east','inlet','north','inlet'];
  for(const [i,bearing] of [0,1,1.5,2,3,4,4.5,5].entries()){
    const a=bearing*Math.PI/3;
    const {prepare,build}=site(({x,y})=>x*Math.cos(a)+y*Math.sin(a)>15);
    const {draw}=prepare();
    for(const args of options){
      build(...args);
      const d=draw();
      assert.equal(d.style,views[i],JSON.stringify([bearing,...args]));
      assert.equal(d.flip,Math.cos(a)<-.001);
      assert.equal(draw(1.02).view,d.view);
      assert.equal(draw(9.4).width,d.width);
    }
  }
});
test('no ghost quay for the board perimeter, a dry or fogged settlement, or unseen water',()=>{
  const {t,tiles,prepare}=site(0);
  for(let i=0;i<6;i++){
    const k=neighborId(t,i),prev=tiles[k];
    delete tiles[k];assert.equal(prepare().draw(),undefined);
    tiles[k]={...prev,terrain:'water',fog:'unknown'};assert.equal(prepare().draw(),undefined);
    tiles[k].fog='visible';assert.equal(prepare().draw().edge,i);
    t.knownCapital='ashen';assert.equal(prepare().draw(),undefined);delete t.knownCapital;
    t.fog='memory';assert.equal(prepare().draw(),undefined);t.fog='visible';
    tiles[k]=prev;
  }
});
test('a fleet cannot move or resize the port and the name clears a northern sail',()=>{
  for(const dir of [0,1,1.5,2,3,4,4.5,5]){
    const a=dir*Math.PI/3;
    const {s,t,prepare,build}=site(({x,y})=>x*Math.cos(a)+y*Math.sin(a)>15);
    t.name='Westmere';
    const {draw}=prepare();
    for(const args of [['shipyard',3],['city',2,2,2],['town',1,0],['fishingDock',1]]){
      build(...args);s.fleets=[];
      const clear=draw();
      s.fleets=[{tile:neighborId(t,Math.round(dir)%6)}];
      const busy=draw();
      assert.deepEqual(busy.posts,clear.posts);
      assert.deepEqual(busy.street,clear.street);
      if(dir===4.5&&busy.city){
        const ship=hexPixel(s.tiles[s.fleets[0].tile]);
        assert(Math.abs(busy.label.x-ship.x)>30);
      }
    }
  }
});
test('a shipwright shows active work only during its own queue, including legacy settlement yards',()=>{
  const {t,build,prepare,s}=site(6),{draw}=prepare();
  for(const args of [['shipyard',3],['town',1,1,1],['city',2,2,3]]){
    build(...args);
    s.shipQueues=[{tile:'1,0'}];assert.equal(draw().working,false);
    s.shipQueues=[{tile:t.id}];assert.equal(draw().working,true);
    s.shipQueues=[];assert.equal(draw().working,false);
  }
  build('fishingDock',3);s.shipQueues=[{tile:t.id}];assert.equal(draw().working,false);
});
test('a cobbled port ramp continues into the road, with reversible travel and anchors inside the hex',()=>{
  for(const dir of [4,4.5,5,0,3]){
    const a=dir*Math.PI/3;
    const {tiles,t,build,prepare}=site(({x,y})=>x*Math.cos(a)+y*Math.sin(a)>15);
    const onward=dir===4.5?[1,2]:[(dir+3)%6,(dir+3)%6];
    const next=tiles[neighborId(t,onward[0])],far=tiles[neighborId(next,onward[1])];
    next.road=far.road=true;
    build(dir===0||dir===3?'shipyard':'city',2);
    const d=prepare().draw(),gate=d.street;
    const anchor=tile=>tile===t?gate:hexPixel(tile);
    const network=roadNetwork(tiles,Object.values(tiles),anchor,new Map());
    const travel=ids=>routePoints(ids,tiles,network,anchor);
    const ids=[t.id,next.id,far.id];
    const path=travel(ids),reverse=travel([...ids].reverse()).reverse();
    assert.deepEqual(path,reverse);
    assert.deepEqual(travel(ids.slice(1)),travel(ids.slice(1).reverse()).reverse());
    const first=path[1],{exit}=gate;
    assert(Math.abs(exit.x*(first.y-gate.y)-exit.y*(first.x-gate.x))<.001);
    const p=hexPixel(next),mid=network.aprons.get(next.id);
    assert(mid&&Math.hypot(mid.x-p.x,mid.y-p.y)<=15.01);
    assert.equal(network.strokes.filter(r=>r.points.some(p=>p.apron)).length,1);
  }
});
test('river landings fit the near bank in both directions and leave a navigation gap',()=>{
  for(const dir of [.5,1.5,2.5,3.5,4.5,5.5])for(const offset of [0,37.5]){
    const {build,prepare,tiles,t}=site(0);
    t.road=false;
    for(const tile of Object.values(tiles)){
      const {x,y}=hexPixel(tile),a=dir*Math.PI/3;
      tile.river=Math.abs(x*Math.cos(a)+y*Math.sin(a)-offset)<.1;
    }
    const {draw}=prepare();
    for(const type of ['shipyard','fishingDock']){
      build(type,3);
      const d=draw();
      assert(d?.river);
      assert(d.hit?.tile===t.id);
      for(const end of d.posts){
        const depth=(end.x-d.x)*d.nx+(end.y-d.y)*d.ny;
        assert(depth<=9.051);
      }
    }
  }
});
test('shoreline plates have real image crops and roof slots for every district',()=>{
  for(const [name,[image,x,y,w,h]] of Object.entries(FRAMES)){
    const buf=readFileSync(new URL('../assets/paint/'+image+'.webp',import.meta.url));
    if(buf.toString('ascii',12,16)!=='VP8X')continue;
    assert(x>=0&&y>=0&&x+w<=buf.readUIntLE(24,3)+1&&y+h<=buf.readUIntLE(27,3)+1,name);
  }
  const t={building:'city',walls:4,levels:{wall:1},...Object.fromEntries(Object.keys(BUILDINGS).filter(k=>BUILDINGS[k].settlement).map(k=>[k,true]))};
  const expected=districts(t,'dockTown').map(p=>p.family).sort();
  for(const view of ['east','gulf','north','inlet']){
    const rows=districts(t,view);
    assert.deepEqual(rows.map(p=>p.family).sort(),expected);
    assert(rows.every(p=>Number.isFinite(p.y)&&p.x>=p.width*.5&&p.x+p.width*.5<=1000));
  }
});
test('both approaches on every painted span follow the actual road bearing',()=>{
  for(const stone of [true,false])for(let i=0;i<180;i++){
    const angle=i*Math.PI/180,plate=spanView({stone,length:19,angle},.77);
    if(stone&&Math.abs(Math.sin(angle))<.41){assert.equal(plate,null);continue;}
    const {xx,yx,xy,yy,spec:{a,b}}=plate;
    const x=xx*(b[0]-a[0])+xy*(b[1]-a[1]),y=yx*(b[0]-a[0])+yy*(b[1]-a[1]);
    assert(Math.abs(x*Math.sin(angle)-y*Math.cos(angle))<1e-6);
    assert(Math.hypot(x,y)>29);
  }
});
