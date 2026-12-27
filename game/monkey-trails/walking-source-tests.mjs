import test from 'node:test';
import assert from 'node:assert/strict';
import {WalkingSource} from './walking-source.mjs';
import {MotionFilter} from './gps.mjs';

function create(){
  let now=20000;
  const changed=[],failed=[];
  const sensor=()=>({active:false,filter:new MotionFilter(),
    start(options){assert.equal(options.wakeLock,false);this.active=true;},
    stop(){this.active=false;this.filter.reset();}
  });
  const gps=sensor(),treadmill=sensor();
  const relay=new WalkingSource({gps,treadmill},{changed:source=>changed.push(source),failed:(source,why)=>failed.push([source,why]),now:()=>now});
  const sample=(t,lat=0,accuracy=5)=>{
    const fix=gps.filter.accept({timestamp:t,coords:{latitude:lat,longitude:0,accuracy}},Math.max(now,t));
    return relay.observe('gps',fix)?fix.meters:0;
  };
  return {relay,gps,treadmill,changed,failed,sample};
}

test('fresh GPS handoff anchors AFTER the last credited step and never bills the candidate segment',async()=>{
  const {relay,changed,sample,gps,treadmill}=create();
  await relay.start('treadmill',false);
  await relay.request('gps');
  assert.equal(sample(20000),0);
  assert.equal(relay.observe('treadmill',{meters:.762,timestamp:24500}),true);
  assert.equal(sample(24000,.00004),0);
  assert.equal(relay.owner,'treadmill');
  assert.equal(sample(24000,.00004),0);
  assert.equal(sample(28000,.00015),0);
  assert.equal(relay.owner,'gps');
  assert.equal(gps.filter.anchor.t,28000);
  assert.equal(treadmill.active,false);
  assert.equal(relay.observe('treadmill',{meters:.762,timestamp:30000}),false);
  assert.ok(Math.abs(sample(36000,.00025)-11.12)<.1);
  assert.deepEqual(changed,['gps']);
  relay.stop();
});

test('weak, cancelled and denied candidates leave the original tracker running',async()=>{
  const {relay,failed,sample,gps,treadmill}=create();
  await relay.start('treadmill',false);
  await relay.request('gps');sample(20000);sample(24000,.0001,100);
  assert.equal(relay.owner,'treadmill');relay.cancel();
  assert.equal(gps.active,false);
  gps.start=()=>{throw Error('Location denied');};
  await relay.request('gps');
  assert.equal(treadmill.active,true);
  assert.deepEqual(failed,[['gps','Location denied']]);
  relay.stop();
  assert.equal(relay.active,false);
});

test('stopping a walk invalidates pending sensors, callbacks and permission results',async()=>{
  const {relay,gps,treadmill,failed}=create();
  await relay.start('gps',false);
  let reject;
  treadmill.start=()=>new Promise((_,r)=>reject=r);
  const request=relay.request('treadmill');
  relay.stop();reject(Error('Denied'));await request;
  assert.deepEqual(failed,[]);
  assert.equal(gps.active||treadmill.active,false);
  assert.equal(relay.observe('treadmill',{ready:true,timestamp:22000}),false);
  assert.equal(relay.pending,null);
  assert.equal(relay.owner,null);
});

test('GPS continues until a genuine motion sample arrives, including repeated toggle taps',async()=>{
  const {relay,changed,treadmill}=create();
  await relay.start('gps',false);
  await relay.request('treadmill');
  relay.observe('treadmill',{reason:'Waiting'});
  assert.equal(relay.owner,'gps');
  await relay.request('gps');
  assert.equal(treadmill.active,false);
  await relay.request('treadmill');
  assert.equal(relay.observe('gps',{meters:6,timestamp:20500}),true);
  assert.equal(relay.observe('treadmill',{ready:true,timestamp:23000}),false);
  assert.deepEqual(changed,['treadmill']);
  assert.equal(relay.observe('treadmill',{meters:.762,timestamp:23500}),true);
  assert.equal(relay.observe('treadmill',{meters:.762,timestamp:23500}),false);
  relay.stop();
});
