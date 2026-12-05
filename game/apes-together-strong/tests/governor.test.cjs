'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const path=require('node:path');
function setup(){
 const env={ATSKingdom:class{},ATSRenderer:class{},ATSKingdomFocus:{},ATSKingdomUI:{}};
 env.window=env;
 vm.runInNewContext(fs.readFileSync(path.join(__dirname,'../cities.js'),'utf8'),env);
 const s={id:'town',population:24,housing:32,food:150,wood:50,policy:'forage',
  expeditionSettings:{priority:'wood'},projects:[],structures:[]};
 const people=[{id:1,hp:10,veteran:true},{id:2,hp:20,trainingLevel:2},{id:3,hp:10,trainingLevel:1}];
 const events=[];
 const g={settlementMembers:new Map([[s.id,people]]),kingdom:{event:(_,kind)=>events.push(kind)},
  colonies:{queue:(v,kind)=>v.projects.push({kind})}};
 return {api:env.ATSCities,g,s,people,events};
}
test('appointment validates residents, preserves ID types and restores manual orders after replacement',()=>{
 const {api,g,s,people}=setup();
 people[2].divisionId='busy';
 people[2].general=true;
 assert.equal(api.appoint(g,s,3).ok,false);
 assert.equal(api.appoint(g,s,'1').ok,true);
 assert.equal(s.governorId,1);
 assert.equal(api.governorStatus(g,s).focus,'auto');
 assert.equal(s.policy,'fortify');
 api.appoint(g,s,2);
 api.appoint(g,s,null);
 assert.equal(s.governorId,null);
 assert.equal(s.policy,'forage');
 assert.equal(s.expeditionSettings.priority,'wood');
});
test('preselected priorities persist across emergencies, save round trips and vacancy',()=>{
 const {api,g,s,people,events}=setup();
 api.setFocus(g,s,'supply');
 assert.equal(s.expeditionSettings.priority,'wood');
 api.appoint(g,s,1);
 assert.equal(s.expeditionSettings.priority,'food');
 api.setFocus(g,s,'defense');
 assert.equal(s.policy,'fortify');
 assert.equal(s.expeditionSettings.priority,'wood');
 assert.equal(api.setFocus(g,s,'invalid').ok,false);
 const restored=JSON.parse(JSON.stringify(s));
 restored.food=0;restored.attack=true;
 api.govern(g,restored);
 assert.equal(restored.policy,'fortify');
 restored.attack=false;api.govern(g,restored);
 assert.equal(restored.policy,'forage');
 assert.equal(restored.expeditionSettings.priority,'food');
 restored.food=100;api.govern(g,restored);
 assert.equal(restored.policy,'fortify');
 people[0].hp=0;api.govern(g,restored);api.govern(g,restored);
 assert.equal(restored.governorId,null);
 assert.equal(restored.policy,'forage');
 assert.equal(restored.governorFocus,'defense');
 assert.deepEqual(events,['vacancy']);
});
test('growth and industry queue distinct projects once and pause during emergencies',()=>{
 const {api,g,s}=setup();
 api.appoint(g,s,1);
 assert.equal(s.projects.length,0);
 s.attack=true;
 api.setFocus(g,s,'growth');
 assert.equal(s.projects.length,0);
 s.attack=false;api.govern(g,s);api.govern(g,s);
 assert.deepEqual(s.projects,[{kind:'hut'}]);
 s.wood=0;api.setFocus(g,s,'industry');
 assert.equal(s.projects.length,1);
 assert.match(api.governorStatus(g,s).reason,/8 more timber/);
 s.wood=10;api.govern(g,s);api.govern(g,s);
 assert.deepEqual(s.projects,[{kind:'hut'},{kind:'workShelter'}]);
 s.projects.pop();s.structures.push({kind:'workShelter',hp:40});
 api.govern(g,s);
 assert.equal(s.projects.length,1);
});
