import {test} from 'node:test';
import assert from 'node:assert/strict';
import {existsSync} from 'node:fs';
import * as C from './core.mjs';
import * as Book from './chronicle.mjs';
import * as UI from './chronicle-ui.mjs';
import * as Region from './regional-adventures.mjs';
import * as J from './journeys.mjs';
import {LANDS} from './lands.mjs';
import {districtPost,streetFor} from './district-post.mjs';

function ready(){
  const s=C.newSave('Post','capuchin','practice',314);
  s.world.totalDistance=310000;
  C.landProgress(s);
  const a=Region.normalizeAdventures(s);
  for(const region of Region.REGION_ADVENTURES){
    const row=a.regions[region.id];
    row.claimed=region.steps.slice(0,4).map(t=>t.id);
    row.stepId=region.steps[4].id;
  }
  return C.validate(s);
}
const reload=s=>C.validate(JSON.parse(JSON.stringify(s)));

test('both decisions in every district change the walk, the picture and the letter',()=>{
  const pictures=new Set(),places=new Set(),letters=new Set();
  for(const choice of [0,1]){
    let s=ready();
    for(const [i,{id}] of LANDS.entries()){
      assert.equal(districtPost(s,i),null);
      const key=Book.pageKey(i,Book.CHOICE);
      const scene=Book.decide(s,key,choice);
      assert.equal(scene.post.feet,500);
      assert.equal(scene.post.delivered,false);
      assert.throws(()=>Book.readLetter(s,i),/Walk/);
      assert.equal(UI.mailLink(scene.post,'walk'),'');
      const ahead=J.nextPainting(J.journeyView(s,id));
      J.recordJourney(s,id,J.STAGE+1);
      const p=J.journeyView(s,id);
      assert.equal(p.stage,1);
      assert.equal(p.changed,true);
      assert.deepEqual(ahead,p.painting);
      assert.equal(p.where,scene.post.place);
      assert.equal(p.painting[0],scene.post.sheet);
      assert.equal(p.painting[1],scene.post.tile);
      assert.ok(existsSync(new URL('./paint/'+p.painting[0]+'.webp',import.meta.url)));
      pictures.add(p.painting[0]+'/'+p.painting[1]);
      places.add(p.where);
      assert.ok(p.painting[2].length>17);
      for(let n=1;n<=160;n++){
        const pose=J.pathPoint(p.painting[2],n/160);
        const previous=J.pathPoint(p.painting[2],(n-1)/160);
        assert.ok(pose.y<=previous.y&&pose.x>0&&pose.x<100);
      }
      J.recordJourney(s,id,J.STAGE-1.01);
      assert.equal(districtPost(s,i).feet,1);
      assert.throws(()=>Book.readLetter(s,i),/Walk/);
      J.recordJourney(s,id,.01);
      s=reload(s);
      const letter=districtPost(s,i);
      assert.equal(letter.read,false);
      assert.equal(letter.delivered,true);
      assert.match(UI.mailLink(letter,'walk'),/New letter from/);
      const before=structuredClone(s);
      const first=Book.readLetter(s,i);
      assert.equal(first.choice,choice);
      assert.match(UI.letter(first),/Your decision/);
      letters.add(first.paragraphs.join(' '));
      assert.ok(Book.readLetter(s,i).read);
      before.meta.chronicle.postRead|=1<<i;
      assert.deepEqual(s,before);
      assert.equal(UI.mailLink(districtPost(s,i),'walk'),'');
      s=reload(s);
      assert.ok(Book.journal(s).entries[i].post.read);
      assert.throws(()=>Book.decide(s,key,1-choice),/already/);
    }
    assert.equal(s.meta.chronicle.postRead,(1<<LANDS.length)-1);
    assert.match(UI.library(s),/Letters from home · 13 \/ 13/);
  }
  for(const list of [pictures,places,letters])assert.equal(list.size,26);
});

test('a decision during a crossing never replaces the path underfoot or sends mail early',()=>{
  const {id}=LANDS[0],s=ready();
  J.recordJourney(s,id,J.STAGE);
  const before=J.journeyView(s,id);
  assert.equal(before.stage,1);
  Book.decide(s,Book.CHOICE,1);
  const after=J.journeyView(s,id);
  assert.deepEqual(after.painting,before.painting);
  assert.equal(after.changed,false);
  assert.equal(after.mail.first,1);
  assert.equal(after.mail.feet,1000);
  for(let round=1;round<=4;round++){
    J.recordJourney(s,id,J.JOURNEY);
    const p=J.journeyView(s,id);
    assert.equal(p.changed,round===1||round===4);
    assert.equal(p.mail.delivered,round>1);
    if(round===1)assert.throws(()=>Book.readLetter(s,0));
  }
  assert.equal(Book.readLetter(s,0).sender,'Nera');
});

test('legacy decisions start on the next available crossing and reject premature receipts',()=>{
  const {id}=LANDS[0],s=ready();
  Book.decide(s,Book.CHOICE,0);
  J.recordJourney(s,id,J.JOURNEY*19+J.STAGE+12);
  delete s.meta.chronicle.routes;
  s.meta.chronicle.postRead=8191;
  const v=reload(s);
  assert.equal(v.meta.chronicle.postRead,0);
  assert.deepEqual(v.meta.chronicle.routes,{[id]:20});
  assert.equal(J.journeyView(v,id).changed,false);
  J.recordJourney(v,id,J.JOURNEY);
  assert.equal(J.journeyView(v,id).changed,true);
  J.recordJourney(v,id,J.STAGE);
  assert.equal(Book.readLetter(v,0).place,streetFor(0,0).place);
  assert.equal(districtPost(v,1),null);
  assert.throws(()=>Book.readLetter(v,1));
  assert.throws(()=>Book.readLetter(v,'0'));
});
