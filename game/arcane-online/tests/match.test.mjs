import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,existsSync} from 'node:fs';
import {codePattern,makeCode,seat,joinRoom,nextShot,commitShot,result,openRoom,ttl,mayShoot,visibleShots,courseIndex,score,advance,deadline,readyUp,shopOpens} from '../match.mjs';
import {onlinePage,titlePage} from '../golf.mjs';

const stamp={toMillis:()=>Date.now()};
const host=openRoom('alpha','Al',18,stamp);
const match={...host,...joinRoom(host,'beta','Bea',null)};
test('both seats share one course and one seed, with no bot seat',()=>{
  assert.match(makeCode(),codePattern);
  assert.equal(match.seed,host.seed);
  assert.equal(match.course,host.course);
  assert.equal(seat(match,'alpha'),0);
  assert.equal(seat(match,'beta'),1);
  assert.equal(seat(match,'extra'),-1);
  assert.throws(()=>openRoom('host','Host',999,stamp));
  assert.throws(()=>joinRoom(host,'alpha','Al',null));
  assert.throws(()=>joinRoom(match,'extra','Third',null));
  assert.throws(()=>joinRoom({...host,listed:{toMillis:()=>Date.now()-ttl-1}},'beta','Bea',null));
});
const play=(d,uid,total,done)=>({...d,...nextShot(d,uid,d.hole,d[uid==='alpha'?'a':'b'].shots.length,{total,done},stamp)});
test('simultaneous shots share one barrier, reveal after swinging and skip finished golfers',()=>{
  assert.ok(mayShoot(match,0)&&mayShoot(match,1));
  const b=play(match,'beta',1,false);
  assert.deepEqual(visibleShots(b,0),[]);
  assert.throws(()=>play(b,'beta',2,false));
  assert.throws(()=>play(b,'spectator',2,false));
  const both=play(b,'alpha',1,false);
  assert.equal(visibleShots(both,0).length,1);
  assert.ok(mayShoot(both,0)&&mayShoot(both,1));
  assert.throws(()=>nextShot(both,'alpha',0,0,{},stamp));
  const early=play(both,'alpha',2,true);
  assert.ok(!mayShoot(early,0));
  const next=play(early,'beta',2,false);
  assert.ok(mayShoot(next,1));
  assert.equal(visibleShots(next,0).length,2);
  assert.equal(score(next.a),2);
  assert.equal(score(next.b),2);
  assert.equal(play(next,'beta',3,true).phase,'shop');
});
test('simultaneous final putts re-read a rival score committed during the transaction',async()=>{
  let current=match,calls=0;
  await commitShot(async build=>{
    const patch=build(current);
    if(++calls===1){
      current=play(current,'beta',2,true);
      throw Object.assign(Error('stale final score'),{code:'permission-denied'});
    }
    current={...current,...patch};
  },'alpha',0,0,{total:3,done:true},stamp);
  assert.equal(calls,2);
  assert.equal(current.phase,'shop');
  assert.equal(score(current.a),3);
  assert.equal(score(current.b),2);
  assert.equal(current.a.shots.length,1);
});
test('each seat picks its own base golfer and carries that choice across tees',()=>{
  for(const id of [0,1,2]){
    const lobby=openRoom('alpha','Al',26,stamp,id);
    const d={...lobby,...joinRoom(lobby,'beta','Bea',null,2-id)};
    assert.equal(d.a.hero,id);assert.equal(d.b.hero,2-id);
    const shop=play(play(d,'alpha',2,true),'beta',4,true);
    const next=advance(shop,0,Date.now()+126000);
    assert.equal(next.a.hero,id);assert.equal(next.b.hero,2-id);
    assert.equal(courseIndex({...shop,...next}),18);
  }
  for(const invalid of [-1,3,1.5,'1',null]){
    assert.throws(()=>openRoom('alpha','Al',26,stamp,invalid));
    assert.throws(()=>joinRoom(host,'beta','Bea',null,invalid));
  }
});
test('the full two-minute window follows the replay and ends early only on two Ready flags',()=>{
  const d=play(play(match,'alpha',2,true),'beta',4,true);
  d.shopAt={toMillis:()=>1000};
  const start=shopOpens(d),end=deadline(d);
  assert.equal(start,6000);assert.equal(end-start,120000);
  assert.throws(()=>readyUp(d,'alpha',0,start-1));
  assert.throws(()=>readyUp(d,'beta',0,end));
  assert.throws(()=>readyUp(d,'spectator',0,start));
  assert.throws(()=>readyUp(d,'alpha',1,start));
  const ready={...d,...readyUp(d,'alpha',0,start)};
  assert.throws(()=>readyUp(ready,'alpha',0,start));
  assert.equal(advance(ready,0,end-1),null);
  const tee=advance(d,0,end);
  assert.equal(tee.a.ready,false);assert.equal(tee.b.ready,false);
  assert.deepEqual(tee.a.scores,[2]);assert.deepEqual(tee.b.scores,[4]);
  assert.deepEqual(advance({...ready,...readyUp(ready,'beta',0,start)},0,start),tee);
  assert.equal(advance({...d,...tee},0,end),null);
});
test('each starting tee visits nine distinct holes, scores accumulate and no tenth tee exists',()=>{
  for(let first=18;first<27;first++){
    let d={...match,course:first};
    const order=new Set();
    for(let i=0;i<9;i++){
      order.add(courseIndex(d));
      assert.equal(d.hole,i);
      assert.equal(d.phase,'active');
      d=play(play(d,'alpha',2,true),'beta',i===8?3:2,true);
      if(i<8)d={...d,...advance(d,i,Date.now()+126000)};
    }
    assert.equal(order.size,9);
    assert.equal(d.phase,'done');
    assert.equal(score(d.a),18);
    assert.equal(score(d.b),19);
    assert.equal(result(d,0),'You won the nine');
    assert.equal(result(d,1),'Opponent won');
    assert.equal(advance(d,8),null);
    assert.throws(()=>play(d,'alpha',1,true));
  }
});
const build=new URL('../../arcane-open/index.html',import.meta.url);
test('the title offers online servers with and without a campaign save',{skip:!existsSync(build)},()=>{
  const html=readFileSync(build,'utf8');
  const page=titlePage(html,'https://example.org/game/arcane-open/index.html');
  assert.match(page,/parent\.location\.assign\('\/game\/arcane-open\.html\?online=1'\)/);
  assert.match(page,/if\(saved\)items\.unshift\(\['New run',newRun\]\)\s+items\.unshift\(\['Online servers',browseServers\]\)/);
  assert.doesNotMatch(page,/parent\.arcaneDuel|const localStorage =/);
  assert.throws(()=>titlePage(html.replace('function titleKey(k){',''),''),/Unsupported Arcane Open build/);
});
test('the pinned release accepts the online adapter and unrelated builds fail closed',{skip:!existsSync(build)},()=>{
  const html=readFileSync(build,'utf8');
  const online=onlinePage(html,'https://example.org/game/arcane-open/index.html');
  assert.match(online,/<base href="https:\/\/example.org\/game\/arcane-open\/index.html">/);
  assert.match(online,/parent\.arcaneDuel/);
  assert.doesNotMatch(online,/browseServers/);
  assert.doesNotMatch(html,/parent\.arcaneDuel/);
  assert.throws(()=>onlinePage('<html></html>',''),/Unsupported Arcane Open build/);
});
