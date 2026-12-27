import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,existsSync} from 'node:fs';
import {codePattern,makeCode,seat,joinRoom,nextShot,result,openRoom,ttl} from '../match.mjs';
import {onlinePage,titlePage} from '../golf.mjs';

const stamp={toMillis:()=>Date.now()};
const host=openRoom('alpha','Al',18,stamp);
const match={...host,...joinRoom(host,'beta','Bea',stamp,null)};
test('both seats share one course and one seed, with no bot seat',()=>{
  assert.match(makeCode(),codePattern);
  assert.equal(match.seed,host.seed);
  assert.equal(match.course,host.course);
  assert.equal(seat(match,'alpha'),0);
  assert.equal(seat(match,'beta'),1);
  assert.equal(seat(match,'extra'),-1);
  assert.throws(()=>openRoom('host','Host',999,stamp));
  assert.throws(()=>joinRoom(host,'alpha','Al',stamp,null));
  assert.throws(()=>joinRoom(match,'extra','Third',stamp,null));
  assert.throws(()=>joinRoom({...host,listed:{toMillis:()=>Date.now()-ttl-1}},'beta','Bea',stamp,null));
});
test('turns respect the current sequence, skip finished seats and lock results',()=>{
  const play=(d,uid,total,done)=>({...d,...nextShot(d,uid,d.seq,{total,done},stamp)});
  assert.throws(()=>play(host,'alpha',1,false));
  assert.throws(()=>play(match,'beta',1,false));
  const first=play(match,'alpha',2,true);
  assert.equal(first.turn,1);
  const second=play(first,'beta',1,false);
  assert.equal(second.turn,1);
  assert.throws(()=>nextShot(second,'beta',1,{},stamp));
  assert.throws(()=>play(second,'alpha',2,true));
  const end=play(second,'beta',3,true);
  assert.equal(end.phase,'done');
  assert.equal(end.turn,-1);
  assert.equal(result(end,0),'You won the hole');
  assert.equal(result(end,1),'Opponent won');
  assert.equal(result(play(second,'beta',2,true),0),'All square');
  assert.equal(result({...second,phase:'closed'},0),'Opponent conceded');
  assert.throws(()=>play(end,'beta',4,true));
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
