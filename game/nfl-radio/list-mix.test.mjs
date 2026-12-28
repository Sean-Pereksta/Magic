import test from 'node:test';
import assert from 'node:assert/strict';
import {mixRule,mixPlayers,mixGames,listCommand} from './list-mix.mjs';
import {createRadio} from './radio-api.mjs';
import {shouldAnnouncePlay} from './play-formatter.mjs';
import {readPlayByPlaySettings} from './play-settings.mjs';
const groups=[
  {id:'a',name:'Home Team',announce:true,players:['11','22']},
  {id:'b',name:'Bench',announce:true,players:['22','33']},
  {id:'c',name:'Other',announce:false,players:['44']}
];
test('a list-only mix ignores conflicting picks and per-game all-play overrides but honors mute',()=>{
  const ids=mixPlayers(groups);
  assert.deepEqual(ids,['11','22','33']);
  const settings=mixRule({mode:'every',selectedPlayerIds:['44'],playTypes:['touchdown']},ids);
  const play=id=>({id:'1',text:'A.Runner runs for 4 yards.',participants:[{athlete:{id}}]});
  assert.equal(shouldAnnouncePlay(play('22'),settings),true);
  assert.equal(shouldAnnouncePlay(play('44'),settings),false);
  assert.equal(shouldAnnouncePlay(play('22'),mixRule({mode:'off'},ids)),false);
  assert.equal(shouldAnnouncePlay(play('22'),mixRule(settings,[])),false);
  const stored=readPlayByPlaySettings({getItem:()=>'{"listOnly":true,"mode":"players","enabled":true}'});
  assert.equal(stored.listOnly,true);
});
test('new weekly IDs match saved teams and spoken commands require complete list names',()=>{
  const game=(id,teams)=>({id,competitions:[{competitors:teams.map(abbreviation=>({team:{abbreviation}}))}]});
  assert.deepEqual(mixGames([game(55,['DET','GB']),game(56,['CIN','DAL'])],[{team:'GB'},{team:'DET'}]),['55']);
  assert.deepEqual(listCommand('Play lists Home team and Bench!',groups),['a','b']);
  assert.deepEqual(listCommand('Play list other',groups),['c']);
  assert.deepEqual(listCommand('Play list Bench and unknown',groups),[]);
  assert.equal(listCommand('Play Lions',groups),null);
});
test('API combines lists and stops without replaying initial, corrected or unrelated plays',async t=>{
  t.mock.timers.enable({apis:['setTimeout']});
  const calls=[],errors=[],plays=[];
  const add=(id,player)=>plays.push({id,text:'A.Runner runs for 4 yards.',participants:[{athlete:{id:player}}]});
  add('p1','11');
  const radio=createRadio({fetcher:async url=>({ok:true,json:async()=>url.includes('/summary')?{plays:[...plays]}:
    {events:[{id:'1',status:{type:{state:'in'}},competitions:[{situation:{lastPlay:plays.at(-1)}}]}]}})});
  const stop=radio.subscribe({gameIds:['1'],lists:[['11'],['11','22']],onPlay:p=>calls.push(p.key),onError:e=>errors.push(e)});
  const flush=()=>new Promise(resolve=>setImmediate(resolve));
  await flush();add('p2','22');add('p3','44');add('p4','11');
  t.mock.timers.tick(5000);await flush();
  plays.at(-1).text='Corrected play for 3 yards.';
  t.mock.timers.tick(5000);await flush();
  stop();add('p5','11');t.mock.timers.tick(5000);await flush();
  assert.deepEqual(errors,[]);assert.deepEqual(calls,['id:p2','id:p4']);
});
