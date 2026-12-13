import test from 'node:test';
import assert from 'node:assert/strict';
import {gameFacts,nextBroadcast,rankGame,radioCommand,rotationPreferences} from './rotation.mjs';

const make=(id,away,home,{period=2,clock='9:15',scores=['0','13'],state='in',detail=clock,situation={}}={})=>{
  const game={id,away,home,state};
  const competitors=[away,home].map((abbreviation,index)=>({team:{id:String(index+1),abbreviation},homeAway:index?'home':'away',score:scores[index]}));
  return gameFacts(game,{status:{type:{state,shortDetail:detail},period,displayClock:clock},competitions:[{competitors,situation}]});
};
const base=make('a','GB','DET');
const late=make('b','CIN','BAL',{period:4,clock:'1:12',scores:['20','24'],situation:{possession:'1',down:4,possessionText:'BAL 8'}});
const overtime=make('c','PIT','CLE',{period:5,scores:['21','21'],situation:{possession:'2',possessionText:'CLE 8'}});
const half=make('d','BUF','KC',{detail:'Halftime'});
const final=make('e','CAR','DEN',{state:'post'});
const next=(options={})=>nextBroadcast({current:'a',facts:[base,half,final,overtime,late],prefs:{mode:'smart'},available:g=>g.home,elapsed:120,...options});
test('late fourth down go-ahead drives outrank ordinary action and respect field orientation',()=>{
 assert.equal(late.red,true);
 assert.equal(late.chasing,true);
 assert.equal(overtime.red,false);
 assert.equal(overtime.yards,92);
 assert.equal(next().game.id,'b');
 assert.match(next().reason,/Bengals at the 8/);
 assert.match(next().reason,/Fourth down/);
 assert.match(next().reason,/go-ahead/);
 assert.equal(next({current:'b'}),null);
 assert.equal(next({skipped:['b']}).game.id,'c');
 assert.equal(next({available:g=>g.id==='c'?g.away:null}).teamId,'PIT');
 assert.equal(next({available:()=>null}),null);
});
test('only live games, streams in rotation and eligible modes can switch',()=>{
 assert.deepEqual(rotationPreferences({mode:'toString',interval:0,locked:1}),{mode:'manual',interval:120,locked:false});
 assert.equal(next({current:'not-followed'}),null);
 assert.equal(next({prefs:{mode:'manual'}}),null);
 assert.equal(next({prefs:{mode:'smart',locked:true}}),null);
 assert.equal(next({elapsed:74}),null);
 assert.equal(next({facts:[base,half,final]}),null);
 assert.equal(next({prefs:{mode:'favorites'},favorites:['PIT']}).game.id,'c');
 assert.equal(next({prefs:{mode:'scoring'}}).game.id,'b');
 assert.equal(next({prefs:{mode:'fourth'}}).game.id,'b');
 assert.equal(next({prefs:{mode:'close'}}).game.id,'b');
 assert.equal(next({facts:[base,make('x','NYJ','CHI')],following:['x']}).game.id,'x');
 const near=make('z','BUF','KC',{situation:{yardsToEndzone:34}});
 assert.equal(near.red,false);
 assert.ok(rankGame(near,'scoring'));
 assert.equal(rankGame(near,'close'),null);
 assert.equal(rankGame(near,'fourth'),null);
 assert.equal(rankGame(near,'favorites'),null);
});
test('timed mode follows saved order through wrap and honors interval',()=>{
 const prefs=rotationPreferences({mode:'timed',interval:120});
 assert.equal(next({prefs,elapsed:119}),null);
 assert.equal(next({prefs}).game.id,'c');
 assert.equal(next({prefs,current:'b'}).game.id,'a');
});
test('missing or invalid scores never imply a tie or invent a score',()=>{
 const missing=make('missing','BUF','KC',{scores:['',null]});
 assert.equal(missing.close,false);
 assert.doesNotMatch(radioCommand('Bills score',{facts:[missing]}).message,/null|undefined|Bills 0/);
});
test('natural command forms route to radio controls and keep ordinary commands intact',()=>{
 assert.equal(radioCommand('Play the Bengals game.'),null);
 assert.equal(radioCommand('Pause'),null);
 assert.deepEqual(radioCommand('Switch to the next game.'),{cycle:1});
 assert.deepEqual(radioCommand('Previous game'),{cycle:-1});
 assert.deepEqual(radioCommand('Only announce touchdowns.'),{alert:{mode:'touchdowns',enabled:true}});
 assert.deepEqual(radioCommand('Repeat the last play.'),{alert:{repeat:true}});
 assert.deepEqual(radioCommand('Turn off announcements.'),{alert:{enabled:false}});
 assert.deepEqual(radioCommand('Unmute alerts'),{alert:{enabled:true}});
 assert.deepEqual(radioCommand('Lock this game.'),{locked:true});
 assert.deepEqual(radioCommand('Stay here.'),{stay:true});
 assert.deepEqual(radioCommand('Mute announcements for five minutes.'),{alert:{muteMinutes:5}});
 assert.deepEqual(radioCommand('Resume rotation.'),{locked:false});
});
test('voice queries use scoreboard, not the playing game by default',()=>{
 const ask=text=>radioCommand(text,{facts:[base,late,overtime,final],current:base.game}).message;
 assert.match(ask('What’s the Browns score?'),/Steelers 21, Browns 21/);
 assert.match(ask('What is the score?'),/Packers 0, Lions 13/);
 assert.match(ask('Which games are close?'),/Bengals 20.*Steelers 21/);
 assert.doesNotMatch(ask('Which games are close?'),/Packers/);
 assert.match(ask('Who is in the red zone?'),/Bengals in the red zone/);
 assert.match(ask('Give me a league update.'),/Packers 0.*Bengals 20.*Steelers 21/);
 assert.doesNotMatch(ask('Give me a league update.'),/Panthers/);
});
test('voice player and fantasy answers use reported game stats and disambiguate names',()=>{
 const p={name:'Ja’Marr Chase',categories:{receiving:{YDS:104,REC:5},rushing:{YDS:-3}},points:15.1};
 const dashboard={rows:[p],selected:[p],total:15.1};
 const ask=text=>radioCommand(text,{dashboard}).message;
 assert.match(ask('How many yards does Chase have?'),/Chase has -3 rushing yards and 104 receiving yards/);
 assert.match(ask('How many receiving yards does Ja’Marr Chase have?'),/has 104 receiving/);
 assert.match(ask('Read my fantasy scores.'),/Estimated total, 15.1 points/);
 assert.match(ask('How many catches does Chase have?'),/5 receptions/);
 assert.match(ask('How many passing yards does Chase have?'),/No reported/);
 dashboard.rows.push({name:'Chase Brown',categories:{}});
 assert.match(ask('How many yards does Chase have?'),/More than one match/);
 assert.match(ask('How many yards does Chase Brown have?'),/No reported/);
});
