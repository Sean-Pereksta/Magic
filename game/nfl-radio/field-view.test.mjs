import test from 'node:test';
import assert from 'node:assert/strict';
import {fieldPosition,fieldModel,driveRows,driveProgress} from './field-view.mjs';
const competitors=[{homeAway:'home',team:{id:'h',abbreviation:'HOME'}},{homeAway:'away',team:{id:'a',abbreviation:'AWAY'}}];
const point=(team,yards)=>({team:{id:team},yardsToEndzone:yards});
const event=situation=>({status:{type:{state:'in'}},competitions:[{competitors,situation}]});
test('field coordinates stay consistent for both offenses and possession changes',()=>{
 assert.equal(fieldPosition(point('h',70),competitors),30);
 assert.equal(fieldPosition(point('a',30),competitors),30);
 assert.equal(fieldPosition({possessionText:'HOME 22'},competitors),22);
 assert.equal(fieldPosition({possessionText:'AWAY 22'},competitors),78);
 assert.equal(fieldPosition({yardLine:44},competitors),null,'unknown coordinate convention is not guessed');
 assert.equal(fieldPosition({yardsToEndzone:null,team:{id:'h'}},competitors),null);
});
test('completion connects start and end, current spot and first down update from scoreboard',()=>{
 const m=fieldModel(event({possession:'h',possessionText:'HOME 44',distance:10,shortDownDistanceText:'1st & 10'}),{raw:{type:{text:'Pass Reception'},start:point('h',70),end:point('h',56)}});
 assert.deepEqual(m.route,{start:30,end:44,kind:'pass'});assert.equal(m.ball,44);assert.equal(m.target,54);assert.equal(m.direction,1);
});
test('runs, losses, incompletions, penalties and turnovers never invent completed routes',()=>{
 const raw={type:{text:'Rush'},start:point('a',40),end:point('a',44)};
 const m=fieldModel(event(null),{raw});assert.deepEqual(m.route,{start:40,end:44,kind:'run'});assert.equal(m.ball,44);
 for(const text of ['Pass Incompletion','Pass Interception Return','Penalty'])assert.equal(fieldModel(event(null),{raw:{...raw,type:{text}}}).route,null);
 const flipped=fieldModel(event({possession:'h',possessionText:'HOME 44'}),{raw:{...raw,isTurnover:true,end:point('h',56)}});
 assert.equal(flipped.ball,44);assert.equal(flipped.direction,1);assert.equal(flipped.route,null);
});
test('pregame and missing positions show no invented ball; final retains last spot',()=>{
 assert.equal(fieldModel({competitions:[{competitors}],status:{type:{state:'pre'}}},{raw:{end:point('h',50)}}).ball,null);
 assert.equal(fieldModel(event(null)).ball,null);
 assert.equal(fieldModel({...event(null),status:{type:{state:'post'}}},{raw:{end:point('h',0)}}).ball,100);
});

test('red zone and line to gain use current possession from either direction',()=>{
 const first=fieldModel(event({possession:'h',possessionText:'AWAY 20',distance:10}));
 assert.equal(first.redZone,true);
 assert.equal(first.target,90);
 const other=fieldModel(event({possession:'a',possessionText:'HOME 8',distance:10}));
 assert.equal(other.redZone,true);
 assert.equal(other.target,0);
 assert.equal(fieldModel(event({possession:'a',possessionText:'AWAY 8'})).redZone,false);
 assert.equal(fieldModel(event({possessionText:'HOME 8'})).redZone,false);
 assert.equal(fieldModel(event({possession:'h',possessionText:'AWAY 15'}),{raw:{end:{...point('h',25),distance:9}}}).target,null);
});

test('sacks, punts, returns, scoring kicks and penalties have independent movement layers',()=>{
 const play=(text,extra={})=>fieldModel(event(null),{raw:{type:{text},text,start:point('h',35),end:point('h',42),...extra}});
 assert.deepEqual(play('Sack').effect,{kind:'sack',start:65,end:58});
 assert.deepEqual(play('Punt').effect,{kind:'punt',start:65,end:58});
 assert.deepEqual(play('Field Goal Good').effect,{kind:'kick',start:65,end:109});
 assert.equal(play('Field goal is NO GOOD').effect,null);
 assert.equal(play('Penalty declined').effect,null);
 assert.equal(play('Penalty, No Play').effect,null);
 assert.equal(play('Penalty').effect.kind,'penalty');
 assert.equal(play('Pass interception').effect,null,'no recovery position');
 assert.deepEqual(play('Pass interception',{returnStart:point('a',70)}).effect,{kind:'return',start:70,end:58});
 assert.equal(play('Pass intercepted at AWAY 12').effect.start,88);
 assert.equal(play('Rushing touchdown').touchdown,true);
 assert.equal(play('Touchdown overturned').touchdown,false);
});

test('drive history replaces repeats, retains clocks, and never splices unrelated possessions',()=>{
 const drive={id:'1',team:competitors[0].team,start:{period:{number:2},clock:{displayValue:'8:49'},text:'HOME 25'},
  offensivePlays:3,yards:17,timeElapsed:{displayValue:'2:00'},plays:[{text:'Drive begins'}]};
 const rows=driveRows({drives:{previous:[{...drive,id:'0',result:'Punt'},drive],current:{...drive,yards:22}}});
 assert.equal(rows.length,2);
 assert.equal(rows[0].current,true);
 assert.equal(rows[0].stamp,'Q2 8:49');
 assert.equal(rows[0].info,'3 plays · 22 yd · 2:00');
 assert.deepEqual(driveProgress(drive,fieldModel(event({possession:'h',possessionText:'HOME 42'}))),{start:25,end:42,description:'3 plays · 17 yd · 2:00'});
 assert.equal(driveProgress(drive,fieldModel(event({possession:'a',possessionText:'HOME 42'}))),null);
 assert.equal(driveProgress({...drive,result:'Punt'},fieldModel(event({possession:'h',possessionText:'HOME 42'}))),null);
 assert.deepEqual(driveRows({drives:{previous:{}}}),[]);
});
