const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const ratings = import('../profile-ratings.mjs');
const player = {username:'Pip',chatAuthUid:'U1'};
const result = {rating:1032,wins:3,losses:1,draws:1,games:5,lastDelta:-4,bestRating:1040,lastPlayedAt:1000,lastMatchId:'receipt'};
const rated = {...result,version:1,uid:'U1',source:'confirmed'};
const catalog = ['a','b','c','d','e'].map(key=>({key,title:'Game '+key}));
const entry = (game,kind,patch) => ({id:game,data:()=>({username:'Pip',game,kind,uid:'U1',joinedAt:{toMillis:()=>500},...patch})});

test('the actual lobby registry supplies every online game exactly once, including injected and live titles',async()=>{
  const {onlineCatalog}=await ratings;
  const core = fs.readFileSync(process.env.LOBBY_CORE_PATH || path.join(__dirname,'../lobby-core.html'),'utf8');
  const loader = fs.readFileSync(path.join(__dirname,'../lobby.html'),'utf8');
  let html = '';
  await vm.runInNewContext(loader.match(/<script>\s*([\s\S]*?)<\/script>/)[1],{
    fetch:async()=>({ok:true,text:async()=>core}),GameHubLibrary:require('../lobby-library.js'),
    document:{open(){},write(value){html=value;},close(){},body:{}},console
  });
  const games = JSON.parse(JSON.stringify(vm.runInNewContext('('+html.match(/const GAMES = (\[[\s\S]*?\n\s*\]);/)[1]+')')));
  const all = onlineCatalog([...games,...games]).map(game=>game.key);
  assert.deepEqual([...all].sort(),games.filter(g=>g.modes.includes('multi')||g.liveLobbyGame).map(g=>g.key).sort());
  for(const key of ['cat','bannerlands','stonefall','triplefrontier','trashtactics','crowncouncil','turncraft','quipclash','chesswarlord','warrealms','gridbound'])assert.ok(all.includes(key),key);
  assert.ok(!all.includes('underwritten'));
  assert.match(html,/showGameBoard/);
  for(const target of ['publicProfileRanks','profileRanks'])assert.ok(html.includes('renderRankCards($("'+target+'")'));
});

test('links are matched by player, account, and game. External launches and client play counts cannot award a rank',async()=>{
  const {ratingRows}=await ratings;
  const links={docs:[entry('a','lobby'),entry('b','external'),entry('c','lobby',{uid:'X'}),entry('d','online',{game:'a'}),entry('e','online',{username:'Other'})]};
  const rows=ratingRows(catalog,{name:'Pip',base:{...player,gamePlayCounts:{c:123},wins:800},links});
  assert.deepEqual(rows.map(r=>r.state),['Linked','Launched','Unranked','Unranked','Unranked']);
  assert.ok(rows.every(r=>!r.rating));
  assert.equal(rows[0].activity,500);
});

test('profile and leaderboard use the same verified results and reject stale, malformed, or wrong-account scores',async()=>{
  const {ratingRows,leaderboardRow,ladderField}=await ratings;
  for(const patch of [{},{source:'server',rating:0}]){
    const base={...player,ranked:{e:{...rated,...patch}}};
    const [top]=ratingRows(catalog,{name:'Pip',base});
    assert.equal(top.key,'e');
    assert.equal(top.rating.source,patch.source?'Server-rated':'Player-confirmed');
    assert.equal(leaderboardRow('e','Pip',base).score,top.rating.rating);
    assert.equal(leaderboardRow('e','pip',base),null);
    assert.equal(leaderboardRow('b','Pip',base),null);
  }
  for(const patch of [{uid:'other'},{version:0},{wins:7},{rating:-1},{rating:'900'},{source:'client'}]){
    const base={...player,ranked:{a:{...rated,...patch}}};
    assert.equal(leaderboardRow('a','Pip',base),null);
    assert.ok(ratingRows(catalog,{name:'Pip',base}).every(r=>!r.rating));
  }
  assert.equal(ladderField('stonefall'),'ranked.stonefall.rating');
  assert.throws(()=>ladderField('a.b'));
});

test('dedicated ladders retain their original fields. Legacy scores remain separate game records',async()=>{
  const {ratingRows,leaderboardRow,ladderField}=await ratings;
  const base={...player,crowncouncilElo:1700,crowncouncilLastMatchAt:3000,gameStats:{trashTactics:result,turncraft:{mmr:1450,rankedMatches:1}}};
  assert.equal(ladderField('crowncouncil'),'ranked.crowncouncil.rating');
  assert.equal(ladderField('trashtactics'),'gameStats.trashTactics.rating');
  assert.equal(leaderboardRow('crowncouncil','Pip',base),null);
  const confirmed={...base,ranked:{crowncouncil:rated}};
  assert.equal(leaderboardRow('crowncouncil','Pip',confirmed).score,1032);
  const [forge]=ratingRows([{key:'crowncouncil',title:'Faction Forge'}],{name:'Pip',base:confirmed});
  assert.match(forge.record,/1700 Elo/);
  assert.equal(forge.rating.source,'Player-confirmed');
  assert.equal(leaderboardRow('trashtactics','Pip',base).score,1032);
  const titles=['biblegame','chesswarlord','turncraft'].map(key=>({key,title:key}));
  const rows=ratingRows(titles,{name:'Pip',base,bible:{bibleGame:{elo:300}},chess:{chessWarlord:{elo:200}}});
  assert.ok(rows.every(r=>r.record&&!r.rating));
  assert.match(rows.find(r=>r.key==='turncraft').record,/1450 MMR/);
});

test('season lookups require the upgraded service and exact account name and season. No credentials leave the hub',async t=>{
  const {seasonProfile,seasonBoard,ratingRows}=await ratings;
  const body={verified:true,season:'2026-Q4',username:'Pip',ratings:{catandmouse:{...result,season:'2026-Q4'}}};
  let response=body;
  const calls=[];
  t.mock.method(global,'fetch',async(url,options)=>{
    assert.equal(options.credentials,'omit');
    assert.equal(options.redirect,'error');
    assert.ok(!options.headers);
    calls.push(url);
    return {ok:true,json:async()=>response};
  });
  assert.equal(await seasonProfile('Other',player),null);
  assert.equal(calls.length,0);
  const season=await seasonProfile('Pip',player);
  assert.equal(calls[0],'https://hub.catnmice.com/v1/ratings?username=Pip');
  const read=payload=>ratingRows([{key:'cat',title:'Cat & Mouse'}],{name:'Pip',base:player},payload)[0].rating;
  assert.equal(read(season).rating,1032);
  assert.equal(read({...season,season:'2026-Q2'}),null);
  assert.equal(read({...season,username:'Rival'}),null);
  response={...body,verified:false};
  await assert.rejects(seasonProfile('Pip',player));
  response={game:'catandmouse',season:'2026-Q4',players:[{username:'Pip',...result}]};
  await assert.rejects(seasonBoard('cat'));
  response.verified=true;
  assert.equal((await seasonBoard('cat')).rows[0].score,1032);
  assert.equal(calls.at(-1),'https://hub.catnmice.com/v1/leaderboard?game=catandmouse');
});

test('rating filters, pagination, escaping, and opening the correct game work independently of the network',async()=>{
  const {renderRatings}=await ratings;
  const nodes=new Map();
  const target={querySelector(key){if(!nodes.has(key))nodes.set(key,{value:'',querySelectorAll(){return [];}});return nodes.get(key);}};
  const games=[...catalog,{key:'p',title:'Pine'},{key:'q',title:'<b>Quip</b>'}];
  let opened;
  renderRatings(target,games,{name:'Pip',base:{...player,ranked:{q:rated}}},key=>{opened=key;});
  const list=nodes.get('.elo-list'),more=nodes.get('.elo-more'),search=nodes.get('input'),filter=nodes.get('select');
  assert.match(list.innerHTML,/Player-confirmed/);
  assert.match(list.innerHTML,/&lt;b&gt;Quip/);
  assert.match(list.innerHTML,/Peak 1040/);
  assert.match(list.innerHTML,/-4/);
  assert.equal(more.hidden,false);
  more.onclick();
  assert.equal(more.hidden,true);
  filter.value='rated';filter.onchange();
  assert.doesNotMatch(list.innerHTML,/Game a/);
  search.value='other';search.oninput();
  assert.equal(list.innerHTML,'');
  search.value='Qui';search.oninput();
  assert.match(list.innerHTML,/1032/);
  list.onclick({target:{closest:()=>({dataset:{board:'q'}})}});
  assert.equal(opened,'q');
});
