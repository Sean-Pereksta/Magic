// Appearance is a pair of numeric asset IDs. Reward eligibility always comes
// from protected match records, never a submitted list of achievements.
const art = '/lobby/assets/nexus/';
const boards = {
  trash: {title:'Trash Tactics', key:'trashtactics', image:'/game/trash-tactics/assets/lobby-tile.jpg', field:'gameStats.trashTactics.rating'},
  forge: {title:'Faction Forge', key:'crowncouncil', image:'/lobby/assets/faction-forge-lobby.webp', field:'crowncouncilElo'},
  wins: {title:'All games · Wins', field:'wins'}
};
const rewards = [
  ['Box Knight','Brass Leaf',1200,'Gold','#ffcf70'],
  ['Tin Bandit','Turquoise Gear',1400,'Platinum','#72e1ce'],
  ['Volt King','Volt Shard',1650,'Diamond','#8dbaff'],
  ['Sun Queen','Solar Crown',1600,'Gold','#ffac4d'],
  ['Frost Oracle','Ice Spire',2000,'Diamond','#97d5ff'],
  ['Eclipse','Starfall',2500,'Masters','#d698ff']
];
const starters = ['Mouse','Cat','Owl','Fox','Frog','Wolf','Lion','Raccoon','Rabbit'];
const integer = x => Number.isSafeInteger(x) && x >= 0;
const num = x => integer(x) ? x.toLocaleString('en-US') : '—';
const gameFor = index => index < 3 ? 'trash' : 'forge';
const fmt = n => n == null ? 'Unranked' : num(n)+' Elo';

export function ladderStats(profile, mode) {
  const trash = mode === 'trash', forge = mode === 'forge';
  const record = (trash ? profile?.gameStats?.trashTactics : forge ? profile?.crowncouncilRanked : null) || {};
  const raw = trash ? record.rating : forge ? profile?.crowncouncilElo : profile?.wins;
  const score = integer(raw) && (!trash || record.games > 0) ? raw : null;
  const peak = Math.max(score || 0, (!trash || record.games > 0) && integer(record.bestRating) ? record.bestRating : 0);
  const levels = trash
    ? [[1900,'Master','#ed92d7'],[1650,'Diamond','#8dbaff'],[1400,'Platinum','#72e1ce'],[1200,'Gold','#f8ce73'],[1000,'Silver','#c3d2df'],[0,'Bronze','#dc9d79']]
    : [[3000,'Grandmaster','#f9d776'],[2500,'Masters','#d698ff'],[2000,'Diamond','#97d5ff'],[1600,'Gold','#ffac4d'],[1300,'Silver','#c3d2df'],[0,'Bronze','#dc9d79']];
  const [,tier,color] = score == null || mode === 'wins' ? [0,'Unranked','#a5a8b8'] : levels.find(([min])=>score>=min);
  return {score,peak,tier,color,games:record.games,wins:record.wins};
}

export function earned(profile, index) {
  return integer(index) && index < rewards.length && ladderStats(profile, gameFor(index)).peak >= rewards[index][2];
}
export function appearance(profile) {
  const {portrait:p, border:b} = profile?.nexus || {};
  return {
    portrait: integer(p) && (p < 9 || earned(profile,p-9)) ? p : (p===-1 || (profile?.avatar && profile.avatar !== '🎮') ? -1 : 0),
    border: earned(profile,b) ? b : -1
  };
}
function face(p,b,fallback='') {
  const index = p < 9 ? p : p-9;
  const sprite = p < 9 ? 'starters' : 'rewards';
  const style = p < 0 ? '' : `background-image:url(${art}${sprite}.webp);background-position:${index%3*50}% ${Math.floor(index/3)*(p<9?50:100)}%;background-size:300% ${p<9?300:200}%`;
  return `<span class="ni-portrait"><span class="ni-face" style="${style}">${p<0?fallback:''}</span>${b<0?'':`<span class="ni-frame" style="background-image:url(${art}frame${b}.webp)"></span>`}</span>`;
}
// 'fallback' must already be escaped by the caller's legacy avatar renderer.
export function portraitHTML(data,fallback='') {
  const {portrait,border}=appearance(data);
  return face(portrait<0 && !fallback?0:portrait,border,fallback);
}

// Reuse the hub's live controls. Moving the nodes retains their listeners,
// pending proposals and selected leaderboard when the featured board redraws.
export function placeGamePanels(doc) {
  const get=id=>doc.getElementById(id);
  const reviews=get('matchConfirmations');
  const ratings=get('profileRanks').closest('.card');
  const slot=get('ni-game-panels');
  if(reviews)slot.append(reviews);
  slot.append(ratings);
  const heading=get('ladderGame')?.closest('.section-head');
  const entries=get('leaderboardEntries');
  if(!heading||!entries)return;
  const wrapper=heading.closest('details.arcade-more');
  heading.querySelector('.section-title').textContent='All game standings';
  const board=doc.createElement('section');
  board.id='ni-all-boards';
  board.setAttribute('aria-label','All game standings');
  board.append(heading,entries);
  get('view-rankings').append(board);
  if(wrapper&&!wrapper.querySelector(':scope > :not(summary)'))wrapper.remove();
}

export function mountIdentity(api) {
  const {db, icon, escapeHtml:esc, showView, showGame, viewPublicProfile, openAccount, avatarMarkup}=api;
  const $=id=>document.getElementById(id);
  const myself=()=>api.user()||{};
  const sdk=()=>api.firestore || import('https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js');
  const profile=$('profileContent'), ranking=$('view-rankings');
  const featured=document.createElement('section');
  featured.id='ni-featured';
  ranking.append(featured);
  const legacy=d=>avatarMarkup(d?.avatar||'🎮');
  const size=(s,html)=>`<span class="ni-size" style="--ni-size:${s}px">${html}</span>`;
  const avatar=(d,s)=>size(s,portraitHTML(d,legacy(d)));
  const tier=stats=>`<span class="ni-tier" style="--tier:${stats.color}">${icon('Gem',20)}${stats.tier}</span>`;
  const cover=mode=>`<img src="${boards[mode].image}" alt="">`;
  const link=(action,text)=>`<button type="button" class="ni-link" data-ni="${action}">${text} ${icon('ArrowRight',17)}</button>`;
  const selected=(a,b)=>`aria-pressed="${a===b}"`;
  let page='', name='', live=null, sub='overview', selectedId=1, kind='portrait', saving=false;
  let mode='trash', sequence=0, sessionSeq=0, positions=0, stop, records=[], cursor=null, more=false, offset=0;
  const observedPositions=new Map();
  const me=()=>({...myself().profile,...live});
  const markup=(id,html)=>{ const node=$(id); if(node)node.innerHTML=html; };

  // Keep original inputs, profile editor, password recovery and admin handlers.
  const originalHero=profile.querySelector('.profile-hero');
  const originalCards=profile.querySelector('.profile-layout');
  const originalStrip=profile.querySelector('.player-strip');
  const originalStats=profile.querySelector('.profile-stats');
  const info=profile.querySelector('.profile-info');
  const handle=$('profileHandle');
  info.insertBefore(handle,$('profileBio'));
  originalStrip.append($('profileLogoutBtn'));
  $('editProfileBtn').innerHTML=icon('Pencil',18)+' Edit profile';
  const panel=document.createElement('div');
  panel.className='ni-shell';
  panel.innerHTML=`<div class="ni-tabs">
    ${[['overview','Overview'],['rewards','Portraits & borders'],['favorites','Favorites'],['settings','Account settings']].map(([id,title])=>`<button data-ni="${id}">${title}</button>`).join('')}
    </div>
    <div id="ni-overview">
      <div class="ni-columns">
        <div><div class="ni-heading"><h2>Reward ladders</h2>${link('rankings','View rankings')}</div><div id="ni-ranks"></div></div>
        <div><div class="ni-heading"><h2>Next unlock</h2>${link('rewards','All rewards')}</div><div id="ni-next"></div></div>
      </div>
      <div id="ni-game-panels"></div>
      <div class="ni-heading"><h2>Recently played</h2>${link('history','Full history')}</div><div id="ni-recent"></div>
      <details id="ni-history"><summary>Play history</summary></details>
    </div>
    <div id="ni-settings"></div><div id="ni-favorites"></div><div id="ni-rewards"></div>`;
  originalHero.after(panel);
  $('ni-settings').append(originalStrip,originalStats,$('profileDetails').closest('.card'),$('adminMembersPanel'));
  $('ni-favorites').append($('profileFavorites').closest('.card'));
  placeGamePanels(document);
  $('ni-history').append($('profileRecent').closest('.card'));
  originalCards.remove();
  profile.classList.add('ni-profile');

  function displayAvatar(){
    const d=me(), node=$('profileAvatar'), {portrait,border}=appearance(d);
    node.innerHTML=portraitHTML(d,legacy(d));
    node.classList.remove('trash-tactics-ranked');
    if(portrait<0)delete node.dataset.nexusPortrait;else node.dataset.nexusPortrait=portrait;
    if(border<0)delete node.dataset.nexusBorder;else node.dataset.nexusBorder=border;
  }
  function rankSummary(d){
    const all=['trash','forge'];
    markup('ni-ranks',all.map(key=>{
      const stats=ladderStats(d,key);
      const detail=integer(stats.games)&&stats.games?`${num(stats.wins)} wins in ${num(stats.games)} games`:stats.score==null?'Play a ranked match':'View standings';
      return `<button class="ni-card ni-stat" data-ni="board" data-mode="${key}">
        ${cover(key)}<span><strong>${boards[key].title}</strong><small>${detail}</small></span>
        ${tier(stats)}<span class="ni-elo"><strong>${num(stats.score)}</strong><small>Elo</small></span>
        <strong id="ni-position-${key}" class="ni-place">${icon('ArrowUpRight',19)}</strong></button>`;
    }).join(''));
    const upcoming=rewards.map(([, ,goal],id)=>{
      const stats=ladderStats(d,gameFor(id));
      return {id,left:goal-(stats.score??1000),stats};
    }).filter(({id})=>!earned(d,id)).sort((a,b)=>a.left-b.left)[0];
    if(!upcoming){markup('ni-next',`<button class="ni-card ni-goal" data-ni="rewards">${size(100,face(14,5))}<span><strong>Collection complete</strong><small>Try a new combination</small></span></button>`);return}
    const {id,left,stats}=upcoming,[portrait,,goal,title,color]=rewards[id];
    const first=id%3===0?1000:rewards[id-1][2];
    const pct=Math.max(0,Math.min(100,100*((stats.score??first)-first)/(goal-first)));
    markup('ni-next',`<button class="ni-card ni-goal" style="--t:${color}" data-ni="goal" data-pick="${id}">
      ${size(122,face(9+id,id))}<span><b>${boards[gameFor(id)].title}</b><strong>${portrait}</strong>
      ${stats.score==null?'Reach '+title:num(left)+' Elo to '+title}
      <span class="ni-progress"><i style="width:${pct}%"></i></span><small>${stats.score==null?'Unranked':num(stats.score)} / ${num(goal)} Elo</small></span></button>`);
  }

  function recent(){
    const entries=(api.recent()||[]).map(item=>api.getGame(typeof item==='string'?item:item?.key)).filter(Boolean).slice(0,4);
    markup('ni-recent',entries.length?entries.map(g=>{
      const image=g.key==='cat'?art+'chase.webp':g.imagePath;
      return `<button class="ni-card" data-ni="game" data-key="${esc(g.key)}">${image?`<img loading="lazy" src="${esc(image)}" alt="">`:icon('Sparkles',25)}<strong>${esc(g.title)}</strong>${icon('ArrowUpRight',18)}</button>`;
    }).join(''):'<p>Games you play will appear here.</p>');
  }
  function drawProfile(){
    if(!name)return;
    displayAvatar();
    for(const node of panel.querySelectorAll('.ni-tabs button'))node.setAttribute('aria-pressed',node.dataset.ni===sub);
    for(const key of ['overview','settings','favorites','rewards'])$('ni-'+key).hidden=key!==sub;
    originalHero.hidden=sub==='rewards';
    panel.querySelector('.ni-tabs').hidden=sub==='rewards';
    if(sub==='rewards')renderCollection();
    if(sub==='overview'){
      rankSummary(me());recent();
      if(page==='profile')loadPositions();
    }
  }
  function switchTab(next,resetScroll=true){
    sub=next;
    drawProfile();
    if(resetScroll)profile.scrollIntoView({block:'start'});
  }

  function renderCollection(){
    const d=me(), current=appearance(d), borderMode=kind==='border';
    const pick=selectedId;
    const value=borderMode?pick:pick+9;
    const label=borderMode?'border':'portrait';
    const owned=pick<0||earned(d,pick);
    const on=current[kind]===value;
    const [portrait,frame,goal,title,color]=rewards[pick]||[starters[value]||'Profile icon','No border',0,'Starter','#a3a9be'];
    const portraitId=borderMode?current.portrait:value;
    const borderId=borderMode?value:current.border;
    const options=borderMode?['None']:[...starters,'Profile icon'];
    const chip=(p,b)=>face(p,b,legacy(d));
    const tool=(j,text,inner,locked=false,tag='')=>`<button class="ni-card ni-option" data-ni="pick" data-pick="${j}" ${selected(pick,j)} aria-label="${text} ${tag}${locked?', locked':''}">
      ${inner}<strong>${text}</strong><span>${tag}</span>
      ${locked?icon('LockKeyhole',18):current[kind]===(borderMode?j:j+9)?icon('Check',19):''}</button>`;
    markup('ni-rewards',`<button class="ni-back" data-ni="overview">${icon('ArrowLeft',18)} Profile</button>
      <h1>Portraits &amp; borders</h1><p>Reach a tier once to keep its portrait and border, even if your Elo drops.</p>
      <div class="ni-collection"><div>
        <div class="ni-switch"><div><button data-ni="portrait" ${selected(kind,'portrait')}>Portraits</button>
          <button data-ni="border" ${selected(kind,'border')}>Borders</button></div><span>${rewards.filter((_,i)=>earned(d,i)).length} of 6 earned</span></div>
        ${['trash','forge'].map((key,row)=>{
          const best=ladderStats(d,key).peak;
          return `<div class="ni-heading"><h2>${boards[key].title}</h2><span>Best &nbsp; ${best?fmt(best):'—'}</span></div><div class="ni-options">
          ${[0,1,2].map(k=>{
            const j=k+3*row,[a,b,score,tint,col]=rewards[j];
            return `<div style="--t:${col}">${tool(j,borderMode?b:a,size(94,chip(borderMode?current.portrait:j+9,borderMode?j:-1)),!earned(d,j),tint+' · '+num(score)+' Elo')}</div>`;
          }).join('')}</div>`;
        }).join('')}
        <div class="ni-heading"><h2>${borderMode?'Plain border':'Starter portraits'}</h2></div>
        <div class="ni-options ni-starters">${options.map((t,i)=>{
          const j=borderMode?-1:i===9?-10:i-9;
          return tool(j,t,size(60,chip(borderMode?current.portrait:j+9,-1)));
        }).join('')}</div>
      </div>
      <div class="ni-card ni-preview" style="--t:${color}"><b>Preview</b>
        ${size(220,chip(portraitId,borderId))}
        <div aria-live="polite"><h2>${borderMode?frame:portrait}</h2>
          <strong>${pick>=0?boards[gameFor(pick)].title+' · '+title:'Available to everyone'}</strong>
          <p>${owned?(borderMode?'Wear this border with any portrait.':'Pair this portrait with any earned border.'):'Reach '+num(goal)+' Elo to unlock.'}</p></div>
        <button class="ni-action" data-ni="equip" ${saving||!owned||on?'disabled':''}>${icon(on?'Check':owned?'Sparkles':'LockKeyhole',18)}
          ${saving?'Saving…':on?'Equipped':owned?'Equip '+label:'Locked'}</button>
      </div></div>`);
  }

  async function equip(){
    if(!name||saving||selectedId>=0&&!earned(me(),selectedId))return;
    const key=kind, value=key==='portrait'?selectedId+9:selectedId, actor=name;
    saving=true;renderCollection();
    try {
      const {runTransaction,doc}=await sdk();
      const ref=doc(db,'users',actor);
      const nexus=await runTransaction(db,async t=>{
        const snapshot=await t.get(ref), data=snapshot.data();
        const next={...appearance(data),[key]:value};
        if(!snapshot.exists()||appearance({...data,nexus:next})[key]!==value)throw Error('locked');
        t.update(ref,{nexus:next});return next;
      });
      if(actor===name){
        live={...live,nexus};
        api.onAppearance?.(actor,nexus);
        api.toast?.(key==='portrait'?'Portrait equipped.':'Border equipped.','success');
      }
    } catch {if(actor===name)api.toast?.('Could not save your selection. Reconnect and try again.','error')}
    finally {saving=false;drawProfile()}
  }
  // Use the same ordering (score, then Firestore document ID descending)
  // for paging and off-page positioning, even when multiple ratings tie.
  function row(snapshot,key){
    const data=snapshot.data(), stats=ladderStats(data,key);
    if(stats.score===null)return null;
    return {id:snapshot.id,data,stats};
  }
  async function position(key,snapshot){
    const {collection,query,orderBy,getCountFromServer,endBefore}=await sdk();
    const q=query(collection(db,'users'),orderBy(boards[key].field,'desc'),endBefore(snapshot));
    return 1+(await getCountFromServer(q)).data().count;
  }
  async function loadPositions(){
    const seq=++positions, actor=name;
    try{
      const rated=['trash','forge'].filter(key=>ladderStats(me(),key).score!==null);
      if(!rated.length)return;
      const pending=rated.filter(key=>{
        const cached=observedPositions.get(key);
        if(!cached||cached.actor!==actor||cached.score!==ladderStats(me(),key).score)return true;
        if(cached.rank)$('ni-position-'+key).textContent='#'+num(cached.rank);
        return false;
      });
      if(!pending.length)return;
      const {getDoc,doc}=await sdk();
      if(seq!==positions||actor!==name||page!=='profile')return;
      const snap=await getDoc(doc(db,'users',actor));
      if(seq!==positions||actor!==name||page!=='profile'||!snap.exists())return;
      await Promise.all(pending.map(async key=>{
        const n=await position(key,snap);
        if(seq===positions&&name===actor&&$('ni-position-'+key)){
          observedPositions.set(key,{actor,score:ladderStats(snap.data(),key).score,rank:n});
          $('ni-position-'+key).textContent='#'+num(n);
        }
      }));
    }catch{/* Account tools remain available when the directory is offline. */}
  }
  function nameplate(r){
    const label=String(r.data.displayName||r.id).slice(0,30);
    return esc(label)+(label!==r.id?`<small>@${esc(r.id)}</small>`:'');
  }
  function placeHTML(r,i){
    const col=['#ffcf70','#bcd5ff','#ffab83'][i];
    const you=r.id===name;
    return `<button class="ni-card ni-podium" data-ni="player" data-person="${esc(r.id)}" style="--t:${col};--delay:${i*70}ms">
      <span>${icon(i?'Medal':'Crown',22)} #${i+1}</span>${avatar(r.data,88)}
      <strong>${nameplate(r)}${you?' · You':''}</strong>
      <b>${num(r.stats.score)} ${mode==='wins'?'wins':'Elo'}</b></button>`;
  }
  function drawRows(rows,title=''){
    const wins=mode==='wins';
    markup('ni-board',`${title?`<div class="ni-result">${esc(title)} ${link('top','Back to top')}</div>`:''}
      ${rows.length?`<table class="${wins?'ni-wins':''}"><thead><tr><th>Rank</th><th>Player</th>
      ${wins?'':'<th>Tier</th><th>Wins</th><th>Games</th>'}<th>${wins?'Wins':'Elo'}</th></tr></thead>
      <tbody>${rows.map(r=>`<tr class="${r.id===name?'ni-you':''}">
      <td>#${num(r.place)}</td><td><button data-ni="player" data-person="${esc(r.id)}">
      ${avatar(r.data,36)}<strong>${nameplate(r)}</strong>${r.id===name?'<b>YOU</b>':''}</button></td>
      ${wins?'':`<td>${tier(r.stats)}</td><td>${num(r.stats.wins)}</td><td>${num(r.stats.games)}</td>`}
      <td><strong>${num(r.stats.score)}</strong></td></tr>`).join('')}</tbody></table>`:''}
      ${!title&&more?'<button class="ni-more" data-ni="more">Load more players</button>':''}`);
  }
  function displayTop(){
    markup('ni-podium',records.slice(0,3).map(placeHTML).join(''));
    drawRows(records.slice(3));
    $('ni-status').textContent=records.length?'':'No results on this board yet.';
  }
  function boardShell(){
    featured.innerHTML=`<div class="ni-shell">
      <div class="ni-heading ni-top"><h1>Rankings</h1>
      <div class="ni-shortcuts">${$('ni-all-boards')?link('all-boards','All game standings'):''}
      <button class="ni-action" data-ni="mine">${icon('LocateFixed',20)} Find my rank</button></div></div>
      <div class="ni-controls"><div class="ni-modes">
        ${Object.entries(boards).map(([key,board])=>`<button data-ni="board" data-mode="${key}" ${selected(mode,key)}>${key!=='wins'?cover(key):''}${board.title}</button>`).join('')}
      </div>
      <form id="ni-search" role="search"><button aria-label="Find player">${icon('Search',20)}</button>
      <input type="search" placeholder="Find a player" maxlength="64" aria-label="Search by player name or exact handle"><button type="button" aria-label="Clear search" data-ni="top">${icon('X',16)}</button></form></div>
      <div id="ni-podium"></div><div id="ni-status" role="status"></div><div id="ni-board"></div>
      <p>${mode==='wins'?'Recorded wins include unranked games.':mode==='forge'?'Faction Forge totals count rated PvP since tracking began. A dash means the count is unavailable.':'Trash Tactics standings use rated matches only.'}</p>
      <div class="ni-heading"><h2>Seasonal rankings</h2></div><div class="ni-season">
        <a href="/hub/ranked.html?game=catandmouse"><img src="${art}chase.webp" alt="">Cat &amp; Mouse ${icon('ArrowUpRight',18)}</a>
        <a href="/hub/ranked.html?game=bannerlands"><img src="/lobby/assets/game-tiles/bannerlands-v2.webp" alt="">Bannerlands ${icon('ArrowUpRight',18)}</a>
      </div></div>`;
    const input=$('ni-search').querySelector('input');
    input.oninput=()=>{
      const q=input.value.trim().replace(/^@/,'').toLowerCase();
      if(!q)return displayTop();
      const found=records.filter(r=>[r.id,r.data.displayName].some(n=>String(n||'').toLowerCase().includes(q)));
      drawRows(found,found.length?'Matches on this board':'Press Enter to look up an exact player name.');
    };
    $('ni-search').onsubmit=e=>{e.preventDefault();lookup(input.value.trim().replace(/^@/,''))};
  }
  async function loadBoard(append=false){
    const seq=++sequence, key=mode;
    if(!append){cursor=null;records=[];more=false;offset=0;boardShell()}
    $('ni-status').textContent='Loading standings…';
    const button=ranking.querySelector('[data-ni="more"]');
    if(button)button.disabled=true;
    try{
      const {collection,query,orderBy,getDocs,startAfter,limit}=await sdk();
      const q=query(collection(db,'users'),orderBy(boards[key].field,'desc'),...(cursor?[startAfter(cursor)]:[]),limit(25));
      const snap=await getDocs(q);
      if(seq!==sequence)return;
      snap.docs.forEach((doc,i)=>{const r=row(doc,key);if(r)records.push({...r,place:offset+i+1})});
      offset+=snap.size;
      cursor=snap.docs.at(-1);more=snap.size===25;displayTop();
    }catch{
      if(seq!==sequence)return;
      markup('ni-status',`Standings are unavailable. <button class="ni-link" data-ni="retry">Retry</button>`);
      if(button)button.disabled=false;
    }
  }
  async function lookup(term){
    if(!term)return displayTop();
    if(term.includes('/')||term==='.'||term==='..')return drawRows([],'Enter a valid player name.');
    const id=records.find(r=>r.id.toLowerCase()===term.toLowerCase())?.id||term;
    const key=mode,seq=++sequence;
    $('ni-status').textContent='Finding rank…';
    try{
      const {doc,getDoc,query,collection,orderBy,endBefore,startAfter,limit,limitToLast,getDocs}=await sdk();
      const snap=await getDoc(doc(db,'users',id));
      if(seq!==sequence)return;
      const target=snap.exists()&&row(snap,key);
      if(!target){
        const matches=records.filter(r=>String(r.data.displayName||'').toLowerCase().includes(term.toLowerCase()));
        drawRows(matches,snap.exists()?'No ranking recorded for this game.':matches.length?'Matching display names':'No match. Use the full handle with its original capitalization.');return;
      }
      const q=query(collection(db,'users'),orderBy(boards[key].field,'desc'));
      const [rank,before,after]=await Promise.all([position(key,snap),getDocs(query(q,endBefore(snap),limitToLast(2))),getDocs(query(q,startAfter(snap),limit(2)))]);
      if(seq!==sequence)return;
      const rows=[...before.docs,snap,...after.docs].map((doc,i)=>{
        const r=row(doc,key);return r&&{...r,place:rank-before.size+i};
      }).filter(Boolean);
      drawRows(rows,id===name?'Your standing':'Around @'+id);
    }catch{if(seq===sequence)drawRows([],'Player lookup unavailable. Try again.')}
    finally{if(seq===sequence)$('ni-status').textContent=''}
  }

  function actions(event){
    const button=event.target.closest('button[data-ni]');
    if(!button)return;
    const {ni,key,person,pick}=button.dataset;
    if(ni==='all-boards'){
      $('ladderGame').focus({preventScroll:true});
      $('ni-all-boards').scrollIntoView({block:'start'});
      return;
    }
    if(ni==='mine')return name?lookup(name):openAccount();
    if(ni==='more'||ni==='retry')return loadBoard(ni==='more');
    if(ni==='player')return viewPublicProfile(person);
    if(ni==='top'){++sequence;$('ni-search').reset();displayTop();return}
    if(ni==='game')return showGame(key);
    if(ni==='board'||ni==='rankings'){
      mode=button.dataset.mode||'trash';
      if(page==='rankings')loadBoard();else showView('rankings');
      return;
    }
    if(ni==='history'){$('ni-history').open=true;$('ni-history').scrollIntoView({block:'nearest'});return}
    if(ni==='equip')return equip();
    if(ni==='pick'||ni==='portrait'||ni==='border'){
      if(ni==='pick')selectedId=Number(pick);
      else {
        kind=ni;
        const current=appearance(me());
        selectedId=ni==='border'?current.border:current.portrait-9;
      }
      renderCollection();
      const control=$('ni-rewards').querySelector(ni==='pick'?`[data-ni="pick"][data-pick="${selectedId}"]`:`[data-ni="${ni}"]`);
      control?.focus({preventScroll:true});
      return;
    }
    if(ni==='rewards'||ni==='goal'){
      kind='portrait';
      selectedId=ni==='goal'?Number(pick):appearance(me()).portrait-9;
      switchTab('rewards');return;
    }
    switchTab(ni);
  }
  ranking.addEventListener('click',actions);
  panel.addEventListener('click',actions);

  async function watchProfile(){
    const seq=++sessionSeq;
    stop?.();stop=null;
    if(page!=='profile'||!name)return;
    try{
      const {doc,onSnapshot}=await sdk();
      if(seq!==sessionSeq)return;
      stop=onSnapshot(doc(db,'users',name),snapshot=>{
        if(seq!==sessionSeq||!snapshot.exists())return;
        const d=snapshot.data();
        live={gameStats:d.gameStats,crowncouncilElo:d.crowncouncilElo,crowncouncilRanked:d.crowncouncilRanked,nexus:d.nexus};
        drawProfile();
      },()=>{});
    }catch{/* Render the current session's cached account while offline. */}
  }
  function refresh(){
    const now=myself().name||'';
    if(now!==name){
      name=now;live=null;sub='overview';selectedId=1;
      watchProfile();
      if(page==='rankings')loadBoard();
    }
    // The host's legacy renderProfile assigns the fallback avatar synchronously.
    // Apply the equipped art afterwards, including while the profile is hidden.
    if(name)queueMicrotask(()=>{if(page==='profile')drawProfile();else if(name)displayAvatar()});
    else {
      delete $('profileAvatar').dataset.nexusPortrait;
      delete $('profileAvatar').dataset.nexusBorder;
    }
  }
  function navigate(next){
    ++sequence;++positions;
    page=next;live=null;sub='overview';name=myself().name||'';
    watchProfile();
    if(next==='rankings')loadBoard();
    if(next==='profile'){observedPositions.clear();drawProfile()}
    else if(name)displayAvatar();
  }
  return {navigate,refresh};
}
