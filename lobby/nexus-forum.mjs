import {
  collection, getDoc, deleteDoc, doc, documentId, increment, limit, onSnapshot,
  orderBy, query, serverTimestamp, setDoc, updateDoc, where, writeBatch
} from "https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js";

const categories = ['General', 'Strategy', 'Find players', 'Ideas', 'Support'];
const featured = ['cat','bannerlands','trashtactics','stonefall','triplefrontier'];
const samples = [[8,-1],[9,0],[0,1],[12,3],[5,2]];
const MAX = 40;
const stamp = v => v?.toMillis?.() || 0;
const ago = v => {
  const m = Math.max(0, Math.floor((Date.now()-stamp(v))/60000));
  return !stamp(v) || m < 1 ? 'Now' : m < 60 ? m+' min' : m < 1440 ? Math.floor(m/60)+' hr' :
    new Date(stamp(v)).toLocaleDateString(undefined,{month:'short',day:'numeric'});
};
const rows = snap => snap.docs.map(d => ({...d.data(), id:d.id}));

export function mountForum(api) {
  const {root, db, auth, icon, escapeHtml:e} = api;
  const topics = collection(db,'forumTopics');
  const boards = new Map(api.games.filter(g => /^[A-Za-z0-9_-]{1,60}$/.test(g.key)).map(g => [g.key,g]));
  const gameName = id => id==='general' ? 'Community' : (boards.get(id)?.title?.split(' · ')[0] || id);
  const user = () => api.user().name || '';
  const canMod = () => !!api.user().admin && !!user();
  const authorDoc = id => doc(db,'forumShelves',user(),'entries',id);
  const postDoc = id => id==='topic' ? doc(topics,topicId) : doc(topics,topicId,'replies',id);
  const selector = s => root.querySelector(s);
  const btn = (action,text,ico='',arg='',style='') =>
    `<button type="button" class="nf-btn ${style}" data-forum="${action}" data-arg="${e(arg)}">${ico ? icon(ico,18):''}${e(text)}</button>`;
  const pic = (g, cls='') => {
    const src = g==='cat'?'/lobby/assets/nexus/chase.webp':boards.get(g)?.imagePath;
    return src && /^\/(?!\/)/.test(src) ? `<img alt="" class="${cls}" src="${e(src)}" loading="lazy">` : icon('MessagesSquare',22);
  };
  const avatar = (name,size=46) => `<button type="button" class="nf-avatar" style="--avatar:${size}px" data-forum="profile" data-arg="${e(name)}" aria-label="View ${e(name)}" data-face="${e(name)}" data-size="${size}">${api.portrait(name===user()?api.user().profile||{}:{},size)}</button>`;
  let active=false, identity='', topicId='', topic=null, section='all', board='', search='', sort='latest';
  let pageSize=MAX, entries=[], messages=[], hearts=[], reports=[], bans=[], shelf=new Map(), loading=false;
  let listeners=[], shelfStop, stream=0, hasMore=false, draft='', busy=false, shelfReady=false;
  let error='', modal, suspended=false, bansStop;
  const saved = (type,id) => shelf.has(type+'-'+id);
  const quiet = name => saved('muted',name);
  const ensure = () => {
    if (user() && auth.currentUser && !auth.currentUser.isAnonymous && auth.currentUser.emailVerified) return true;
    api.openAccount('login'); return false;
  };
  const guard = fn => async (...args) => {
    try { await fn(...args); } catch(err) {
      console.warn('Forum',err.code||err.name);
      api.toast(err.code==='permission-denied'?'Action unavailable. Check account access and allow four seconds between posts.':'Could not save your change. Check your connection and retry.', 'error');
    }
  };
  function paintFaces() {
    root.querySelectorAll('[data-face]').forEach(el => {
      const name=el.dataset.face;
      if (name!==user()) api.getBaseProfile(name).then(data=>{
        if (el.isConnected && active && data) el.innerHTML=api.portrait(data,Number(el.dataset.size));
      }).catch(()=>{});
    });
  }
  function stop() {
    stream++;
    for (const off of listeners.splice(0)) off();
  }
  function listen(ref, next) {
    const epoch=stream;
    listeners.push(onSnapshot(ref,snap=>{
      if (!active||stream!==epoch) return;
      // Keep the draft until Firestore confirms a write.
      next(snap); paint();
    },err=>{
      if (!active||stream!==epoch) return;
      console.warn('Forum data',err.code); loading=false;
      error=err.code==='permission-denied'?'Discussions are unavailable for this session.':'We could not load discussions. Check your connection and retry.';
      paint();
    }));
  }
  function sync() {
    if (!active) return;
    stop(); loading=true; error=''; hasMore=false;
    entries=[]; topic=null; messages=[]; hearts=[]; reports=[]; bans=[];
    if (!auth.currentUser) { error='Connecting to the community…'; paint(); return; }
    if (topicId) {
      const ref=doc(topics,topicId);
      listen(ref, s=>{topic=s.exists()?{...s.data(),id:s.id}:null;loading=false;});
      listen(query(collection(ref,'replies'),orderBy('createdAt','desc'),limit(pageSize)), s=>{
        messages=rows(s).reverse(); hasMore=s.size===pageSize;
      });
      listen(collection(ref,'hearts'),s=>{hearts=rows(s)});
    } else if (section==='reports' && canMod()) {
      listen(query(collection(db,'forumReports'),orderBy('at','desc'),limit(pageSize)),s=>{
        reports=rows(s);hasMore=s.size===pageSize;loading=false;
      });
      listen(collection(db,'forumSuspensions'),s=>{bans=rows(s)});
    } else if (section==='muted') {loading=false}
    else if (['bookmarks','following'].includes(section)) {
      const ids=[...shelf.values()].filter(r=>r.kind===section).sort((a,b)=>stamp(b.at)-stamp(a.at)).map(r=>r.target);
      hasMore=ids.length>pageSize; loading=!shelfReady && !!user();
      // The Firestore 'in' operator accepts up to 30 document IDs.
      const batches=Math.ceil(Math.min(ids.length,pageSize)/30), snapshots=new Map();
      if(batches)loading=true;
      for(let i=0;i<batches;i++) listen(query(topics,where(documentId(),'in',ids.slice(i*30,Math.min(i*30+30,pageSize)))),s=>{
        snapshots.set(i,rows(s)); entries=[...snapshots.values()].flat(); loading=snapshots.size<batches;
      });
    } else {
      const filter=board?where('board','==',board):section==='mine'?where('author','==',user()):orderBy(sort==='new'?'createdAt':'activity','desc');
      listen(query(topics,filter,limit(pageSize)),s=>{entries=rows(s);loading=false;hasMore=s.size===pageSize});
    }
    paint();
  }
  function change(id='', next='all', game='') {
    closeDialog(); topicId=id; section=next; board=game; pageSize=MAX; draft='';
    search=''; layout(); sync(); root.scrollIntoView({block:'start'});
  }
  function bindUser() {
    shelfStop?.(); bansStop?.(); shelfStop=bansStop=null;
    shelf.clear(); shelfReady=!user(); suspended=false;
    if (!user()) return;
    const who=user();
    shelfStop=onSnapshot(collection(db,'forumShelves',who,'entries'),snap=>{
      if(!active||who!==user())return;
      shelf=new Map(rows(snap).map(r=>[r.id,r])); shelfReady=true;
      if(!topicId && ['bookmarks','following'].includes(section))sync();else paint();
    },()=>{if(active&&who===user()){shelfReady=true;api.toast('Your saved discussions could not load.','error');paint()}});
    bansStop=onSnapshot(doc(db,'forumSuspensions',who),s=>{if(active&&who===user()){suspended=s.exists();paint()}},()=>{});
  }
  function show() {
    if (active) return refresh();
    active=true; identity=(auth.currentUser?.uid||'')+'/'+user()+'/'+canMod();
    layout(); bindUser(); sync();
  }
  function refresh() {
    if (!active) return;
    const next=(auth.currentUser?.uid||'')+'/'+user()+'/'+canMod();
    if (next===identity) {paint();return}
    identity=next; closeDialog(); section='all';draft='';layout();bindUser();sync();
  }
  function hide() {
    active=false; stop(); shelfStop?.();bansStop?.(); closeDialog(); shelf.clear();
    topicId='';board='';section='all';search='';draft='';pageSize=MAX;root.replaceChildren();
  }
  function layout() {
    const filters=[['all','All discussions','MessagesSquare'],['mine','My discussions','UserRound'],['bookmarks','Bookmarks','Bookmark'],['following','Following','Bell']];
    if(canMod())filters.push(['reports','Moderation','Flag']);
    const faces=samples.map(([index,b])=>`<span class="nf-hero-face" style="--sheet:url('/lobby/assets/nexus/${index<9?'starters':'rewards'}.webp');--cols:300%;--rows:${index<9?300:200}%;--x:${(index%3)*50}%;--y:${index<9?Math.floor(index/3)*50:Math.floor((index-9)/3)*100}%;--ring:${['#ffce77','#77e5ca','#a8caff','#f6b35f'][b]||'#c6adf8'}"></span>`).join('');
    root.innerHTML=`<div class="nf">${topicId?'':`<div class="nf-banner"><div><h1>Community forum</h1><p>Find teammates, swap strategies or share an idea.</p></div><div class="nf-art" aria-hidden="true">${faces}</div></div>`}
      <div class="${topicId?'nf-detail':'nf-grid'}">
      ${topicId?'':`<aside class="nf-panel nf-menu"><div><h3>Browse</h3>${filters.map(([key,t,ico])=>btn('filter',t,ico,key,section===key&&!board?'chosen':'')).join('')}</div>
      <div><h3>Game boards</h3>${[...new Set([...featured,board])].filter(g=>boards.has(g)).map(g=>`<button type="button" class="nf-btn ${board===g?'chosen':''}" data-forum="board" data-arg="${e(g)}">${pic(g)}${e(gameName(g))}</button>`).join('')}
      ${btn('boards','All boards','ArrowRight','','nf-link')}</div>
      ${user()?btn('filter','Muted players','UserRound','muted','nf-sub'):''}</aside>`}
      <div class="nf-main">${!topicId&&!['reports','muted'].includes(section)?`<div class="nf-tools">
      <label>${icon('Search',20)}<input id="nf-search" type="search" aria-label="Search discussions" placeholder="Search discussions" value="${e(search)}" maxlength="120"></label>
      <label>${icon('ListFilter',19)}<select id="nf-sort" aria-label="Sort discussions"><option value="latest">Latest activity</option><option value="new">Newest</option><option value="popular">Most replies</option></select></label>
      ${btn('new','New discussion','Plus','','nf-primary')}</div>`:''}
      <div id="nf-feed"></div></div></div></div>`;
    if(selector('#nf-sort'))selector('#nf-sort').value=sort;
  }
  function paint() {
    if(!active||!selector('#nf-feed'))return;
    const feed=selector('#nf-feed'), focused=feed.contains(document.activeElement)?document.activeElement:null;
    const caret=focused?.id==='nf-reply'?[focused.selectionStart,focused.selectionEnd]:null;
    const current=suspended?'<p class="nf-status">Posting is suspended for this account.</p>':'';
    feed.innerHTML=current+(error?`<div class="nf-status" role="status">${e(error)} ${btn('retry','Retry')}</div>`:loading?'<p class="nf-status" role="status">Loading discussions…</p>':topicId?discussion():listing());
    if(caret && selector('#nf-reply')){selector('#nf-reply').focus({preventScroll:true});selector('#nf-reply').setSelectionRange(...caret)}
    else if(focused?.dataset.forum) [...feed.querySelectorAll('[data-forum]')].find(x=>x.dataset.forum===focused.dataset.forum&&x.dataset.arg===focused.dataset.arg)?.focus({preventScroll:true});
    paintFaces();
  }
  const more=()=>hasMore?btn('more',topicId?'Load older replies':'Load more','','','nf-more'):'';
  function listing(){
    if(section==='muted'){
      const muted=[...shelf.values()].filter(v=>v.kind==='muted');
      return `<h2>Muted players</h2>${muted.length?muted.map(v=>`<div class="nf-tools">${e(v.target)}${btn('mute','Unmute','',v.target)}</div>`).join(''):'<p class="nf-sub">No muted players.</p>'}`;
    }
    if(section==='reports' && canMod()){
      return `<h2>Reports</h2>${reports.length?reports.map(v=>`<div class="nf-tools"><div>${e(v.reason)} · ${e(v.by)}<p class="nf-sub">${ago(v.at)} · ${v.post==='topic'?'Topic':'Reply'}</p></div>
      ${btn('review','Review','Flag',v.id)}${btn('dismiss','Dismiss','Check',v.id)}</div>`).join(''):'<p>No open reports</p>'}${more()}
      <h2>Suspended players</h2>${bans.map(v=>`<div class="nf-tools">${e(v.id)}${btn('restore','Restore posting','',v.id)}</div>`).join('')}`;
    }
    const list=entries.filter(t=>!t.removed && !quiet(t.author) && [t.title,t.body,t.category,t.author,gameName(t.board)].join(' ').toLowerCase().includes(search.trim().toLowerCase()));
    list.sort((a,b)=>Number(b.pinned)-Number(a.pinned)||(sort==='popular'?b.replies-a.replies:sort==='new'?stamp(b.createdAt)-stamp(a.createdAt):stamp(b.activity)-stamp(a.activity)));
    const empty=search?'No matching discussions in this list.':section==='following'?'Follow a discussion to track replies here.':section==='bookmarks'?'Bookmark a discussion to save it here.':section==='mine'?'You haven’t started a discussion yet.':'Start the first discussion.';
    return `${board?`<h2>${e(gameName(board))}</h2>`:''}${hasMore?'<small class="nf-sub">Search and sort cover loaded topics. Load more below.</small>':''}
      ${!list.length?`<p class="nf-status">${empty}</p>`:list.map(t=>{
        const changed=saved('following',t.id)&&stamp(t.activity)>stamp(shelf.get('following-'+t.id).at);
        return `<article class="nf-item">${avatar(t.author,45)}
          <button type="button" class="nf-summary" data-forum="thread" data-arg="${e(t.id)}">
          <strong>${t.pinned?icon('Pin',16):''}${t.locked?icon('LockKeyhole',16):''}${changed?'<em>New</em>':''}${e(t.title)}</strong>
          <small><b>${e(gameName(t.board))}</b> &nbsp;/&nbsp; ${e(t.category)} &nbsp;·&nbsp; ${e(t.author)}</small></button>
          <span class="nf-count" aria-label="${t.replies} replies">${icon('MessageSquare',17)} ${t.replies}</span><small>${ago(t.activity)}</small></article>`;
      }).join('')}${more()}`;
  }
  function postHTML(post,id){
    const own=post.author===user(), muted=quiet(post.author), likes=hearts.filter(h=>h.post===id);
    const byMe=likes.some(h=>h.author===user());
    return `<article class="nf-panel nf-post" id="nf-post-${e(id)}">
      ${avatar(post.author,52)}<div><header>${btn('profile',post.author,'',post.author,'nf-name')}
      <small>${own?'You · ':post.author===topic.author?'Author · ':''}${ago(post.createdAt)}</small>
      <button type="button" data-forum="menu" data-arg="${e(id)}" aria-label="Post actions" class="nf-dot">${icon('Ellipsis',22)}</button></header>
      <p>${post.removed?'This post was removed.':muted?'Post hidden from a muted player.':e(post.body)}</p>
      ${post.removed||muted||topic.removed?'':`<footer>${btn('heart',String(likes.length),'Heart',id,byMe?'nf-loved':'')}${topic.locked?'':btn('respond','Reply','Reply',id)}</footer>`}
      </div></article>`;
  }
  function discussion() {
    if(!topic)return btn('back','Discussion unavailable. Back to forum','ArrowLeft');
    const t=topic, game=boards.get(t.board), followed=saved('following',topicId), marked=saved('bookmarks',topicId);
    return `${btn('back','Forum   /   '+gameName(t.board)+'   /   '+t.category,'ArrowLeft','','nf-back')}
    <div class="nf-topic"><h1>${e(t.title)}</h1>
      ${btn('following',followed?'Following':'Follow topic',followed?'BellRing':'Bell','',followed?'chosen':'')}
      <button class="nf-btn ${marked?'chosen':''}" data-forum="bookmarks" type="button" aria-label="${marked?'Remove bookmark':'Bookmark discussion'}">${icon('Bookmark',19)}</button>
    </div>
    <div class="nf-thread"><div>
      ${postHTML(t,'topic')}${more()}${messages.map(m=>postHTML(m,m.id)).join('')}
      ${t.locked||t.removed?'<p class="nf-status">This discussion is closed.</p>':!user()?btn('login','Sign in to reply','UserRound','','nf-primary'):suspended?'':`<form class="nf-panel nf-composer" data-form="reply">${avatar(user(),40)}
      <textarea id="nf-reply" name="body" maxlength="3000" aria-label="Reply" rows="2" placeholder="Write a reply…" required>${e(draft)}</textarea>
      <button class="nf-btn nf-primary" ${busy?'disabled':''}>${icon('Send',19)}Reply</button></form>`}
    </div>
    <aside>${game?`<div class="nf-panel nf-game">${pic(game.key,'nf-cover')}<h2>${e(gameName(game.key))}</h2>
      <p class="nf-sub">${t.replies} ${t.replies===1?'reply':'replies'}${hasMore?'':' · '+new Set([t,...messages].map(m=>m.author)).size+' participants'}</p>
      ${game.modes?.includes('multi')?btn('lobby','Find a lobby','Users',game.key,'nf-primary'):btn('board','View game board','MessagesSquare',game.key,'nf-primary')}</div>`:''}
      <h2>Discussion rules</h2><p class="nf-sub">Keep it friendly and stay on topic.<br>Use the post menu to report abuse.</p>
      ${btn('rules','Read all rules','ArrowRight','','nf-link')}
    </aside></div>`;
  }
  function closeDialog() {modal?.close();modal?.remove();modal=null;}
  function dialog(title,body) {
    closeDialog();
    modal=document.createElement('dialog');modal.className='nf-popup nf';
    modal.setAttribute('aria-labelledby','nf-modal-title');
    modal.innerHTML=`<header><h2 id="nf-modal-title">${e(title)}</h2><button type="button" aria-label="Close" data-forum="close">${icon('X',23)}</button></header>${body}`;
    root.append(modal);modal.showModal();
  }
  const choices=(values,selected)=>values.map(([v,t])=>`<option value="${e(v)}" ${v===selected?'selected':''}>${e(t)}</option>`).join('');
  const optionsBoard=()=>choices([['general','Community'],...[...boards.keys()].map(id=>[id,gameName(id)]).sort((a,b)=>a[1].localeCompare(b[1]))],board);
  function compose(){
    if(!ensure())return;
    dialog('New discussion',`<form data-form="new">
      <label>Game board<select name="board">${optionsBoard()}</select></label>
      <label>Category<select name="category">${choices(categories.map(k=>[k,k]))}</select></label>
      <label>Title<input name="title" maxlength="120" required placeholder="What would you like to discuss?"></label>
      <label>Post<textarea name="body" rows="6" required maxlength="3000" placeholder="Share your thoughts…"></textarea></label>
      <small>Posted publicly as @${e(user())}. Keep private information out of your post.</small>
      <button class="nf-primary nf-btn">${icon('Send',18)} Post discussion</button></form>`);
  }
  function actions(id){
    if(!ensure())return;
    const p=id==='topic'?topic:messages.find(v=>v.id===id); if(!p)return;
    const own=p.author===user(), byTopic=id==='topic', mod=canMod();
    dialog('Post actions',`<div class="nf-actions">
      ${btn('profile','View @'+p.author,'UserRound',p.author)}
      ${!own?btn('mute',quiet(p.author)?'Unmute player':'Mute player','UserRound',p.author)+btn('report','Report post','Flag',id):''}
      ${mod&&byTopic&&!p.removed?btn('lock',p.locked?'Unlock topic':'Lock topic','LockKeyhole')+btn('pin',p.pinned?'Unpin topic':'Pin topic','Pin'):''}
      ${mod&&!own?btn('ban','Suspend posting','Flag',p.author):''}
      ${(mod||own)&&!p.removed?btn('remove','Remove '+(byTopic?'topic':'reply'),'X',id):''}
    </div>`);
  }
  async function toggle(kind,target) {
    if(!ensure())return;
    const ref=authorDoc(kind+'-'+target);
    if(saved(kind,target))await deleteDoc(ref);
    else await setDoc(ref,{kind,target,at:serverTimestamp()});
  }
  function viewThread(id) {
    change(id,section,board);
    if(saved('following',id))guard(()=>updateDoc(authorDoc('following-'+id),{at:serverTimestamp()}))();
  }
  root.addEventListener('input',event=>{
    if(event.target.id==='nf-search'){search=event.target.value;paint()}
    if(event.target.id==='nf-reply')draft=event.target.value;
  });
  root.addEventListener('change',event=>{
    if(event.target.id==='nf-sort'){sort=event.target.value;sync()}
  });
  root.addEventListener('click',guard(async event=>{
    const action=event.target.closest('[data-forum]');
    if(!active||!action)return;
    const {forum:key,arg:id}=action.dataset;
    if(key==='close')return closeDialog();
    if(key==='retry')return sync();
    if(key==='login')return api.openAccount('login');
    if(key==='more'){pageSize+=MAX;return sync()}
    if(key==='filter'){
      if(id!=='all'&&!ensure())return;
      return change('',id);
    }
    if(key==='board')return change('','all',id);
    if(key==='boards')return dialog('Game boards',`<form data-form="boards"><label>Choose a board<select name="board">${optionsBoard()}</select></label><button class="nf-btn nf-primary">Open board</button></form>`);
    if(key==='rules')return dialog('Discussion rules','<p>Keep the conversation respectful. No harassment, threats, spam, impersonation or cheating.</p><p>Use the right game board. Never post private contact details, passwords or other personal information.</p><p>Use the menu on a post to mute a player or flag a concern for the moderators. Moderators can close discussions, remove posts and suspend posting access.</p>');
    if(key==='profile'){closeDialog();return api.viewPublicProfile(id)}
    if(key==='thread')return viewThread(id);
    if(key==='back')return change('',section,board);
    if(key==='lobby')return api.findLobby(id);
    if(key==='new')return compose();
    if(key==='menu')return actions(id);
    if(!ensure())return;
    if(key==='following'||key==='bookmarks')return toggle(key,topicId);
    if(key==='mute'){closeDialog();return toggle('muted',id)}
    if(key==='respond'){
      const area=selector('#nf-reply'); if(!area)return;
      const author=id==='topic'?topic.author:messages.find(x=>x.id===id)?.author;
      if(author && !draft.trim())area.value=draft='@'+author+' ';
      area.focus();area.scrollIntoView({block:'center'});return;
    }
    if(key==='heart'){
      const ref=doc(topics,topicId,'hearts',id+'-'+user());
      if(hearts.some(h=>h.id===ref.id))await deleteDoc(ref);
      else await setDoc(ref,{post:id,author:user()});
      return;
    }
    if(key==='report')return dialog('Report post',`<form data-form="report" data-id="${e(id)}"><label>Reason<select name="reason">${choices(['Spam','Harassment','Unsafe content','Other'].map(t=>[t,t]))}</select></label><small>Only moderators see your report and player name.</small><button class="nf-btn nf-primary">Send report</button></form>`);
    if(key==='remove'){
      if(!confirm('Permanently remove this post? Removing a topic also locks replies.'))return;
      await updateDoc(postDoc(id),{removed:true,body:'[Removed]',...(id==='topic'?{title:'[Removed]',locked:true,pinned:false}:{})});
      closeDialog();return;
    }
    if(!canMod())return;
    if(key==='review'){
      const r=reports.find(r=>r.id===id);if(!r)return;
      viewThread(r.topic);
      if(r.post!=='topic'){
        // Resolve the exact post even when it predates the loaded reply window.
        const target=postDoc(r.post);
        const snap=await getDoc(target);
        if(active&&canMod()&&topicId===r.topic&&snap.exists()){
          const record=snap.data();
          dialog('Reported reply',`<p>@${e(record.author)}</p><p>${e(record.body)}</p>${!record.removed?btn('remove','Remove reply','X',r.post):''}`);
        }
      }return;
    }
    if(key==='dismiss')return deleteDoc(doc(db,'forumReports',id));
    if(key==='ban'&&confirm('Suspend posting for @'+id+'?'))await setDoc(doc(db,'forumSuspensions',id),{at:serverTimestamp()});
    if(key==='restore')await deleteDoc(doc(db,'forumSuspensions',id));
    if(key==='pin')await updateDoc(doc(topics,topicId),{pinned:!topic.pinned});
    if(key==='lock')await updateDoc(doc(topics,topicId),{locked:!topic.locked});
    closeDialog();
  }));
  root.addEventListener('submit',guard(async event=>{
    event.preventDefault();
    const form=event.target, data=Object.fromEntries(new FormData(form)), mode=form.dataset.form;
    if(mode==='boards')return change('','all',data.board);
    if(busy||!ensure())return;
    const token=identity, initialId=topicId, name=user(), button=form.querySelector('button:not([type="button"])');
    busy=true;if(button)button.disabled=true;
    try{
      if(mode==='report'){
        const post=form.dataset.id;
        await setDoc(doc(db,'forumReports',topicId+'-'+post+'-'+name),{topic:topicId,post,by:name,at:serverTimestamp(),reason:data.reason});
        if(form.isConnected){closeDialog();api.toast('Report sent to moderators.')}return;
      }
      if(!data.body.trim()||(mode==='new'&&!data.title.trim())){api.toast('Enter text before posting.','error');return}
      const creating=mode==='new', parent=creating?doc(topics):doc(topics,topicId), target=creating?parent:doc(collection(parent,'replies'));
      const batch=writeBatch(db), message={author:name,createdAt:serverTimestamp(),body:data.body.trim(),removed:false};
      batch.set(doc(db,'forumClocks',name),{topic:parent.id,post:creating?'topic':target.id,at:serverTimestamp()});
      if(creating)batch.set(parent,{...message,title:data.title.trim(),board:data.board,category:data.category,
        activity:serverTimestamp(),replies:0,lastReply:'',locked:false,pinned:false});
      else {
        batch.set(target,message);
        batch.update(parent,{replies:increment(1),lastReply:target.id,activity:serverTimestamp()});
      }
      await batch.commit();
      if(!active||token!==identity||initialId!==topicId)return;
      if(creating&&form.isConnected)viewThread(parent.id);
      if(!creating){
        if(draft===data.body)draft='';
        paint();selector('#nf-post-'+target.id)?.scrollIntoView({block:'nearest'});
      }
    } finally {busy=false; if(button)button.disabled=false; if(active&&topicId)paint()}
  }));
  return {show,hide,refresh};
}

