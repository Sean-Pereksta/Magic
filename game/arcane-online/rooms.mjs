import {initializeApp} from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-app.js';
import {getAuth,signInAnonymously} from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-auth.js';
import {getFirestore,collection,doc,query,where,orderBy,limit,onSnapshot,runTransaction,setDoc,updateDoc,deleteDoc,deleteField,serverTimestamp,Timestamp} from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js';
import {firebaseConfig} from '../../lobby/firebase-config.mjs';
import {holes,makeCode,codePattern,ttl,seat,openRoom,joinRoom,commitShot,result,courseIndex,parFor,earned,
  mayShoot,visibleShots,finished,last,score,stock,price,spend,shopOpens,deadline,choose,advance} from './match.mjs?v=nine-1';
import {onlinePage} from './golf.mjs?v=nine-1';

export async function start({$,frame,game,loading,ready,fail,params}){
  document.title='Arcane Open · Online';
  const app=initializeApp(firebaseConfig),auth=getAuth(app),db=getFirestore(app);
  await auth.authStateReady();
  const {uid}=auth.currentUser|| (await signInAnonymously(auth)).user;
  const rooms=collection(db,'arcaneDuels');
  const roomUrl=code=>'./arcane-open.html?online=1'+(code?'&room='+code:'');
  const back=()=>location.replace(roomUrl(''));
  const invite=(params.get('room')||'').toUpperCase();
  const mine=()=>me?'b':'a', theirs=()=>me?'a':'b';
  const theirName=()=>me?state.hostName:state.guestName;
  const savedKey=(hole,n)=>'arcane.nine.'+ref.id+'.'+uid+'.'+hole+'.'+n;
  let ref,state,me,engine,unsub,beat,expire,loadingGame=false,connected=false,busy=false,playing=false;
  let watched=0,watching=false,stream=[],submitting=false,failed=false,shopBusy=false;
  let loadedHole=-1,timer,tick,previousPeek='',lastPeek=0,advancing=false,attemptAfter=0;
  let displayKey='',shopMessage='',seenKey='',scoreKey='';
  $('name').value=localStorage.getItem('arcane.alias')||'Golfer '+makeCode().slice(0,4);
  for(const [id,title] of holes)$('course').add(new Option(title,id));
  $('code').value=invite;
  function notice(text,bad=false){
    $('notice').textContent=text;
    $('notice').classList.toggle('bad',bad);
  }
  function displayName(){
    const name=$('name').value.trim();
    if(!/^[A-Za-z0-9][A-Za-z0-9 _-]{0,17}$/.test(name))
      throw Error('Use 1–18 letters, numbers, spaces, underscores or dashes.');
    localStorage.setItem('arcane.alias',name);
    return name;
  }
  function lock(val){
    busy=val;
    for(const b of $('rooms').querySelectorAll('button'))b.disabled=val;
  }
  async function enter(code){
    if(busy)return;
    lock(true);
    try {
      const name=displayName();
      if(code&&!codePattern.test(code))throw Error('Enter the eight-character lobby code.');
      const target=doc(rooms,code||makeCode());
      if(!code){
        await setDoc(target,openRoom(uid,name,Number($('course').value),serverTimestamp()));
      }else{
        await runTransaction(db,async tx=>{
          const d=(await tx.get(target)).data();
          if(d&&seat(d,uid)>=0)return;
          tx.update(target,joinRoom(d,uid,name,deleteField()));
        });
      }
      open(target);
    }catch(e){
      notice(e.code?'Could not open this lobby. Check the code and your connection.':e.message,true);
      lock(false);
    }
  }
  $('create').onclick=()=>enter('');
  $('join').onsubmit=e=>{e.preventDefault();enter($('code').value.trim().toUpperCase())};
  function refreshList(){
    const visible=stream.filter(x=>x.a?.shots&&x.listed?.toMillis()>Date.now()-ttl);
    $('list').replaceChildren();
    $('count').textContent=visible.length;
    if(!visible.length){
      const line=document.createElement('p');
      line.className='empty';
      line.textContent='No open lobbies yet. Create one to invite a second golfer.';
      $('list').append(line);
    }
    for(const room of visible){
      const row=document.createElement('div'),body=document.createElement('div');
      const name=document.createElement('strong'),info=document.createElement('small'),button=document.createElement('button');
      row.className='row';
      name.textContent=room.hostName;
      info.textContent='9 holes · '+holes.get(room.course).split(' · ')[0]+' · '+room.id;
      button.textContent=room.host===uid?'Resume':'Join';
      button.onclick=()=>enter(room.id);
      button.disabled=busy;
      body.append(name,info);row.append(body,button);$('list').append(row);
    }
  }
  function directory(){
    ready();
    $('rooms').hidden=false;
    lock(false);
    notice('Looking for golfers…');
    const listing=query(rooms,where('listed','>',Timestamp.fromMillis(Date.now()-ttl)),orderBy('listed','desc'),limit(40));
    unsub=onSnapshot(listing,{includeMetadataChanges:true},snap=>{
      stream=snap.docs.map(s=>({...s.data(),id:s.id}));
      if(!$('notice').classList.contains('bad'))notice(snap.metadata.fromCache?'Reconnecting…':'Live · One open seat per lobby');
      refreshList();
    },()=>fail('Cannot read the lobby list. Check your connection and try again.'));
    expire=setInterval(refreshList,10000);
  }
  // Invitees explicitly choose Join. A refresh by a seated player restores that seat.
  if(invite&&codePattern.test(invite)&&localStorage.getItem('arcane.seat.'+invite)===uid){
    open(doc(rooms,invite));
  }else directory();
  $('copy').onclick=async()=>{
    try{await navigator.clipboard.writeText(location.href);$('copy').textContent='Link copied'}
    catch{$('copy').textContent='Share code '+ref.id}
  };
  $('cancel').onclick=async()=>{
    try{await deleteDoc(ref);back()}catch{$('waitText').textContent='Could not close lobby. Try again.'}
  };
  function open(target){
    unsub?.();clearInterval(expire);ref=target;
    localStorage.setItem('arcane.seat.'+ref.id,uid);
    history.replaceState({},'',roomUrl(ref.id));
    $('rooms').hidden=true;
    loading('Opening lobby '+ref.id+'…');
    unsub=onSnapshot(ref,{includeMetadataChanges:true},snap=>{
      if(snap.metadata.hasPendingWrites)return;
      connected=!snap.metadata.fromCache;
      if(!connected&&!state)return;
      if(!snap.exists()){back();return}
      state=snap.data();me=seat(state,uid);
      if(me<0){back();return}
      if(!state.a?.shots)return fail('This older one-hole match has ended. Start a new nine.');
      if(state.phase==='open'){
        ready();
        $('waiting').hidden=false;
        $('roomCode').textContent=ref.id;
        $('place').textContent='9 holes · '+holes.get(state.course).split(' · ')[0];
        $('waitText').textContent=connected?'Waiting for a second golfer…':'Reconnecting…';
        if(!beat)beat=setInterval(()=>{
          if(state.phase==='open')updateDoc(ref,{listed:serverTimestamp()})
            .catch(()=>{$('waitText').textContent='Reconnecting…'});
        },40000);
        return;
      }
      clearInterval(beat);
      $('waiting').hidden=true;
      $('match').hidden=false;
      if(!tick)tick=setInterval(pulse,250);
      sync();
    },()=>fail('This match is no longer available. Return to open lobbies.'));
  }
  const canPlay=()=>!!engine&&!failed&&!loadingGame&&connected&&!watching&&!submitting&&mayShoot(state,me);
  const over=()=>state.phase==='done'||state.phase==='closed';
  const own=()=>state[mine()],other=()=>state[theirs()];
  const shopping=()=>state.phase==='shop'&&Date.now()>=shopOpens(state);
  function details(){
    $('report').textContent='Swing together · Watch the other shot before playing again · Fewest strokes over nine holes wins';
  }
  function error(message){failed=true;frame.inert=true;fail(message)}
  async function boot(){
    loadingGame=true;frame.inert=true;
    const hole=state.hole,course=courseIndex(state);
    // On reconnect, replay the latest available shot instead of spending the
    // remaining shop time replaying a whole completed hole.
    loadedHole=hole;watched=Math.max(0,visibleShots(state,me).length-1);watching=playing=false;
    previousPeek=displayKey=shopMessage=seenKey='';
    $('watchPanel').hidden=$('shop').hidden=true;
    loading('Preparing '+holes.get(course).split(' · ')[0]+'…');
    try{
      const n=own().shots.length;
      const saved=n&&!finished(own())&&JSON.parse(localStorage.getItem(savedKey(hole,n))||'null');
      if(n&&!saved&&!finished(own())){
        failed=true;ready();return;
      }
      const link=window.arcaneDuel??={};
      Object.assign(link,{course,seed:(state.seed^Math.imul(hole,0x6c078965))>>>0,
        saved,gold:own().gold,deck:own().deck,submit,error,canPlay,details,leave,
        stroke(){playing=true;sync();publishPeek()},
        ready(api){
          engine=api;loadingGame=false;clearInterval(timer);
          ready();sync();
        },
        replayEnded(){watching=false;sync()}
      });
      if(engine){engine.tee();return}
      const res=await fetch(game);
      if(!res.ok)throw Error('Game not found');
      frame.srcdoc=onlinePage(await res.text(),game.href);
      timer=setInterval(()=>{
        const b=frame.contentWindow?.arcaneBoot;
        if(over())clearInterval(timer);
        else if(b?.status==='error'||!$('recovery').hidden){
          clearInterval(timer);error('Could not load the course. Reopen the match.');
        }else if(b?.registered){
          const ratio=link.artProgress?.()||0;
          $('progress').value=10+80*ratio;
          $('status').textContent=(ratio<1?'Painting ':'Setting the tee at ')+holes.get(course).split(' · ')[0]+'…';
        }
      },300);
    }catch(e){console.error(e);error('Could not prepare this hole. Reopen the match.')}
  }
  // Send changed choices only while the other golfer is waiting. Aim motion
  // and intermediate pointer events remain local. A stale preview never scores.
  function publishPeek(){
    if(!canPlay()||mayShoot(state,1-me))return;
    const value=[state.hole,own().shots.length,engine.snapshot()].join('/');
    if(previousPeek===value)return;
    previousPeek=value;lastPeek=Date.now();
    updateDoc(ref,{['p'+mine()]:value}).catch(()=>{
      if(previousPeek===value)previousPeek='';
    });
  }
  function spectate(){
    const rival=other(),raw=state['p'+theirs()];
    const key=state.hole+'/'+rival.shots.length+'/'+raw;
    if(key===seenKey)return;
    seenKey=key;
    $('watchName').textContent=theirName()+' · Shot '+(rival.shots.length+1);
    const [hole,count,club,power,cards,mode]=raw.split('/');
    const current=+hole===state.hole&&+count===rival.shots.length&&['0','1','2'].includes(club)&&+power>=0&&+power<=100;
    $('action').textContent=!current?'Waiting for a shot':mode==='swing'?'Ball in flight':mode==='pick'?'Choosing a ball':'Planning the shot';
    $('club').textContent=current?['Driver','Iron','Wedge'][+club]+' · '+power+'%':'Your shot is in';
    const ids=current&&cards?cards.split(',').map(Number).filter(id=>Number.isInteger(id)&&(id>=1&&id<=10||stock.includes(id))):[];
    $('plays').replaceChildren(...ids.slice(-5).map(id=>{
      const card=engine.print(id),img=new Image();img.src=card.src;img.alt=card.name;return img;
    }));
    $('spellNames').textContent=ids.length?ids.slice(-10).map(id=>engine.print(id).name).join(' · '):'No spells selected';
  }
  function watch(shot=visibleShots(state,me).at(-1)){
    if(!shot||!engine||watching||submitting||playing||loadingGame||shopping())return;
    watched=Math.max(watched,shot.seq);watching=true;
    $('result').hidden=$('watchPanel').hidden=true;frame.inert=true;
    engine.watch(shot,theirName());
    sync();
  }
  function sync(){
    const d=state;
    if(!d||d.phase==='open')return;
    if(!over()&&!loadingGame&&loadedHole!==d.hole&&!failed)boot();
    const shots=visibleShots(d,me),opp=shots.at(-1);
    const onCourse=engine&&!loadingGame&&d.hole===loadedHole;
    const inShop=shopping();
    $('round').textContent='Hole '+(d.hole+1)+'/9';
    for(const [i,key] of ['a','b'].entries()){
      const p=d[key],name=i===me?'You':theirName();
      const hidden=i!==me&&shots.length<p.shots.length&&!over();
      const total=hidden?p.scores.slice(0,d.hole).reduce((a,b)=>a+b,0)+(opp?.total||0):score(p);
      $(key).textContent=name+' · '+total+(hidden?' · Shot in':finished(p)?' ✓':'');
    }
    if(onCourse&&opp)engine.mark(opp);
    if(onCourse&&shots.length>watched&&!watching&&!submitting&&!playing&&d.phase!=='closed'&&!inShop){
      watch(shots[watched]);return;
    }
    const observing=onCourse&&!watching&&!submitting&&d.phase==='active'&&!mayShoot(d,me);
    $('watchPanel').hidden=!observing;
    if(observing)spectate();
    $('shop').hidden=!(inShop&&onCourse&&!watching);
    $('leave').textContent=over()?'Lobbies':'Leave';
    $('replay').disabled=!onCourse||!opp||watching||playing||submitting||d.phase==='shop';
    if(over()&&!watching&&!submitting){
      ready();
      $('outcome').textContent=result(d,me);
      $('scores').textContent=$('a').textContent+'   /   '+$('b').textContent;
      $('last').hidden=!onCourse||!opp;
      renderScores();
      $('result').hidden=false;
    }
    $('turn').textContent=!connected?'Reconnecting…':watching?'Shot replay':over()?'Match over':
      submitting?'Sending shot…':inShop?'Spell shop':d.phase==='shop'?'Hole complete':
      observing?'Watching':playing?'Swinging':'Play shot '+(own().shots.length+1);
    if(!$('shop').hidden)renderShop();
    else if(onCourse&&opp)$('report').textContent=theirName()+' · '+engine.describe(watching?shots[watched-1]:opp,watching)
      +(watching?'':opp.done?' · Finished':' · '+opp.left+' yd to pin');
    else details();
    const wasLocked=frame.inert;
    frame.inert=!canPlay();
    if(wasLocked&&!frame.inert)frame.focus();
    if(!connected)$('report').textContent='Reconnecting to Firebase…';
    if(failed&&!over()){
      $('turn').textContent='Paused';
      $('report').textContent='Resume on your original device or choose Leave to concede.';
    }
    if(over()||finished(own())){
      for(let n=1;n<=own().shots.length;n++)localStorage.removeItem(savedKey(d.hole,n));
    }
  }
  function renderScores(){
    if(scoreKey===state.phase)return;
    scoreKey=state.phase;
    const table=document.createElement('table');
    const row=(name,values)=>{
      const tr=table.insertRow(),th=document.createElement('th');th.textContent=name;tr.append(th);
      for(const v of values)tr.insertCell().textContent=v??'–';
    };
    const cols=Array.from({length:9},(_,i)=>i);
    row('Hole',cols.map(i=>i+1));row('Par',cols.map(i=>parFor(state,i)));
    row('You',cols.map(i=>own().scores[i]));row('Opponent',cols.map(i=>other().scores[i]));
    $('scorecard').replaceChildren(table);
  }
  function pulse(){
    if(!state||over())return;
    if(state.phase==='active'){
      if(Date.now()-lastPeek>=750)publishPeek();
    }else if(state.phase==='shop'){
      if(shopping()&&$('shop').hidden&&!watching&&!loadingGame)sync();
      if(!$('shop').hidden)renderShop();
      if(connected&&!advancing&&Date.now()>attemptAfter&&(state.a.ready&&state.b.ready||Date.now()>=deadline(state)))nextTee();
    }
  }
  function renderShop(){
    const p=own(),seconds=Math.max(0,(deadline(state)-Date.now())/1000);
    $('seconds').textContent=Math.ceil(seconds)+'s';
    $('clock').value=seconds;
    const key=[state.hole,p.gold,p.cart.join(','),p.ready,other().ready,connected,shopBusy,seconds>0,shopMessage].join('/');
    if(displayKey===key)return;
    displayKey=key;
    $('purse').textContent=(p.gold-spend(p))+' gold';
    $('payout').textContent=last(p).total+' strokes · +'+earned(last(p).total,parFor(state))+' gold · Select cards to buy. Tap again to undo.';
    const lock=p.ready||!connected||shopBusy||!seconds;
    if(!$('stock').children.length){
      for(const id of stock){
        const card=engine.print(id),btn=document.createElement('button'),img=new Image();
        img.src=card.src;img.alt='';btn.dataset.card=id;
        const name=document.createElement('b'),effect=document.createElement('small'),cost=document.createElement('span');
        name.textContent=card.name;effect.textContent=card.effect;
        btn.title=card.focus+' focus · '+card.effect;
        btn.append(img,name,effect,cost);btn.onclick=()=>order(id);$('stock').append(btn);
      }
    }
    for(const btn of $('stock').children){
      const picked=p.cart.includes(+btn.dataset.card);
      btn.setAttribute('aria-pressed',String(picked));btn.disabled=lock||(!picked&&p.gold-spend(p)<price);
      btn.lastChild.textContent=picked?'✓ Selected':price+' gold';
    }
    $('build').textContent='Deck · '+(15+p.deck.length+p.cart.length)+' cards · '+spend(p)+' gold selected';
    $('next').textContent='Next · '+holes.get(courseIndex(state,state.hole+1));
    $('ready').disabled=lock;
    $('ready').textContent=p.ready?'Ready ✓':seconds?'Ready':'Teeing off…';
    $('receipt').textContent=shopMessage;
    $('report').textContent=theirName()+(other().ready?' is ready':' is shopping')+' · Selections lock at Ready or when time runs out.';
  }
  async function order(id){
    if(shopBusy||state.phase!=='shop')return;
    const hole=state.hole;shopBusy=true;shopMessage='';renderShop();
    try{
      await runTransaction(db,async tx=>{
        const d=(await tx.get(ref)).data();
        tx.update(ref,choose(d,uid,hole,id));
      });
    }catch(e){shopMessage='Selection not confirmed. Check your gold and time.'}
    finally{shopBusy=false;sync()}
  }
  $('ready').onclick=()=>order(null);
  async function nextTee(){
    const hole=state.hole;advancing=true;
    try{
      await runTransaction(db,async tx=>{
        const change=advance((await tx.get(ref)).data(),hole);
        if(change)tx.update(ref,change);
      });
    }catch{attemptAfter=Date.now()+1200}
    finally{advancing=false}
  }
  async function submit(shot,save){
    if(submitting)return;
    const hole=state.hole,n=own().shots.length;
    submitting=true;playing=false;frame.inert=true;
    sync();
    try{
      // A simultaneous rival commit can retry this transaction without losing our own shot.
      localStorage.setItem(savedKey(hole,n+1),save);
      const transact=build=>runTransaction(db,async tx=>{
        const room=(await tx.get(ref)).data();
        tx.update(ref,build(room));
      });
      await commitShot(transact,uid,hole,n,shot,serverTimestamp());
      if(n)localStorage.removeItem(savedKey(hole,n));
      engine.resume();
    }catch(e){
      console.error(e);
      if(state.phase==='active')error('Shot could not be confirmed. Reopen to resume the last saved shot.');
    }finally{submitting=false;sync()}
  }
  function leave(){
    if(over())return back();
    if(!$('confirm').open)$('confirm').showModal();
  }
  $('confirm').onclose=async()=>{
    if($('confirm').returnValue!=='leave'){frame.focus();return}
    try{await updateDoc(ref,{phase:'closed',quit:me});back()}
    catch{error('Could not leave the match. Check your connection.')}
  };
  $('leave').onclick=leave;
  $('again').onclick=back;
  $('replay').onclick=$('last').onclick=()=>watch();
  window.addEventListener('pagehide',()=>{unsub?.();clearInterval(beat);clearInterval(expire);clearInterval(timer);clearInterval(tick)});
  window.addEventListener('pageshow',e=>{if(e.persisted)location.reload()});
}
