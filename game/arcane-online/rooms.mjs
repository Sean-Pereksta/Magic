import {initializeApp} from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-app.js';
import {getAuth,signInAnonymously} from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-auth.js';
import {getFirestore,collection,doc,query,where,orderBy,limit,onSnapshot,runTransaction,setDoc,updateDoc,deleteDoc,deleteField,serverTimestamp,Timestamp} from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js';
import {firebaseConfig} from '../../lobby/firebase-config.mjs';
import {holes,makeCode,codePattern,ttl,seat,openRoom,joinRoom,nextShot,result} from './match.mjs';
import {onlinePage} from './golf.mjs';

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
  const savedKey=seq=>'arcane.duel.'+ref.id+'.'+me+'.'+seq;
  let ref,state,me,engine,unsub,beat,expire,loadingGame=false,connected=false,busy=false,playing=false;
  let watched=0,watching=false,stream=[],submitting=false,failed=false;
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
          tx.update(target,joinRoom(d,uid,name,serverTimestamp(),deleteField()));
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
    const visible=stream.filter(x=>x.listed?.toMillis()>Date.now()-ttl);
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
      info.textContent=holes.get(room.course)+' · '+room.id;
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
      if(state.phase==='open'){
        ready();
        $('waiting').hidden=false;
        $('roomCode').textContent=ref.id;
        $('place').textContent=holes.get(state.course);
        $('waitText').textContent=connected?'Waiting for a second golfer…':'Reconnecting…';
        if(!beat)beat=setInterval(()=>{
          if(state.phase==='open')updateDoc(ref,{listed:serverTimestamp(),updated:serverTimestamp()})
            .catch(()=>{$('waitText').textContent='Reconnecting…'});
        },40000);
        return;
      }
      clearInterval(beat);
      $('waiting').hidden=true;
      $('match').hidden=false;
      if(!loadingGame&&!engine&&state.phase==='active')boot();
      sync();
    },()=>fail('This match is no longer available. Return to open lobbies.'));
  }
  const canPlay=()=>!!engine&&!failed&&state.phase==='active'&&connected&&!watching&&!submitting&&state.turn===me;
  function details(){
    $('report').textContent='One hole · Same Classic deck and wind · Fewest strokes wins · Aqua marker shows your opponent.';
  }
  function error(message){failed=true;frame.inert=true;fail(message)}
  async function boot(){
    loadingGame=true;frame.inert=true;
    loading('Unrolling the course map…');
    try{
      const own=state[mine()];
      const saved=own&&JSON.parse(localStorage.getItem(savedKey(own.seq))||'null');
      if(own&&!saved&&!own.done){
        failed=true;
        ready();return;
      }
      window.arcaneDuel={course:state.course,seed:state.seed,saved,submit,error,canPlay,details,leave,stroke(){playing=true;sync()},
        ready(api){
          engine=api;loadingGame=false;clearInterval(timer);
          ready();sync();
        },
        replayEnded(){watching=false;sync()}
      };
      const res=await fetch(game);
      if(!res.ok)throw Error('Game not found');
      const page=onlinePage(await res.text(),game.href);
      frame.srcdoc=page;
      const timer=setInterval(()=>{
        const b=frame.contentWindow?.arcaneBoot;
        if(state.phase==='closed'){
          clearInterval(timer);
        }else if(b?.status==='error'||!$('recovery').hidden){
          clearInterval(timer);error('Could not load the course. Reopen the match.');
        }else if(b?.registered){
          const ratio=window.arcaneDuel.artProgress?.()||0;
          $('progress').value=10+80*ratio;
          $('status').textContent=(ratio<1?'Painting ':'Setting the tee at ')+holes.get(state.course).split(' · ')[0]+'…';
        }
      },300);
    }catch(e){console.error(e);error('Could not prepare this hole. Reopen the match.')}
  }
  function watch(){
    const shot=state[theirs()];
    if(!shot||!engine||watching||submitting||playing)return;
    watched=shot.seq;watching=true;
    $('result').hidden=true;frame.inert=true;
    engine.watch(shot,theirName());
    sync();
  }
  function sync(){
    const d=state,opp=d[theirs()];
    for(const [i,key] of ['a','b'].entries()){
      const shot=d[key];
      $(key).textContent=(i===me?'You':i?d.guestName:d.hostName)+' · '+(shot?.total||0)+(shot?.done?' ✓':'');
    }
    if(engine&&opp){
      engine.mark(opp);
      if(opp.seq>watched&&!watching&&!submitting&&!playing&&d.phase!=='closed'){watch();return}
      $('report').textContent=theirName()+' · '+engine.describe(opp,watching)
        +(watching?'':opp.done?' · Finished':' · '+opp.left+' yd to pin');
    }else details();
    const over=d.phase==='done'||d.phase==='closed';
    $('leave').textContent=over?'Lobbies':'Leave';
    $('replay').disabled=!engine||!opp||watching||playing||submitting;
    if(over&&!watching){
      ready();
      // Keep the public scorecard, discard this device's private practice state.
      for(let seq=1;seq<=d.seq;seq++)localStorage.removeItem(savedKey(seq));
      $('outcome').textContent=result(d,me);
      $('scores').textContent=$('a').textContent+'   /   '+$('b').textContent;
      $('last').hidden=!engine||!opp;
      $('result').hidden=false;
    }
    $('turn').textContent=!connected?'Reconnecting…':watching?'Shot replay':over?'Match over':
      submitting?'Sending shot…':d.turn===me?'Your turn':d[mine()]?.done?'You finished':'Their turn';
    const wasLocked=frame.inert;
    frame.inert=!canPlay();
    if(wasLocked&&!frame.inert)frame.focus();
    if(!connected)$('report').textContent='Waiting for Firebase. Your turn is saved on this device.';
    if(failed&&!over){
      $('turn').textContent='Paused';
      $('report').textContent='Resume on your original device or choose Leave to concede.';
    }
  }
  async function submit(shot,save){
    if(submitting)return;
    const seq=state.seq,previous=state[mine()]?.seq;
    submitting=true;playing=false;frame.inert=true;
    sync();
    try{
      // Save the exact lie before committing. Keep the previous turn until confirmed.
      localStorage.setItem(savedKey(seq+1),save);
      await runTransaction(db,async tx=>{
        const room=(await tx.get(ref)).data();
        tx.update(ref,nextShot(room,uid,seq,shot,serverTimestamp()));
      });
      if(previous)localStorage.removeItem(savedKey(previous));
      engine.resume();
    }catch(e){
      console.error(e);
      if(state.phase==='active')error('Shot could not be confirmed. Reopen to resume the last saved turn.');
    }finally{submitting=false;sync()}
  }
  function leave(){
    if(state.phase!=='active')return back();
    if(!$('confirm').open)$('confirm').showModal();
  }
  $('confirm').onclose=async()=>{
    if($('confirm').returnValue!=='leave'){frame.focus();return}
    try{await updateDoc(ref,{phase:'closed',turn:me,updated:serverTimestamp()});back()}
    catch{error('Could not leave the match. Check your connection.')}
  };
  $('leave').onclick=leave;
  $('again').onclick=back;
  $('replay').onclick=$('last').onclick=watch;
  window.addEventListener('pagehide',()=>{unsub?.();clearInterval(beat);clearInterval(expire)});
  window.addEventListener('pageshow',e=>{if(e.persisted)location.reload()});
}
