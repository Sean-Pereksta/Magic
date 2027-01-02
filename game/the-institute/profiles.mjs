import { initializeApp } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-app.js';
import { getAuth, onAuthStateChanged, signInAnonymously } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-auth.js';
import * as store from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js';
import { firebaseConfig } from '/lobby/firebase-config.mjs';
import { playerSession } from '/lobby/player-account.mjs?v=2';
import { field, personal, better, rankedRows, checkpoint, retainBest } from './standings.mjs?v=90';

export function connect(expected, notify) {
  const app=initializeApp(firebaseConfig);
  const auth=getAuth(app), db=store.getFirestore(app);
  let first=true, pinned=null, binding=null, profile=null, state='waiting', sending=false;
  let timer, delay=1600, invalidated=false, browsing;
  const pending=new Map();
  const active=()=>!!binding && !invalidated && auth.currentUser?.uid===pinned && !auth.currentUser.isAnonymous && auth.currentUser.emailVerified;
  const describe=b=>({state, name:active()?binding.name:'', best:active()?personal(profile,b):null, pending:pending.has(b.id)});
  const cache=()=>{
    if (!active()) return;
    try {
      const key='institute.pending.v1.'+binding.uid;
      if (pending.size) sessionStorage.setItem(key,JSON.stringify([...pending.values()]));
      else sessionStorage.removeItem(key);
    } catch {}
  };
  function disconnect(reason) {
    invalidated=true;
    clearTimeout(timer);
    state=reason; binding=profile=null;
    pending.clear();
    notify();
  }
  function schedule(fn) {
    clearTimeout(timer);
    timer=setTimeout(fn,delay);
    delay=Math.min(45000,delay*2);
  }
  function queue(message) {
    if (invalidated) return;
    const entry=checkpoint(message);
    if (!entry || !entry.defeated || !better(entry,pending.get(entry.b.id))) return;
    if (active() && !better(entry,personal(profile,entry.b))) return;
    const {waves,defeated,ended,b}=entry;
    pending.set(b.id,{waves,defeated,ended,seats:b.seats,skill:b.skill});
    cache();
  }
  async function flush() {
    if (!active() || sending || !pending.size) return;
    sending=true;
    clearTimeout(timer);
    state='saving'; notify();
    try {
      while (active() && pending.size) {
        const [id,message]=pending.entries().next().value;
        const score=await retainBest(store,db,binding,message,active);
        if (!active()) return;
        if (!score) throw Error('Score unavailable');
        profile.gameStats??={};
        profile.gameStats.theInstitute??={};
        profile.gameStats.theInstitute.lastStand??={};
        profile.gameStats.theInstitute.lastStand[id]=score;
        if (!better(pending.get(id),score)) pending.delete(id);
        cache();
      }
      if (active()) {
        delay=1600;
        state='saved';
        notify(true);
      }
    } catch(error) {
      if (!active() || error.message==='Profile changed' || error.code==='permission-denied') {
        disconnect('changed');
      } else {
        state='retry';
        schedule(flush);
        notify();
      }
    } finally {sending=false;}
  }
  async function bind(user) {
    if (invalidated || auth.currentUser?.uid!==pinned) return;
    try {
      const result=await playerSession(user,async(...path)=>(await store.getDocFromServer(store.doc(db,...path))).data());
      if (invalidated || auth.currentUser?.uid!==pinned) return;
      if (result.step!=='ready' || (expected.name && result.name!==expected.name)) return disconnect('changed');
      binding=Object.freeze({name:result.name,uid:user.uid});
      profile=result.profile;
      try {
        const saved=JSON.parse(sessionStorage.getItem('institute.pending.v1.'+user.uid)||'[]');
        if (Array.isArray(saved)) for(const message of saved) queue(message);
      } catch {}
      delay=1600; state='ready'; notify(true);
      void flush();
    } catch(error) {
      if (invalidated || auth.currentUser?.uid!==pinned) return;
      if (['unavailable','deadline-exceeded','aborted'].includes(error.code) || navigator.onLine===false) {
        state='offline'; notify(); schedule(()=>bind(user));
      } else disconnect('changed');
    }
  }
  onAuthStateChanged(auth,user=>{
    if (invalidated) return;
    if (!first) {
      if (user?.uid!==pinned || (binding && !active())) disconnect('changed');
      return;
    }
    first=false;
    pinned=user?.uid || null;
    if ((expected.uid && pinned!==expected.uid) || (expected.name && !pinned)) return disconnect('changed');
    if (expected.guest || !user || user.isAnonymous || !user.emailVerified) return disconnect('guest');
    void bind(user);
  },()=>disconnect('offline'));
  addEventListener('online',()=>{if (active()) void flush();else if (!invalidated && auth.currentUser && state==='offline') void bind(auth.currentUser);});
  return {
    describe,
    record(message){queue(message);void flush();},
    async board(b){
      await auth.authStateReady();
      // The launcher can load before the lobby has opened its guest session.
      // Only request the same read access when the visitor opens Records.
      if (!auth.currentUser && !pinned && !expected.uid && !expected.name) {
        try {
          browsing??=signInAnonymously(auth).finally(()=>{browsing=null;});
          await browsing;
        } catch {return null;}
      }
      if (!auth.currentUser) return null;
      const source=store.query(store.collection(db,'users'),store.orderBy(field(b)+'.rank','desc'),store.limit(30));
      const docs=await store.getDocsFromServer(source);
      return rankedRows(b,docs.docs);
    }
  };
}
