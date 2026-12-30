import { initializeApp, getApps, getApp } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-app.js';
import { getAuth } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-auth.js';
import { getFirestore, doc, getDocFromServer, updateDoc, deleteField, deleteDoc, onSnapshot } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js';
import { firebaseConfig } from '../../lobby/firebase-config.mjs';
import { seats, rendezvous } from './radio.mjs?v=10';

export async function connect(roomId, fail) {
  if (!/^[a-zA-Z0-9]{20}$/.test(roomId)) throw Error('Use the room link from Catnmice.');
  const app=getApps().length?getApp():initializeApp(firebaseConfig);
  const auth=getAuth(app);
  await auth.authStateReady();
  if (!auth.currentUser || auth.currentUser.isAnonymous) throw Error('Sign in at Catnmice and join the waiting room again.');
  const user=auth.currentUser, db=getFirestore(app), ref=doc(db,'lobbies',roomId);
  const lobby=await getDocFromServer(ref);
  const crew=seats(lobby.data(),user);
  const radio=await rendezvous({
    roomId,crew,fail,
    write:(field,value)=>{
      if(auth.currentUser?.uid!==user.uid)throw Error('Sign in again.');
      return updateDoc(ref,field,value);
    },
    watch:(receive,failed)=>onSnapshot(ref,snap=>receive(snap.data()),failed)
  });
  let released=false;
  function release(){
    if (released) return;
    released=true;
    radio.stop();
    // The server peer calls this after every player acknowledges scene load.
    if (crew.id===1) void updateDoc(ref,{falseWakeLinks:deleteField()}).catch(()=>{});
  }
  async function leave() {
    radio.stop();
    if (crew.id===1 && auth.currentUser?.uid===user.uid) {
      await deleteDoc(ref);
    }
    try {
      for (const k of ['gh.lastLobbyId','gh.staleLobbyCleanupId']) {
        if(localStorage.getItem(k)===roomId)localStorage.removeItem(k);
      }
    }catch{}
  }
  return {crew,radio,release,leave};
}
