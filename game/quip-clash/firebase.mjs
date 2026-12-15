import { initializeApp, getApps } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-app.js';
import { getAuth, signInAnonymously } from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-auth.js';
import * as firestore from 'https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js';
import { firebaseConfig } from '../../lobby/firebase-config.mjs';

import { playerSession } from '../../lobby/player-account.mjs';

export const sdk = firestore;
const app = getApps().find(app => app.name === '[DEFAULT]') || initializeApp(firebaseConfig);
export const db = firestore.getFirestore(app);
export const auth = getAuth(app);
export async function loadIdentity() {
  await auth.authStateReady();
  const user = auth.currentUser || (await signInAnonymously(auth)).user;
  const session=await playerSession(user,async (...path)=>(await firestore.getDocFromServer(firestore.doc(db,...path))).data());
  if(session.step!=='ready' || auth.currentUser?.uid!==user.uid)return null;
  const {name:username,profile}=session;
  return { uid: user.uid, username, displayName: String(profile.displayName || username).slice(0, 80) };
}
