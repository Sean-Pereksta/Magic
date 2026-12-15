import { playerSession } from '../lobby/player-account.mjs';

// This adapter resolves a name for older game engines. The ranked service
// independently authenticates every seat and never accepts this as proof.
export async function verifiedGamePlayer(auth, read) {
  if (auth.authStateReady) await auth.authStateReady();
  else await new Promise((resolve, reject) => {
    const stop = auth.onAuthStateChanged(() => { stop(); resolve(); }, reject);
  });
  const user = auth.currentUser;
  if (!user || user.isAnonymous || !user.emailVerified) return null;
  if (!read) {
    // Only games on the hub SDK use this default. Other SDKs supply a reader.
    const { getFirestore, getDocFromServer, doc } =
      await import('https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js');
    const db = getFirestore(auth.app);
    read = async (...path) => (await getDocFromServer(doc(db, ...path))).data();
  }
  const session = await playerSession(user, read);
  if (auth.currentUser?.uid !== user.uid) throw Error('Your account changed. Reopen the game from the lobby.');
  return session.step === 'ready' ? { uid: user.uid, username: session.name } : null;
}

// A failed lookup for a signed-in player must never start a game under a URL alias.
export async function gamePlayer(auth, read) {
  try { return await verifiedGamePlayer(auth, read); }
  catch (error) {
    if (typeof alert === 'function') alert('Unable to verify your Catnmice profile. Check your connection and reopen this game from the lobby.');
    throw error;
  }
}
