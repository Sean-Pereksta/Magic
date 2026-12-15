import {playerSession} from '../../../lobby/player-account.mjs';

// URL names and the last solo profile can both be stale on a shared device.
export async function resolveCommander({auth, db, storeApi}) {
  const user = auth.currentUser;
  if (!user?.uid) throw new Error('Reconnect to the Game Hub to restore your seat.');
  const result = await playerSession(user, async (...path) => {
    const snapshot = await storeApi.getDocFromServer(storeApi.doc(db, ...path));
    return snapshot.data();
  });
  if (auth.currentUser?.uid !== user.uid) throw new Error('Your account changed. Reopen the lobby.');
  if (result.step !== 'ready') {
    return {uid: user.uid, username: null, displayName: 'Guest-' + user.uid.slice(0, 8), linked: false};
  }
  return {uid: user.uid, username: result.name, displayName: result.name, linked: true,
    avatar: result.profile.photoURL || result.profile.avatar || null};
}

async function attachSeat(context) {
  const {attachLobby} = await import('../../../lobby/online-account.mjs');
  return attachLobby(context);
}

export async function linkCommander(connection, identity, lobbyId, room, attach = attachSeat) {
  const {db, auth} = connection;
  const {uid, username} = identity;
  const name = username || identity.displayName;
  if (auth.currentUser?.uid !== uid || room.gameType !== 'turncraft' || room.turncraftVersion !== 1 ||
      !room.turncraftSeats?.includes(uid) || room.members?.[uid] !== name || room.turncraftPlayers?.[uid]?.name !== name) {
    throw new Error('Reopen the Game Hub profile that joined this lobby.');
  }
  if (!identity.linked || !username) {
    if (room.ranked) throw new Error('Verify your Game Hub account before playing a ranked duel.');
    return 'guest';
  }
  const current = () => auth.currentUser?.uid === uid && auth.currentUser.emailVerified && !auth.currentUser.isAnonymous;
  if (!current()) throw new Error('Your account changed. Reopen the lobby.');
  if (room.status === 'finished') return 'finished';
  try {
    await attach({db, auth, game: 'turncraft', lobbyId, username});
  } catch {
    if (!current()) throw new Error('Your account changed. Reopen the lobby.');
    // TurnCraft can save native MMR using verified match receipts when
    // the separate community service is down. Re-check the binding first.
    if (room.ranked) {
      const restored = await resolveCommander(connection);
      if (restored.uid !== uid || restored.username !== username || !restored.linked) {
        throw new Error('Your ranked seat could not be verified. Reconnect and try again.');
      }
    }
    return 'pending';
  }
  if (!current()) throw new Error('Your account changed. Reopen the lobby.');
  return 'linked';
}
