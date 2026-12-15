// Never transfer an ID token to a game URL, player-hosted server or another origin.
const endpoint='https://catnmice-community-959619818996.us-central1.run.app/v1/community';
import {ratingMode} from './rating-modes.mjs';

function verify(auth,username) {
  const user=auth?.currentUser;
  if(!user?.uid||user.isAnonymous||!user.emailVerified||!username||username.includes('/'))
    throw Error('Sign in with a verified Catnmice profile.');
  return user;
}

export async function communityRequest(auth,username,message) {
  const user=verify(auth,username);
  const token=await user.getIdToken();
  if(auth.currentUser!==user)throw Error('Your account changed. Reopen your profile.');
  const controller=new AbortController();
  // The standalone service scales to zero. Leave time for the first request
  // to start an instance and verify the session before settling any vote.
  const timer=setTimeout(()=>controller.abort(),25000);
  try{
    const response=await fetch(endpoint,{
      method:'POST',mode:'cors',credentials:'omit',redirect:'error',referrerPolicy:'no-referrer',
      headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
      body:JSON.stringify({...message,username}),signal:controller.signal,
      keepalive:message.action==='seat'
    });
    const data=await response.json();
    if(!response.ok)throw Error(data.error||'Match review is unavailable.');
    if(auth.currentUser!==user)throw Error('Your account changed.');
    return data;
  }finally{ clearTimeout(timer); }
}

export async function attachOnline({db,auth,game,username,kind='online',store}) {
  const user=verify(auth,username);
  if(!/^[a-z][a-z0-9]{1,63}$/.test(game)||!['lobby','online','external'].includes(kind))throw Error('Invalid game link.');
  if(!db) return;
  const api=store||await import('https://www.gstatic.com/firebasejs/10.7.1/firebase-firestore.js');
  if(auth.currentUser!==user)throw Error('Your account changed.');
  // A launch is public profile activity. This path cannot contain a rating,
  // room ID, invitation code, game result or third-party session details.
  await api.setDoc(api.doc(db,'hubGameAccounts',username,'games',game),{
    uid:user.uid,username,game,joinedAt:api.serverTimestamp(),kind
  });
}

export async function attachLobby(context){
  const {auth,username,game,lobbyId}=context;
  const link=attachOnline({...context,kind:'lobby'});
  if(ratingMode(game)!=='lobby')return link;
  const seat=communityRequest(auth,username,{action:'seat',game,lobbyId});
  await Promise.all([link,seat]);
}

export function launchKind(game){
  const route=game.multiplayerRoute||game.route;
  return game.key==='triplefrontier'||/^https?:\/\//i.test(route)?'external':'online';
}

export function verifiedRoom(game,uid,username){
  const members={[uid]:username};
  return ['ironthrone','crowncouncil'].includes(game)
    ? {hostUid:uid,members} : {hubMembers:members};
}

export function occupant(data,uid,username){
  if(!uid||!username||!data?.players?.includes(username))return false;
  if(data.hubMembers)return data.hubMembers[uid]===username;
  return !data.hostUid||data.members?.[uid]===username;
}

export function joinPatch(room,uid,name,now=Date.now()){
  if(!room.hubMembers) return room.players.includes(name)?null:{players:[...room.players,name],updatedAt:now};
  if(occupant(room,uid,name))return null;
  if(!uid||!name||room.hubMembers[uid]||room.players.includes(name))throw Error('That seat belongs to another account.');
  return {players:[...room.players,name],hubMembers:{...room.hubMembers,[uid]:name},updatedAt:now};
}
