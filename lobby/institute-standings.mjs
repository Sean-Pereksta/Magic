// Shared by Last Stand, the hub profile and the hub's All game standings.
export const difficulties = ['Recruit', 'Standard', 'Veteran', 'Imperial', 'Conqueror'];
export const modes = ['Solo', 'Co-op · 2', 'Co-op · 3', 'Co-op · 4', 'Co-op · 5'];
export const boards = modes.flatMap((mode, i) => difficulties.map((difficulty, skill) => ({
  id: ['solo', 'coop', 'trio', 'squad', 'five'][i] + skill, seats: i + 1, skill, mode, difficulty,
  title: 'Last Stand · ' + mode + ' · ' + difficulty
})));
export const boardFor = id => boards.find(b => b.id === id);
export const field = b => 'gameStats.theInstitute.lastStand.' + b.id;
export const rank = (waves, defeated) => String(waves).padStart(16, '0') + '.' + String(defeated).padStart(16, '0');
export const better = (a, b) => !!a && (!b || a.waves > b.waves || (a.waves === b.waves && a.defeated > b.defeated));
export const format = r => r.waves.toLocaleString() + (r.waves === 1 ? ' wave' : ' waves') + ' · ' + r.defeated.toLocaleString() + ' defeated';

// Same bounded roster as the shipped game. Verify even reconnects in constant time.
function waveSize(board, wave) {
  const base = [9,13,17,23,30][Math.min(5,wave)-1] + 2*Math.min(5,Math.max(0,wave-5));
  return Math.max(5, Math.min(40, base + [-3,0,2,5,7][board.skill] + 3*(board.seats-1)));
}
export function clearedCount(b, wave) {
  let total = Math.max(0, wave-9)*waveSize(b, 10);
  for (let i=1; i<=Math.min(wave,9); i++) total += waveSize(b, i);
  return total;
}
export function plausible(b, waves, defeated, ended=true) {
  if (!b || !Number.isSafeInteger(waves) || waves<0 || !Number.isSafeInteger(defeated) || defeated<0 || typeof ended!=='boolean') return false;
  const total = clearedCount(b, waves);
  return ended ? defeated>=total && defeated<total+waveSize(b,waves+1) : defeated===total;
}
export function checkpoint(message) {
  const b = boards.find(o => o.skill===message?.skill && o.seats===message?.seats);
  if (!b || typeof message.ended!=='boolean' || !plausible(b,message.waves,message.defeated,message.ended)) return null;
  return {b, waves:message.waves, defeated:message.defeated, ended:message.ended};
}
export function personal(profile, b) {
  const r = profile?.gameStats?.theInstitute?.lastStand?.[b.id];
  if (!r || !r.defeated || !plausible(b,r.waves,r.defeated) || rank(r.waves,r.defeated)!==r.rank) return null;
  return {waves:r.waves, defeated:r.defeated, rank:r.rank};
}
export function personalBests(profile) {
  return boards.map(b=>({b, score:personal(profile,b)})).filter(r=>r.score)
    .sort((x,y)=>y.score.waves-x.score.waves || y.score.defeated-x.score.defeated);
}
export function rankedRows(b, docs) {
  const entries = [];
  for (const document of docs) {
    const data = document.data();
    const r = personal(data,b);
    if (!r || typeof data.username!=='string' || document.id!==data.username || !data.chatAuthUid) continue;
    entries.push({name:document.id, ...r});
  }
  entries.sort((x,y)=>y.waves-x.waves || y.defeated-x.defeated || x.name.localeCompare(y.name));
  entries.forEach((row,i)=>{row.place=i && row.rank===entries[i-1].rank ? entries[i-1].place : i+1;});
  return entries;
}
export async function retainBest(api, db, binding, message, stillSignedIn) {
  const entry = checkpoint(message);
  if (!entry || !entry.defeated || !binding?.uid || !binding.name || !stillSignedIn()) return null;
  const {b,waves,defeated} = entry;
  const path = api.doc(db,'users',binding.name);
  return api.runTransaction(db, async tx=>{
    const data = (await tx.get(path)).data();
    if (!stillSignedIn() || !data || data.username!==binding.name || data.chatAuthUid!==binding.uid) throw Error('Profile changed');
    const previous = personal(data,b);
    if (!better(entry,previous)) return previous;
    const score = {waves, defeated, rank:rank(waves,defeated)};
    // The dotted field preserves every other game and every other difficulty.
    tx.update(path,{[field(b)]:{...score,at:api.serverTimestamp()}});
    return score;
  });
}

const key='institute.launch.v1';
// The ticket is local to this browser tab. An invite never carries a handle or a UID.
export function bindLaunch(url, auth, username) {
  const dest = new URL(url,location.href);
  if (dest.origin!==location.origin || dest.pathname!=='/game/the-institute/') return url;
  const user=auth.currentUser;
  try {
    const token=crypto.randomUUID();
    sessionStorage.setItem(key,JSON.stringify({token,uid:user?.uid || null, name:username || null, guest:!!user?.isAnonymous}));
    dest.searchParams.set('run',token);
  } catch {
    dest.searchParams.set('run','guest');
  }
  return dest.href;
}
export function expectedLaunch() {
  const token=new URL(location.href).searchParams.get('run');
  if (!token) return {};
  try {
    const saved=JSON.parse(sessionStorage.getItem(key));
    if (saved?.token===token) return saved;
  } catch {}
  return {guest:true};
}
