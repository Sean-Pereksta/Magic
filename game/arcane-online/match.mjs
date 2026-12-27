export const holes = new Map([
  [18,'Laurel Bend · Par 4 · 426 yd'],
  [21,'The Bell · Par 3 · 182 yd'],
  [22,'Watchtower · Par 5 · 549 yd']
]);
export const codePattern=/^[A-Z2-9]{8}$/;
export const ttl=120000;
export function makeCode(){
  const alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  return Array.from(crypto.getRandomValues(new Uint8Array(8)),b=>alphabet[b%32]).join('');
}
export function seat(d,uid){
  return d.host===uid?0:d.guest===uid?1:-1;
}
export function openRoom(uid,name,course,stamp) {
  if(!holes.has(course)) throw Error('Unknown course');
  return {host:uid,hostName:name,guest:'',guestName:'',course,
    seed:crypto.getRandomValues(new Uint32Array(1))[0],phase:'open',turn:0,seq:0,
    a:null,b:null,created:stamp,updated:stamp,listed:stamp};
}
export function joinRoom(d,uid,name,stamp,remove){
  if(!d||d.phase!=='open'||d.guest||d.host===uid||d.listed.toMillis()<Date.now()-ttl)
    throw Error('That lobby has closed or is already full.');
  return {guest:uid,guestName:name,phase:'active',updated:stamp,listed:remove};
}
export function nextShot(d,uid,seq,shot,stamp){
  const i=seat(d,uid),mine=i?'b':'a',other=i?'a':'b';
  if(i<0||d.phase!=='active'||d.turn!==i||d.seq!==seq||d[mine]?.done)
    throw Error('The turn has changed. Reload to resume the match.');
  const done=!!(shot.done&&d[other]?.done);
  return {[mine]:{...shot,seq:seq+1},seq:seq+1,updated:stamp,
    phase:done?'done':'active',turn:done?-1:d[other]?.done?i:1-i};
}
export function result(d,me){
  if(d.phase==='closed')return d.turn===me?'You conceded':'Opponent conceded';
  if(d.a.total===d.b.total)return 'All square';
  return (d.a.total<d.b.total?0:1)===me?'You won the hole':'Opponent won';
}
