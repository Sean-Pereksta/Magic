// The lobby authorizes seats. Only a short-lived rendezvous is written here.
// Each pair exchanges encrypted SDP and ICE. Flight data stays on WebRTC.
const flight = Object.freeze({hunt: 0, teams: 1, bounty: 3, free: 4, pursuit: 5});
const names = ['Duel', '2 versus 2', 'Free-for-all', 'Co-op bounty hunt', 'Free flight', 'Hunt and Destroy'];
const text = new TextEncoder();
const encode = data => btoa(String.fromCharCode(...new Uint8Array(data)));
const decode = value => Uint8Array.from(atob(value), c => c.charCodeAt(0));
const generation = () => Array.from(crypto.getRandomValues(new Uint8Array(12)), n => n.toString(16).padStart(2,'0')).join('');

export function seats(room, user) {
  if (!user?.uid || user.isAnonymous || user.emailVerified !== true)
    throw Error('Sign in with your verified Catnmice account to join a flight.');
  if (room?.gameType !== 'falsewake' || room.status !== 'started')
    throw Error('This flight is no longer open. Join a waiting room to start a new flight.');
  const members = room.hubMembers;
  const namesInRoom = room.players;
  if (!members || typeof members !== 'object' || !Array.isArray(namesInRoom) ||
      namesInRoom.length < 2 || namesInRoom.length > 4 ||
      Object.keys(members).length !== namesInRoom.length ||
      new Set(namesInRoom).size !== namesInRoom.length ||
      !namesInRoom.every(n => typeof n === 'string' && /^[A-Za-z][A-Za-z0-9_]{2,23}$/.test(n) && Object.values(members).includes(n)) ||
      !namesInRoom.includes(room.host)) throw Error('This flight needs a valid crew of 2–4 pilots.');
  if (!Object.hasOwn(members,user.uid)) throw Error('Your account has no seat in this flight.');
  const pilots = [room.host,...namesInRoom.filter(n => n !== room.host)];
  const id = pilots.indexOf(members[user.uid])+1;
  const key = room.falseWakeMode || 'hunt';
  if (!id || !Object.hasOwn(flight,key)) throw Error('This room has an invalid flight plan.');
  const mode = key === 'hunt' && pilots.length > 2 ? 2 : flight[key];
  if (mode === 5 && pilots.length !== 2) throw Error('Hunt and Destroy requires exactly two pilots.');
  const traffic = [156,288,360].includes(room.falseWakeTraffic) ? room.falseWakeTraffic : 288;
  const sector = room.falseWakeSector===1 ? 1 : 0;
  const port=room.falseWakeStart;
  const start=mode===4 && Number.isInteger(port) && port>=0 && port<=10+sector ? port : 1;
  return {id, pilots, mode, label:names[mode], size:pilots.length, traffic, sector, start,
    ...(mode===5 ? {hunter:room.falseWakeHunter===1?1:0} : {})};
}

export function validateSignal(value, want) {
  if (!value || value.type !== want || typeof value.sdp !== 'string' ||
      !value.sdp.startsWith('v=0') || value.sdp.length > 12000 ||
      !Array.isArray(value.ice) || value.ice.length > 28 ||
      !value.ice.every(row => Array.isArray(row) && row.length===3 &&
        typeof row[0] === 'string' && row[0].length < 32 && Number.isInteger(row[1]) && row[1] >= 0 && row[1] < 16 &&
        typeof row[2] === 'string' && row[2].startsWith('candidate:') && row[2].length < 1000)) {
    throw Error('The peer did not provide a valid flight connection.');
  }
  return {type:value.type, sdp:value.sdp, ice:value.ice};
}

async function sharedKey(bytes, local) {
  const publicKey = await crypto.subtle.importKey('raw',decode(bytes),{name:'ECDH',namedCurve:'P-256'},false,[]);
  return crypto.subtle.deriveKey({name:'ECDH', public:publicKey},local.privateKey,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
}

export async function rendezvous({roomId, crew, watch, write, fail}) {
  if (!/^[a-zA-Z0-9]{20}$/.test(roomId)) throw Error('That room link is incomplete.');
  if (!crypto.subtle) throw Error('Open Catnmice over HTTPS for online play.');
  const keys = await crypto.subtle.generateKey({name:'ECDH',namedCurve:'P-256'},false,['deriveKey']);
  const me = crew.id;
  const prefix = 'falseWakeLinks.p'+me;
  const self = {id:generation(), key:encode(await crypto.subtle.exportKey('raw',keys.publicKey))};
  const links = new Map(), queue = [];
  let closed=false, unwatch=()=>{}, timer=0;
  const peers = me === 1 ? crew.pilots.slice(1).map((_,i)=>i+2) : [1];
  const stop = () => {
    if (closed) return;
    closed=true;
    unwatch();
    clearTimeout(timer);
    for (const link of links.values()) clearTimeout(link.timer);
    links.clear();
    queue.length=0;
  };
  const error = () => {
    if (closed) return;
    stop();
    fail('The connection exchange stopped. Return to Waiting rooms and start a new flight.');
  };
  const aad = (sender,source,receiver,dest,n) => text.encode([roomId,sender,source,receiver,dest,n].join('/'));
  async function publish(link) {
    if (!link.local || !link.secret || link.busy || link.written===link.revision || closed) return;
    link.busy = true;
    const rev = link.revision;
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const encrypted = await crypto.subtle.encrypt({name:'AES-GCM', iv,
      additionalData:aad(me,self.id,link.peer,link.remote.id,rev)},link.secret,text.encode(JSON.stringify(link.local)));
    if (closed) return;
    await write(prefix+'.to'+link.peer,{dest:link.remote.id,n:rev,iv:encode(iv),body:encode(encrypted)});
    link.written=rev;
    link.busy=false;
    if (link.revision !== rev) await publish(link);
  }
  function post(peer, json) {
    if (closed) return;
    const link = links.get(peer);
    if (!link || link.revision>=31 || typeof json!=='string' || json.length>48000) return;
    try {
      link.local=validateSignal(JSON.parse(json),me===1?'offer':'answer');
      link.revision++;
      // Collect the burst of local candidates into one atomic update.
      clearTimeout(link.timer);
      link.timer=setTimeout(()=>publish(link).catch(error),link.local.ice.length?240:950);
    } catch { error(); }
  }
  async function changed(doc) {
    if (closed) return;
    if (!doc || doc.status!=='started' || doc.gameType!=='falsewake') return error();
    for (const peer of peers) {
      const remote=doc.falseWakeLinks?.['p'+peer];
      if (!remote) continue;
      if (!/^[0-9a-f]{24}$/.test(remote.id) || typeof remote.key!=='string' || remote.key.length!==88) throw Error('Invalid link');
      const link=links.get(peer);
      if (link.remote?.id!==remote.id) {
        if (link.read>0) throw Error('The other pilot restarted.');
        link.remote={id:remote.id,key:remote.key};
        link.secret=await sharedKey(remote.key,keys);
        link.written=0;
        await publish(link);
      }
      const pkt=remote['to'+me];
      if (closed || !pkt || pkt.dest!==self.id || !Number.isInteger(pkt.n) || pkt.n<=link.read || pkt.n>31) continue;
      if (typeof pkt.body!=='string'||pkt.body.length>65000||typeof pkt.iv!=='string'||pkt.iv.length!==16) throw Error('Invalid signal');
      const binary=await crypto.subtle.decrypt({name:'AES-GCM',iv:decode(pkt.iv),
        additionalData:aad(peer,remote.id,me,self.id,pkt.n)},link.secret,decode(pkt.body));
      const info=validateSignal(JSON.parse(new TextDecoder().decode(binary)),me===1?'answer':'offer');
      link.read=pkt.n;
      if (!closed) queue.push(JSON.stringify({peer,...info}));
    }
  }
  for (const peer of peers) links.set(peer,{peer,revision:0,written:0,read:0});
  await write(prefix,self);
  let order=Promise.resolve();
  unwatch=watch(doc=>{order=order.then(()=>changed(doc)).catch(error)},error);
  timer=setTimeout(error,165000);
  return {post, next:()=>queue.shift() || '', stop};
}
