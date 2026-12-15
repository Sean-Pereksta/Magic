// Called only after the official hub verifies the ID token and resolves the player.
// A client-hosted room is evidence for a proposed roster, never proof of a win.
import {createHash, randomBytes} from 'node:crypto';
import {settleMatch} from './settle.mjs';
import {hostedLimits,codeLimits} from '../../lobby/rating-modes.mjs';

// Dedicated authoritative ladders, persistent worlds and cooperative games
// still record the account launch but never accept community Elo.
export const competitive = Object.freeze({...hostedLimits,...codeLimits});
const external = Object.keys(codeLimits);
const ttl=48*3600*1000;
const check=(ok,message,status=409)=>{if(!ok)throw Object.assign(new Error(message),{status})};
const same=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
const seatOf=({uid,username})=>({uid,username});
const view=m=>({
  id:m.id,game:m.game,players:m.seats.map(p=>p.username),createdAt:m.createdAt,
  expiresAt:m.expiresAt,state:m.state,proposedBy:m.proposedBy||null,
  places:m.places||null,teams:m.teams||null,approvals:m.approvals||[],
  ...(m.code && m.state==='open'?{code:m.code}:{})
});
const lobbyIdOk=id=>typeof id==='string'&&/^[A-Za-z0-9_-]{1,120}$/.test(id);
const instance=snap=>[snap.createTime.seconds,snap.createTime.nanoseconds].join('.');
const digest=s=>createHash('sha256').update(s).digest('hex');
const names=m=>m.seats.map(s=>s.username);
function liveRoster(room,game){
  check(room?.gameType===game && Array.isArray(room.players) &&
    room.players.length<=competitive[game] && new Set(room.players).size===room.players.length &&
    room.players.every(p=>typeof p==='string'&&p.length>0&&p.length<=80),'Invalid lobby roster.');
  return room.players;
}
function validSeat(room,p){
  return room.players.includes(p.username) && (room.hubMembers
    ? room.hubMembers[p.uid]===p.username : !room.hostUid || room.members?.[p.uid]===p.username);
}
// The final roster is locked when the game launches. A return to the hub
// can remove a name from the game's mutable presence list after it ends.
function frozen(room){
  if(!room?.hubMembers||room.status==='waiting')return room;
  return {...room,players:Object.values(room.hubMembers)};
}
function checkGameResult(m,room,places,teams){
  if(m.game==='crowncouncil'){
    check(room.forgeRanked===true && room.hostUid && room.members && m.seats.length===2 &&
      m.seats.every(s=>room.members[s.uid]===s.username),'Only two verified players in a ranked Forge room can confirm a result.');
  }
  if(m.game==='turncraft'){
    const result=room.turncraftResult, seats=room.turncraftSeats;
    check(room.turncraftVersion===1&&room.ranked===true&&room.status==='finished'&&
      room.settings?.maxPlayers===2&&!room.settings.fillAi&&seats?.length===2&&m.seats.length===2&&
      result?.players?.length===2&&result.players.every((row,i)=>row.ai!==true&&
        row.name===room.members[seats[i]]&&row.factionId===room.turncraftPlayers?.[seats[i]]?.factionId)&&
      [0,1,null].includes(result.winnerIdx),'Only completed ranked human matches count.');
    const winner=result.winnerIdx===null?null:seats[result.winnerIdx];
    check(!teams&&same(places,m.seats.map(p=>!winner||p.uid===winner?1:2)),'Places must match the final TurnCraft result.');
  }
  if(m.game==='quipclash'){
    check(room.quipVersion===1&&room.matchId===m.round&&room.status==='finished'&&room.phase==='finished'&&
      room.round===3&&room.roster?.length===m.seats.length&&room.roster.length>=4,'Complete this round first.');
    const scores=m.seats.map(p=>room.roster.find(s=>s.uid===p.uid&&s.username===p.username)?.score);
    check(!teams&&scores.every(Number.isFinite)&&same(places,scores.map(n=>1+scores.filter(v=>v>n).length)),
      'Places must match the final Quip Clash scoreboard.');
  }
}
function validateFinish(places,teams,count) {
  check(Array.isArray(places)&&places.length===count&&count>=2&&
    places.every(n=>Number.isSafeInteger(n)&&n>=1&&n<=count),'Enter every player’s finish.',400);
  const sides=new Map();
  if(teams!==null) {
    check(Array.isArray(teams)&&teams.length===count,'Include all teams.',400);
    teams.forEach((team,i)=>{
      check(typeof team==='string'&&/^[A-Za-z0-9_-]{1,24}$/.test(team)&&!/^__.*__$/.test(team) &&
        (!sides.has(team)||sides.get(team)===places[i]),'Teammates must finish together.',400);
      sides.set(team,places[i]);
    });
  }
  const order=teams?[...sides.values()]:[...places];
  check(order.length>1&&order.sort((a,b)=>a-b).every((p,i)=>p<=i+1),'Check the finish order and opposing teams.',400);
}

export function createCommunity({db,now=Date.now}){
  const roomRef=id=>db.collection('hubConfirmedMatches').doc(id);
  const inbox=uid=>db.collection('hubMatchIndex').doc(uid);
  const live=id=>db.collection('lobbies').doc(id);
  const member=(m,p)=>m.seats.some(s=>s.uid===p.uid&&s.username===p.username);
  const fresh=(id,game)=>({id,game,state:'open',seats:[],createdAt:now(),expiresAt:now()+ttl});

  // The final vote freezes the roster and timestamp. A retry after either
  // commit can safely finish because the rating receipt checks the same ID.
  async function complete(m){
    if(m.state!=='settling')return m;
    const players=m.seats.map((s,i)=>({...s,place:m.places[i],...(m.teams?{team:m.teams[i]}:{})}));
    try{
      await settleMatch({db,id:m.id,game:m.game,players,source:'confirmed',completedAt:m.completedAt});
    }catch(error){
      if(['ACCOUNT_NOT_LINKED','RESULT_CONFLICT','SOURCE_CONFLICT','INVALID_RESULT','INVALID_RATING'].includes(error.code)){
        await roomRef(m.id).update({state:'void',reason:error.code});
      }
      throw error;
    }
    await roomRef(m.id).update({state:'settled'});
    return {...m,state:'settled'};
  }
  async function list(p){
    const ids=(await inbox(p.uid).get()).data()?.ids||[];
    const docs=ids.length?await db.getAll(...ids.map(roomRef)):[];
    const matches=[];
    for(const doc of docs){
      const m=doc.data();
      if(!m||!member(m,p)||m.state==='void'||(m.state!=='settling'&&m.expiresAt<=now()))continue;
      if(m.lobbyId&&m.seats.length<2)continue;
      try{ matches.push(view(await complete(m))); }
      catch(error){
        // A damaged or temporarily unavailable record must not hide other matches.
        if(!error.code)throw error;
      }
    }
    return {matches,eligible:external};
  }

  async function enroll(p,q){
    const auto=q.action==='seat', creating=q.action==='create';
    if(auto)check(lobbyIdOk(q.lobbyId)&&Object.hasOwn(competitive,q.game)&&!external.includes(q.game),'Unsupported lobby.',400);
    if(creating)check(external.includes(q.game),'This game uses a different ranking system.',400);
    const code=creating?randomBytes(5).toString('hex').toUpperCase():String(q.code||'').trim().toUpperCase();
    if(!auto)check(/^[A-F0-9]{10}$/.test(code),'Check the ten-character match code.',400);
    return db.runTransaction(async tx=>{
      const lobby=auto?await tx.get(live(q.lobbyId)):null;
      const room=frozen(lobby?.data());
      if(auto){
        if(q.game==='turncraft'&&room?.gameType==='turncraft'&&!room.ranked)return {linked:true};
        if(q.game==='crowncouncil'&&room?.gameType==='crowncouncil'){
          if(room.forgeRanked!==true)return {linked:true};
          check(room.hostUid && room.members?.[p.uid]===p.username,'Join a verified Forge room first.',403);
        }
        liveRoster(room,q.game);
        check(validSeat(room,p),'Your verified seat is missing.',403);
      }
      const id=auto?digest(JSON.stringify([q.game,q.lobbyId,instance(lobby),q.game==='quipclash'?room.matchId||'':''])):'code_'+code;
      const ref=roomRef(id), box=inbox(p.uid);
      const [snapshot,index]=await Promise.all([tx.get(ref),tx.get(box)]);
      const old=snapshot.data();
      if(creating)check(!old,'Try creating a new code.');
      if(!creating&&!auto)check(old,'No match found.',404);
      const m=old||{...fresh(id,q.game),...(auto?{lobbyId:q.lobbyId,instance:instance(lobby)}:{code})};
      if(m.state!=='open'||m.expiresAt<=now()){
        if(auto&&member(m,p))return {linked:true};
        check(false,'That match has closed.');
      }
      if(auto){
        m.seats=m.seats.filter(s=>validSeat(room,s));
        m.expected=room.players;
        m.started=['started','finished','playing','active'].includes(room.status);
        m.round=q.game==='quipclash'?room.matchId||'':'';
      }
      if(!member(m,p)){
        check(m.seats.length<competitive[m.game]&&!m.seats.some(s=>s.uid===p.uid||s.username.toLowerCase()===p.username.toLowerCase()),'Seat unavailable.');
        m.seats.push(seatOf(p));
      }
      const {ids=[],lastCreated=0}=index.data()||{};
      if(creating)check(now()-lastCreated>=15000,'Wait a few seconds before opening another match.',429);
      tx.set(ref,m);
      tx.set(box,{ids:[id,...ids.filter(key=>key!==id)].slice(0,32),lastCreated:creating?now():lastCreated});
      return creating?{code}:{linked:true};
    });
  }
  async function respond(p,q){
    check(typeof q.id==='string'&&/^(?:[a-f0-9]{64}|code_[A-F0-9]{10})$/.test(q.id),'Invalid match.',400);
    const ref=roomRef(q.id);
    const result=await db.runTransaction(async tx=>{
      const m=(await tx.get(ref)).data();
      check(m&&member(m,p),'Only verified participants can review this match.',403);
      if(m.state==='settling'||m.state==='settled')return m;
      check(m.expiresAt>now()&&m.state!=='void','That match has closed.');
      if(q.action==='void'){
        m.state='void';
      }else{
        check(same(q.players,names(m)),'Roster changed. Refresh before confirming.');
        const teams=q.teams??null;
        if(q.action==='propose'){
          check(m.state==='open','A result was already proposed.');
          validateFinish(q.places,teams,m.seats.length);
          if(m.lobbyId){
            const snap=await tx.get(live(m.lobbyId)), room=frozen(snap.data());
            if(room){
              const roster=liveRoster(room,m.game);
              check(instance(snap)===m.instance&&roster.length===m.seats.length&&m.seats.every(s=>validSeat(room,s)),
                'Every player must link their account for this match.');
              check(['started','playing','active','finished'].includes(room.status),'Start the game before reporting a result.');
              checkGameResult(m,room,q.places,teams);
            }else check(m.started&&m.expected.length===m.seats.length&&!['turncraft','quipclash'].includes(m.game),'The original match roster is unavailable.');
          }
          Object.assign(m,{state:'pending',places:q.places,teams,proposedBy:p.username,approvals:[p.username]});
        }else{
          check(m.state==='pending'&&same(q.places,m.places)&&same(teams,m.teams),'Review the exact standings before approving.');
          if(!m.approvals.includes(p.username))m.approvals.push(p.username);
          if(m.approvals.length===m.seats.length){m.state='settling';m.completedAt=now();}
        }
      }
      tx.set(ref,m);
      return m;
    });
    return complete(result);
  }
  return async (p,q)=>{
    check(p?.uid&&p?.username,'Sign in to review matches.',401);
    if(q.action==='list')return list(p);
    if(['seat','join','create'].includes(q.action)){
      const info=await enroll(p,q);
      if(q.action==='seat')return info;
      return {...await list(p),...info};
    }
    check(['propose','approve','void'].includes(q.action),'Unknown action.',400);
    const match=await respond(p,q);
    return {...await list(p),settled:match.state==='settled'};
  };
}
