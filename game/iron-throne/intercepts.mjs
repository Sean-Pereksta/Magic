import { isDespatch } from './court-post.mjs';

export const COURIER_RISK=.08;
export const QUOTE_RISK=.05;
const privateView=s=>s.knowledgeView||s.projectionOnly;
const sourceId=/^folio-[1-9]\d{0,8}\.(?:[1-9]|10)$/;
const ready=(a,s)=>s.turn-a.lastReportTurn>=3&&a.network>=40;
const ownLetters=(s,id)=>s.intelligence?.letters?.filter(m=>m.owner===id)||[];
const quoteFields=['id','from','to','turn','role','intent','version','text'];
export function snapshotLetter(m){
  return Object.fromEntries(quoteFields.map(key=>[key,m[key]]));
}
// The source ID is shared by the original, a purchased disclosure and a spy
// copy. They can fill gaps in one thread, never corroborate each other.
export function recoverLetter(s,owner,host,m,{agent=null,casual=false,place=null}={}){
  if(privateView(s)||!s.intelligence||[m.from,m.to].includes(owner)||!sourceId.test(m.id)||![m.from,m.to].includes(host))return false;
  const d=s.intelligence;d.letters??=[];
  if(d.letters.some(l=>l.owner===owner&&l.id===m.id))return false;
  const known=place&&(s.tiles[place]?.owner===owner||s.fog?.houses?.[owner]?.tiles?.[place]);
  const copy={...snapshotLetter(m),thread:m.id.split('.')[0],owner,host,agent,casual,place:known?place:null,seen:s.turn};
  d.letters.push(copy);
  const owned=ownLetters(s,owner);
  if(owned.length>32){
    const first=owned.find(l=>l.casual)||owned[0];
    d.letters.splice(d.letters.indexOf(first),1);
    if(!d.letters.some(l=>l.owner===owner&&l.thread===first.thread&&l.host===first.host))
      for(const a of d.agents)if(a.owner===owner&&a.assignedHouse===first.host&&a.followThread===first.thread)delete a.followThread;
  }
  return true;
}

export function recoverMail(s,a){
  if(privateView(s)||a.status!=='Embedded'||a.mission!=='diplomacy'||!ready(a,s))return;
  const known=new Set(ownLetters(s,a.owner).map(l=>l.id));
  const entries=(s.cooperation?.mail?.threads||[]).filter(t=>[t.from,t.to].includes(a.assignedHouse)&&
    s.turn-t.updated<=12&&t.messages.some(m=>!known.has(m.id)));
  // A harmless note never uses the chance to uncover an active negotiation.
  for(const casual of [false,true]){
    const threads=entries.filter(t=>(t.kind==='social')===casual);
    const priority=t=>Number(t.id===a.followThread)*1000+
      Number(t.messages.some(m=>m.text.includes(s.kingdoms.find(k=>k.id===a.owner).name)))*50+
      Number(!t.closed)*8+t.updated-s.turn;
    const t=threads.sort((x,y)=>priority(y)-priority(x)||y.created-x.created||x.id.localeCompare(y.id))[0];
    if(!t)continue;
    const fresh=t.messages.filter(m=>!known.has(m.id));
    // A small network may have caught only the last reply. The source file,
    // agreement state and missing messages are never sent to the player.
    for(const m of fresh.slice(-(a.network>=75||a.followThread===t.id?2:1))){
      recoverLetter(s,a.owner,a.assignedHouse,m,{agent:a.id,casual,place:m.place});
    }
  }
}

export function followCourier(s,owner,agent,thread){
  const a=s.intelligence?.agents.find(a=>a.id===agent&&a.owner===owner);
  const seen=ownLetters(s,owner).some(m=>m.thread===thread&&!m.casual&&m.host===a?.assignedHouse&&s.turn-m.seen<=12);
  if(privateView(s)||s.outcome||!a||a.status!=='Embedded'||a.mission!=='diplomacy'||!seen)
    return {ok:false,error:'An embedded diplomacy spy and a recent intercepted letter are required.'};
  if(a.followThread===thread)delete a.followThread;
  else a.followThread=thread;
  return {ok:true};
}

export function courierExposure(s,a){
  if(a.status!=='Embedded'||!ready(a,s)||a.mission!=='diplomacy')return 0;
  return (a.followThread?COURIER_RISK:0)+(a.quotedSource?QUOTE_RISK:0);
}
export function clearPursuit(a){
  delete a.followThread;delete a.quotedSource;
}
// Evaluate the letter actually sent. Opening a draft, paraphrasing the text,
// a retry or a message to an uninvolved ruler cannot expose an agent.
export function withoutEvidence(s,owner,message){
  // Someone else's quoted demand cannot create an offer in your name.
  for(const m of ownLetters(s,owner))message=message.replaceAll(m.text,'');
  return message;
}
export function noteQuote(s,owner,host,message){
  if(privateView(s))return;
  for(const m of ownLetters(s,owner)){
    if(m.cited!==undefined||!m.agent||m.casual||m.host!==host||!message.includes(m.text))continue;
    const a=s.intelligence.agents.find(a=>a.id===m.agent&&a.owner===owner&&a.assignedHouse===host&&
      a.status==='Embedded'&&a.mission==='diplomacy');
    if(a){m.cited=s.turn;a.quotedSource=true;}
  }
}
export function recoveredThreads(s,owner){
  const threads=new Map();
  for(const e of ownLetters(s,owner)){
    if(!threads.has(e.thread))threads.set(e.thread,[]);
    threads.get(e.thread).push(e);
  }
  const groups=Array.from(threads,([id,messages])=>{
    messages.sort((a,b)=>a.turn-b.turn||Number(a.id.split('.')[1])-Number(b.id.split('.')[1]));
    const last=messages.at(-1),seen=Math.max(...messages.map(m=>m.seen));
    const missing=messages.some((m,i)=>m.id!==id+'.'+(i+1));
    const stale=s.turn-last.turn>6;
    const assessment={
      accepted:'Acceptance intercepted.',pledged:'Support pledged. No attack confirmed.',
      appeal:'An appeal for relief. No decision intercepted.',warning:'A warning was sent. No attack confirmed.',
      rejected:'Terms refused.',refused:'Support refused.',expired:'The offer lapsed.',
      withdrawn:'The plan was withdrawn.',repaired:'The dispute was settled.',
      breach:'Orders to break the pact were issued.',counter:'Revised terms. No acceptance intercepted.',
      stall:'A decision was postponed.',note:'Court news.',reply:'Court news.'
    }[last.intent]||'No acceptance intercepted.';
    return {id,messages,last,seen,missing,stale,assessment};
  });
  return groups.sort((a,b)=>Number(a.last.casual)-Number(b.last.casual)||b.seen-a.seen||b.last.turn-a.last.turn);
}
export function validateIntercepts(s,fail){
  const d=s.intelligence;
  if(!Array.isArray(d.letters)||d.letters.length>s.kingdoms.length*32)fail();
  const ids=new Set(),counts=new Map(),house=id=>s.kingdoms.some(k=>k.id===id);
  for(const m of d.letters){
    if(!isDespatch(m)||typeof m.id!=='string'||!sourceId.test(m.id)||m.thread!==m.id.split('.')[0]||
       !house(m.owner)||!house(m.from)||!house(m.to)||![m.from,m.to].includes(m.host)||
       [m.from,m.to].includes(m.owner)||typeof m.casual!=='boolean'||
       !Number.isInteger(m.turn)||m.turn<0||!Number.isInteger(m.seen)||m.seen<m.turn||m.seen>s.turn||
       (m.place!==null&&(typeof m.place!=='string'||!Object.hasOwn(s.tiles,m.place)))||
       (m.agent!==null&&!/^spy-\d+$/.test(m.agent))||
       (m.cited!==undefined&&(!Number.isInteger(m.cited)||m.cited<m.seen||m.cited>s.turn)))fail();
    const key=m.owner+':'+m.id,n=(counts.get(m.owner)||0)+1;
    if(ids.has(key)||n>32)fail();ids.add(key);counts.set(m.owner,n);
    const source=s.cooperation?.mail?.threads?.find(t=>t.id===m.thread);
    if(source){
      const original=source.messages?.find(x=>x.id===m.id);
      if(!original||quoteFields.some(field=>m[field]!==original[field])||m.casual!==(source.kind==='social')||
        (m.place&&m.place!==original.place))fail();
    }
  }
  for(const a of d.agents){
    if(!a)fail();
    if(a.followThread!==undefined&&(!/^folio-[1-9]\d{0,8}$/.test(a.followThread)||a.mission!=='diplomacy'||
      a.status!=='Embedded'||!d.letters.some(m=>m.owner===a.owner&&m.host===a.assignedHouse&&m.thread===a.followThread)))fail();
    if(a.quotedSource!==undefined&&(a.quotedSource!==true||a.status!=='Embedded'||a.mission!=='diplomacy'))fail();
  }
}
