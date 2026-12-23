// Shared deeds come only from simulation callbacks. Private impressions, speech
// and intelligence reports never become evidence in the other court's history.
const RECENT=8, LASTING=3;
const WEIGHT={relief:8,gift:4,'war-aid':8,agreement:4,war:10,'trade-interrupted':6,marriage:9,
  'marriage-broken':10,'marriage-strained':7,defeat:6,capitalLost:10,rescue:10,campaign:8,pledge:7};
const REACTIONS={rescue:'gratitude',relief:'gratitude',aid:'gratitude',support:'protectiveness',
  defeat:'humiliation',capitalLost:'bitterness',victory:'pride',campaign:'loyalty',promise:'loyalty',
  betrayal:'bitterness',abandonment:'bitterness',marriage:'affection',marriageBroken:'bitterness'};
const pair=(a,b)=>[a,b].sort().join(':');
const house=(s,id)=>s.kingdoms.find(k=>k.id===id);
const name=(s,id)=>house(s,id)?.name||id;
const trust=n=>Math.round(Math.min(100,Math.max(-100,n||0)));
const newest=(a,b)=>b.turn-a.turn;
const weight=e=>e.status==='broken'?10:e.status==='released'?3:WEIGHT[e.kind];
const significant=(a,b)=>weight(b)-weight(a)||newest(a,b);

export function initializeStories(s) {
  s.stories??={version:1,pairs:{}};
}

function snapshot(s,a,b,kind,pledge) {
  const r=house(s,a).relations[b],change=r.history?.at(-1);
  const view={trust:trust(r.trust),opinion:trust(r.opinion),atWar:s.wars.includes(pair(a,b)),
    allied:s.treaties.some(t=>t.type==='alliance'&&t.expires>s.turn&&t.parties.includes(a)&&t.parties.includes(b))};
  // Do not attribute an unrelated change earlier this turn to this incident.
  if(change?.turn===s.turn&&change.changes?.trust)view.beforeLastChange=trust(r.trust-change.changes.trust);
  const reaction=r.personal?.history.at(-1);
  const sameEvent=reaction?.turn===s.turn&&(pledge?reaction.key===pledge.id:
    reaction.kind===kind||(['gift','relief'].includes(kind)&&['aid','support'].includes(reaction.kind))||
    (kind==='defeat'&&reaction.kind==='victory')||(kind==='marriage-broken'&&reaction.kind==='marriageBroken'));
  if(sameEvent&&REACTIONS[reaction.kind]){
    view.feeling=REACTIONS[reaction.kind];
    view.intensity=Math.round(r.personal.feelings[view.feeling]);
  }
  return view;
}

function retain(events) {
  const recent=events.slice(0,RECENT),older=events.slice(RECENT).sort(significant);
  return [...recent,...older.slice(0,LASTING)].sort(newest);
}

function save(s,kind,a,b,text,{id,tile,pledge}={}) {
  if(s.knowledgeView||s.projectionOnly||a===b||!house(s,a)||!house(s,b))return;
  initializeStories(s);
  const key=pair(a,b),book=s.stories.pairs[key]??={sequence:0,events:[]};
  id??=`${kind}:${key}:${++book.sequence}`;
  const previous=book.events.find(e=>e.id===id);
  const views=previous?.views||{};
  if(!previous||!pledge){
    views[a]=snapshot(s,a,b,kind,pledge);
    views[b]=snapshot(s,b,a,kind,pledge);
  }
  const event={id,turn:s.turn,kind,parties:[a,b],text:text.slice(0,400),views};
  if(tile&&s.tiles[tile])event.tile=tile;
  if(pledge)Object.assign(event,{pledgeId:pledge.id,status:pledge.status,
    resolvedTurn:pledge.storyResolvedTurn??null});
  const all=[event,...book.events.filter(e=>e.id!==id)];
  book.events=retain(all);
  const archived=all.find(e=>!book.events.includes(e));
  if(archived){
    const {id,turn,kind,text,parties}=archived;
    book.summary={id,turn,kind,parties,text};
  }else if(book.summary?.id===id)delete book.summary;
  return id;
}

export function recordSharedDeed(s,observer,subject,kind,text,key='') {
  const a=name(s,subject),b=name(s,observer);
  switch(kind){
    case 'war': {
      const war=s.diplomacy.warHistory.at(-1);
      const id=war?.attacker===subject&&war.defender===observer&&war.turn===s.turn?`war:${war.id}`:undefined;
      return save(s,kind,subject,observer,`${a} declared war on ${b}.`,{id});
    }
    case 'relief':
    case 'gift':
    case 'war-aid':
    case 'trade-interrupted':
      return save(s,kind,subject,observer,text.replace('our shortage',`${b}’s shortage`));
    case 'agreement':
      // Ratified pledges and marriages already have a structured source.
      if(!Object.hasOwn(OATHS,key)&&!['PROMISE','LOAN','MARRIAGE','AID','INTELLIGENCE','WAR','BETRAY'].includes(key))
        return save(s,kind,subject,observer,`${b}: ${text.replace(/; 0 \w+ paid\.$/,'.')}`);
      break;
    case 'marriage':
    case 'campaign': {
      // Both directional callbacks describe the very same event.
      const parties=[observer,subject].sort();
      const id=`${kind}:${pair(...parties)}:${key||s.turn}`;
      return save(s,kind,...parties,text,{id});
    }
    case 'marriage-strained':
    case 'marriage-broken':
      return save(s,kind,subject,observer,text);
    case 'rescue': {
      const home=Object.values(s.tiles).find(t=>t.capital===observer&&t.owner===observer);
      return save(s,kind,subject,observer,`${a} rescued ${b} by breaking the army threatening its capital${home?', '+(home.name||home.id):''}.`,{tile:home?.id});
    }
    case 'capitalLost':
    case 'defeat': {
      const capture=key.startsWith('capture:');
      const battle=!capture&&s.militaryEvents.find(e=>`battle:${e.id}`===key);
      const tile=capture?key.split(':')[1]:battle?.tile;
      const place=s.tiles[tile]?.name||tile;
      const account=capture?`${a} captured ${place} from ${b}${kind==='capitalLost'?', taking its capital':''}.`:
        `${a} defeated ${b}${place?' at '+place:''}.`;
      return save(s,kind,subject,observer,account,{tile,id:battle?.id?`${kind}:battle:${battle.id}`:undefined});
    }
  }
}

const OATHS={GUARANTEE:'defend against',PLEDGE_WAR:'declare war on',PLEDGE_ATTACK:'attack',
  PLEDGE_DEFEND:'defend',PLEDGE_WITHDRAW:'withdraw from the border',PLEDGE_BUILD:'build a fort at',
  PLEDGE_PEACE:'keep peace with',WITHDRAW:'withdraw troops',JOINT_WAR:'fight',DEFEND:'defend',
  POSITION:'station an army at',BUILD_DEFENSES:'build a fort at'};
function pledgeText(s,p,resolvedTurn,repairTurn) {
  const i=p.intent,target=i.targetId?name(s,i.targetId):'';
  const duty=p.operationTask==='supply'||i.type==='PROMISE'
    ?`${p.loan?'repay':'deliver'} ${i.giveAmount} ${i.giveResource}`
    :`${p.operationTask||OATHS[i.type]||i.type} ${target}`.trim();
  const condition=p.triggered?`called on turn ${p.activatedTurn}`:p.status==='released'?'never called':'not called';
  const called=p.conditionHouseId?` if ${name(s,p.conditionHouseId)} attacks (${condition})`:'';
  const result=p.status+(resolvedTurn?' on turn '+resolvedTurn:'');
  const progress=['PLEDGE_DEFEND','DEFEND'].includes(i.type)?` (${p.held||0}/2 turns on station)`:'';
  let text=`Turn ${p.created}: ${name(s,p.debtor)} promised ${name(s,p.creditor)} to ${duty} by turn ${p.deadline}${called}. Oath ${result}${progress}.`;
  if(p.repair){
    const r=p.repair,due=i.giveAmount-r.paid;
    const follow=r.followUpId&&s.pledges.find(row=>row.id===r.followUpId);
    if(follow&&r.status!=='agreed'){
      const balance=follow.intent.giveAmount;
      text+=` Turn ${r.turn}: ${i.giveAmount-balance} ${i.giveResource} arrived, ${balance} due by turn ${r.deadline}.`;
    }
    const date=follow&&r.status!=='agreed'?follow.storyResolvedTurn??repairTurn:r.turn;
    text+=` ${date?'Turn '+date:'Later'}: repair ${r.status}, ${r.paid} ${i.giveResource} paid`;
    if(r.status==='agreed')text+=`, ${due} due by turn ${r.deadline}`;
    if(r.status==='failed')text+=`, ${due} outstanding`;
    if(r.status==='forgiven')text+=`, ${due} excused`;
    text+='.';
  }
  return text;
}

export function recordPledgeStory(s,p) {
  if(!p?.id||p.status==='pending'||s.knowledgeView||s.projectionOnly)return;
  // An unsettled debt can outlive the book. A repair on an old save never
  // supplies a missing breach date, even when the deadline is known.
  if(!p.repair)p.storyResolvedTurn??=s.turn;
  return save(s,'pledge',p.debtor,p.creditor,pledgeText(s,p,p.storyResolvedTurn,s.turn),
    {id:`pledge:${p.id}`,pledge:p,tile:p.intent.targetId});
}

function entries(s,viewer,other) {
  if(viewer===other||!house(s,viewer)||!house(s,other)||s.knowledgeView&&![viewer,other].includes(s.knowledgeView))return [];
  const key=pair(viewer,other),book=s.stories?.pairs[key],rows=new Map();
  for(const e of book?.events||[]){
    const {views,...facts}=e;
    rows.set(e.id,{...facts,standing:views[viewer]});
  }
  if(book?.summary)rows.set(book.summary.id,{...book.summary,archived:true});
  // Terms always come from the ledger while available, including old saves,
  // called guarantees, partial settlements and commitments outside the window.
  for(const p of s.pledges||[]){
    if(!p.id||!(p.debtor===viewer&&p.creditor===other||p.debtor===other&&p.creditor===viewer))continue;
    const id=`pledge:${p.id}`,e=rows.get(id);
    const open=p.status==='pending'||p.status==='broken'&&p.intent.type==='PROMISE'&&!p.operationId&&!p.delivered&&
      !['settled','forgiven'].includes(p.repair?.status)&&!p.repairOf;
    const resolvedTurn=p.storyResolvedTurn??e?.resolvedTurn;
    rows.set(id,{...e,id,parties:[p.debtor,p.creditor],kind:'pledge',pledgeId:p.id,turn:e?.turn??p.repair?.turn??resolvedTurn??p.created,
      status:p.status,deadline:p.deadline,open,text:pledgeText(s,p,resolvedTurn,e?.turn),
      ...(p.repairOf?{repairOf:p.repairOf}:{}),...(p.repair?{repairStatus:p.repair.status}:{})});
  }
  return [...rows.values()].sort(newest);
}

export function storyHistory(s,viewer,other) {
  const all=entries(s,viewer,other);
  return structuredClone([...all.filter(e=>e.open||e.archived),...retain(all.filter(e=>!e.open&&!e.archived))].sort(newest));
}
export function storyById(s,viewer,other,id) {
  if(typeof id!=='string'||!id)return null;
  return structuredClone(entries(s,viewer,other).find(e=>e.id===id)||null);
}

export function rankedStories(s,viewer,other,{storyId,message='',limit=5}={}) {
  const all=entries(s,viewer,other),selected=[];
  // A follow-up is the balance of the original debt. Prefer the full account
  // unless the player specifically selected that later installment.
  const byPledge=new Map(all.filter(e=>e.pledgeId).map(e=>[e.pledgeId,e]));
  const add=e=>{
    if(e?.repairOf&&e.id!==storyId)e=byPledge.get(e.repairOf)||e;
    if(e&&!selected.includes(e))selected.push(e);
  };
  const query=String(message).toLowerCase().slice(0,1600);
  const words=[...new Set(query.match(/[a-z]{4,}|\d+/g)||[])];
  const amount=query.match(/\b\d+\s+(?:food|gold|wood|iron|stone|horses|tools|arms)\b/)?.[0].replace(/\s+/,' ');
  function relevance(e) {
    const text=`${e.kind} ${e.text}`.toLowerCase();
    const terms=new Set(text.match(/[a-z]+|\d+/g));
    const bonus=amount&&text.includes(' '+amount)?12:0;
    return words.reduce((score,w)=>score+(terms.has(w)?(/^\d+$/.test(w)?4:1):0),bonus);
  }
  const ranked=all.map(e=>({e,score:relevance(e)})).sort((a,b)=>
    b.score-a.score||Number(!!b.e.open)-Number(!!a.e.open)||newest(a.e,b.e));
  add(all.find(e=>e.id===storyId));
  add(ranked.find(x=>x.score)?.e);
  add(ranked.find(x=>x.e.open)?.e);
  add(ranked.find(x=>x.e.kind!=='pledge')?.e);
  add([...all].sort(significant)[0]);
  for(const e of all){if(selected.length>=5)break;add(e);}
  return selected.slice(0,Math.min(5,Math.max(0,limit)));
}

export function storyMemories(s,viewer,other,options={}) {
  return storyContext(s,viewer,other,options).map(row=>row.text);
}

export function storyContext(s,viewer,other,options={}) {
  const r=house(s,viewer)?.relations[other];
  return rankedStories(s,viewer,other,options).map(e=>{
    const atBreach=e.resolvedTurn&&e.turn!==e.resolvedTurn?`T${e.resolvedTurn} `:'';
    const standing=e.standing?` | ${atBreach}trust ${e.standing.trust} then / ${trust(r?.trust)} now`:'';
    const feeling=e.standing?.feeling;
    const reaction=feeling?` | ${feeling} ${e.standing.intensity} then / ${Math.round(r.personal.feelings[feeling])} now`:'';
    return {id:e.id,pledgeId:e.pledgeId,text:`[History T${e.turn} · ${e.id}${standing}${reaction}] ${e.text}`};
  });
}

export function projectStories(s,viewer) {
  const pairs={};
  for(const [key,book] of Object.entries(s.stories?.pairs||{})){
    if(!key.split(':').includes(viewer))continue;
    pairs[key]={...book,events:book.events.map(e=>({...e,views:{[viewer]:e.views[viewer]}}))};
  }
  return structuredClone({version:1,pairs});
}

export function validateStories(s) {
  if(s.stories===undefined)initializeStories(s);
  const fail=()=>{throw new Error('Damaged court story history.');};
  const object=x=>x&&typeof x==='object'&&!Array.isArray(x);
  const shape=(x,allowed)=>object(x)&&Object.keys(x).every(k=>allowed.includes(k));
  const turn=n=>Number.isInteger(n)&&n>=0&&n<=s.turn;
  const score=n=>Number.isInteger(n)&&Math.abs(n)<=100;
  const id=x=>typeof x==='string'&&/^[a-zA-Z0-9_,:-]{1,150}$/.test(x);
  const store=s.stories;
  if(!shape(store,['version','pairs'])||store.version!==1||!object(store.pairs))fail();
  for(const p of s.pledges)if(p.storyResolvedTurn!==undefined&&
    (!turn(p.storyResolvedTurn)||p.status==='pending'||p.storyResolvedTurn<p.created||p.repair&&p.storyResolvedTurn>p.repair.turn))fail();
  const basic=['id','turn','kind','text','parties'],full=[...basic,'views','tile','pledgeId','status','resolvedTurn'];
  const ids=new Set();
  for(const [key,book] of Object.entries(store.pairs)){
    const parties=key.split(':');
    if(parties.length!==2||parties[0]===parties[1]||pair(...parties)!==key||parties.some(p=>!house(s,p)))fail();
    if(!shape(book,['events','sequence','summary'])||!Number.isSafeInteger(book.sequence)||book.sequence<0||
       !Array.isArray(book.events)||book.events.length>RECENT+LASTING)fail();
    for(const e of [...book.events,...(book.summary===undefined?[]:[book.summary])]){
      if(!shape(e,e===book.summary?basic:full)||!Object.hasOwn(WEIGHT,e.kind)||!id(e.id)||ids.has(e.id)||
        !e.id.startsWith(e.kind+':')||!turn(e.turn)||typeof e.text!=='string'||e.text.length>400||
        !Array.isArray(e.parties)||e.parties.length!==2||!parties.every(p=>e.parties.includes(p)))fail();
      ids.add(e.id);
      if(e===book.summary)continue;
      if(e.tile!==undefined&&(typeof e.tile!=='string'||!Object.hasOwn(s.tiles,e.tile)))fail();
      if(e.kind==='pledge'){
        if(!id(e.pledgeId)||e.id!=='pledge:'+e.pledgeId||!['broken','fulfilled','released'].includes(e.status)||
          e.resolvedTurn!==null&&(!turn(e.resolvedTurn)||e.resolvedTurn>e.turn))fail();
        const p=s.pledges.find(p=>p.id===e.pledgeId);
        if(p&&(p.debtor!==e.parties[0]||p.creditor!==e.parties[1]||p.status!==e.status||
          (p.storyResolvedTurn??null)!==e.resolvedTurn))fail();
      }else if(e.pledgeId!==undefined||e.resolvedTurn!==undefined||e.status!==undefined)fail();
      if(!shape(e.views,parties))fail();
      for(const party of parties){
        const v=e.views[party];
        if(!shape(v,['trust','opinion','atWar','allied','beforeLastChange','feeling','intensity'])||!score(v.trust)||!score(v.opinion)||
          typeof v.atWar!=='boolean'||typeof v.allied!=='boolean'||(v.beforeLastChange!==undefined&&!score(v.beforeLastChange)))fail();
        if((v.feeling!==undefined||v.intensity!==undefined)&&
          (!Object.values(REACTIONS).includes(v.feeling)||!score(v.intensity)||v.intensity<0))fail();
      }
    }
  }
}
