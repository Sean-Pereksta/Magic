// Canonical letters belong to the simulation. A client's library contains
// only the independent, dated copies recovered by that House.
import { isHumanHouse } from './house-control.mjs';

export const emptyPost=()=>({sequence:0,threads:[],schemes:[]});
export const pairKey=(a,b)=>[a,b].sort().join(':');
export const latest=t=>t.messages.at(-1);
const samePair=(t,a,b)=>pairKey(t.from,t.to)===pairKey(a,b);
const sealed=s=>!s.knowledgeView&&!s.projectionOnly&&!s.outcome;
const court=(s,h)=>s.kingdoms.find(k=>k.id===h);
const ai=(s,h)=>!!court(s,h)&&!isHumanHouse(s,h);
const topics=[
  ['mill','The miller claims one turn of his wheel grinds a whole sack. Shall I send him your measure?','Send the miller. We have a sack in mind for him.'],
  ['falcon','The grey falcon you admired returned to my glove this morning. She has taken a liking to the cook.','A sensible bird. Your cook has the steadier hand.'],
  ['cloak','Someone left a blue cloak in the chapel. Do any of your riders miss it?','My herald has been riding in a blanket. You have saved him another cold evening.'],
  ['tourney','Your rider took the first pass at the lists. The crowd was still cheering at supper.','I will have him write to his mother. She will believe your witnesses before his.'],
  ['bees','A swarm has occupied the east window. Even the council now sits in the garden.','We can spare a beekeeper, provided you save us some honey.'],
  ['bread','Our baker has made a loaf in the shape of a crown. The council ate the jewels first.','Send his recipe. Our own cook has already promised to improve it.'],
  ['bell','The bell at our gate now rings at the slightest wind. The dawn watch is furious.','Hang a leather strap on the clapper. It gave my court a full hour of peace.'],
  ['hounds','Our fastest hound slept through the hunt but woke in time for the feast.','I know a knight who follows the same discipline.'],
  ['maps','The new map in our hall shows two roads where my riders swear there is only one.','Ask the cartographer to take the second road home.'],
  ['orchard','The first apples reached our table before the leaves fell. How was the fruit in your garden?','The birds took the sweetest. They have left us enough for a pie.'],
  ['riddle','Your last messenger left a riddle with the gate guard. No one has solved it.','I fear he was simply asking for directions.'],
  ['ink','Our scribe spilled a bottle of ink across a decree. It is his shortest work yet.','If it pleases the council, ask him to copy our laws.']
];
function salt(s,text){
  let n=(s.seed??0)>>>0;
  for(const ch of text)n=(Math.imul(n,31)+ch.charCodeAt(0))>>>0;
  return n;
}

export function trimPost(s){
  const d=s.cooperation.mail;
  // An eliminated ruler has no future activation to close their own file.
  // Never leave a target locked out of other diplomacy by a stale petition.
  for(const p of d.schemes){
    if(p.closed!==null)continue;
    if(s.turn-p.started<=7&&ai(s,p.actor)&&(!p.partner||ai(s,p.partner)))continue;
    p.stage='expired';p.closed=p.updated=s.turn;
    const t=d.threads.find(t=>t.id===p.thread);
    if(t)t.closed=true;
  }
  // Keep cooldowns independently of the underlying letters.
  d.schemes=d.schemes.filter(p=>!p.closed||s.turn-p.closed<30);
  const live=new Set(d.schemes.filter(p=>!p.closed).map(p=>p.thread));
  d.threads=d.threads.filter(t=>live.has(t.id)||s.turn-t.updated<=21);
  while(d.threads.length>96){
    const i=d.threads.findIndex(t=>!live.has(t.id)&&t.closed);
    if(i<0)break;
    d.threads.splice(i,1);
  }
}

// Append at dispatch, never reconstruct a quote from current terms or mood.
export function writeLetter(s,t,from,intent,text,{role='ruler',evidence=[],place=null,close=false,terms=null}={}){
  if(!sealed(s)||!t||t.closed||![t.from,t.to].includes(from)||t.messages.length>=10||
     !ai(s,t.from)||!ai(s,t.to)||!text?.trim())return null;
  const parent=latest(t);
  // Binding replies may be ratified immediately by a command, even in the same activation.
  if(parent&&(parent.turn>s.turn||parent.turn===s.turn&&!t.proposal))return null;
  if(intent==='counter')t.version++;
  const m={id:`${t.id}.${t.messages.length+1}`,parent:parent?.id||null,turn:s.turn,from,
    to:from===t.from?t.to:t.from,role,intent,version:t.version,text:text.trim().slice(0,400),
    evidence:evidence.slice(0,4),place,terms:terms?{...terms}:null};
  t.messages.push(m);t.updated=s.turn;
  if(close)t.closed=true;
  return m;
}
export function beginThread(s,from,to,kind,cause,text,options={}){
  if(!sealed(s)||!ai(s,from)||!ai(s,to)||from===to&&kind!=='counsel')return null;
  const d=s.cooperation.mail;
  trimPost(s);
  if(d.threads.length>=96){
    const index=d.threads.findIndex(t=>t.closed&&!d.schemes.some(p=>!p.closed&&p.thread===t.id));
    if(index<0)return null;
    d.threads.splice(index,1);
  }
  const t={id:`folio-${++d.sequence}`,from,to,kind,cause,created:s.turn,updated:s.turn,
    version:1,proposal:options.proposal||null,plan:options.plan||null,closed:false,messages:[]};
  if(!writeLetter(s,t,from,options.intent||'offer',text,options))return null;
  d.threads.push(t);return t;
}

const topicFor=t=>topics.find(r=>r[0]===t.cause);
const hasWar=(s,a,b)=>s.wars.includes(pairKey(a,b));
const regular=t=>t.kind==='social';
const idle=(s,k)=>k.honor>=.75?'In friendship, ':k.greed>.75?'Between merchants, ':'';
export function ordinaryLetters(s,owner,living){
  const d=s.cooperation.mail,k=court(s,owner);
  if(!sealed(s)||!ai(s,owner)||!living.includes(owner))return;
  trimPost(s);
  for(const t of d.threads.filter(t=>regular(t)&&t.to===owner&&!t.closed&&t.updated<s.turn)){
    if(!living.includes(t.from)||!ai(s,t.from)||hasWar(s,owner,t.from)||s.turn-t.created>4){t.closed=true;continue;}
    if(d.threads.some(r=>samePair(r,t.from,owner)&&r.updated===s.turn))continue;
    const subject=topicFor(t);
    if(subject)writeLetter(s,t,owner,'reply',subject[2],{close:true});
  }
  const cadence=3+salt(s,owner)%3;
  if((s.turn+salt(s,'day-'+owner))%cadence||d.threads.filter(t=>regular(t)&&t.created===s.turn).length>=2||
     d.threads.some(t=>regular(t)&&t.from===owner&&t.created===s.turn))return;
  const others=living.filter(h=>h!==owner&&ai(s,h)&&!hasWar(s,owner,h)&&
    !d.threads.some(t=>samePair(t,owner,h)&&(t.updated===s.turn||s.turn-t.created<8)));
  if(!others.length)return;
  const pick=salt(s,owner+'-'+s.turn),to=others[pick%others.length];
  const fresh=topics.filter(([subject])=>!d.threads.some(t=>t.cause===subject&&s.turn-t.created<20&&
    [owner,to].some(id=>[t.from,t.to].includes(id))));
  if(!fresh.length)return;
  const [topic,words]=fresh[Math.floor(pick/7)%fresh.length];
  const greeting=idle(s,k);
  beginThread(s,owner,to,'social',topic,greeting?greeting+words[0].toLowerCase()+words.slice(1):words,{intent:'note'});
}

// These messages mirror binding negotiations. Only respondCooperation can
// change the treaty store. Human audiences use their own existing channels.
export function recordNegotiation(s,p,answer='offer'){
  if(!sealed(s)||!ai(s,p.from)||!ai(s,p.to))return;
  const d=s.cooperation.mail;
  const terms={kind:p.kind,duration:p.duration,target:p.target||null};
  const target=p.target?' concerning '+court(s,p.target).name:'';
  const label=p.kind==='trade'?'a trade pact':p.kind==='alliance'?'an alliance':'an embargo';
  if(answer==='offer'){
    const k=court(s,p.from),lead=k.honor>.72?'I offer my word on':k.greed>.7?'There is profit for both courts in':'I propose';
    const text=p.kind==='alliance'&&p.target?
      `Will you stand beside us if ${court(s,p.target).name} marches? I ask for twelve turns under one banner.`:
      `${lead} ${label}${target} for ${p.duration} turns. Will you set your seal beside mine?`;
    return beginThread(s,p.from,p.to,'business',p.kind,text,
      {proposal:p.id,plan:p.planId,terms,evidence:[p.id]});
  }
  const t=d.threads.find(t=>t.proposal===p.id);
  if(!t||t.closed)return;
  const from=latest(t).to;
  const reply={
    counter:p.kind==='alliance'?'Twelve turns? My court would balk at that. Ask for six, and I will put it to them.':`Twelve turns bind us too long. I propose ${label}${target} for ${p.duration} turns instead.`,
    accepted:`I accept ${label}${target} for ${p.duration} turns. You have my seal.`,
    rejected:`I cannot agree to ${label}${target}. My court declines these terms.`,
    expired:'Our deadline has passed. Let the offer lapse.',
    withdrawn:'Circumstances have changed. These terms are withdrawn.'
  }[answer];
  if(reply)writeLetter(s,t,from,answer,reply,{terms,evidence:[p.id],close:answer!=='counter'});
}

const roles=['ruler','marshal','chancellor'];
const intents=['note','reply','offer','counter','refused','rejected','accepted','withdrawn','expired','appeal','warning','pledged','stall','breach','repaired'];
const kinds=['social','business','rescue','counsel'];
const object=v=>v!==null&&typeof v==='object'&&!Array.isArray(v);
const short=(v,n)=>typeof v==='string'&&v.length>0&&v.length<=n;
const list=(v,n)=>Array.isArray(v)&&v.length<=n;
const date=(s,x)=>Number.isSafeInteger(x)&&x>=0&&x<=s.turn;
const serial=(id,sequence)=>/^folio-[1-9]\d{0,8}$/.test(id)&&Number(id.slice(6))<=sequence;
export const isDespatch=m=>object(m)&&roles.includes(m.role)&&intents.includes(m.intent)&&
  short(m.text,400)&&Number.isInteger(m.version)&&m.version>0&&m.version<=10;
export function validatePost(s){
  if(s.knowledgeView||s.projectionOnly)return;
  const d=s.cooperation.mail,fail=()=>{throw Error('Damaged court correspondence.');};
  if(!object(d)||!Number.isSafeInteger(d.sequence)||d.sequence<0||d.sequence>999999999||
    !list(d.threads,96)||!list(d.schemes,s.kingdoms.length*3))fail();
  const ids=new Set();
  for(const t of d.threads){
    if(!object(t)||!short(t.id,22)||!serial(t.id,d.sequence)||ids.has(t.id)||!court(s,t.from)||!court(s,t.to)||
       !kinds.includes(t.kind)||(t.from===t.to)!==(t.kind==='counsel')||!short(t.cause,150)||
       (regular(t)&&!topicFor(t))||!date(s,t.created)||!date(s,t.updated)||t.updated<t.created||
       typeof t.closed!=='boolean'||!list(t.messages,10)||!t.messages.length||
       t.plan!==null&&!short(t.plan,90)||t.proposal!==null&&!/^NEG-\d+$/.test(t.proposal))fail();
    ids.add(t.id);let previous=null,version=1;
    for(const [index,m] of t.messages.entries()){
      if(!isDespatch(m)||m.id!==t.id+'.'+(index+1)||m.parent!==(previous?.id||null)||
         !date(s,m.turn)||(previous?m.turn<previous.turn||m.turn===previous.turn&&!t.proposal:m.turn!==t.created||m.from!==t.from)||
         !samePair(t,m.from,m.to)||m.version!==(m.intent==='counter'?++version:version)||
         !list(m.evidence,4)||m.evidence.some(x=>!short(x,110))||
         (m.place!==null&&(!short(m.place,16)||!Object.hasOwn(s.tiles,m.place))))fail();
      const a=m.terms;
      if(a!==null&&(!object(a)||!['alliance','trade','embargo'].includes(a.kind)||![6,12].includes(a.duration)||
        a.target!==null&&!court(s,a.target)||Object.keys(a).length!==3))fail();
      previous=m;
    }
    if(t.version!==version||latest(t).turn!==t.updated)fail();
  }
  validateSchemes(s,d,fail);
}
// A partner's sealed promise follows either the original request for forty
// or one explicit thirty-grain revision. No sender may sign for the other.
function activeRecord(p,t){
  const chain=t.messages.map(m=>m.intent).join('/');
  if(t.proposal||t.messages[0].place!==p.place||p.causes.length!==t.messages[0].evidence.length||
    !p.causes.every((id,i)=>t.messages[0].evidence[i]===id))return false;
  if(!p.partner){
    if(t.created!==p.started||t.messages[0].role!=='chancellor')return false;
    if(p.stage==='appeal')return chain==='appeal'&&p.warned===null;
    if(t.messages[1]?.turn!==p.warned)return false;
    return p.stage==='warning'?chain==='appeal/warning':
      p.stage==='agreed'&&chain==='appeal/warning/pledged'&&latest(t).role==='marshal';
  }
  if(!p.warned||t.created<=p.warned||t.messages.some((m,i)=>
    m.from!==(i%2?p.partner:p.actor)||m.place!==p.place||m.role!=='ruler'))return false;
  if(p.stage==='bargaining')return chain==='offer'?p.support===0:
    (chain==='offer/counter'||chain==='offer/counter/reply')&&p.support===30;
  return p.stage==='agreed'&&(chain==='offer/pledged'&&p.support===40||
    chain==='offer/counter/reply/pledged'&&p.support===30);
}
function validateSchemes(s,d,fail){
  const acted=new Set(),threatened=new Set();
  for(const p of d.schemes){
    if(!object(p)||!court(s,p.actor)||!court(s,p.target)||p.actor===p.target||
       !date(s,p.started)||!date(s,p.updated)||p.started>p.updated||
       !short(p.pact,96)||!short(p.reason,150)||!list(p.causes,4)||!p.causes.length||
       p.causes.some(id=>!short(id,96))||!serial(p.thread,d.sequence)||
       !['appeal','warning','bargaining','agreed','refused','withdrawn','expired','breach','repaired'].includes(p.stage)||
       (p.partner!==null&&(!court(s,p.partner)||[p.target,p.actor].includes(p.partner)))||
       !Object.hasOwn(s.tiles,p.place)||!short(p.remedy,170)||!short(p.alternative,160)||
       (p.warned!==null&&(!date(s,p.warned)||p.warned<=p.started))||
       (p.closed!==null&&(!date(s,p.closed)||p.closed!==p.updated))||
       ![0,30,40].includes(p.support)||(!p.partner&&p.support!==0)||
       (p.closed===null)!==['appeal','warning','bargaining','agreed'].includes(p.stage)||
       (p.warned!==null&&p.warned>p.updated)||
       (['warning','bargaining','agreed','breach'].includes(p.stage)&&p.warned===null)||
       (p.stage==='breach'&&p.closed<p.warned+2))fail();
    if(!p.closed){
      const thread=d.threads.find(t=>t.id===p.thread);
      if(!thread||thread.from!==p.actor||thread.to!==(p.partner||p.actor)||thread.closed||
        thread.kind!==(p.partner?'rescue':'counsel')||thread.updated!==p.updated||
        !activeRecord(p,thread)||
        acted.has(p.actor)||threatened.has(p.target))fail();
      acted.add(p.actor);threatened.add(p.target);
    }
  }
}
