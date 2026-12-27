// Story availability is derived from existing regional receipts. Reading,
// skipping, saving or replaying a page never changes a reward or the RNG.
import {LANDS} from './lands.mjs';
import {firstReturn,districtPost} from './district-post.mjs';
export {districtPost} from './district-post.mjs';
import {chapters,opening,endings,cast,BOOK} from './chronicle-stories.mjs';

export {chapters,opening,endings,cast,BOOK};
export const PAGES=7,CHOICE=3,INTRO=-1,FINALE=LANDS.length*PAGES;
export const indexOf=id=>LANDS.findIndex(l=>l.id===id);
export const pageKey=(i,n)=>PAGES*i+n;
export const sheetName=i=>'chronicle'+String(i).padStart(2,'0');
export function chapterForReceipt(key){
  const match=/^(?:chapter:)?adventure:([a-z0-9-]+):([0-6])$/.exec(key);
  if(!match)return null;
  const i=indexOf(match[1]);
  return i<0||!chapters[i]?null:pageKey(i,Number(match[2]));
}

function progress(s,i){
  const region=LANDS[i]?.id,records=s.meta?.adventures?.regions?.[region]?.claimed;
  if(!chapters[i]||!Array.isArray(records))return 0;
  let n=0;
  while(n<PAGES&&records.includes('adventure:'+region+':'+n))n++;
  return n;
}
const picked=(v,count)=>Number.isInteger(v)&&v>=0&&v<count;
function ledger(s){
  const source=s.meta?.chronicle||{};
  const decisions={},read={},routes={};
  let postRead=0;
  for(const [i,{id}] of LANDS.entries()){
    const count=progress(s,i);
    const bits=source.read?.[id];
    if(Number.isSafeInteger(bits)&&bits>0&&count)read[id]=bits&((1<<count)-1);
    const choice=source.decisions?.[id];
    if(count>CHOICE&&picked(choice,2)){
      decisions[id]=choice;
      const round=source.routes?.[id],next=firstReturn(s,id);
      routes[id]=Number.isSafeInteger(round)&&round>=0&&round<=next?round:next;
      if(Number.isSafeInteger(source.postRead)&&source.postRead>=0&&(source.postRead&(1<<i))&&districtPost(s,i)?.delivered)postRead|=1<<i;
    }
  }
  const ending=picked(source.ending,endings.length)&&canEnd(s,decisions)?source.ending:null;
  return {version:1,intro:source.intro===true,quiet:source.quiet===true,read,decisions,ending,
    ...(Object.keys(routes).length?{routes,postRead}:{})};
}
const canEnd=(s,decisions)=>LANDS.every(({id},i)=>progress(s,i)===PAGES&&picked(decisions[id],2));
export function normalizeChronicle(s){
  if(s.meta?.chronicle)s.meta.chronicle=ledger(s);
}

export function journal(s){
  const saved=ledger(s);
  const entries=LANDS.map(({id,name},i)=>{
    const count=progress(s,i),book=chapters[i];
    const pages=Array.from({length:count},(_,n)=>({
      key:pageKey(i,n),title:book.scenes[n][0],read:!!(saved.read[id]&(1<<n)),choice:n===CHOICE
    }));
    const unread=pages.filter(p=>!p.read).length;
    const choice=saved.decisions[id]??null,waiting=count>CHOICE&&choice===null;
    const next=pages.find(p=>!p.read)?.key??(waiting?pageKey(i,CHOICE):pages.at(-1)?.key??null);
    return {i,id,name,title:book?.title||name,hook:book?.hook||'',count,pages,unread,choice,waiting,next,open:s.world?.unlocked?.includes(id),
      post:choice===null?null:districtPost(s,i)};
  });
  const sum=key=>entries.reduce((a,e)=>a+e[key],0);
  const complete=entries.filter(e=>e.count===PAGES).length;
  const made=Object.keys(saved.decisions).length;
  const unlocked=canEnd(s,saved.decisions);
  const resume=!saved.intro?INTRO:entries.find(e=>e.unread||e.waiting)?.next??(unlocked?FINALE:null);
  return {...saved,entries,complete,made,unlocked,resume,total:sum('count'),unread:sum('unread')};
}

function requirePage(s,key){
  if(key===INTRO)return;
  if(key===FINALE&&canEnd(s,ledger(s).decisions))return;
  if(!Number.isInteger(key)||key<0||key>=FINALE||progress(s,Math.floor(key/PAGES))<=key%PAGES)
    throw Error('Finish that chapter task to open the scene.');
}
export function markRead(s,key){
  requirePage(s,key);
  const data=ledger(s);
  if(key===INTRO)data.intro=true;
  else if(key!==FINALE){
    const {id}=LANDS[Math.floor(key/PAGES)];
    data.read[id]=(data.read[id]||0)|(1<<(key%PAGES));
  }
  s.meta.chronicle=data;
}
export function readLetter(s,index){
  const data=ledger(s),letter=districtPost(s,index);
  if(!Number.isInteger(index)||!letter?.delivered||data.decisions[letter.id]!==letter.choice)throw Error('Walk through the changed district first.');
  data.postRead|=1<<index;
  s.meta.chronicle=data;
  return letter;
}
export function setQuiet(s,quiet){
  s.meta.chronicle={...ledger(s),quiet:!!quiet};
}
export function decide(s,key,value){
  requirePage(s,key);
  const end=key===FINALE;
  if(!end&&(key<0||key%PAGES!==CHOICE))throw Error('There is no decision on this page.');
  if(!picked(value,end?endings.length:2))throw Error('Choose a response.');
  const data=ledger(s);
  if(end){
    if(data.ending!==null)throw Error('Your ending is already recorded.');
    data.ending=value;
  }else{
    const id=LANDS[Math.floor(key/PAGES)].id;
    if(data.decisions[id]!==undefined)throw Error('Your decision is already recorded.');
    data.decisions[id]=value;
    (data.routes??={})[id]=firstReturn(s,id);
    data.postRead??=0;
    data.read[id]=(data.read[id]||0)|(1<<CHOICE);
  }
  s.meta.chronicle=data;
  return scene(s,key);
}

function finalScene(data){
  const ending=endings[data.ending];
  const letters=LANDS.map(({id,name},i)=>({name,text:chapters[i].decision[data.decisions[id]][2]}));
  return {key:FINALE,i:LANDS.length,region:'The last bell',chapter:BOOK,
    title:ending?.title||'The first morning',sheet:14,art:ending?.art||0,
    alt:ending?.alt||'Piko and Iri stand beside a great brass engine in a flooded chamber.',
    text:ending?.text||[
      'For the first time since the Minute, every district has a hand on the line. Iri climbs out of the counting wheel. Piko is ready with a very long speech. All he manages is her name.',
      'The city has enough food. It needs a way to share it when the next rain comes. They give me the last working ring and ask what to do with the Measure.'
    ],
    letters:ending?letters:[],options:endings.map(e=>[e.action,e.cost]),choice:data.ending,last:true,read:!!ending};
}
export function scene(s,key){
  requirePage(s,key);
  const data=ledger(s);
  if(key===INTRO)return {...opening,key,sheet:0,i:-1,region:'Prologue',chapter:BOOK,read:data.intro};
  if(key===FINALE)return finalScene(data);
  const i=Math.floor(key/PAGES),n=key%PAGES,book=chapters[i],land=LANDS[i];
  const [title,body]=book.scenes[n],art=Math.floor(n/2);
  const choice=data.decisions[land.id]??null;
  const reply=choice===null?null:book.decision[choice];
  const link=book.echo,earlier=link?data.decisions[LANDS[link[0]].id]:undefined;
  const echo=n===2&&earlier!==undefined?link[1+earlier]:null;
  return {key,i,n,id:land.id,region:land.name,chapter:book.title,title,sheet:i+1,art,alt:book.art[art],
    text:body.split('\n'),read:!!(data.read[land.id]&(1<<n)),
    options:n===CHOICE?book.decision:null,choice,reply:n===CHOICE?reply?.[1]:null,
    post:n===CHOICE&&reply?districtPost(s,i):null,
    echo:n===6&&reply?reply[2]:echo,available:progress(s,i),last:n===PAGES-1};
}
