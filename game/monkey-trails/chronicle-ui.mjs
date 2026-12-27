import * as Book from './chronicle.mjs';
import {paintURL} from './paint.mjs';

const escape=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c]);
const btn=(a,id,label,extra='')=>`<button type="button" data-action="story-${a}" data-id="${id}" ${extra}>${label}</button>`;
const number=n=>String(n).padStart(2,'0');
const numeral=i=>['I','II','III','IV','V','VI','VII','VIII','IX','X','XI','XII','XIII'][i];
const artStyle=(sheet,tile)=>`--saga:url("${paintURL(Book.sheetName(sheet))}");--qx:${tile%2*100}%;--qy:${Math.floor(tile/2)*100}%`;
const plate=(sheet,tile,alt,body='')=>`<div class="pt-saga-art" style='${artStyle(sheet,tile)}'><span role="img" aria-label="${escape(alt)}"></span>${body}</div>`;
const gold='class="pt-gold"';
const readingTitle=(key,entry)=>key===Book.INTRO?'Postage due':key===Book.FINALE?'The first morning':entry.pages[key%7]?.title||entry.title;

// A visitor can read the opening without creating an account, starting a
// tracker or changing any save. In-game pages still use the quest ledger.
export function invitation(){
  return `<button type="button" class="pt-saga-invite" data-action="read-prologue">
    <span class="pt-saga-mini" style='${artStyle(0,0)}'></span>
    <span><small>Read the prologue</small><strong>${escape(Book.BOOK)}</strong></span><b aria-hidden="true">›</b>
  </button>`;
}
export function prologue(){
  const {alt,text,title,art}=Book.opening;
  return `<article class="pt-book pt-saga pt-saga-reader" data-page="-1">
    ${plate(0,art,alt,`<div class="pt-saga-caption"><span>Prologue</span>
      <h2 tabindex="-1">${escape(title)}</h2></div>`)}
    <div class="pt-saga-page">
      <div class="pt-saga-chapter"><strong>${escape(Book.BOOK)}</strong></div>
      <div class="pt-saga-prose">${text.map(t=>`<p>${escape(t)}</p>`).join('')}</div>
      <div class="pt-saga-row"><button type="button" class="pt-gold" data-action="close-dialog">Back to Monkey Trails</button></div>
    </div>
  </article>`;
}

export function bookLink(s,id,{album=false}={}){
  const j=Book.journal(s),entry=j.entries[Book.indexOf(id)]||j.entries[0];
  const key=album?j.resume:entry.next??(!j.intro?Book.INTRO:null);
  const back=album?'':'data-region="'+entry.id+'"';
  const first=key===Book.INTRO,finale=key===Book.FINALE;
  const active=album&&key!==null&&!first&&!finale?j.entries[Math.floor(key/7)]:entry;
  const title=album?Book.BOOK:key===null?entry.title:readingTitle(key,active);
  const subtitle=album?(j.unread?j.unread+' unread scenes':'Story journal'):
    first?'Prologue':entry.waiting&&entry.unread===0?'Decision waiting':entry.unread?entry.unread+' new · Chapter '+numeral(entry.i):'Chapter '+numeral(entry.i);
  const picture=key!==null&&key>=0&&!finale?artStyle(active.i+1,Math.floor(key%7/2)):artStyle(0,0);
  return `<div class="pt-saga-link ${album?'is-album':''}">
    ${btn(key===null||album?'book':'open',key??'',`<span class="pt-saga-mini" style='${picture}'></span><span><small>${escape(subtitle)}</small><strong>${escape(title)}</strong></span>`,back)}
    ${album?'':btn('book','','Journal',back)}
  </div>`;
}

function decisions(p,confirm){
  if(!p.options)return '';
  const end=p.key===Book.FINALE;
  if(p.choice!==null)return end?'':`<aside class="pt-saga-answer" role="status"><small>Your decision</small>
    <strong>${escape(p.options[p.choice][0])}</strong><p>${escape(p.reply)}</p></aside>`;
  if(Number.isInteger(confirm)&&p.options[confirm]){
    const label=p.options[confirm][0];
    return `<div class="pt-saga-answer" tabindex="-1"><small>${end?'Your ending':'Your choice'} will be saved</small>
      <strong>${escape(label)}</strong>
      <div class="pt-saga-row">${btn('open',p.key,'Go back')}${btn('confirm',p.key,end?'Choose ending':'Confirm choice',gold+' data-value="'+confirm+'"')}</div>
    </div>`;
  }
  return `<div class="pt-saga-choices"><small>${end?'Choose the city’s future':'What do you do?'}</small>
    ${p.options.map(([label,cost],i)=>btn('decide',p.key,`<span>${escape(label)}${end?' <small>'+escape(cost)+'</small>':''}</span> <b>›</b>`,`data-value="${i}"`)).join('')}
  </div>`;
}

export function reader(s,key,{confirm,receipt='',fromBook=false}={}){
  const p=Book.scene(s,key),end=key===Book.FINALE,intro=key===Book.INTRO;
  const title=intro?'Prologue':end?'Epilogue':'Chapter '+numeral(p.i)+' · '+p.region;
  const unresolved=!!p.options&&p.choice===null;
  const following=key===Book.INTRO?Book.journal(s).entries[0].count>0:p.n+1<p.available;
  const more=following?key+1:null;
  const footer=btn('later','',unresolved?'Decide later':!p.read?'Read later':fromBook?'Journal':'Back to quests','class="pt-saga-text"');
  const next=more!==null?'Next scene':fromBook?'Journal':'Back to quests';
  return `<article class="pt-book pt-saga pt-saga-reader" data-page="${p.key}">
    ${plate(p.sheet,p.art,p.alt,`<div class="pt-saga-caption"><span>${escape(title)}</span>
     <h2 tabindex="-1">${escape(p.title)}</h2></div>`)}
    <div class="pt-saga-page">
      <div class="pt-saga-chapter"><strong>${escape(p.chapter)}</strong>${p.n!==undefined?`<span>${number(p.n+1)} / 07</span>`:''}</div>
      ${receipt?`<div class="pt-saga-payment" role="status">✓ ${escape(receipt)}</div>`:''}
      <div class="pt-saga-prose">${p.text.map(t=>`<p>${escape(t)}</p>`).join('')}</div>
      ${p.echo?`<aside class="pt-saga-answer"><small>${p.n===6?'What followed':'Word from the trail'}</small><p>${escape(p.echo)}</p></aside>`:''}
      ${decisions(p,confirm)}
      ${p.letters?.length?`<details class="pt-saga-letters"><summary>Letters from the districts</summary>${p.letters.map(t=>`<p><strong>${escape(t.name)}</strong><br>${escape(t.text)}</p>`).join('')}</details>`:''}
      <div class="pt-saga-row">
        ${unresolved?footer:!p.read?footer:btn('book','','All chapters','class="pt-saga-text"')}
        ${unresolved?'':btn('done',key,next,gold+' data-next="'+(more??'')+'"')}
      </div>
    </div>
  </article>`;
}

function chapterRow(e){
 const book=Book.chapters[e.i],read=e.count-e.unread;
 const label=e.waiting?'Choice waiting':e.unread?e.unread+' unread':e.count===7?'Complete':e.open?e.count+' / 7 unlocked':'Explore '+e.name;
 const art=e.count?artStyle(e.i+1,0):'';
 return `<details class="pt-volume ${e.count?'is-open':''}" data-volume="${e.i}"><summary>
   <span class="pt-saga-mini" style='${art}'>${e.count?'':numeral(e.i)}</span>
   <span><small>${numeral(e.i)} · ${escape(e.name)}</small><b>${escape(e.title)}</b><em>${escape(label)}</em></span>
   </summary>
   ${e.open?`<p>${escape(e.hook)}</p>`:''}
   ${e.pages.map(page=>btn('open',page.key,`<b>${number(page.key%7+1)}</b><span>${escape(page.title)}</span><small>${page.choice&&e.waiting?'Decide':page.read?'Reread':'Read'}</small>`)).join('')}
   ${e.choice!==null?`<p class="pt-saga-memory">Your decision · ${escape(book.decision[e.choice][0])}</p>`:''}
   ${e.count<7?btn('tasks',e.id,e.open?'View quests':'View region','class="pt-link"'):`<small>${read} / 7 read</small>`}
 </details>`;
}
export function library(s){
 const j=Book.journal(s);
 const key=j.resume,complete=j.ending!==null;
 return `<section class="pt-book pt-saga pt-saga-library" aria-label="Story journal">
  ${plate(0,0,Book.opening.alt,`<div class="pt-saga-caption"><span>Story journal</span><h2 tabindex="-1">${Book.BOOK}</h2></div>`)}
  <div class="pt-saga-page">
    <div class="pt-saga-chapter"><strong>${j.total} / ${Book.FINALE} scenes</strong><span>${j.made} / 13 choices</span></div>
    <div class="pt-saga-row">${btn('open',Book.INTRO,'Prologue') }
      ${key===Book.INTRO?btn('tasks',s.world.activeLand,'View quests',gold):key!==null?btn('open',key,key===Book.FINALE?(complete?'Your ending':'The first morning'):'Keep reading',gold):btn('tasks',s.world.activeLand,'View quests',gold)}
    </div>
    ${btn('quiet','',`<span>Show scenes after claims</span><b>${j.quiet?'Off':'On'}</b>`,`aria-pressed="${!j.quiet}" class="pt-saga-quiet"`)}
    <details class="pt-saga-cast"><summary>Who’s who</summary>${Book.cast.map((c,i)=>`<article>${plate(0,i,c.name)}<div><strong>${c.name}</strong><small>${escape(c.job)}</small><p>${escape(c.text)}</p></div></article>`).join('')}</details>
    ${j.entries.map(chapterRow).join('')}
    ${j.unlocked?btn('open',Book.FINALE,complete?'Your ending · '+Book.endings[j.ending].title:'Choose the city’s future',gold+' style="width:100%"'):'<p>All thirteen districts get a say. Finish each chapter and make its decision to unlock the last bell.</p>'}
  </div>
 </section>`;
}
