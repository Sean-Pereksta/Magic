const get = id => document.getElementById(id);
const icon = name => `<svg class="ic" aria-hidden="true"><use href="#i-${name}"/></svg>`;

export function installSound(button,read,write) {
  let audio, enabled = read('audio',true);
  const tones = {
    correct: [523,784], wrong: [220,165], power: [392,523,784,1047],
    win: [392,523,659,784,1047], lose: [392,311,261], start: [330,494,659]
  };
  function draw() {
    button.innerHTML = icon(enabled?'volume':'mute');
    button.setAttribute('aria-pressed',String(enabled));
  }
  function unlock(){
    if(!enabled || !window.AudioContext) return;
    try {
      audio ??= new AudioContext();
      if(audio.state==='suspended') audio.resume().catch(()=>{});
    } catch {}
  }
  window.bibleSound = name => {
    if(!enabled || !audio || !tones[name]) return;
    tones[name].forEach((hz,i)=>{
      const osc=audio.createOscillator(), gain=audio.createGain(), t=audio.currentTime+i*.085;
      osc.type=name==='wrong'?'triangle':'sine';
      osc.frequency.value=hz;
      gain.gain.setValueAtTime(.0001,t);
      gain.gain.exponentialRampToValueAtTime(.062,t+.012);
      gain.gain.exponentialRampToValueAtTime(.0001,t+.46);
      osc.connect(gain).connect(audio.destination);
      osc.start(t);
      osc.stop(t+.48);
    });
  };
  document.addEventListener('pointerdown',unlock,{passive:true});
  document.addEventListener('keydown',unlock);
  button.onclick=()=>{
    enabled=!enabled;
    write('audio',enabled);
    draw();
    if(enabled){ unlock(); window.bibleSound('correct'); }
  };
  draw();
}

const modes = {
  word: {title:'Verse Rush', seconds:60},
  reference: {title:'Reference Hunt', seconds:90},
  book: {title:'Book Sprint', seconds:60},
  daily: {title:'Daily Trial', seconds:0}
};
const anchors = `Genesis 1:1|Genesis 1:27|Exodus 20:12|Numbers 6:24|Deuteronomy 6:5|Joshua 1:9|Joshua 24:15|1 Samuel 16:7|2 Chronicles 7:14|Job 19:25|Psalms 1:1|Psalms 19:1|Psalms 23:1|Psalms 23:4|Psalms 27:1|Psalms 34:8|Psalms 46:10|Psalms 51:10|Psalms 56:3|Psalms 100:1|Psalms 118:24|Psalms 119:105|Psalms 121:1|Psalms 139:14|Proverbs 3:5|Proverbs 3:6|Proverbs 4:23|Proverbs 15:1|Proverbs 22:6|Ecclesiastes 3:1|Isaiah 9:6|Isaiah 40:31|Isaiah 41:10|Isaiah 53:5|Jeremiah 29:11|Micah 6:8|Matthew 5:9|Matthew 5:14|Matthew 5:16|Matthew 6:9|Matthew 6:33|Matthew 7:7|Matthew 11:28|Matthew 22:37|Matthew 28:19|Mark 12:31|Luke 2:11|Luke 6:31|Luke 19:10|John 1:1|John 1:14|John 3:16|John 3:17|John 8:32|John 10:10|John 11:35|John 13:34|John 14:6|John 14:27|John 15:13|John 16:33|Acts 1:8|Acts 4:12|Romans 3:23|Romans 5:8|Romans 6:23|Romans 8:1|Romans 8:28|Romans 10:9|Romans 12:2|Romans 12:12|1 Corinthians 13:4|1 Corinthians 13:13|2 Corinthians 5:7|2 Corinthians 5:17|Galatians 5:22|Galatians 6:9|Ephesians 2:8|Ephesians 6:11|Philippians 4:6|Philippians 4:13|Colossians 3:23|1 Thessalonians 5:17|2 Timothy 1:7|2 Timothy 3:16|Hebrews 11:1|Hebrews 12:1|Hebrews 13:8|James 1:5|James 1:12|James 1:22|James 4:7|James 5:16|1 Peter 5:7|1 John 1:9|1 John 4:8|1 John 4:19|Revelation 3:20|Revelation 21:4`.split('|');

function shuffle(list,random=Math.random) {
  const copy=list.slice();
  for(let n=copy.length-1;n>0;n--) {
    const j=Math.floor(random()*(n+1));
    [copy[n],copy[j]]=[copy[j],copy[n]];
  }
  return copy;
}
const pick=(list,random=Math.random)=>list[Math.floor(random()*list.length)];
// Local calendar dates determine the daily deck. Storing a day number avoids DST edge cases.
function dayNumber(d=new Date()) {
  return Date.UTC(d.getFullYear(),d.getMonth(),d.getDate())/86400000;
}
function seeded(day){
  let state=day;
  return ()=>((state=(Math.imul(state,1664525)+1013904223)>>>0)/4294967296);
}
export function dailyRecord(previous,day,score) {
  const firstWin=score>=5 && previous.lastWin!==day;
  const streak=firstWin?(previous.lastWin===day-1?previous.streak+1:1):(previous.streak||0);
  return {day,score:Math.max(score,previous.day===day?previous.score:0),
    wins:(previous.wins||0)+Number(firstWin),lastWin:firstWin?day:previous.lastWin,
    streak,longest:Math.max(streak,previous.longest||0)};
}
function choices(answer,options,random) {
  const other=shuffle([...new Set(options)].filter(v=>v!==answer),random).slice(0,3);
  return shuffle([answer,...other],random);
}
const words = text=>text.match(/[a-zA-Z]{4,}/g)||[];

export function createArcade({root,verses,books,concepts,conceptLabel,conceptHint,matchVerseConcept,displayRef,refKey,parseReference,escapeHtml:esc,read,write,saveProfileBest,goHome}){
  let round, interval, nextTimer, pool, unique, previousTopic;
  const known=anchors.map(parseReference).filter(Boolean);
  const classic=known.length>=7?known:verses;
  const vocab=[...new Set(classic.flatMap(v=>words(v.text)).map(w=>w.toLowerCase()))];
  function refresh(){
    const daily=read('daily',{}), today=dayNumber(), played=daily.day===today;
    const streak=(daily.lastWin>=today-1&&daily.streak>0)?` · ${daily.streak} day streak`:'';
    get('dailyStatus').textContent=(played?`Best today  ${daily.score} / 7`:'Seven questions. A fresh set every day.')+streak;
    get('dailyAction').textContent=played?'Retry trial':'Play trial';
    document.querySelector('.daily .stones').innerHTML=Array.from({length:7},(_,i)=>`<i class="${played&&i<daily.score?'lit':''}"></i>`).join('');
  }
  function stop(){
    clearInterval(interval);clearTimeout(nextTimer);round=null;
    root.replaceChildren();
  }
  function question(v,kind,rng=Math.random){
    const make=(type,title,answer,options,text=v.text)=>({type,v,title,answer,text,options});
    if(kind==='blank' && words(v.text).length && vocab.length>=5){
      const word=pick(words(v.text),rng);
      return make(kind,'Which word is missing?',word.toLowerCase(),choices(word.toLowerCase(),vocab,rng),v.text.replace(new RegExp('\\b'+word+'\\b'),'______'));
    }
    if(kind==='location'){
      const refs=classic.filter(other=>other.text!==v.text).map(displayRef);
      return make(kind,'Which reference fits?',displayRef(v),choices(displayRef(v),refs,rng));
    }
    if(kind==='reference')return make(kind,'Name the exact reference',displayRef(v));
    return make('book','Which book is this from?',v.book,choices(v.book,books,rng));
  }
  // Only scan until the first playable theme has eight examples.
  function theme(){
    let best;
    for(const key of shuffle(concepts).sort((a,b)=>Number(a===previousTopic)-Number(b===previousTopic))){
      const examples=[];
      for(const v of verses){
        if(matchVerseConcept(v.text,key))examples.push(v);
        if(examples.length===8)break;
      }
      if(!best||examples.length>best.examples.length)best={key,examples};
      if(examples.length===8)break;
    }
    previousTopic=best.key;
    return best;
  }
  function nextCard(){
    if(round.fixed)return round.deck.shift();
    if(!round.deck.length)round.deck=shuffle(round.mode==='book'?pool:round.full?unique:classic);
    return question(round.deck.pop(),round.mode);
  }
  function launch(mode,review){
    stop();
    const day=dayNumber(), config=modes[mode], rng=seeded(day);
    let deck=review?.slice()||[];
    if(!review&&mode==='daily'){
      const kinds=['book','blank','location','book','location','blank','location'];
      deck=shuffle(classic,rng).slice(0,7).map((v,i)=>question(v,kinds[i],rng));
    }
    const full=mode==='reference'&&read('fullDeck',false);
    if((mode==='book'||full)&&!pool){
      // Avoid quizzing on identically worded passages in two different books.
      const byText=new Map();
      for(const v of verses)byText.set(v.text,byText.has(v.text)?null:v);
      unique=verses.filter(v=>byText.get(v.text));
      if(!unique.length)unique=classic;
      pool=unique.filter(v=>v.text.length>=36&&v.text.length<=245);
      if(pool.length<7)pool=classic;
    }
    const seconds=review?0:config.seconds;
    round={mode,day,deck,full,fixed:!!review||mode==='daily',review:!!review,seconds,
      total:deck.length,streak:0,longest:0,score:0,correct:0,history:[],used:new Set(),locked:false,
      theme:mode==='word'&&!review?theme():null};
    const skin=mode==='daily'?'book':mode;
    root.innerHTML=`<div class="quiz-nav">
        <button class="ghost" data-return>${icon('back')} Home</button>
        <span>${review?'Practice round':config.title}</span>
      </div>
      <section class="trial-box ${skin}">
        <div class="scoreline"><div class="badge">${icon('star')} Score <b id="points">0</b></div>
          <span class="badge streak">${icon('flame')} <b id="chain">0</b> streak</span>
          <strong id="timer" class="quiz-meter"></strong></div>
        <div class="rail"><div id="bar"></div></div>
        <div class="challenge" id="challenge"></div>
        <div id="feedback" role="status"></div>
        <div class="answer-footer"><span id="rules"></span>
          ${mode==='word'&&!review?'<button class="ghost" id="reroll">New theme</button>':''}
          ${mode==='reference'&&!review?`<label class="deck-type">Deck <select id="deck" title="Changing decks restarts the clock">
            <option value="classic">Familiar verses</option><option value="all" ${full?'selected':''}>Full Bible</option>
          </select></label>`:''}
        </div>
      </section>
      <div id="accepted"></div>`;
    root.querySelector('[data-return]').onclick=goHome;
    if(get('reroll'))get('reroll').onclick=()=>launch(mode);
    if(get('deck'))get('deck').onchange=()=>{
      write('fullDeck',get('deck').value==='all');
      launch(mode);
    };
    get('rules').textContent=review?'Untimed practice · Records stay the same':mode==='daily'?'Get 5 of 7 right to win today’s trial.':mode==='word'?'Each matching verse scores one point. Use each reference once.':`${mode==='reference'?'+2':'+1'} right · −1 wrong · 3 in a row adds 3 seconds`;
    present();
    round.deadline=Date.now()+seconds*1000;
    if(seconds){tick();interval=setInterval(tick,100)}
    window.bibleSound('start');
    window.scrollTo(0,0);
  }
  function tick(){
    if(!round||!round.seconds||round.done)return;
    const left=Math.max(0,round.deadline-Date.now()), seconds=Math.ceil(left/1000);
    get('timer').textContent=Math.floor(seconds/60)+':'+String(seconds%60).padStart(2,'0');
    get('timer').classList.toggle('urgent',seconds<=10);
    get('bar').style.width=Math.min(100,left/(round.seconds*10))+'%';
    if(!left)finish();
  }
  function present(){
    if(!round||round.done)return;
    round.locked=false;
    const topic=round.theme;
    const q=round.q=topic?null:nextCard();
    if(!q&&!topic)return finish();
    if(round.fixed){
      get('timer').textContent=(round.history.length+1)+' / '+round.total;
      get('bar').style.width=100*(round.history.length+1)/round.total+'%';
    }
    const card=get('challenge');
    get('feedback').replaceChildren();
    card.innerHTML=`<div class="eyebrow">${topic?'Name verses about':q.title}</div>
      ${topic?`<h2>${esc(conceptLabel(topic.key))}</h2><p>${esc(conceptHint(topic.key,5))}</p>`:
        `<blockquote>${esc(q.text)}</blockquote>`}
      ${q?.options?`<div class="answers">${q.options.map((opt,i)=>`<button class="answer" data-choice="${i}"><kbd>${i+1}</kbd>${esc(opt)}</button>`).join('')}</div>`:
        `<form id="entry"><input id="ref" aria-label="Bible reference" type="text" maxlength="72" placeholder="Book and verse, e.g. John 3:16" autocomplete="off" required>
          <button class="btn">${topic?'Play verse':'Submit'}</button></form>`}
        ${!topic&&!q.options?'<button id="skip">Skip and reveal</button>':''}`;
    card.querySelectorAll('.answer').forEach((b,i)=>b.onclick=()=>respond(q.options[i]));
    if(get('entry')){
      get('entry').onsubmit=e=>{e.preventDefault();respond(get('ref').value)};
      if(get('skip'))get('skip').onclick=()=>respond('');
      get('ref').focus({preventScroll:true});
    }
  }
  function message(text,ok){
    const el=get('feedback');
    el.textContent=text;el.className=ok?'right':'miss';
  }
  function respond(value){
    if(!round||round.locked||round.done)return;
    if(round.seconds&&Date.now()>=round.deadline)return finish();
    const {q,theme,mode}=round;
    const typed=theme||!q.options, v=typed?parseReference(value):null;
    if(typed&&value&&!v)return message('Reference not found. Use the book, chapter and verse.',false);
    if(theme&&(!v||round.used.has(refKey(v))))return message('Use a different verse for each answer.',false);
    const match=theme&&matchVerseConcept(v.text,theme.key);
    const ok=theme?!!match:typed?v&&refKey(v)===refKey(q.v):q.answer===value;
    if(theme&&ok)round.used.add(refKey(v));
    if(!theme)round.locked=true;
    const entry=theme?question(v,'reference'):q;
    round.history.push({q:entry,ok:!!ok,value});
    round.streak=ok?round.streak+1:0;
    round.longest=Math.max(round.longest,round.streak);
    round.correct+=Number(!!ok);
    const points=round.fixed||mode!=='reference'?1:2;
    round.score=Math.max(0,round.score+(ok?points:round.fixed||theme?0:-1));
    const bonus=round.seconds&&!theme&&round.streak>0&&round.streak%3===0;
    if(bonus)round.deadline+=3000;
    get('chain').textContent=round.streak;
    get('points').textContent=round.score;
    window.bibleSound(bonus?'power':ok?'correct':'wrong');
    if(theme){
      message(ok?`Matched “${match.term}” · +1`:`${displayRef(v)} doesn’t match ${conceptLabel(theme.key)}.`,ok);
      if(ok){
        get('accepted').insertAdjacentHTML('afterbegin',`<article><b>${esc(displayRef(v))}</b> ${esc(v.text)}</article>`);
        get('ref').value='';
      }else get('ref').select();
      get('ref').focus();
      return;
    }
    get('challenge').querySelectorAll('button,input').forEach(b=>{
      b.disabled=true;
      if(b.hasAttribute('data-choice')){
        const label=q.options[b.dataset.choice];
        if(label===q.answer)b.classList.add('right');
        else if(label===value)b.classList.add('miss');
      }
    });
    message((ok?`+${points} · `:'Answer · ')+(q.type==='blank'?q.answer+' · ':'')+displayRef(q.v)+(bonus?' · +3 seconds!':''),ok);
    nextTimer=setTimeout(present,round.fixed?1250:ok?680:1150);
  }
  document.addEventListener('keydown',event=>{
    if(!round||round.locked||round.done||event.repeat||event.ctrlKey||event.altKey||event.metaKey||get('info').open)return;
    if(round.q?.options && /^[1-4]$/.test(event.key))root.querySelector(`[data-choice="${Number(event.key)-1}"]`)?.click();
  });
  function finish(){
    if(!round||round.done)return;
    clearInterval(interval);clearTimeout(nextTimer);round.done=true;
    const {score,mode,review,history,longest,day,total,theme}=round;
    const daily=mode==='daily'&&!review;
    const bestKey=round.full?'referenceFullBest':mode+'Best';
    const best=Number(read(bestKey,0)), record=!round.fixed&&score>best;
    if(record){
      write(bestKey,score);
      if(mode==='word')saveProfileBest({wordRushBest:score});
    }
    if(daily)write('daily',dailyRecord(read('daily',{}),day,score));
    const won=daily?score>=5:score>0;
    window.bibleSound(won?'win':'lose');
    const misses=history.filter(h=>!h.ok).map(h=>h.q);
    const study=theme?theme.examples.filter(v=>!round.used.has(refKey(v))).slice(0,3).map(v=>question(v,'reference')):misses;
    const summary=review?'Practice complete':daily?(won?'Trial won':'Trial complete'):record?'New personal best':'Time’s up';
    const heading=theme?'More verses about '+esc(conceptLabel(theme.key)):misses.length?'Your missed verses':'Round recap';
    const recap=theme?study:misses.length?misses:history.map(h=>h.q);
    root.innerHTML=`<section class="trial-box summary ${mode==='daily'?'book':mode}">
      <div class="eyebrow">${modes[mode].title}</div><h2>${summary}</h2>
      <div class="final-score">${score}${round.fixed?' / '+total:''}</div>
      <p>${round.correct} correct · Best streak ${longest}${round.fixed?'':' · Record '+Math.max(best,score)}</p>
      <div class="replay"><button class="btn" id="again">Play again</button>
        ${study.length?`<button class="ghost" id="practice">${theme?'Practice examples':'Retry misses'}</button>`:''}
        <button class="ghost" data-return>Home</button></div>
      </section>${recap.length?`<div id="accepted"><h3>${heading}</h3>
      ${recap.map(q=>`<article><b>${esc(displayRef(q.v))}</b> ${esc(q.v.text)}</article>`).join('')}</div>`:''}`;
    root.querySelector('[data-return]').onclick=goHome;
    get('again').onclick=()=>launch(mode);
    if(get('practice'))get('practice').onclick=()=>launch(mode,study);
    get('again').focus({preventScroll:true});
    scrollTo(0,0);
  }
  return {launch,refresh,stop};
}
