import {storagePrefix} from './league.mjs';
const finite=value=>value!==null&&value!==''&&value!==undefined&&Number.isFinite(Number(value));
const clamp=value=>Math.max(0,Math.min(100,value));
const id=value=>String(value??'');
const side=(competitors,teamId)=>id(teamId)&&competitors.find(c=>id(c.team?.id||c.id)===id(teamId))?.homeAway;
const list=v=>Array.isArray(v)?v:[];
const teamColor=(team,fallback='#284369')=>/^[a-f0-9]{6}$/i.test(team?.color)?'#'+team.color:fallback;
// Fixed schematic orientation: home attacks right, away attacks left.
// Use possession-relative ESPN distances; never infer geometry from play yardage.
export function fieldPosition(point,competitors){
 if(!point)return null;
 const direction=side(competitors,point.team?.id);
 if(finite(point.yardsToEndzone)&&Number(point.yardsToEndzone)>=0&&Number(point.yardsToEndzone)<=100&&direction){
  return direction==='home'?100-Number(point.yardsToEndzone):Number(point.yardsToEndzone);
 }
 const spot=String(point.possessionText||point.downDistanceText||'').match(/(?:at\s+)?([A-Z][A-Z0-9&]*)\s+(\d{1,2})\s*$/i);
 if(spot){
  const owner=competitors.find(c=>String(c.team?.abbreviation).toUpperCase()===spot[1].toUpperCase());
  const yards=Number(spot[2]);
  if(owner&&yards<=50)return owner.homeAway==='home'?yards:100-yards;
 }
 if(/^50$/.test(String(point.possessionText||'')))return 50;
 return null;
}
function playEvent(raw,entry,teams,start,end){
 const type=String(raw?.type?.text||''), text=type+' '+(raw?.text||raw?.shortText||'');
 const data={label:'',route:null,effect:null,touchdown:false};
 if(!raw)return data;
 if(/no play|nullified|overturned/i.test(text))return {...data,label:'No play'};
 const segment=(kind,from=start,to=end)=>from!==null&&to!==null&&from!==to?{start:from,end:to,kind}:null;
 if(/penalty/i.test(text)||raw.isPenalty)return {...data,label:'Penalty',effect:/declined/i.test(text)?null:segment('penalty')};
 data.touchdown=/touchdown|\bTD\b/i.test(text)&&!/(?:no|not a) touchdown/i.test(text);
 if(/intercept|fumble/i.test(text)||raw.isTurnover){
  const pick=/intercept/i.test(text);
  data.label=pick?'Interception':/fumble/i.test(text)?'Fumble':'Turnover';
  // Return movement starts at the recovery, never at the original line of scrimmage.
  const recovery=fieldPosition(raw.returnStart,teams);
  const location=text.match(/(?:intercepted|recovered).*?\bat\s+([A-Z0-9&]+ \d{1,2})\b/i);
  data.effect=segment('return',recovery??fieldPosition({possessionText:location?.[1]},teams));
 }else if(/sack/i.test(text)){
  data.label='Sack';data.effect=segment('sack');
 }else if(/field goal/i.test(text)){
  const good=/\bgood\b|made/i.test(text)&&!/missed|blocked|no good|not good/i.test(text);
  const sideKicking=side(teams,raw.start?.team?.id||raw.team?.id);
  data.label=good?'Field goal made':/missed|blocked|no good|not good/i.test(text)?'Field goal failed':'Field goal';
  if(good&&sideKicking)data.effect=segment('kick',start,sideKicking==='home'?109:-9);
 }else if(/punt/i.test(text)){
  data.label='Punt';data.effect=segment('punt');
 }else if(!/incomplete|incompletion/i.test(text)){
  if(/pass|reception/i.test(type)||entry?.kind==='pass'||/\bpass(?:es)?\b/i.test(text))data.route=segment('pass');
  else if(/rush|run/i.test(type)||entry?.kind==='run')data.route=segment('run');
 }
 if(data.touchdown)data.label=[data.label,'Touchdown'].filter(Boolean).join(' · ');
 return data;
}
export function fieldModel(event,entry){
 const c=event?.competitions?.[0],competitors=list(c?.competitors),s=c?.situation;
 const status=c?.status||event?.status||{},state=status.type?.state||'pre';
 const raw=state==='pre'?null:entry?.raw||s?.lastPlay;
 const liveSpot=s?fieldPosition({...s,team:{id:s.possession}},competitors):null;
 const end=fieldPosition(raw?.end,competitors),start=fieldPosition(raw?.start,competitors);
 const possession=id(s?.possession||raw?.end?.team?.id);
 const direction=side(competitors,possession)==='home'?1:side(competitors,possession)==='away'?-1:0;
 const ball=state==='pre'?null:liveSpot??end;
 const play=playEvent(raw,entry,competitors,start,end);
 const down=s?.shortDownDistanceText||s?.downDistanceText||raw?.end?.shortDownDistanceText||'';
 const distance=s?.distance??(liveSpot===null?raw?.end?.distance:null);
 const target=ball!==null&&finite(distance)&&Number(distance)>0&&direction?clamp(ball+direction*Number(distance)):null;
 const redZone=state==='in'&&(ball===null?s?.isRedZone===true:direction>0?ball>=80&&ball<100:direction<0&&ball<=20&&ball>0);
 const scoringSide=play.touchdown?side(competitors,raw?.scoringTeam?.id||((play.route||play.label==='Touchdown')?raw?.start?.team?.id:null)):'';

 return {competitors,state,ball,scoringSide,...play,playId:id(entry?.key||raw?.id||raw?.sequenceNumber||raw?.text),redZone,possession,direction,target,down,spot:s?.possessionText||(liveSpot===null?raw?.end?.possessionText:'')||'',status:status.type?.shortDetail||status.type?.detail||'Scheduled',last:entry?.text||raw?.text||'Waiting for the first play.',lastPosition:liveSpot===null&&end!==null};
}

const time=point=>[point?.period?.number?(point.period.number>4?'OT'+(point.period.number-4):'Q'+point.period.number):'',point?.clock?.displayValue].filter(Boolean).join(' ');
const driveTeam=d=>d?.team?.abbreviation||d?.team?.shortDisplayName||d?.team?.name||'';
function driveInfo(d){
 if(!d)return '';
 const lines=[finite(d.offensivePlays)?d.offensivePlays+' play'+(Number(d.offensivePlays)===1?'':'s'):'',finite(d.yards)?d.yards+' yd':'',d.timeElapsed?.displayValue];
 return d.description||lines.filter(Boolean).join(' · ');
}
export function driveProgress(d,model){
 if(!d||model.state!=='in'||!model.possession||id(d.team?.id)!==model.possession||d.result||d.displayResult)return null;
 const origin=fieldPosition({...d.start,possessionText:d.start?.text||d.start?.possessionText,team:d.team},model.competitors)
  ??fieldPosition(list(d.plays)[0]?.start,model.competitors);
 return {description:driveInfo(d),start:origin,end:model.ball};
}
export function driveRows(summary){
 const current=summary?.drives?.current,rows=new Map();
 for(const d of [...list(summary?.drives?.previous),current].filter(Boolean)){
  const key=id(d.id||d.uid||list(d.plays)[0]?.id||[driveTeam(d),time(d.start),d.start?.text].join('-'));
  rows.set(key,{key,team:d.team,current:d===current,stamp:time(d.start),label:d.displayResult||d.result||'',info:driveInfo(d),
   plays:list(d.plays).filter(Boolean).map(play=>({stamp:time(play),text:play.text||play.shortText||play.type?.text||''}))});
 }
 return [...rows.values()].reverse();
}
const node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n;};
const svgNode=(tag,attrs,text)=>{const n=document.createElementNS('http://www.w3.org/2000/svg',tag);for(const [k,v] of Object.entries(attrs||{}))n.setAttribute(k,String(v));if(text!=null)n.textContent=text;return n;};
function paintDrives(panel,summary,state,stale,gameId){
 const rows=driveRows(summary);
 const scores=list(summary?.scoringPlays).filter(Boolean).map(p=>({
  stamp:time(p),team:driveTeam(p),text:p.text||p.shortText||p.type?.text,
  score:finite(p.awayScore)&&finite(p.homeScore)?p.awayScore+' – '+p.homeScore:''
 }));
 const key=JSON.stringify([gameId,stale,state,scores,rows]);
 if(panel.driveKey===key)return;
 panel.driveKey=key;
 const open=new Set([...panel.querySelectorAll('details[open]')].map(el=>el.dataset.key));
 const first=panel.dataset.gameId!==gameId||!panel.querySelector('details[data-drive]');
 const focusedKey=!first&&panel.contains(document.activeElement)?document.activeElement.closest('details')?.dataset.key:null;
 panel.dataset.gameId=gameId;
 const heading=node('h3','Possessions');
 panel.replaceChildren(heading);
 if(stale)panel.append(node('p','Data delayed · showing saved drives','fieldStatus'));
 function addPlay(parent,stamp,text){
  const row=node('p',null,'drivePlay');
  row.append(node('b',stamp),node('span',text));
  parent.append(row);
 }
 if(scores.length){
  const details=node('details'),title=node('summary','Scoring history · '+scores.length);
  details.dataset.key='scores';details.open=!first&&open.has('scores');details.append(title);
  for(const p of scores.reverse())addPlay(details,p.stamp,[p.team,p.score,p.text].filter(Boolean).join(' · '));
  panel.append(details);
 }
 if(!rows.length)panel.append(node('p',state==='pre'?'Drives will appear after kickoff.':'Waiting for drive details from ESPN.','fieldStatus'));
 for(const row of rows){
  const details=node('details'),title=node('summary');
  const ongoing=row.current&&state==='in'&&!row.label;
  details.dataset.key=row.key;details.dataset.drive='true';
  details.open=first?ongoing:open.has(row.key);
  const team=node('strong',driveTeam(row));
  team.style.borderColor=teamColor(row.team,'var(--accent)');
  title.append(team,node('b',row.label||(ongoing?'Current drive':'Drive')),node('small',row.stamp));
  if(row.info)title.append(node('span',row.info));
  details.append(title);
  if(!row.plays.length)addPlay(details,'','Play details unavailable.');
  for(const p of row.plays)addPlay(details,p.stamp,p.text);
  panel.append(details);
 }
 if(focusedKey)[...panel.querySelectorAll('details')].find(el=>el.dataset.key===focusedKey)?.querySelector('summary').focus({preventScroll:true});
}

let fieldIndex=0;
export function drawField(model,{drive=null,animate=false}={}){
 const prefix='dialField'+(++fieldIndex)+'-';
 const svg=svgNode('svg',{class:'dialTurf'+(animate?' newPlay':''),viewBox:'0 0 120 54',role:'img',
  'aria-label':model.ball===null?'Field position unavailable':`Ball at ${model.spot||Math.round(model.ball)+' on schematic field'}. ${model.down}. ${model.label}`});
 const defs=svgNode('defs');svg.append(defs);
 function add(tag,attrs,text){const item=svgNode(tag,attrs,text);svg.append(item);return item;}
 function rect(x,y,width,height,fill,attrs){return add('rect',{x,y,width,height,fill,...attrs});}
 function path(d,stroke,width,attrs){return add('path',{d,fill:'none',stroke,'stroke-width':width,...attrs});}
 function label(x,y,text,size,attrs){
  return add('text',{x,y,'font-size':size,'font-weight':800,'font-family':'system-ui, sans-serif','text-anchor':'middle',fill:'white',...attrs},text);
 }
 const brush=name=>'url(#'+prefix+name+')';
 // Tile the five-yard lines and one-yard hashes once. Even a busy Sunday board
 // stays inexpensive to paint on a phone.
 const grass=svgNode('pattern',{id:prefix+'grass',width:10,height:54,patternUnits:'userSpaceOnUse'});
 grass.append(svgNode('rect',{width:10,height:54,fill:'#217353'}),svgNode('rect',{width:5,height:54,fill:'#276e49'}));
 let marks='';
 for(let i=0;i<10;i++)marks+='M'+i+' 1v1.2M'+i+' 23v1.3M'+i+' 29.7v1.3M'+i+' 51.8v1.2';
 grass.append(svgNode('path',{d:marks,stroke:'#ebfce9','stroke-width':.22,opacity:.85}),
  svgNode('path',{d:'M0 0v54M10 0v54M5 0v54',stroke:'#ddf2e1','stroke-width':.26,opacity:.62}));
 const shade=svgNode('linearGradient',{id:prefix+'shade',x1:0,y1:0,x2:0,y2:1});
 for(const [offset,opacity] of [[0,.48],[.43,0],[.53,0],[1,.48]])shade.append(svgNode('stop',{offset,'stop-color':'#06172b','stop-opacity':opacity}));
 const texture=svgNode('pattern',{id:prefix+'texture',width:1.65,height:1.7,patternUnits:'userSpaceOnUse'});
 texture.append(svgNode('path',{d:'M0 .2l.12 .4 M.8 .9l-.14 .35 M1.3 .2l-.06 .5',stroke:'#ffffcb','stroke-width':.18,opacity:.16}));
 defs.append(grass,shade,texture);
 rect(10,0,100,54,brush('grass'));
 if(model.redZone&&model.direction)rect(model.direction>0?90:10,0,20,54,'#ff593f',{opacity:.28});
 const home=model.competitors.find(c=>c.homeAway==='home')?.team;
 const logo=home?.logo||home?.logos?.[0]?.href;
 if(/^https:\/\/([a-z0-9-]+\.)*espncdn\.com\//i.test(logo||'')){
  const mark=add('image',{x:51,y:18,width:18,height:18,opacity:.43,href:logo});
  mark.addEventListener('error',()=>mark.remove(),{once:true});
 }
 rect(10,0,100,54,brush('texture'));
 for(const [role,x] of [['home',0],['away',110]]){
  const team=model.competitors.find(c=>c.homeAway===role)?.team;
  rect(x,0,10,54,teamColor(team,role==='home'?'#154475':'#8a252c'));
  rect(x,0,10,54,'#061425',{opacity:.34});
  const name=team?.name&&team.name.length<=12?team.name.toUpperCase():team?.abbreviation||role.toUpperCase();
  label(x+5,29,name,Math.min(5.5,52/name.length),{transform:`rotate(${x?-90:90} ${x+5} 27)`,'letter-spacing':.34});
 }
 rect(0,0,120,54,brush('shade'));
 rect(.25,.25,119.5,53.5,'none',{rx:1.2,stroke:'#cce1ce','stroke-width':.5});
 path('M10 0v54M110 0v54','#fafbdf',.56);
 for(let x=20;x<110;x+=10){
  const number=Math.min(x-10,110-x);
  label(x,9,number,3.8,{opacity:.9});
  label(x,48,number,3.8,{opacity:.9,transform:`rotate(180 ${x} 46.6)`});
  if(x!==60){
   const dx=x<60?-1:1;
   for(const y of [7.5,46.5])add('path',{d:`M${x+3*dx} ${y-0.75}l${1.3*dx} .75l${-1.3*dx} .75Z`,fill:'#edfff2'});
  }
 }
 if(drive&&drive.start!==null&&drive.end!==null&&drive.start!==drive.end){
  const a=drive.start+10,b=drive.end+10;
  path(`M${a} 39H${b}`,'#d0fd8a',.7,{'stroke-dasharray':'1.1 .48'});
  add('circle',{cx:a,cy:39,r:1.1,fill:'#d0fd8a'});
  path(`M${b-1.6*Math.sign(b-a)} 37.6L${b} 39l${-1.6*Math.sign(b-a)} 1.4`,'#d0fd8a',.75);
 }
 if(model.state==='in'){
  for(const [spot,color] of [[model.target,'#ffe23e'],[model.ball,'#52b9ff']]){
   if(spot===null)continue;
   rect(spot+9.35,.5,1.3,53,'#071727',{opacity:.38});
   rect(spot+9.65,.5,.7,53,color);
  }
 }
 const route=model.route||model.effect;
 if(route){
  const a=route.start+10,b=route.end+10;
  const hue=({pass:'#b5edff',run:'#ffe7a6',sack:'#ff9188',penalty:'#ffde45',punt:'#fff',return:'#ffb78c',kick:'#fff'})[route.kind];
  const arc=['pass','kick','punt'].includes(route.kind);
  const d=arc?`M${a} 27 Q${(a+b)/2} ${route.kind==='pass'?6:-5} ${b} 27`:`M${a} 27 L${b} 27`;
  add('circle',{cx:a,cy:27,r:1.2,fill:'#122433',stroke:hue,'stroke-width':.64});
  path(d,'#091a2b',1.85,{opacity:.53});
  path(d,hue,1.1,{class:'lastPlayRoute',pathLength:1,'stroke-linecap':'round'});
  if(animate)path(d,'white',2.4,{class:'travelDot',pathLength:1,'stroke-linecap':'round'});
  if(route.kind==='kick')path(`M${b-.8} 22v5h1.6v-5M${b} 27v3`,'#ffed53',.44);
 }
 if(model.touchdown||model.label==='Penalty'){
  const scoring=model.competitors.find(c=>c.homeAway===model.scoringSide)?.team;
  const color=model.touchdown?teamColor(scoring,'#d7ff8a'):'#ffe044';
  rect(.75,.75,118.5,52.5,'none',{class:'eventFlash',rx:1.25,stroke:color,'stroke-width':1});
  if(model.touchdown&&model.scoringSide){
   const x=model.scoringSide==='home'?110:0;
   rect(x,0,10,54,color,{class:'scoreFlash',opacity:.25});
   if(animate)for(let i=0;i<16;i++){
    const spark=rect(x+1+(i*7)%8,3+(i*11)%48,.74,1.35,i%2?'#fff':color,{class:'fieldSpark',opacity:0});
    spark.style.setProperty('--fall',((i*3)%9+3)+'px');
    spark.style.animationDelay=(i%4)*.12+'s';
   }
  }
 }else if(model.label==='Sack'&&model.effect&&animate){
  add('circle',{cx:model.effect.end+10,cy:27,r:5,stroke:'#ff8a79','stroke-width':1,opacity:0,fill:'none',class:'sackRipple'});
 }
 if(model.ball!==null){
  const x=model.ball+10;
  add('circle',{cx:x,cy:27,r:4.25,fill:'#061623',opacity:.77});
  const football=add('g',{transform:`translate(${x} 27) rotate(-34)`,class:'fieldBall'});
  football.append(svgNode('path',{d:'M-3.4 0Q0 -4.25 3.4 0Q0 4.25 -3.4 0',fill:'#b95128',stroke:'#fff','stroke-width':.46}),
   svgNode('path',{d:'M-2.03 -1.3v2.6M2.03 -1.3v2.6M-1.2 0h2.4M-.7 -.53v1.06M0 -.53v1.06M.7 -.53v1.06',stroke:'#fff','stroke-width':.33}));
  if(model.direction&&model.state==='in')path(`M${x+model.direction*5} 25l${model.direction*2} 2l${-model.direction*2} 2`,'#ebffc5',1.1);
 }else{
  rect(31,22,58,10,'#0b232a',{rx:5,opacity:.92});
  label(60,28.4,model.state==='pre'?'Kickoff upcoming':'Position unavailable',3.9);
 }
 return svg;
}

function control(text,action,cls){
 const button=node('button',text,cls);button.type='button';button.onclick=action;return button;
}
function createFieldCard(gameId,{expand,inspect,toggleSize,full=false}){
 const card=node('article',null,'fieldCard');
 card.dataset.gameId=gameId;
 const top=node('div',null,'fieldTop'),score=node('h3'),status=node('p',null,'fieldStatus'),headline=node('div');
 headline.append(score,status);top.append(headline);
 const size=control('',toggleSize,'fieldResize');
 if(!full)top.append(size);
 else top.append(control('Close',()=>card.closest('dialog').close()));
 const situation=node('p',null,'fieldSituation'),last=node('p',null,'fieldLast'),footer=node('small',null,'playStatFooter');
 const stage=full?node('div',null,'fieldStage'):control('',expand,'fieldStage');
 const legend=node('div',null,'fieldLegend');
 const caption=node('p',null,'fieldCaption');
 const guide=node('p','Illustrated from reported field positions. Curves show net movement, not player tracking.','fieldGuide');
 card.append(top,stage,situation,caption,legend,last,footer,guide);
 if(!full){
  card.tabIndex=0;
  card.onkeydown=e=>{if(e.target===card&&(e.key==='Enter'||e.key===' ')){e.preventDefault();inspect();}};
  if(inspect)headline.append(control('Game stats',inspect,'fieldInspect'));
 }
 let previousPlay,previousTurf;
 return {card,update({model:m,drive,delayed,info,compact,showStats}){
  const scoreText=['away','home'].map(role=>m.competitors.find(c=>c.homeAway===role)).filter(Boolean)
   .map(c=>`${c.team?.abbreviation||'Team'} ${m.state==='pre'?'—':c.score??'—'}`).join('   ·   ');
  card.classList.toggle('fieldCompact',compact&&!full);
  card.classList.toggle('fieldExpanded',!compact||full);
  size.textContent=compact?'Expand':'Compact';
  size.setAttribute('aria-expanded',String(!compact));
  if(!full){
   headline.querySelector('.fieldInspect').hidden=!showStats;
   card.setAttribute('aria-label',scoreText+'. Press Enter for game stats');
   stage.setAttribute('aria-label','Open full screen field for '+scoreText);
  }
  score.textContent=full||showStats?scoreText||'Field':'Field position';
  status.hidden=!delayed&&!showStats&&!full;
  status.textContent=delayed?'Data delayed · last known position':scoreText?m.status:'Waiting for game data';
  const possessing=m.competitors.find(c=>id(c.team?.id||c.id)===m.possession)?.team?.abbreviation;
  const location=m.spot&&!m.down.includes(m.spot)?m.spot:'';
  situation.textContent=[possessing&&m.state==='in'?possessing+(m.direction>0?' →':' ←'):'',m.down,location,m.redZone?'Red zone':'',m.lastPosition?'Last reported spot':''].filter(Boolean).join(' · ');
  situation.hidden=!situation.textContent;
  caption.textContent=[m.label,drive?.description?'Drive · '+drive.description:''].filter(Boolean).join('   /   ');
  caption.hidden=!caption.textContent;
  last.textContent=m.last;footer.textContent=info;footer.hidden=!info;
  const key=JSON.stringify([m.playId,m.scoringSide,m.route,m.effect,m.touchdown,m.label,m.ball,m.direction,m.redZone,m.target,m.state,m.down,m.spot,drive,
   m.competitors.map(({team})=>[team?.name,team?.abbreviation,team?.color,team?.logo])]);
  if(key===previousTurf)return;
  const animate=!!previousPlay&&previousPlay!==m.playId&&!delayed&&m.state==='in';
  previousTurf=key;previousPlay=m.playId;
  stage.replaceChildren(drawField(m,{animate,drive}));
  legend.replaceChildren();
  if(m.state==='in'&&m.ball!==null)legend.append(node('span','Scrimmage','blueMark'));
  if(m.state==='in'&&m.target!==null)legend.append(node('span','First down','goldMark'));
  if(drive&&drive.start!==null&&drive.end!==null&&drive.start!==drive.end)legend.append(node('span','Drive','greenMark'));
  if(m.route)legend.append(node('span',m.route.kind==='pass'?'Pass':'Run',m.route.kind==='pass'?'passMark':'runMark'));
  legend.hidden=!legend.childNodes.length;
 }};
}

export function installFieldView(){
 const byId=value=>document.getElementById(value),grid=byId('fieldGrid');
 if(!grid)return null;
 const panels={visual:byId('visualPanel'),play:byId('playPanel'),stats:byId('statsPanel'),drives:byId('drivePanel')};
 const buttons=[...document.querySelectorAll('button[data-view]')],views=buttons.map(b=>b.dataset.view);
 const cards=new Map(),fullScreen=node('dialog',null,'fieldDialog');
 fullScreen.setAttribute('aria-label','Full screen field');document.body.append(fullScreen);
 let latest=[],ids=[],getEntry=()=>null,options={},view='center',focusedGame='',fullCard=null,compact=true;
 try{
  const saved=localStorage.getItem(storagePrefix+':view');
  if(views.includes(saved))view=saved;
  compact=localStorage.getItem(storagePrefix+':fieldSize')!=='expanded';
 }catch{}
 const storage=(key,value)=>{try{localStorage.setItem(storagePrefix+':'+key,value);}catch{}};
 function expand(gameId){
  fullCard=createFieldCard(gameId,{full:true});
  fullScreen.replaceChildren(fullCard.card);
  paint();
  fullScreen.showModal();
 }
 fullScreen.onclose=()=>{fullCard=null;fullScreen.replaceChildren();};
 function toggleSize(){compact=!compact;storage('fieldSize',compact?'compact':'expanded');paint();}
 function inspect(gameId){
  const event=latest.find(e=>id(e.id)===gameId);
  switchView(panels.stats?'stats':'play');
  window.dispatchEvent(new CustomEvent('nfl-radio:inspect',{detail:{gameId,event}}));
  byId('gamePlayerStats')?.querySelector('summary')?.focus({preventScroll:true});
 }
 function paint(){
  if(view==='drives'&&panels.drives){
   const event=latest.find(e=>id(e.id)===focusedGame);
   paintDrives(panels.drives,options.getSummary?.(focusedGame),fieldModel(event).state,options.stale||options.isStale?.(focusedGame),focusedGame);
  }
  if(view!=='center'&&view!=='visual')return;
  const visible=view==='center'?(focusedGame?[focusedGame]:[]):ids.filter(gameId=>latest.some(event=>id(event.id)===gameId));
  if(fullCard&&!visible.includes(fullCard.card.dataset.gameId))fullScreen.close();
  for(const [key,value] of cards)if(!visible.includes(key)){value.card.remove();cards.delete(key);}
  if(!visible.length){
   if(!grid.querySelector('.emptyState'))grid.replaceChildren(node('p','Choose a game to see the field.','emptyState'));
   return;
  }
  grid.querySelector('.emptyState')?.remove();
  for(const [index,gameId] of visible.entries()){
   const event=latest.find(e=>id(e.id)===gameId),model=fieldModel(event,getEntry(gameId));
   const delayed=options.stale||options.isStale?.(gameId);
   const drive=driveProgress(options.getSummary?.(gameId)?.drives?.current,model);
   if(!cards.has(gameId))cards.set(gameId,createFieldCard(gameId,{expand:()=>expand(gameId),inspect:()=>inspect(gameId),toggleSize}));
   const field=cards.get(gameId);
   if(grid.children[index]!==field.card)grid.insertBefore(field.card,grid.children[index]||null);
   const data={model,drive,delayed,info:options.getFooter?.(gameId)||'',compact,showStats:view==='visual'};
   field.update(data);
   if(fullCard?.card.dataset.gameId===gameId)fullCard.update(data);
  }
 }
 function switchView(value){
  if(!views.includes(value))return;
  view=value;
  if(fullScreen.open)fullScreen.close();
  byId('gameCenter').dataset.view=view;
  for(const [name,panel] of Object.entries(panels))if(panel)panel.hidden=view!==name&&!(view==='center'&&(name==='visual'||name==='play'));
  byId('activeGame').hidden=view==='visual';
  for(const button of buttons){
   button.setAttribute('aria-selected',String(button.dataset.view===view));button.tabIndex=button.dataset.view===view?0:-1;
  }
  storage('view',view);paint();
  window.dispatchEvent(new CustomEvent('nfl-radio:field-changed',{detail:{view}}));
 }
 for(const [index,button] of buttons.entries()){
  button.onclick=()=>switchView(button.dataset.view);
  button.onkeydown=e=>{
   if(!['ArrowLeft','ArrowRight','Home','End'].includes(e.key))return;
   e.preventDefault();
   const target=e.key==='Home'?buttons[0]:e.key==='End'?buttons.at(-1):buttons[(index+(e.key==='ArrowRight'?1:buttons.length-1))%buttons.length];
   target.focus();switchView(target.dataset.view);
  };
 }
 window.addEventListener('nfl-radio:field-view',e=>switchView(e.detail?.view));
 window.addEventListener('nfl-radio:profile',()=>{
  try{
   compact=localStorage.getItem(storagePrefix+':fieldSize')!=='expanded';
   switchView(localStorage.getItem(storagePrefix+':view')||'center');
  }catch{}
 });
 switchView(view);
 return {render(events,selected,getLatest,params={}){
  latest=events;ids=selected;focusedGame=id(params.focusedGame||selected[0]);getEntry=getLatest;options=params;paint();
 }};
}
