import {button,el} from './dial-ui.mjs';

const labels={history:'Earlier',queued:'Queued',played:'Played',skipped:'Skipped',quiet:'Silent',starting:'Starting',speaking:'Speaking'};
function quarter(period){
  if(!period)return '';
  return period<=4?'Q'+period:period===5?'OT':(period-4)+'OT';
}

export function installListenLog({onReplay,onStop}){
  const panel=document.getElementById('listenLog');
  const heading=el('div',null,'listenHead'),count=el('span',null,'listenCount');
  const list=el('ol',null,'listenList'),empty=el('p',null,'emptyState');
  list.setAttribute('aria-label','Plays, newest first');
  list.tabIndex=0;
  const latest=button('Latest',()=>{list.scrollTop=0;list.focus({preventScroll:true});},'listenLatest','up');
  latest.setAttribute('aria-label','Jump to the latest play');
  const showLatest=()=>{latest.hidden=list.scrollTop<12;};
  list.addEventListener('scroll',showLatest,{passive:true});
  heading.append(el('h2','Play log'),count,latest);
  panel.replaceChildren(heading,empty,list);
  const items=new Map();
  let activeKey='',speaking=false;

  function updateStatus(view){
    const {row,item,replay,status}=view,active=activeKey===row.key;
    const value=active?(speaking?'speaking':'starting'):row.status;
    if(item.dataset.status!==value){
      item.dataset.status=value;
      status.textContent=labels[value]||'';
      if(active)item.setAttribute('aria-current','true');
      else item.removeAttribute('aria-current');
      replay.setAttribute('aria-pressed',String(active));
      replay.title=active?'Stop this call':'Replay this call';
    }
    const name=(active?'Stop':'Replay')+' '+view.description;
    if(replay.getAttribute('aria-label')!==name)replay.setAttribute('aria-label',name);
  }

  function setState(state){
    const previous=activeKey,key=state.current?.key||'';
    activeKey=key.startsWith('listen-replay:')?key.slice('listen-replay:'.length):key;
    speaking=state.speaking;
    if(items.has(previous)&&previous!==activeKey)updateStatus(items.get(previous));
    if(items.has(activeKey))updateStatus(items.get(activeKey));
  }

  function makeView(row){
    const item=el('li',null,'listenEntry'),meta=el('div',null,'listenMeta');
    const teams=el('b'),clock=el('span'),status=el('span',null,'listenState');
    const call=el('p',null,'listenCall');
    const view={row,item,teams,clock,status,call};
    view.replay=button(null,()=>activeKey===row.key?onStop(view.row):onReplay(view.row),'listenReplay','play');
    item.dataset.key=row.key;
    item.dataset.gameId=row.gameId;
    meta.append(teams,clock,status);
    item.append(meta,call,view.replay);
    return view;
  }

  function render({rows,gameCount,stale}){
    count.textContent=stale?'Updates delayed':gameCount?gameCount+(gameCount===1?' game':' games'):'';
    empty.hidden=!!rows.length;
    if(!rows.length)empty.textContent=stale?'Reconnecting to the play feed…':gameCount?
      'Waiting for plays that match your announcer settings.':'Follow a game in Games to see its plays here.';
    list.hidden=!rows.length;

    // Keep the current reading position on new arrivals and score corrections.
    // Reuse keyed elements so a listener can finish tapping or using the keyboard.
    const keys=new Set(rows.map(row=>row.key));
    const scroll=list.scrollTop,top=list.getBoundingClientRect().top;
    const anchor=scroll>8&&list.clientHeight?Array.from(list.children).find(
      item=>keys.has(item.dataset.key)&&item.getBoundingClientRect().bottom>top):null;
    const offset=anchor?.getBoundingClientRect().top;
    for(const [key,view] of items)if(!keys.has(key)){
      view.item.remove();
      items.delete(key);
    }
    let cursor=list.firstElementChild;
    for(const row of rows){
      let view=items.get(row.key);
      if(!view){view=makeView(row);items.set(row.key,view);}
      view.row=row;
      const {item,teams,clock,call}=view;
      const time=[quarter(row.period),row.clock].filter(Boolean).join(' · ');
      view.description=[row.label||'play',row.matchup,time].filter(Boolean).join(' · ');
      if(teams.textContent!==row.matchup)teams.textContent=row.matchup;
      if(clock.textContent!==time)clock.textContent=time;
      if(call.textContent!==row.text)call.textContent=row.text;
      item.classList.toggle('important',!!row.important);
      updateStatus(view);
      if(item!==cursor)list.insertBefore(item,cursor);
      cursor=item.nextElementSibling;
    }
    if(anchor)list.scrollTop+=anchor.getBoundingClientRect().top-offset;
    else if(scroll<=8)list.scrollTop=0;
    showLatest();
  }

  return {render,setState};
}
