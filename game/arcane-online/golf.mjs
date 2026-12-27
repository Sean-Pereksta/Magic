// Both frames use the pinned Build 102. Keep the original artwork URLs and
// require each insertion point to be unique. Never interpolate player data.
function adaptRelease(html, url, customize) {
  function insert(marker, replacement) {
    if (html.split(marker).length !== 2) throw Error('Unsupported Arcane Open build: '+marker);
    html=html.replace(marker,()=>replacement);
  }
  insert('<meta charset="utf-8">','<meta charset="utf-8"><base href="'+url+'">');
  customize(insert);
  return html;
}

// Use the game's own title buttons and hit testing. Solo keeps its real save
// storage and never initializes Firebase until the player opens the list.
export function titlePage(html, url) {
  return adaptRelease(html, url, insert=>{
    const keys='function titleKey(k){';
    insert(keys, "function browseServers(){parent.location.assign('/game/arcane-open.html?online=1')}\n"+
      keys+"\n if(screen==='title'&&k==='s')return browseServers()");
    const rows="if(saved)items.unshift(['New run',newRun])";
    insert(rows, rows+"\n items.unshift(['Online servers',browseServers])");
    // A save adds New run below Continue. Keep all five secondary rows
    // clear of the bottom toolbar even at the minimum canvas height.
    insert('m,top+84+i*61,314,50,false', 'm,top+(saved?78+i*52:84+i*61),314,saved?44:50,false');
  });
}

export function onlinePage(html, url) {
  return adaptRelease(html, url, customizeDuel);
}

function customizeDuel(insert) {
  // Online practice never reads or updates the player's campaign, options or collection.
  insert('const spriteBook=', 'const localStorage = {getItem(){return null},setItem(){},removeItem(){}};\nconst spriteBook=');
  insert("btn(260,16,141,41,'Practice holes',()=>openMenu('atlas'),false,16,'Choose a different hole   •   P')",
    "btn(260,16,141,41,'Online duel',()=>parent.arcaneDuel.details(),false,16,'Match rules')");
  // Keep the native stand hit boxes, route planner and keyboard / pad shortcuts.
  insert("S.challenge?'Play rival':'Next hole',departMarket", "parent.arcaneDuel.isReady()?'Ready ✓':'Walk to Ready',departMarket");
  insert("'Cross the bridge')", "'Ready up at the bridge')");
  insert('E   •   Cross the bridge','E   •   Ready up');
  insert('Y to leave','Y to ready up');
  insert('Y leaves for the next hole.', 'Y walks to Ready.');
  // The scorecard columns follow play order, even on a rotating start.
  for(const marker of ['first+S.hole*unit,rowY,','first+S.hole*unit,rowY+h,',
                       'fresh=settled&&S.hole===j','first+unit*(S.hole+.5)']){
    insert(marker,marker.replace('S.hole','parent.arcaneDuel.hole'));
  }
  insert('Fewest strokes wins the next hole.', 'Beat your online opponent on the next hole.');
  insert("'Go to the tee',()=>{leaveStall();departMarket()}", "'Walk to Ready',()=>{leaveStall();departMarket()}");
  insert('const assets=new Array(505)', ';('+attach.toString()+')(parent.arcaneDuel);\nconst assets=new Array(505)');
}

// This function is executed inside Jay's game script, where the engine symbols live.
function attach(link) {
  const bootGame=launch, prepare=startHole, strike=launchShot, record=commitStroke;
  const holeEnd=endHole, draw=drawSaveNotice, menu=openMenu, pad=pollPad;
  let replay=null, opponent=null, ready=false, sent=false, solved=null;
  let glade=false;
  const allowed=()=>ready&&!replay&&(glade?link.canShop():link.canPlay()&&!sent);
  const sample=(n,len)=>clamp(round(n),0,36**len-1).toString(36).padStart(len,'0');
  const xy=p=>sample(p.x*10+10000,3)+sample(p.y*10+10000,3);
  const decode=s=>({x:(parseInt(s.slice(0,3),36)-10000)/10,y:(parseInt(s.slice(3,6),36)-10000)/10,
    height:parseInt(s.slice(6,8)||'0',36)/10});
  const decodeTrail=s=>s.match(/.{8}/g).map(decode);
  const details=s=>[clubs[s.club]+'  ·  '+s.power+'%',s.cards?s.cards.split(',').map(id=>spells[+id]?.[0]).filter(Boolean).join('  ·  '):'No spells',
    s.balls>1?'Ball '+s.ball+' of '+s.balls:'',s.lie+(s.penalty?'  +'+s.penalty:'')+(s.putts?'  ·  '+s.putts+' putt'+(s.putts===1?'':'s'):'')].filter(Boolean);
  function tee(){
    ready=sent=glade=false;
    bazaar=passage=trade=counterView=null;
    resetTree();resetWish();moveKeys.clear();buttons=[];
    solved=replay=opponent=null;
    if(link.saved)resumeTravel(link.saved);
    else travelTo(link.course,()=>newGame(0,0,true,link.course,[link.hero,1]),'',link.course-firstHole(courseId(link.course)),false);
  }
  // Reuse the player's own illustrated spell prints in the spectator panel.
  const prints=new Map();
  function print(id){
    if(!prints.has(id)){
      const [name,focus,line,extra]=spells[id];
      const face=cardFace({id},focus);
      const image=make(210,294,()=>{c.imageSmoothingEnabled=true;c.drawImage(face,0,0,210,294)});
      prints.set(id,{name,focus,effect:[line,extra].filter(Boolean).join(' · '),src:image.toDataURL('image/webp',.88)});
    }
    return prints.get(id);
  }
  launch=()=>{
    bootGame();
    link.artProgress=()=>sharedSheets?.filter(i=>assets[i]).length/sharedSheets?.length||0;
    deckStyle=0;
    // Seed before setupLie, which deals the first hand and computes wind.
    startHole=()=>{
      S.seed=link.seed;
      // setupLie resets the per-hole fields, deals from the upgraded deck
      // and keeps the native equipment, ball wear, wagers and shop history.
      if(link.carry){
        const prior=link.carry.S;
        const golfer=S.players[0]=clone(prior.players[0]);
        if(golfer.sale?.wood?.paid&&!golfer.sale.wood.done)golfer.gold+=golfer.sale.wood.price;
        golfer.campBet=prior.challenge?.rival;
        golfer.visit=null;
      }
      prepare();
    };
    // Separate shuffles from physics randomness. Card play alone changes each discard pile.
    shuffle=cards=>{
      S.shuffleCount=(S.shuffleCount||0)+1;
      const roll=rng(link.seed^Math.imul(S.shuffleCount,0x9e3779b1));
      for(let i=cards.length-1;i>0;i--){const j=floor(roll()*(i+1));[cards[i],cards[j]]=[cards[j],cards[i]]}
      return cards;
    };
    // Practice has no campaign events or computer-controlled golfer.
    seedCurses=cards=>cards;
    queueHighlight=()=>{};
    tee();
    showTitle=leavePractice=()=>link.leave();
    tryHole=visitTrials=()=>link.details();
  };
  // The ninth physical tee may be followed by the first in a rotated nine.
  nextTee=()=>({nine:courseId(link.next),hole:link.next-firstHole(courseId(link.next))});
  finalStop=()=>link.hole===8;
  const originalOrder=roundOrder;
  roundOrder=nine=>nine===undefined&&S?.practice?
    Array.from({length:9},(_,i)=>18+(link.first-18+i)%9):originalOrder(nine);
  campGuest=()=>glade?S.campOrder?.[link.hole]:null;
  function enterGlade(rivalScore){
    if(glade)return;
    glade=true;
    screen='reward';buttons=[];returnStack=[];overview=false;journey=flight=null;
    parts=[];undo=[];tipUntil=0;
    if(!P.sale){
      // Use a separate stream for the shops so shot choices cannot reroll stock.
      S.seed=(link.seed^0xa43d9921)>>>0;
      const roll=rng(S.seed);
      S.campOrder=[];
      S.campOrder[link.hole]=roll()<1/3?campRivals[floor(roll()*campRivals.length)]:null;
      const guest=P.campBet;
      if(guest){
        if(P.strokes<rivalScore){
          P.victories[guest]=(P.victories[guest]||0)+1;
          if(!P.relics.includes(guest))P.relics.push(guest);
        }else if(P.strokes===rivalScore)P.gold+=25;
        P.bountyResult=[P.bountyResult,P.strokes<rivalScore?relicName(guest)+' won':
          P.strokes===rivalScore?'Camp tie +25 gold':'Camp challenge lost'].filter(Boolean).join(' · ');
        delete P.campBet;
      }
      P.offer=scoreOffer();
      openStock();
    }else{
      stockForStop();
      arriveMarket();
      if(treePending())visit(5);
    }
    checkpoint();
  }
  // The marshal offers the normal three-card draft on demand. Because
  // stock is already open, advanceFromCard returns to the same clearing.
  const desk=marshal,info=standDetail;
  standDetail=id=>id===0&&!P.offer?.done?'Choose a free card':info(id);
  marshal=()=>{
    if(P.offer.done)return desk();
    screen='tally';scoreTime=clock;buttons=[];returnStack=[];
  };
  checkpoint=()=>{
    if(glade&&link.canShop())link.saveGlade(JSON.stringify({S,screen:'',courseTime}));
  };
  // All exits (including the controller's Y shortcut) follow the painted
  // path. Only reaching the bridge can commit a player's Ready flag.
  const walk=marketMotion,paint=marketWalk;
  const coach=coachCue;
  coachCue=()=>{if(!glade)coach()};
  atExit=()=>bazaar.y>=866&&abs(bazaar.x-743)<85;
  departMarket=()=>{
    if(!glade||!link.canShop()||P.marketTab>=0)return;
    if(!atExit())return walkToMarket(743,887);
    stopWalk();moveKeys.clear();checkpoint();link.markReady();
  };
  marketMotion=dt=>{
    if(!link.canShop())return;
    const before=atExit();
    walk(dt);
    if(!before&&atExit())departMarket();
  };
  marketWalk=()=>{
    paint();
    const v=gladeView(),x=v.x+743*v.r,y=v.y+890*v.r;
    const done=link.isReady();
    c.save();
    const shine=reduceIdle.matches||done?0:sin(clock*4);
    oval(x,y,78*v.r,20*v.r,'#092c25aa');
    ring(x,y,(71+shine*4)*v.r,(16+shine)*v.r,done?'#8affca':'#ffe9a0','#45ffc445',3);
    const top=y-59,label=x+(bazaar.y>810&&abs(bazaar.x-743)<110?-166:0);
    gladePanel(label-73,top,146,40,true);
    brassType(done?'Ready ✓':'READY',label,top+20,20,120,done?'#a5ffca':'#ffefa9');
    c.restore();
    zone(x-80,top,160,85,departMarket,'Walk here to ready up');
    if(label!==x)zone(label-73,top,146,40,departMarket,'Ready up');
  };
  openMenu=k=>{
    if(k==='menu')return link.leave();
    if(['atlas','trials','hall','new','golfer','circuit','tutorial'].includes(k))return link.details();
    return menu(k);
  };
  pollPad=dt=>{if(allowed())pad(dt)};
  for(const kind of ['keydown','pointerdown','wheel'])window.addEventListener(kind,e=>{
    if(!allowed()){e.preventDefault();e.stopImmediatePropagation()}
  },{capture:true,passive:false});
  launchShot=()=>{
    if(glade||!allowed())return;
    strike();
    // Capture before finishFlight discards the arcs. Only commitStroke knows
    // the player's final Scramble choice, after terrain and drop decisions.
    if(flight?.opts){
      solved={flight,from:{...P.ball},aim:{...P.aim},cards:[...(P.fx.faces||[])]};
      link.stroke();
    }
  };
  let latest=null;
  commitStroke=o=>{
    if(!solved||sent)return;
    const {flight:f,from,aim,cards}=solved;
    const which=shotRecord?.which??0;
    const take=shotRecord?.takes[which];
    if(!take)return link.error('The shot recording is missing. Reopen the match.');
    let trail='';
    for(let i=0;i<=32;i++){
      const p=i?boardPos(take.o,take.duration*i/32,f.st):from;
      trail+=xy(p)+sample((p.height||0)*10,2);
    }
    latest={club:f.st.club,power:round(f.st.effort*100),cards:cards.join(','),trail,
      ball:which+1,balls:f.opts.length,aim:xy(aim),end:xy(o.q),left:round(dist(o.q,pin)),
      penalty:o.penalty||0,putts:o.putts||0,lie:o.holed?'Holed':o.putts?'Green':
        o.label==='Beyond'?'Out of bounds':o.label==='Water'?'Water':String(lie(o.q)).slice(0,22)};
    record(o);
    if(!sent&&!flight?.putting)send(false);
  };
  endHole=(holed,from)=>{
    holeEnd(holed,from);
    window.arcaneBoot?.request([...gladeSheets,443+heroId()],false);
    // Suppress the solo "play again" menu. Both players see the shared scorecard.
    screen='';buttons=[];overview=false;
    if(holed){latest.end=xy(pin);latest.left=0}
    else latest.lie='Stroke limit';
    send(true);
  };
  function send(done){
    sent=true;
    const shot={...latest,total:P.strokes,done};
    solved=null;
    link.submit(shot,JSON.stringify({S,screen:'',courseTime}));
  }
  function dot(x,y,r,fill,edge){
    c.beginPath();c.arc(x,y,r,0,PI*2);c.fillStyle=fill;c.fill();
    if(edge){c.strokeStyle=edge;c.lineWidth=2;c.stroke()}
  }
  function replayFrame(){
    const {points,shot,start,name}=replay;
    const duration=reduceIdle.matches ? .01 : 2.75;
    const age=(performance.now()-start)/1000;
    const f=clamp((age-.45)/duration,0,1);
    const b=map.bounds,w=620,h=H-112,x=W/2-548,y=56;
    const l=min((w-92)/(b.right-b.left),(h-100)/(b.bottom-b.top));
    const cx=(b.left+b.right)/2,cy=(b.top+b.bottom)/2;
    const pos=p=>({x:x+w/2+(p.x-cx)*l,y:y+h/2+(p.y-cy)*l});
    c.save();
    rect(0,0,W,H,'#071b22e8');
    if(!replay.bg||replay.bg.height!==h){
      replay.bg=make(w,h,()=>{drawSmallMap(0,0,w,h,l,cx,cy,[]);c.restore()});
    }
    c.drawImage(replay.bg,x,y);
    const target=pos(pin);
    c.save();c.translate(target.x,target.y);flag(0,0,shotWind());c.restore();
    const aimAt=pos(decode(shot.aim)),src=pos(points[0]);
    c.lineWidth=2;c.setLineDash([7,7]);c.strokeStyle='#feffcadb';
    c.beginPath();c.moveTo(src.x,src.y);c.lineTo(aimAt.x,aimAt.y);c.stroke();c.setLineDash([]);
    dot(aimAt.x,aimAt.y,10,'#00000035','#fff1a8');
    const at=f*32,n=min(31,floor(at)),blend=at-n,a=points[n],b2=points[n+1];
    const p={x:a.x+(b2.x-a.x)*blend,y:a.y+(b2.y-a.y)*blend,height:a.height+(b2.height-a.height)*blend};
    const ground=pos(p),elev=q=>pos(q).y-min(60,q.height*.88);
    c.beginPath();c.moveTo(src.x,src.y);
    for(let i=1;i<=n;i++)c.lineTo(pos(points[i]).x,elev(points[i]));
    c.lineTo(ground.x,elev(p));c.lineCap='round';c.lineJoin='round';
    c.lineWidth=8;c.strokeStyle='#06141baa';c.stroke();c.lineWidth=4;c.strokeStyle='#ffdf7c';c.stroke();
    dot(ground.x,ground.y+4,7,'#12142988');
    dot(ground.x,elev(p),10+min(p.height/10,5),'#fffdeb','#62432a');
    if(f===1){
      const rest=pos(decode(shot.end));
      dot(rest.x,rest.y,17,'#0834436b','#8bfff6');dot(rest.x,rest.y,7,'#fffdee');
    }
    const tx=x+w+49,base=H/2-215;
    function caption(s,dy,size,color='#fff1c9'){
      c.font='bold '+size+'px Georgia';c.fillStyle=color;c.textAlign='left';c.fillText(s,tx,base+dy,445)
    }
    caption('OPPONENT SHOT',0,19,'#84ebd6');caption(name,55,40);
    caption(map.name+'  ·  Par '+par,96,22);
    caption(clubs[shot.club]+'   '+shot.power+'%',166,34,'#ffda82');
    caption(shot.balls>1?'Ball '+shot.ball+' of '+shot.balls:'Single ball',200,21);
    const ids=shot.cards?shot.cards.split(',').map(Number):[];
    if(!ids.length)caption('No spells',249,21);
    ids.slice(-6).forEach((id,i)=>{
      c.drawImage(cardFace({id},spells[id][1]),tx+i*min(84,363/max(1,ids.length-1)),base+213,73,102);
    });
    if(ids.length)caption(ids.map(id=>spells[id][0]).join(' · '),337,19);
    caption(f===1?details(shot).at(-1):'In flight',370,28,'#84ebd6');
    caption(f===1?(shot.done?shot.total+' strokes':shot.left+' yd to pin'):round(dist(points[0],p))+' yd',410,24);
    c.restore();
    if(age>duration+1.95){replay=null;link.replayEnded()}
  }
  drawSaveNotice=()=>{
    draw();
    if(!S?.practice||travel||titleOpen)return;
    if(!ready){
      if(S.mode!==0||S.players.length!==1||S.trial||heroId()!==link.hero||layoutIndex()!==link.course||
        S.deckStyle!==0||!P.deck.every(a=>playablePrint(a.id)))return link.error('Unexpected online round. Please reopen the lobby.');
      ready=true;
      link.ready({
        tee,print,enterGlade,playable:id=>Number.isInteger(id)&&playablePrint(id),
        snapshot(){
          return [P.club,round(P.effort*100),(P.fx.faces||[]).join(','),flight?'swing':screen==='pick'?'pick':'aim'].join('/');
        },
        resume(){sent=false},
        describe:(s,inFlight)=>details(s).slice(0,inFlight?-1:undefined).join(' · '),
        watch(shot,name){replay={shot,name,start:performance.now(),points:decodeTrail(shot.trail)}},
        mark(shot){opponent=shot?decode(shot.end):null}
      });
    }
    if(glade)return;
    if(replay)return replayFrame();
    if(opponent&&!flight&&!journey&&!screen&&!overview){
      const v=screenPos(opponent);
      if(v.x>20&&v.x<W-20&&v.y>75&&v.y<H-150){
        c.save();dot(v.x,v.y,13,'#08344388','#8bfff6');dot(v.x,v.y,5,'#9ffff7');
        c.restore();
      }
    }
  };
}
