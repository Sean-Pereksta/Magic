const TRANSIENT_CLASSES = new Set(['moving','flash','queued']);
const STRUCTURES = ['compact-battle','compact-shell','arena-panel','compact-scorebar','arena','board'];
const KEYED_SELECTOR=['[id]','[data-unit-token]','[data-cell]','.command-dock','[data-mode]','[data-command]',...STRUCTURES.map(name=>`.${name}`)].join(',');
const ELEMENT = 1;
// Cache source markup, rather than live markup: effects and countdown fills may
// change between renders without requiring a walk through unchanged artwork.
const LAST_MARKUP = new WeakMap();
const children = node => Array.from(node.childNodes || []);
const attribute = (node,name) => node.getAttribute?.(name);
const classes = node => new Set((attribute(node,'class') || '').split(/\s+/).filter(Boolean));
const transientChild = node => node.nodeType===ELEMENT && [...classes(node)].some(name=>name==='effect'||name==='burst'||name==='rift-fx');

function key(node) {
  if(node.nodeType!==ELEMENT)return null;
  const id=attribute(node,'id');if(id)return `id:${id}`;
  const token=attribute(node,'data-unit-token');if(token)return `unit:${token}`;
  const cell=attribute(node,'data-cell');if(cell!==null)return `cell:${cell}`;
  const names=classes(node),side=attribute(node,'data-side') || '';
  if(names.has('command-dock'))return `dock:${side}`;
  const mode=attribute(node,'data-mode');if(mode!==null)return `mode:${side}:${mode}:${attribute(node,'data-skill-index') || ''}`;
  const command=attribute(node,'data-command');if(command!==null)return `command:${side}:${command}`;
  const structure=STRUCTURES.find(name=>names.has(name));
  return structure?`structure:${structure}`:null;
}

function sameKind(a,b) {
  return a?.nodeType===b?.nodeType && (a.nodeType!==ELEMENT || (a.nodeName===b.nodeName && a.namespaceURI===b.namespaceURI));
}

function liveDialog(node) {
  return node.nodeType===ELEMENT && node.nodeName.toUpperCase()==='DIALOG' && (node.open || node.hasAttribute('open'));
}

function syncAttributes(actual,fresh,keepDialogOpen) {
  const keepClasses=[...classes(actual)].filter(name=>TRANSIENT_CLASSES.has(name));
  const wanted=new Map(Array.from(fresh.attributes || [],item=>[item.name,item.value]));
  if(keepClasses.length){const names=new Set((wanted.get('class') || '').split(/\s+/).filter(Boolean));keepClasses.forEach(name=>names.add(name));wanted.set('class',[...names].join(' '));}
  if(actual.hasAttribute('data-node-id'))wanted.set('data-node-id',actual.getAttribute('data-node-id'));
  if(keepDialogOpen)wanted.set('open',actual.getAttribute('open') || '');
  for(const item of Array.from(actual.attributes || []))if(!wanted.has(item.name))actual.removeAttribute(item.name);
  for(const [name,value] of wanted)if(actual.getAttribute(name)!==value)actual.setAttribute(name,value);
}

/**
 * Morph only the battle container. Stable cells, controls, and unit tokens retain
 * identity; tokens can move globally between cells without first being detached.
 * The browser's native parser owns HTML parsing. No animations are started here.
 */
export function patchBattleMarkup(container,html) {
  const started=globalThis.performance?.now?.() ?? Date.now();
  const document=container.ownerDocument;
  const template=document.createElement('template');template.innerHTML=html;
  const oldNodes=[],oldKeyed=new Map(),claimed=new Set(),desiredByParent=new Map(),cleanup=[],keys=new WeakMap(),invalidated=new Set();
  const nodeKey=node=>{if(!keys.has(node))keys.set(node,key(node));return keys.get(node);};
  const nativeIndex=typeof container.querySelectorAll==='function';
  const collect=(node,protectedSubtree=false)=>{for(const child of node.childNodes || []){oldNodes.push(child);if(!nativeIndex){const value=nodeKey(child);if(!protectedSubtree&&value&&!oldKeyed.has(value))oldKeyed.set(value,child);}collect(child,protectedSubtree||liveDialog(child));}};
  collect(container);
  // The native selector engine can find ~100 meaningful keys without asking
  // JavaScript to inspect attributes on every terrain path and sprite detail.
  if(nativeIndex)for(const node of container.querySelectorAll(KEYED_SELECTOR)){
    const dialog=node.closest?.('dialog[open]');if(dialog&&dialog!==node)continue;
    const value=nodeKey(node);if(value&&!oldKeyed.has(value))oldKeyed.set(value,node);
  }
  const oldSet=new Set(oldNodes),active=document.activeElement;
  const preserveFocus=active&&container.contains(active);
  const stats={created:0,reused:0,removed:0,ms:0};

  function place(parent,node,reference) {
    if(node===reference)return;
    // A token claimed by an earlier destination changes its former ancestors,
    // even when one of those ancestors has otherwise identical source markup.
    if(node.parentNode!==parent)for(let ancestor=node.parentNode;ancestor&&ancestor!==container;ancestor=ancestor.parentNode)invalidated.add(ancestor);
    // moveBefore preserves animation/focus state on supporting browsers.
    if(typeof parent.moveBefore==='function' && node.nodeType===ELEMENT && node.isConnected && parent.isConnected){
      try{parent.moveBefore(node,reference);return;}catch{/* Older implementations fall back to the standard DOM move. */}
    }
    parent.insertBefore(node,reference);
  }

  function claimChildren(parent) {
    for(const node of parent.childNodes || []){claimed.add(node);if(oldSet.has(node))stats.reused++;claimChildren(node);}
  }

  function morph(parent,freshParent) {
    const oldChildren=children(parent),usedHere=new Set(),desired=[];
    let reference=parent.firstChild;
    for(const [index,fresh] of children(freshParent).entries()){
      const value=nodeKey(fresh);
      let actual=value?oldKeyed.get(value):null;
      if(actual&&(claimed.has(actual)||!sameKind(actual,fresh)||actual===parent||actual.contains?.(parent)))actual=null;
      if(!actual&&!value){
        const candidate=oldChildren[index];
        if(candidate&&candidate.parentNode===parent&&!claimed.has(candidate)&&!usedHere.has(candidate)&&!transientChild(candidate)&&!nodeKey(candidate)&&sameKind(candidate,fresh))actual=candidate;
        if(!actual)actual=oldChildren.find(node=>node.parentNode===parent&&!claimed.has(node)&&!usedHere.has(node)&&!transientChild(node)&&!nodeKey(node)&&sameKind(node,fresh));
      }
      if(!actual){actual=fresh.cloneNode(false);stats.created++;}
      else if(oldSet.has(actual))stats.reused++;
      claimed.add(actual);usedHere.add(actual);desired.push(actual);
      if(actual.parentNode!==parent||actual!==reference)place(parent,actual,reference);
      reference=actual.nextSibling;
      if(actual.nodeType===ELEMENT){
        const preserveDialog=liveDialog(actual);
        // Tile/control markup is small; serializing the entire board at every
        // ancestor would cost more than it saves. Skip only keyed leaf regions.
        const markup=value&&!value.startsWith('structure:')&&!preserveDialog?fresh.outerHTML:undefined;
        if(markup!==undefined&&LAST_MARKUP.get(actual)===markup&&!invalidated.has(actual)){
          claimChildren(actual);continue;
        }
        syncAttributes(actual,fresh,preserveDialog);
        if(!preserveDialog)morph(actual,fresh);
        if(markup!==undefined)LAST_MARKUP.set(actual,markup);
      }else if(actual.nodeValue!==fresh.nodeValue)actual.nodeValue=fresh.nodeValue;
    }
    const wanted=new Set(desired);
    // Floating damage/heal numbers and burst rings own their timeout lifecycle.
    // Keep them attached until that lifecycle removes them, never reuse them as UI.
    for(const node of children(parent))if(transientChild(node))wanted.add(node);
    desiredByParent.set(parent,wanted);
    for(const node of children(parent))if(!wanted.has(node))cleanup.push({parent,node});
  }

  morph(container,template.content);
  // Defer removals until every destination has had a chance to claim its token.
  for(const {parent,node} of cleanup)if(node.parentNode===parent&&!desiredByParent.get(parent)?.has(node))parent.removeChild(node);
  if(cleanup.length)stats.removed=oldNodes.filter(node=>!container.contains(node)).length;
  if(preserveFocus&&container.contains(active)&&document.activeElement!==active)active.focus?.({preventScroll:true});
  stats.ms=(globalThis.performance?.now?.() ?? Date.now())-started;
  return stats;
}

// Use the original square for a teleport. Persistent fields erupt locally,
// even when their creator has crossed the board or died.
const palettes={
  bloom:['#117d76','#48ffde','#ff8fa0','#fff9b0'],
  chaos:['#7025aa','#ff67c6','#ff9736','#fff4a6'],
  choir:['#c57822','#ffe06e','#bdeeff','#fffff0']
};
export function battleCues(game,events,abilities){
  const cues=[],casts=new Map();
  for(const e of events){
    if(!['ability','synergy','move','damage','heal','shield','capture','summon','death','brace','ground','device','pulse','detonate','disarm'].includes(e.type))continue;
    const u=game.units.find(v=>v.id===(e.sourceId??e.unitId));
    const faction=({bomb:'chaos',beacon:'choir',hatchery:'bloom'})[e.kind]||u?.faction||game.factions[e.side]||'choir';
    const cast=e.type==='ability',skill=cast&&u?abilities(u)[e.skillIndex??0]:null;
    const rank=Math.max(1,Math.min(3,e.rank||1));
    const strength=e.type==='detonate' ? 1.35+.18*rank : e.type==='pulse' ? 1.05+.1*rank :
      cast ? 1.28+.28*(rank-1)+.04*Math.min(12,skill?.cooldown||0) :
      e.type==='synergy' ? .85+rank*.1 : e.type==='death' ? 1.36 : ['move','ground'].includes(e.type) ? .48 : Math.min(1.24,.69+.09*(e.value||0));
    const prior=!e.groundKind&&casts.get(e.sourceId);
    const trace=cast||e.type==='synergy'||e.type==='move'||(e.type==='damage'&&!prior&&!e.groundKind);
    const x0=trace?(e.fromX??u?.x??e.x):e.x,y0=trace?(e.fromY??u?.y??e.y):e.y;
    const travel=x0===e.x&&y0===e.y?0:Math.min(225,80+Math.hypot(e.x-x0,e.y-y0)*31);
    if(cast)casts.set(e.unitId,{travel,links:new Map()});
    const chain=e.type==='synergy'&&casts.get(e.unitId);
    const delay=chain ? Math.min(490,chain.links.get(x0+','+y0)??chain.travel) : prior?.travel||0;
    if(chain)chain.links.set(e.x+','+e.y,delay+travel*.68);
    cues.push({type:e.type,kind:e.groundKind||e.kind||skill?.kind,faction,x:e.x,y:e.y,x0,y0,
      strength,rank,travel,delay,life:cast?890+rank*90:e.type==='move'?310:535});
    if(e.type==='detonate'){
      // A blast spreads across the actual four neighboring squares, even
      // when there are no targets to produce individual damage events.
      for(const [dx,dy] of [[1,0],[-1,0],[0,1],[0,-1]]){
        const x=e.x+dx,y=e.y+dy;
        if(x>=0&&y>=0&&x<game.width&&y<game.height)
          cues.push({type:'blast',kind:'bomb',faction:'chaos',x,y,x0:e.x,y0:e.y,
            strength:.92,rank,travel:118,delay:40,life:440});
      }
    }
  }
  return cues;
}

const TAU=Math.PI*2;
function oval(c,x,y,w,h,color){
  c.beginPath();c.ellipse(x,y,w,h,0,0,TAU);c.fillStyle=color;c.fill();
}
function spark(c,r,color){
  c.beginPath();c.moveTo(0,-r);
  c.quadraticCurveTo(0,0,r*.57,0);c.quadraticCurveTo(0,0,0,r);
  c.quadraticCurveTo(0,0,-r*.57,0);c.quadraticCurveTo(0,0,0,-r);
  c.fillStyle=color;c.fill();
}
// Leaves, feathers and carnival diamonds share the artwork's ink outlines.
function fragment(c,faction,p,i){
  c.lineWidth=.11;c.strokeStyle='#232035';c.fillStyle=p[1+i%3];c.beginPath();
  if(faction==='bloom'){
    c.moveTo(0,1);c.bezierCurveTo(-1,.2,-.42,-.8,.6,-1);c.quadraticCurveTo(.9,.27,0,1);
  }else if(faction==='choir'){
    c.moveTo(0,1);c.quadraticCurveTo(-.7,-.1,.2,-1);c.lineTo(.55,-.24);c.lineTo(.14,.1);c.lineTo(.5,0);c.lineTo(0,1);
  }else{
    c.moveTo(0,-1);c.lineTo(.59,0);c.lineTo(0,1);c.lineTo(-.59,0);
  }
  c.closePath();c.fill();c.stroke();oval(c,.08,-.32,.1,.21,p[3]);
}
function seal(c,q,p,t,r){
  c.save();c.rotate((q.faction==='chaos'?-1:1)*t*1.7);
  c.strokeStyle=p[3];c.lineWidth=.024;
  const count=q.faction==='bloom'?7:q.faction==='choir'?6:5;
  for(let i=0;i<count;i++){
    c.rotate(TAU/count);c.beginPath();c.arc(0,0,r,.08,TAU/count-.1);c.stroke();
    c.save();c.translate(0,-r);c.scale(.13,.19);fragment(c,q.faction,p,i);c.restore();
  }
  if(q.faction==='choir'){
    c.beginPath();
    for(let i=0;i<=6;i++)c.lineTo(Math.cos(i*TAU/6)*r,Math.sin(i*TAU/6)*r);
    c.stroke();
  }
  c.restore();
  if(q.faction==='chaos'){
    oval(c,0,0,.28,.14,'#351b52');oval(c,0,0,.24,.11,'#ffde70');
    oval(c,0,0,.044,.11,'#241135');oval(c,-.04,-.046,.028,.028,'#fff');
  }
}
// Large spell silhouettes are drawn in camera space. A brief crest opens
// above the destination, then breaks up so the underlying piece reads again.
function crest(c,q,p,t){
  const rise=1-(1-Math.min(1,t*4))**3;
  const fade=Math.max(0,1-Math.max(0,t-.32)*2.2);
  if(!fade)return;
  c.save();c.globalAlpha*=fade;c.scale(.25+.75*rise,.25+.75*rise);
  c.lineJoin='round';c.lineCap='round';
  if(q.faction==='bloom'){
    // Branching reef fans grow outwards, each tipped by a luminous polyp.
    const thorn=['pinshot','thornfield','rootguard'].includes(q.kind);
    const n=6+2*q.rank;
    c.rotate(t*.4);
    for(let i=0;i<n;i++){
      c.rotate(TAU/n);c.save();
      const len=.7+.18*(i%3),bend=.16*Math.sin(7*t+i);
      c.beginPath();c.moveTo(0,-.13);
      c.bezierCurveTo(-.28,-.48,.3+bend,-.48,bend,-len);
      c.moveTo(.035,-len*.72);c.quadraticCurveTo(.2,-len*.76,.22,-len*.9);
      for(const [w,col] of [[.086,'#123848'],[.061,p[0]],[.027,p[1]]]){
        c.strokeStyle=col;c.lineWidth=w;c.stroke();
      }
      oval(c,.22,-len*.9,.046,.046,p[2]);
      c.translate(bend,-len);c.rotate(bend*2);
      if(thorn){
        c.beginPath();c.moveTo(-.075,0);c.lineTo(.04,-.32);c.lineTo(.07,.01);
        c.fillStyle=p[2];c.fill();c.strokeStyle=p[3];c.lineWidth=.013;c.stroke();
      }else{
        for(let k=0;k<5;k++){c.rotate(TAU/5);oval(c,0,-.067,.047,.084,i%2?p[2]:p[1]);}
      }
      oval(c,0,0,.049,.049,p[3]);c.restore();
    }
  }else if(q.faction==='chaos'){
    // A crooked ring tears open. Rival eyes blink along its ragged edge.
    const open=.16+.23*Math.sin(Math.PI*Math.min(1,t*1.5));
    c.rotate(-.17+.14*Math.sin(t*10));
    oval(c,0,0,.58,open,'#260f40');
    for(let side of [-1,1]){
      c.save();c.scale(1,side);
      for(let i=-3;i<=3;i++){
        const x=i*.136,y=open*Math.sqrt(1-(x/.58)**2);
        c.beginPath();c.moveTo(x-.065,y);c.lineTo(x+.02,y-(i%2 ? .1 : .18));c.lineTo(x+.064,y);
        c.fillStyle='#ffeeb2';c.fill();
      }
      c.restore();
    }
    for(let i=0;i<5+q.rank;i++){
      c.save();c.rotate(i*TAU/(5+q.rank)-t*1.6);
      const y=-.82-.13*Math.sin(i+t*9);
      c.beginPath();c.moveTo(0,-.27);c.bezierCurveTo(-.46,-.61,.43,y-.27,0,y);
      for(const [w,col] of [[.15,'#44184a'],[.105,p[0]],[.035,p[1]]]){
        c.strokeStyle=col;c.lineWidth=w;c.stroke();
      }
      c.translate(0,y);c.rotate(t*3);
      const blink=.022+.053*Math.abs(Math.cos(i+t*9));
      oval(c,0,0,.137,blink+.026,p[2]);oval(c,0,0,.107,blink,p[3]);oval(c,0,0,.035,blink,'#35113c');
      c.restore();
    }
  }else{
    // A fan of layered pinions opens either side of a descending sunbeam.
    for(const side of [-1,1]){
      c.save();c.scale(side,1);c.translate(.19,-.08);
      c.rotate(.13*Math.sin(t*8));
      for(let i=0;i<7;i++){
        c.save();c.rotate(-.84+i*.19);
        const x=1.25-i*.105;
        c.beginPath();c.moveTo(0,0);c.quadraticCurveTo(.28,-.24,x,-.04);
        c.quadraticCurveTo(x*.5,.19,0,.12);c.closePath();
        c.fillStyle=i%2?'#fffce6':'#b8e6ff';c.fill();c.strokeStyle='#ba731c';c.lineWidth=.024;c.stroke();
        c.beginPath();c.moveTo(0,.05);c.lineTo(x*.86,-.015);c.strokeStyle='#f9ca54';c.lineWidth=.015;c.stroke();
        c.restore();
      }
      c.restore();
    }
    const lance=['ray','sunlance','dawnseal'].includes(q.kind);
    for(const [w,col] of [[.39,'#ffd24142'],[.18,'#ffef8199'],[.048,'#ffffee']]){
      c.beginPath();c.moveTo(-w,-1.56);c.lineTo(w,-1.56);c.lineTo(0,.18);
      c.fillStyle=col;c.fill();
    }
    c.beginPath();c.ellipse(0,-.62-.22*rise,.34,.085,-.13,0,TAU);
    c.strokeStyle=p[3];c.lineWidth=.046;c.stroke();
    spark(c,lance ? .95 : .42,p[3]);
  }
  c.restore();
}

function relayMark(c,q,p){
  if(q.kind==='harmony'){
    c.strokeStyle=p[3];c.lineWidth=.04;c.beginPath();c.moveTo(-.09,.07);
    c.lineTo(-.09,-.21);c.lineTo(.1,-.25);c.lineTo(.1,.02);c.stroke();
    oval(c,-.15,.07,.08,.05,p[3]);oval(c,.04,.02,.08,.05,p[3]);
  }else if(q.kind==='growth'){
    for(const s of [-1,1]){c.save();c.rotate(s*.8);c.translate(0,-.12);c.scale(.11,.21);fragment(c,'bloom',p,0);c.restore();}
  }else{
    c.beginPath();c.moveTo(.07,-.25);c.lineTo(-.16,.05);c.lineTo(0,.025);c.lineTo(-.07,.28);c.lineTo(.17,-.07);c.lineTo(0,-.035);
    c.fillStyle=p[3];c.fill();
  }
}

function flight(c,q,p,t,dx,dy){
  const point=u=>{
    const kink=q.faction==='chaos'?Math.sin(u*Math.PI*7)*Math.sin(u*Math.PI)*.27:0;
    return [dx*(1-u)+kink,dy*(1-u)+kink-(q.faction==='bloom' ? .52 : 0)*Math.sin(Math.PI*u)];
  };
  c.lineCap='round';c.lineJoin='round';
  for(let i=1;i<=18;i++){
    const u=Math.max(0,t-(18-i)*.029),v=Math.max(0,u-.031);
    for(const [width,color] of [[.23,p[0]],[.14,p[1]],[.051,p[3]]]){
      c.beginPath();c.moveTo(...point(v));c.lineTo(...point(u));
      c.lineWidth=width*i/18*Math.min(1.45,q.strength);c.strokeStyle=color;c.stroke();
    }
  }
  c.translate(...point(t));oval(c,0,0,.12,.12,p[1]);
  if(q.type==='synergy')relayMark(c,q,p);else spark(c,.34,p[3]);
}
function paint(c,q,age,dx,dy){
  const p=palettes[q.faction]||palettes.choir;
  if(age<q.travel){flight(c,q,p,age/q.travel,dx,dy);return;}
  const t=Math.min(1,(age-q.travel)/q.life),out=1-(1-t)**3,cast=q.type==='ability';
  const rise=['heal','summon','death'].includes(q.type),ward=['shield','brace'].includes(q.type);
  const inward=['belch','rift','omen','blinkbite'].includes(q.kind);
  const color=q.type==='heal'?'#83ffad':ward?'#b4efff':p[1];
  c.scale(q.strength,q.strength);c.globalAlpha=1-t*t;
  const halo=c.createRadialGradient(0,0,0,0,0,.68);
  halo.addColorStop(0,p[3]+'aa');halo.addColorStop(.4,color+'60');halo.addColorStop(1,color+'00');
  oval(c,0,0,.68,.68,halo);
  const r=.13+.52*out;
  if(q.type==='detonate'||q.type==='blast'){
    // A white-hot center breaks into scalloped violet smoke and orange sparks.
    for(let i=0;i<11;i++){
      const a=i*TAU/11+.35*t,d=out*(.46+.07*(i%3)),s=(1-t)*(.19+.04*(i%3));
      const x=Math.cos(a)*d,y=Math.sin(a)*d-.35*t;
      oval(c,x,y,s,s,'#53145c');
      oval(c,x,y-s*.14,s*.88,s*.88,t<.36?'#ff6332':'#b45ade');
      oval(c,x*.8,y*.8,s*.62,s*.62,t<.36?'#ffe572':'#ff85c0');
    }
    spark(c,1.24*(1-t),'#fff8c6');
  }
  if(q.type==='pulse'&&q.kind==='beacon'){
    c.strokeStyle='#ffec88';c.lineWidth=.05*(1-t);
    c.beginPath();c.ellipse(0,.18,.15+1.44*out,.11+.72*out,0,0,TAU);c.stroke();
    c.translate(0,-out*.72);spark(c,.41,'#ffffce');
  }
  if(q.type==='pulse'&&q.kind==='hatchery'){
    for(const side of [-1,1]){
      c.save();c.translate(side*out*.43,-Math.sin(Math.PI*t)*.48);
      c.rotate(side*t*2);c.scale(.14,.24);fragment(c,'bloom',p,0);c.restore();
    }
  }
  if(q.type==='disarm'){
    c.strokeStyle='#fff4d0';c.lineWidth=.07*(1-t);
    c.beginPath();c.moveTo(-.38,-.38);c.lineTo(.38,.38);c.moveTo(.38,-.38);c.lineTo(-.38,.38);c.stroke();
  }
  if(cast){crest(c,q,p,t);seal(c,q,p,t,r);}
  if(q.type==='synergy'){c.save();c.translate(0,-t*.8);c.scale(1.5,1.5);relayMark(c,q,p);c.restore();}
  if(ward||cast||q.type==='capture'){
    c.strokeStyle=color;c.lineWidth=.03*(1-t)+.005;
    for(let i=0;i<(cast?q.rank:1);i++){
      c.beginPath();c.ellipse(0,ward?-.2*t:.14,r+i*.11,r*(ward ? .97 : .42)+i*.06,0,0,TAU);c.stroke();
    }
  }
  if(q.type==='damage'||q.kind==='crosscut'||q.kind==='sunlance'){
    c.save();c.rotate(q.kind==='sunlance'?0:-.82);spark(c,.74*(1-t),p[3]);c.restore();
  }
  const n=cast?20+7*q.rank:8;
  for(let i=0;i<n;i++){
    const a=i*2.4+t*.6,d=(inward?1-out:out)*(.48+(i%5)*.13)*(cast?1.48:1);
    c.save();c.translate(Math.cos(a)*d,Math.sin(a)*d*.8+(rise?-t:t*t*.27));
    c.rotate(a+t*(i%2?-3:3));
    const size=(.045+i%4*.018)*(1-t*.7);
    if(i%3===0){c.scale(size,size);fragment(c,q.faction,p,i);}
    else spark(c,size*1.6,i%2?color:p[3]);
    c.restore();
  }
}

// One short-lived surface per board. Follow the grid through phone rotation
// and let the renderer retain the canvas across markup patches.
const layers=new WeakMap();
// The canvas lives in the transformed board. Locate squares in layout space,
// then undo the board's shear and rotation for upright spell silhouettes.
export function cameraBasis(matrix){
  const {a=1,b=0,c=0,d=1}=matrix||{};
  const det=a*d-b*c;
  if(!Number.isFinite(det)||Math.abs(det)<1e-6)return cameraBasis(null);
  const scale=Math.sqrt(Math.abs(det));
  return {a:a/scale,b:b/scale,c:c/scale,d:d/scale,
    inverse:[d*scale/det,-b*scale/det,-c*scale/det,a*scale/det]};
}
function camera(board){
  const transform=board&&globalThis.getComputedStyle?.(board)?.transform;
  return cameraBasis(transform&&transform!=='none'&&globalThis.DOMMatrixReadOnly ? new DOMMatrixReadOnly(transform) : null);
}
const localBox=node=>({left:node.offsetLeft,top:node.offsetTop,width:node.offsetWidth,height:node.offsetHeight});
export function playBattleEffects(game,events,abilities){
  if(globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches)return;
  const cues=battleCues(game,events,abilities);
  if(!cues.length)return;
  const board=document.querySelector('.board');
  if(!board)return;
  const now=performance.now();
  let layer=layers.get(board);
  if(!layer){
    const canvas=document.createElement('canvas'),c=canvas.getContext('2d');
    if(!c)return;
    canvas.className='rift-fx';canvas.setAttribute('aria-hidden','true');board.append(canvas);
    layer={active:[]};layers.set(board,layer);
    const frame=time=>{
      layer.active=layer.active.filter(q=>time<q.start+q.travel+q.life);
      const first=board.querySelector('[data-cell="0,0"]'),last=board.querySelector(`[data-cell="${game.width-1},${game.height-1}"]`);
      if(!canvas.isConnected||!layer.active.length||!first||!last){canvas.remove();layers.delete(board);return;}
      const a=localBox(first),b=localBox(last),rect=localBox(canvas),view=camera(board);
      const dx=(b.left-a.left)/(game.width-1),dy=(b.top-a.top)/(game.height-1),size=Math.min(a.width,a.height);
      if(size>0){
        const dpr=Math.min(2,globalThis.devicePixelRatio||1,2304/Math.max(rect.width,rect.height));
        const w=Math.ceil(rect.width*dpr),h=Math.ceil(rect.height*dpr);
        if(canvas.width!==w||canvas.height!==h){canvas.width=w;canvas.height=h;}
        c.clearRect(0,0,w,h);
        for(const q of layer.active){
          if(time<q.start)continue;
          const x=(q.x0-q.x)*dx/size,y=(q.y0-q.y)*dy/size;
          c.save();c.scale(dpr,dpr);c.translate(a.left-rect.left+a.width*.5+dx*q.x,a.top-rect.top+a.height*.5+dy*q.y);
          c.scale(size,size);c.transform(...view.inverse,0,0);
          paint(c,q,time-q.start,view.a*x+view.c*y,view.b*x+view.d*y);c.restore();
        }
      }
      requestAnimationFrame(frame);
    };
    requestAnimationFrame(frame);
  }
  for(const q of cues){
    layer.active.push({...q,start:now+q.delay});
    if(q.type==='damage'){
      const token=board.querySelector(`[data-cell="${q.x},${q.y}"] .unit-token`);
      token?.animate?.([{rotate:'0deg'},{rotate:'-7deg',scale:'.91'},{rotate:'4deg'},{rotate:'0deg',scale:'1'}],
        {delay:q.delay+q.travel,duration:215,easing:'ease-out'});
    }
  }
  if(layer.active.length>48)layer.active.splice(0,layer.active.length-48);
}
export function animateMove(el,dx,dy){
  const distance=Math.hypot(dx,dy),lift=Math.min(el.offsetHeight*.38,distance*.22);
  const [, ,upX,upY]=camera(el.closest?.('.board')).inverse;
  return el.animate([
    {transform:`translate(${dx}px,${dy}px)`},
    {transform:`translate(${dx*.49-lift*upX}px,${dy*.49-lift*upY}px) scale(1.09)`,offset:.42},
    {transform:'translate(0,0) scale(1.03,.95)',offset:.86},
    {transform:'translate(0,0) scale(1)'}
  ],{duration:Math.min(340,175+distance*.41),easing:'ease-in-out'});
}
