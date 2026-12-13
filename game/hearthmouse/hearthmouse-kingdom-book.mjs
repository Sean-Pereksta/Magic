import {stamp} from "./hearthmouse-kingdom-icons.mjs";
import {SNIP_COST,craftSnips,ITEMS,STAGES,LIMITS,EXPANSION,PACKS,ROOMS,RECIPES,available,affordable,pay,slots,raisePup,profile,gain} from "./hearthmouse-kingdom-core.mjs";
import {ROLES,STRUCTURES,purchase} from "./hearthmouse-giant-campaign-core.mjs";
import {ROOM_LAYOUT_BY_ID,roomForPoint} from "./hearthmouse-circulation-layout.mjs";
import {SITES} from "./hearthmouse-kingdom-routes.mjs";
import {availableWorker,dispatch,recall,tripPlan,recovering} from "./hearthmouse-kingdom-expeditions.mjs";

const tabs={burrow:"Burrow",colony:"Colony",supplies:"Supplies",workshop:"Workshop",trips:"Trips",discoveries:"Journal"};
const paths={
 burrow:"M2 13 12 4 22 13M5 11V21H19V11M9 21V16A3 3 0 0 1 15 16V21M16 7V4H19V10",
 colony:"M6 11C-3 11 4-1 9 7Q12 6 15 7C20-1 27 11 18 11Q21 17 12 21Q3 17 6 11ZM9 12V13M15 12V13M11 17H13M7 15 2 14M17 15 22 14",
 supplies:"M3 10H21L19 20H5ZM7 10Q12-3 17 10M3 13H21M9 13V20M15 13V20",
 workshop:"M6 4H18V7H6ZM6 17H18V20H6ZM8 7V17M16 7V17M8 10 16 8M8 13 16 11M8 16 16 14M16 15Q21 14 21 20",
 trips:"M12 2A10 10 0 1 1 11.99 2M7 17 10 10 17 7 14 14ZM10 10 14 14",
 discoveries:"M12 6Q6 2 2 5V20Q6 17 12 21Q18 17 22 20V5Q18 2 12 6V21M5 9L9 10M5 13L9 14M15 10L19 9",
};
export const burrowIcon=key=>'<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round"><path d="'+paths[key]+'"/></svg>';
const make=(tag,cls="",text)=>{
  const node=document.createElement(tag);node.className=cls;
  if(text!=null)node.textContent=text;
  return node;
};
const roomName=id=>ROOM_LAYOUT_BY_ID.get(id)?.name??({attic:"Attic",greenhouse:"Greenhouse"}[id]??"Passage");
const btn=(text,click,disabled=false,cls="")=>{
  const b=make("button",cls,text);b.type="button";b.disabled=disabled;b.onclick=click;return b;
};
function portrait(member){
  const face=make("span","kb-face");
  const fur="#"+(Number(member.color)&0xffffff).toString(16).padStart(6,"0");
  face.innerHTML='<svg viewBox="0 0 60 56" aria-hidden="true"><g fill="'+fur+'" stroke="#4d3024" stroke-width="2"><circle cx="14" cy="16" r="12"/><circle cx="46" cy="16" r="12"/><path d="M9 32Q14 9 30 12Q46 9 51 32Q54 43 30 52Q6 43 9 32Z"/></g><path fill="#f2a08b" d="M17 14Q6 7 8 18L12 22ZM43 14Q54 7 52 18L48 22Z"/><path fill="#ffe0b5" d="M11 38Q27 39 30 27Q33 39 49 38Q30 60 11 38"/><g fill="#241d1c"><ellipse cx="21" cy="28" rx="3" ry="4"/><ellipse cx="39" cy="28" rx="3" ry="4"/><path d="M25 38Q30 35 35 38Q30 47 25 38"/></g><path stroke="#674334" fill="none" d="M4 36L22 39 6 44M56 36 38 39 54 44"/></svg>';
  return face;
}
const chamberProps={nursery:"colony",hall:"trips",sawmill:"workshop",maps:"discoveries",clinic:"colony",depot:"supplies",cistern:"supplies",garden:"burrow",oak:"burrow"};
function crossSection(k,choose){
  const art=make("div","kb-cutaway");
  const soil=make("div","kb-soil");
  soil.innerHTML='<svg viewBox="0 0 600 270" preserveAspectRatio="none"><path fill="#43624a" d="M0 22Q50 6 120 15T250 19L380 11Q510 30 600 7V30H0Z"/><path fill="#79422e" d="M0 28Q150 16 280 30T600 18V270H0Z"/><path fill="#5d3329" d="M0 90Q150 121 270 86T600 126V270H0Z"/><path fill="#482b26" d="M0 213Q140 158 338 209T600 204V270H0Z"/><g fill="none" stroke="#291f1e" stroke-width="18" stroke-linecap="round"><path d="M300 22V215M90 64H499Q552 110 506 144H86Q33 181 86 223H500"/></g><path fill="none" stroke="#e5ad5d" stroke-width="2" stroke-dasharray="4 7" d="M300 22V215M90 64H499Q552 110 506 144H86Q33 181 86 223H500"/><path fill="none" stroke="#ae7844" stroke-width="4" d="M58 30L35 97 16 111M46 67 76 94M544 26 561 70 539 89M560 68 590 82"/></svg>';
  art.append(soil);
  for(const [id,[label]] of Object.entries(ROOMS)){
    const owned=k.rooms.includes(id),b=btn("",()=>choose(id),false,"kb-room"+(owned?" owned":""));
    b.innerHTML=burrowIcon(chamberProps[id]);
    b.append(make("span","",(owned?"":"＋ ")+label));
    art.append(b);
  }
  return art;
}

export function openBook(e,{tab,site,built,save,refreshNest,k,c,members,sources,food}){
  const phase=e.snapshot.phase,reading=phase==="intro",dawn=phase==="summary",live=phase==="foraging";
  const locked=document.pointerLockElement===e.canvas,paused=e.paused,time=e.time;
  const family=members.filter(m=>m.alive);
  if(live){
    e.paused=true;e.keys.clear();e.jumpQueued=e.interactQueued=false;
    e.setTouch({moveX:0,moveY:0,lookX:0,lookY:0});
    if(locked)document.exitPointerLock?.();
  }
  const d=e.burrowDialog=make("dialog","kb-book");
  d.setAttribute("aria-label","The Burrow");document.body.append(d);
  const head=make("header"),nav=make("nav"),page=make("section"),status=make("div","kb-status");
  status.setAttribute("role","status");
  const title=make("div"),stats=make("div","kb-stats");
  title.append(make("small","","THE HIDDEN KINGDOM"),make("h2","",STAGES[k.level-1]));
  const close=btn(live?"Resume":"Done",()=>d.close(),false,"kb-done");
  head.append(title,stats,close);d.append(head,nav,status,page);
  d.addEventListener("keydown",ev=>{
    ev.stopPropagation();
    if(ev.code==="KeyB"&&!ev.repeat)d.close();
  });
  d.onclose=()=>{
    d.remove();
    if(live&&!e.disposed){
      e.time=time;e.paused=paused||document.hidden;
      if(locked&&!document.hidden)e.captureMouse();
    }
  };
  const actors=live?e.mice:[];
  const crew=new Set();
  let selected,focus;
  const price=cost=>Object.entries(cost).map(([id,n])=>available(k,c,id)+"/"+n+" "+ITEMS[id]).join("  ·  ");
  const heading=(label,desc)=>{
    page.append(make("h3","",label));
    if(desc)page.append(make("p","",desc));
  };
  function grid(){
    const g=make("div","kb-grid");page.append(g);return g;
  }
  function card(g,label,detail){
    const node=make("article");
    node.append(make("strong","",label));
    if(detail)node.append(make("p","",detail));
    g.append(node);return node;
  }
  function costRow(node,cost){
    const row=make("div","kb-cost");
    for(const [id,n] of Object.entries(cost)){
      const b=btn(price({[id]:n}),()=>pin(id),reading,available(k,c,id)>=n?"ok":"missing");
      b.title="Track "+ITEMS[id];
      row.append(b);
    }
    node.append(row);
  }
  function pin(id){
    k.follow=null;
    k.pinned=k.pinned===id?null:id;
    const s=sources.find(s=>s.item===id);
    const hint=id==="silk"?"Creep up to spider webs.":s?roomName(s.room)+" · "+s.area:"Check the workshop.";
    change(k.pinned?"Tracking "+ITEMS[id]+" · "+hint:"Tracking cleared");
  }
  function change(message){
    if(!reading)save();
    render(message,true);
  }
  function recipe(g,label,description,cost,action,button="Build",disabled=false){
    const node=card(g,label,description);
    costRow(node,cost);
    node.append(btn(button,()=>{
      if(!affordable(k,c,cost))return;
      action();
    },reading||disabled||!affordable(k,c,cost),"kb-primary"));
    return node;
  }
  function go(id){
    tab=id;focus=null;site=null;render();
  }
  const buttons={};
  for(const [id,name] of Object.entries(tabs)){
    const b=buttons[id]=btn("",()=>go(id));
    b.innerHTML=burrowIcon(id);b.append(make("span","",name));nav.append(b);
  }
  function burrow(){
    heading("Under the floorboards","Choose a chamber to see its plans. Bring materials home, then build and raise pups at dawn.");
    page.append(crossSection(k,id=>{focus=id;render("",true);page.querySelector(".kb-focus")?.scrollIntoView({block:"nearest"});}));
    const g=grid();
    if(focus){
      const [label,cost,detail]=ROOMS[focus];
      const n=k.rooms.includes(focus)?card(g,label+" · Built",detail):recipe(g,label,detail,cost,()=>{
        pay(k,c,cost);k.rooms.push(focus);refreshNest();change(label+" built");
      },dawn?"Build":"Build at dawn",!dawn);
      n.classList.add("kb-focus");
    }
    if(k.level<6){
      const cost=EXPANSION[k.level-1];
      recipe(g,STAGES[k.level],"Space for "+LIMITS[k.level]+" helpers",cost,()=>{
        pay(k,c,cost);k.level++;refreshNest();change("Nest expanded");
      },dawn?"Expand":"Expand at dawn",!dawn);
    }
    const full=family.length>=LIMITS[k.level-1];
    recipe(g,"Raise a pup",!k.rooms.includes("nursery")?"Build the nursery first.":full?"Expand to make space.":"Costs 3 stored meals. Pups mature after a night of rest.",{fabric:1,acorn:1},()=>{
      if(raisePup(e)){family.push(e.colony.at(-1));change("Welcome, "+family.at(-1).name+"!");}
    },dawn?"Raise · 3 meals":"Raise at dawn",!dawn||full||!k.rooms.includes("nursery")||e.snapshot.stockpile<3);
    heading("Nest improvements","These six improvements count toward Colony Builder.");
    const old=grid();
    for(const [id,[name,n,detail]] of Object.entries(STRUCTURES)){
      if(c.built.includes(id))card(old,name+" · Built",detail);
      else recipe(old,name,detail,{thread:n},()=>{if(purchase(c,id))change(name+" built");},dawn?"Build":"Build at dawn",!dawn);
    }
  }
  function colony(){
    heading("Family register","Helpers forage for food unless you send them on a supply trip.");
    const g=grid();
    for(const m of family){
      const actor=actors.find(a=>a.member.id===m.id);
      const p=profile(k,m.id),role=c.roles[m.id]??"forager";
      const position=actor?.rig.root.position;
      const state=actor?.trip?.stranded?"Needs rescue":actor?.trip?.back?"Coming home":actor?.trip?.site.area??actor?.task;
      const activity=actor?(recovering(e,actor)||state)+" · "+roomName(roomForPoint(position.x,position.z)):(p.born && p.born===(c.next?c.next-1:e.snapshot.night)?"Pup":"Home");
      const n=card(g,m.name+" · Lv. "+(1+Math.floor(p.xp/5)),activity);
      n.prepend(portrait(m));
      const trait=m.speed>1.1?"Swift":m.caution>.68?"Careful":m.carrying>1?"Strong":"Adventurous";
      const age=Math.max(0,(c.next??e.snapshot.night)-p.born);
      n.append(make("small","",trait+" · "+age+" nights · "+p.xp+" XP"));
      const xp=make("progress");xp.max=5;xp.value=p.xp%5;xp.setAttribute("aria-label","Experience toward next level");
      n.append(xp);
      if(actor?.carriedFood)n.append(make("p","","Carrying "+actor.carriedFood.kind));
      if(actor?.trip?.count)n.append(make("p","","Carrying "+actor.trip.count+" "+ITEMS[actor.trip.site.item]));
      n.append(make("p","",p.injured?"Injured · "+p.injured+" dawns to recover":m.hunger?"Hungry":"Healthy"));
      const field=make("select");
      field.setAttribute("aria-label","Role for "+m.name);
      for(const [id,[label]] of Object.entries(ROLES))field.add(new Option(label,id));
      field.value=role;field.disabled=reading||!!actor?.trip;
      field.onchange=()=>{c.roles[m.id]=field.value;change(m.name+" · "+ROLES[field.value][0]);};
      n.append(field,make("p","",ROLES[role]?.[1]));
      if(actor)n.append(btn(k.follow===m.id?"Stop locating":"Locate",()=>{
        k.follow=k.follow===m.id?null:m.id;
        if(k.follow)k.pinned=null;
        d.close();
      }));
      if(actor?.trip)n.append(btn("Recall",()=>{recall(e,actor);change("Recall sent");},!!actor.__tunnelTransit||actor.trip.stranded||actor.trip.back));
    }
  }
  function supplies(){
    heading("On your back",slots(k)+" / "+k.capacity+" slots · Wood and metal use two. Return to the nest or an outpost before dawn to bank your load.");
    if(!k.seen.length)page.append(make("p","","Try the sofa skirt for thread and look under the kitchen island for a needle. Bank both, then follow the kitchen marker to build a counter cord."));
    const bag=grid();
    for(const [id,n] of Object.entries(k.bag)){
      card(bag,ITEMS[id]+" × "+n).append(btn("Discard stack",()=>{delete k.bag[id];change("Stack discarded");},!live));
    }
    heading("In storage","Tap an item to track its nearest available source. Tools, plans and keys are reusable.");
    const stock=grid();
    for(const id of Object.keys(ITEMS)){
      const n=available(k,c,id);
      if(n||k.seen.includes(id)||id==="thread"){
        const b=btn(ITEMS[id]+"  × "+n,()=>pin(id),reading,k.pinned===id?"kb-primary":"");
        b.prepend(stamp(id));stock.append(b);
      }
    }
    heading("Your next pack");
    const next=PACKS[k.capacity/2-1];
    if(next)recipe(grid(),next[0],(k.capacity+2)+" slots",next[1],()=>{
      pay(k,c,next[1]);k.capacity+=2;change("Pack upgraded");
    },"Sew pack");
    else page.append(make("p","","Expedition pack · Fully upgraded"));
  }
  function workshop(){
    heading("House projects","Approach a gold marker to build with stored supplies. Tap an ingredient to track it.");
    const projects=grid();
    for(const s of site?[site]:SITES){
      const desc=roomName(s.room)+" · "+s.description;
      if(k.built.includes(s.id))card(projects,s.name+" · Built",desc);
      else if(site===s)recipe(projects,s.name,desc,s.cost,()=>{
        pay(k,c,s.cost);k.built.push(s.id);built(s);d.close();
      },"Build here",!live);
      else {
        const n=card(projects,s.name,desc);costRow(n,s.cost);
        n.append(make("small","","Find the marker on the map"));
      }
    }
    heading("At the bench","Work with supplies stored at the nest.");
    const g=grid();
    if(k.snips)card(g,"Silk snips · Equipped","Cuts through sticky silk automatically. Creep to collect silk instead.");
    else recipe(g,"Silk snips","A reusable tool that cuts you free of webs and silk shots instantly.",SNIP_COST,()=>{
      if(craftSnips(k,c))change("Silk snips equipped");
    },"Craft");
    for(const [label,cost,result,station] of RECIPES){
      const locked=station&&!k.rooms.includes(station);
      const output=Object.entries(result).map(([id,n])=>"+"+n+" "+(ITEMS[id]??"meals")).join(" ");
      recipe(g,label,locked?"Requires "+ROOMS[station][0]:output,cost,()=>{
        pay(k,c,cost);
        for(const [id,n] of Object.entries(result))if(id==="food")e.snapshot.stockpile+=n;else gain(k,c,id,n);
        change(output);
      },"Craft",locked);
    }
  }
  function trips(){
    heading("Supply expeditions","Select a ground-level destination and helpers. Escort them to prevent injuries. A stranded mouse needs you to approach and rescue it before dawn.");
    if(!live){page.append(make("p","","Depart during a night of foraging."));return;}
    const active=actors.filter(m=>m.trip&&m.member.alive);
    for(const m of active){
      const t=m.trip;
      const n=card(page,m.member.name+" · "+t.site.area,t.stranded?"Stranded":t.back?"Returning with "+t.count+" "+ITEMS[t.site.item]:"Outbound");
      n.append(btn("Recall",()=>{recall(e,m);change("Recall sent");},t.stranded||t.back||!!m.__tunnelTransit));
    }
    const destinations=e.gathering.filter(s=>s.y<=.05 && !s.harvested && !active.some(m=>m.trip.site===s));
    page.append(make("p","","Each site supports one successful party per night. Your own finds are separate."));
    selected??=destinations[0];
    if(!selected)return;
    const field=make("select");field.setAttribute("aria-label","Expedition destination");
    for(const s of destinations)field.add(new Option(roomName(s.room)+" · "+s.area+" · "+ITEMS[s.item],s.id));
    field.value=selected.id;
    field.onchange=()=>{selected=destinations.find(s=>s.id===field.value);render("",true);};
    page.append(field);
    const limit=k.rooms.includes("hall")?4:1;
    heading("Choose up to "+limit,limit===1?"Build the expedition hall to send groups.":"");
    const g=grid();
    for(const m of actors.filter(m=>m.member.alive)){
      const free=availableWorker(e,m);
      const b=btn(m.member.name+" · "+(free?ROLES[c.roles[m.member.id]??"forager"][0]:"Busy"),()=>{
        if(crew.has(m))crew.delete(m);else crew.add(m);
        render("",true);
      },!free||!crew.has(m)&&crew.size>=limit,crew.has(m)?"kb-primary":"");
      b.prepend(portrait(m.member));g.append(b);
    }
    const plan=tripPlan(e,selected,[...crew]);
    const known=e.regionalHint?.(selected.room);
    if(known)page.append(make("p","",known));
    heading("About "+plan.seconds+" s · "+Math.round(plan.risk*100)+"% injury risk",
      (plan.safe?"Protected route · ":"")+"Expected yield "+(k.rooms.includes("depot")?3:2)*crew.size+"+ "+ITEMS[selected.item]+" · Cats can intercept helpers.");
    page.append(btn("Send party",()=>{if(dispatch(e,selected,[...crew]))d.close();},!crew.size,"kb-primary"));
  }
  function discoveries(){
    heading("Field notes",k.seen.length+" / "+Object.keys(ITEMS).length+" materials found · "+k.built.length+" / "+SITES.length+" paths built");
    const g=grid();
    for(const [id,label] of Object.entries(ITEMS)){
      const locations=sources.filter(s=>s.item===id).map(s=>roomName(s.room)+" · "+s.area);
      const n=card(g,(k.seen.includes(id)?"✓ ":"")+label,id==="silk"?"Creep near a web and hold still to gather silk. If snagged, change directions to break free or craft silk snips at the bench.":locations.join(" / "));
      n.prepend(stamp(id));
      n.append(btn(k.pinned===id?"Stop tracking":"Track",()=>pin(id),reading));
    }
  }
  function render(msg="",preserve=false){
    const scroll=preserve?page.scrollTop:0;
    page.replaceChildren();
    title.lastChild.textContent=STAGES[k.level-1];
    stats.textContent=family.length+"/"+LIMITS[k.level-1]+" helpers  ·  "+(reading?food:e.snapshot.stockpile)+" meals  ·  "+c.thread+" thread";
    status.textContent=msg||(reading?"Viewing colony records":dawn?c.mode==="hardcore"?"Hardcore · No checkpoints":c.saved?"Saved at dawn":"Session only · Storage unavailable":c.mode==="hardcore"?"Paused · Hardcore has no checkpoints":"Paused · Progress saves at dawn");
    for(const [id,b] of Object.entries(buttons))b.setAttribute("aria-pressed",String(tab===id));
    ({burrow,colony,supplies,workshop,trips,discoveries})[tab]();
    page.scrollTop=scroll;
  }
  render();d.showModal();
}
