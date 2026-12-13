import { HOUSES, MODES, STORY_EVENTS, newCampaign, startingNight } from "./hearthmouse-giant-campaign-core.mjs";
import { readDawn, campaignFor } from "./hearthmouse-giant-campaign.mjs";
import { HUNTERS, hunterProfile } from "./hearthmouse-regional-hunters.mjs";
import { selectedCatDifficulty, CAT_DIFFICULTIES } from "./hearthmouse-cat-difficulty.mjs";
import { openKingdomControls } from "./hearthmouse-kingdom-controls.mjs";
import { installBurrowStage } from "./hearthmouse-kingdom-stage.mjs";
import { menuStyles } from "./hearthmouse-kingdom-menu-style.mjs";

const icons = {
  start: "M8 4 L20 12 8 20 Z",
  leaf: "M3 21 16 8M6 18Q1 4 21 3Q21 23 6 18ZM12 12V7M10 14H16",
  nest: "M2 12Q12 21 22 12Q20 23 12 22T2 12ZM3 16L21 11M3 11L21 17M7 12V8C3 8 4 3 7 4L9 6Q12 4 15 6L17 4C20 3 21 8 17 8V12M10 9V10M14 9V10",
  book: "M12 6Q8 3 2 4V19Q8 18 12 21Q16 18 22 19V4Q16 3 12 6V21M5 8L9 9M5 12L9 13M15 9L19 8M15 13L19 12",
  cup: "M6 3H18Q18 15 12 15T6 3ZM6 6H2Q2 12 8 12M18 6H22Q22 12 16 12M12 15V19M8 21H16L14 19H10Z",
  setup: "M3 5H7M11 5H21M3 12H13M17 12H21M3 19H8M12 19H21M7 5a2 2 0 1 0 4 0a2 2 0 1 0 -4 0M13 12a2 2 0 1 0 4 0a2 2 0 1 0 -4 0M8 19a2 2 0 1 0 4 0a2 2 0 1 0 -4 0",
  close: "M6 6L18 18M6 18L18 6",
};
const icon = key => '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.65"><path d="'+icons[key]+'"/></svg>';
const sprig = '<svg aria-hidden="true" viewBox="0 0 60 18" fill="currentColor"><path d="M0 10Q35 13 60 3Q42 15 0 10M14 11Q4 10 2 4Q11 3 14 11M30 10Q19 9 15 1Q29 1 30 10M27 11Q21 19 11 16Q16 11 27 11M45 8Q39 19 29 16Q35 10 45 8M43 8Q37 9 33 2Q41 2 43 8"/></svg>';
const make = (tag,cls,text) => {
  const node=document.createElement(tag);
  if (cls) node.className=cls;
  if (text) node.textContent=text;
  return node;
};
function button(text,click,cls="",symbol) {
  const b=make("button",cls);
  b.type="button";
  if (symbol) b.innerHTML=icon(symbol);
  b.append(text);
  b.addEventListener("click",click);
  return b;
}
function select(label,options,value,change) {
  const row=make("label","kt-row");
  const field=make("select");
  for (const [v,title] of options) field.add(new Option(title,String(v)));
  field.value=String(value);
  field.onchange=()=>change(field.value);
  row.append(label,field);
  return row;
}
function panel(host,heading,wide=false) {
  const dialog=make("dialog",wide ? "kt-sheet kt-wide" : "kt-sheet");
  dialog.setAttribute("aria-label",heading);
  const close=button("",()=>dialog.close(),"kt-close","close");
  close.setAttribute("aria-label","Back to title");
  const header=make("header");
  header.append(make("h2","",heading),close);
  const page=make("section");
  dialog.append(header,page);
  dialog.onkeydown=e=>e.stopPropagation();
  dialog.addEventListener("close",()=>dialog.remove(),{once:true});
  host.append(dialog);
  return {dialog,page};
}

const houses = [
  ["#72503b","#b95238","Follow the sofa stairs to the attic."],
  ["#304757","#46718a","Check the extra openings along the hallway."],
  ["#30574b","#478875","Climb through the kitchen to the greenhouse."],
  ["#564059","#995050","See what the children left behind among the toys."],
  ["#375066","#865445","Slip past the owl in the backyard."],
];
// Block-print miniatures, each with its own skyline and focal landmark.
export function housePrint(i) {
  const [sky,roof]=houses[i];
  const scene=[
    '<path fill="#c99b66" d="M16 54V30H45V54M55 50V24H79V50"/><path fill="#522f28" d="M12 31L28 18L48 31M51 25L65 12L83 25"/>',
    '<path fill="#b79063" d="M50 52V16H70V52"/><path fill="#452931" d="M46 16L60 1L74 16"/><circle cx="60" cy="24" r="6" fill="#ffe28e"/><path stroke="#5c3631" d="M60 19V24L64 26"/>',
    '<path fill="#a2c4ad" d="M44 55V35L62 19L80 35V55Z"/><path fill="none" stroke="#325449" stroke-width="2" d="M44 36H80M52 28V55M62 19V55M72 28V55M44 44H80"/>',
    '<path fill="#b36e50" d="M47 55V31H60V55M66 55V23H79V55"/><path fill="#498e90" d="M44 31L53 12L64 31M63 23L72 7L82 23"/><path fill="#d39644" d="M53 13V4L63 7Z"/>',
    '<path stroke="#e0e2db" stroke-width="4" d="M11 35L36 14L62 35M48 31L61 19L79 32"/><path fill="#d2d7de" d="M0 49Q16 55 48 50T92 47V65H0Z"/>',
  ][i];
  return '<svg aria-hidden="true" viewBox="0 0 92 62"><rect width="92" height="62" fill="'+sky+'"/>'+
    '<circle cx="20" cy="14" r="8" fill="#f9dd98"/><path fill="#183635" d="M0 50L9 14L18 50L28 17L40 48L81 41L87 9L95 46V62H0"/>'+
    (i===0?scene:'')+'<path fill="#d49a5d" d="M18 55V33L36 16L56 34V55"/><path fill="'+roof+'" d="M11 35L36 12L62 35Z"/>'+
    '<path fill="#58302e" d="M32 56V43A5 5 0 0 1 42 43V56Z"/><path fill="#ffe998" d="M22 39H28V46H22ZM45 39H51V46H45Z"/><circle cx="36" cy="29" r="3" fill="#ffe998"/>'+
    (i?scene:'')+'<path fill="#162f28" d="M0 48Q17 48 36 56Q53 58 92 47V62H0Z"/></svg>';
}

export const challenges=[
  ["The last slice","Recover the cake before the birthday guests return.",3,7,"birthday",150],
  ["Lights out","Keep the clockmaker’s colony fed through a blackout.",1,9,"power-outage",90],
  ["Rising water","Brave the flooded cellar in the last nights before winter.",4,11,"flood",150],
];

function launch(engine,c) {
  // Keep the engine's campaign reference so other startup hooks see this choice.
  Object.assign(campaignFor(engine),newCampaign(c));
  engine.keys.clear();
  engine.interactQueued=engine.jumpQueued=false;
  engine.start();
}

function startBook(host,engine,save,initial) {
  const {dialog,page}=panel(host,"New adventure",true);
  const c=newCampaign(initial ?? campaignFor(engine));
  const cards=make("div","kt-houses"), hint=make("p","kt-hint");
  function pick(index) {
    c.layout=index;
    for (const [i,b] of [...cards.children].entries()) b.setAttribute("aria-pressed",String(i===index));
    hint.textContent=houses[index][2];
  }
  for (const [i,name] of HOUSES.entries()) {
    const card=button("",()=>pick(i));
    card.innerHTML=housePrint(i);
    card.append(name);
    cards.append(card);
  }
  pick(c.layout);
  const detail=make("p","kt-hint"),custom=make("div","kt-custom");
  const timing=make("p","kt-hint");
  const updateOpening=()=>{timing.textContent="First playable night · "+startingNight(c);};
  const difficulty=select("Predator difficulty",Object.entries(CAT_DIFFICULTIES).map(([k,v])=>[k,v.label]),
    selectedCatDifficulty(engine),v=>{
      const original=document.querySelector(".title-copy .hearthmouse-cat-difficulty select");
      if(original) {
        original.value=v;
        original.dispatchEvent(new Event("change"));
      } else engine.catDifficultySelection=v;
    });
  function mode(id) {
    c.mode=id;
    detail.textContent=MODES[id][1];
    custom.hidden=id!=="custom";
    difficulty.hidden=["hardcore","builder","exploration"].includes(id);
    updateOpening();
  }
  const modes=select("Game mode",Object.entries(MODES).map(([id,m])=>[id,m[0]]),c.mode,mode);
  custom.append(
    select("First night",Array.from({length:12},(_,i)=>[i+1,"Night "+(i+1)]),c.firstNight,v=>{c.firstNight=+v;updateOpening();}),
    select("Opening event",[["","Seasonal draw"],...STORY_EVENTS.map(e=>[e.id,e.name])],c.openingEvent,v=>{c.openingEvent=v;updateOpening();}),
    select("Night length",[90,150,210,300,420].map(n=>[n,n+" seconds"]),c.duration,v=>{c.duration=+v;}),timing);
  mode(c.mode);
  page.append(cards,hint,modes,detail,difficulty,custom);
  const footer=make("footer");
  if(save) {
    const note=make("small");
    const explain=()=>{note.textContent=c.mode==="hardcore" ? "Your existing checkpoint will stay intact." : "The next saved dawn will replace your current adventure.";};
    modes.addEventListener("change",explain);
    explain();
    footer.append(note);
  }
  footer.append(button("Leave the nest",()=>{dialog.close();launch(engine,c);},"kt-main","start"));
  dialog.append(footer);
  dialog.showModal();
}
function challengeBook(host,engine,save) {
  const {dialog,page}=panel(host,"Challenges");
  for (const [name,blurb,layout,firstNight,openingEvent,duration] of challenges) {
    const card=button("",()=>{
      dialog.close();
      startBook(host,engine,save,{mode:"custom",layout,firstNight,openingEvent,duration});
    },"kt-challenge");
    card.append(make("strong","",name),make("span","",blurb),make("small","",HOUSES[layout]+" · Night "+firstNight+" · "+duration+"s"));
    page.append(card);
  }
  dialog.showModal();
}
function guideBook(host,engine) {
  const {dialog,page}=panel(host,"Field journal");
  page.append(make("h3","","Out of the nest"),make("p","","Bring food home before dawn. Push into a gold band to climb and keep moving forward to pull up. Tap the room name or use M to check your map. Use G or the on-screen prompt to collect supplies and build. Visit the nest to store materials and open the Burrow with B."),
    button("Open discoveries",()=>{dialog.close();engine.openBurrow("discoveries");},"kt-main","book"),
    make("h3","","Surviving a hunt"),
    make("p","","A glowing edge marks the direction of danger. Cats follow through doors. Escape through a mouse tunnel or break their line of sight."));
  for(const hunter of [...Object.values(HUNTERS),hunterProfile("study",12),hunterProfile("basement",12)]) page.append(make("strong","",hunter.name),make("p","",hunter.tip));
  dialog.showModal();
}

const soundKey="hearthmouse.effects";
function effects(engine) {
  let volume=1;
  try {
    const value=Number(localStorage.getItem(soundKey)??1);
    if (Number.isFinite(value)) volume=Math.max(0,Math.min(1,value));
  } catch { /* The control still works without storage. */ }
  const audio=engine.audio;
  const original=audio.start;
  audio.start=async function(...args) {
    await original.apply(this,args);
    if(this.master) this.master.gain.value=.42*volume;
  };
  return {
    get value(){return volume;},
    set value(v){
      volume=v;
      try { localStorage.setItem(soundKey,String(volume)); } catch { /* Session only. */ }
      if(audio.master) audio.master.gain.value=.42*volume;
    },
  };
}
function settingsBook(host,engine,sound) {
  const {dialog,page}=panel(host,"Settings");
  const graphics=window.HearthmouseGraphicsQuality;
  if(graphics) {
    const caption=make("p","kt-hint",graphics.profiles[graphics.quality].description);
    page.append(select("Graphics quality",Object.entries(graphics.profiles).map(([k,p])=>[k,p.label]),graphics.quality,v=>{
      graphics.quality=v;
      caption.textContent=graphics.profiles[v].description;
    }),caption);
  }
  const volume=make("input");
  volume.type="range";volume.min=0;volume.max=100;volume.value=Math.round(100*sound.value);
  volume.oninput=()=>{sound.value=+volume.value/100;};
  const row=make("label","kt-row");
  row.append("Ambient sounds & effects",volume);
  page.append(row,button("Controls & warnings",()=>{dialog.close();openKingdomControls(engine);},"kt-challenge"));
  const controller=document.querySelector("[data-controller-open]");
  if(controller) page.append(button("Controller settings",()=>{dialog.close();controller.click();},"kt-challenge"));
  page.append(make("h3","","Keyboard & mouse"),make("p","","WASD to move, mouse to look, Q / R to turn. Hold Shift to sprint or Ctrl to creep. Space jumps and E interacts."));
  dialog.showModal();
}

export function installKingdomMenu(engine) {
  const host=document.querySelector(".game-shell .title-screen");
  if(!host || host.classList.contains("kt-title")) return;
  const copy=host.querySelector(".title-copy");
  const action=copy.querySelector(".primary-action");
  const style=make("style");
  style.textContent=menuStyles;
  document.head.append(style);
  const save=readDawn(),sound=effects(engine);
  const title=copy.querySelector("h1");
  title.textContent="Hearthmouse";
  const subtitle=make("div","kt-sub");
  subtitle.innerHTML=sprig+"<span>The Hidden Kingdom</span>"+sprig;
  title.after(subtitle);
  host.classList.add("kt-title");
  const summary=make("div","kt-save");
  if(save) {
    const size=save.members.filter(m=>m.alive).length;
    summary.append(make("strong","",HOUSES[save.layout]+"  ·  Night "+save.next),
      make("small","",MODES[save.mode][0]+"  ·  "+size+(size===1?" mouse":" mice")+"  ·  "+save.stockpile+" food  ·  Nest Lv. "+(save.kingdom?.level??1)));
  } else {
    summary.append(make("strong","","Beneath the floorboards, a family stirs."));
  }
  action.before(summary);
  action.classList.add("kt-main");
  action.innerHTML=icon(save?"start":"leaf");
  action.append(save?"Continue adventure":"New adventure");
  const start=()=>startBook(host,engine,save);
  action.addEventListener("click",event=>{
    // The shell delegates its original one-click start to the React root.
    event.stopPropagation();
    // Gamepad confirm is routed through the original primary button.
    if(document.querySelector("dialog[open]")) {
      host.querySelector(".kt-sheet[open] footer .kt-main")?.click();
      return;
    }
    if (save && readDawn()) engine.resumeGiantCampaign();
    else start();
  });
  const options=make("nav","kt-options");
  if(save) options.append(button("New adventure",start,"kt-new","leaf"));
  options.append(button("My colony",()=>engine.openBurrow("burrow"),"","nest"),
    button("Field journal",()=>guideBook(host,engine),"","book"),
    button("Challenges",()=>challengeBook(host,engine,save),"","cup"),
    button("Settings",()=>settingsBook(host,engine,sound),"","setup"));
  action.after(options);
  const dust=make("div","kt-dust");
  dust.setAttribute("aria-hidden","true");
  for(let i=0;i<22;i++) {
    const mote=make("i");
    mote.style.cssText="left:"+(i*37%100)+"%;top:"+(i*59%100)+"%;animation-delay:-"+(i*.86)+"s;animation-duration:"+(8+i%7)+"s";
    dust.append(mote);
  }
  host.prepend(dust);
  installBurrowStage(engine,save);
}
