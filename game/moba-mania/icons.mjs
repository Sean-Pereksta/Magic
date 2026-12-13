// Artwork in a 100-unit square. The three masks on each carving describe the
// silhouette, shaded facets and hot edges. Reuse a carving at different scales
// to build related spells without baking different atlases for each HUD size.
const carvings = {
  bolt: ['M48 9 83 9 55 41 78 38 21 95 39 56 18 59Z','M62 13 39 50 60 47 28 86 41 55 21 56Z','M49 11 73 11 49 16 28 46Z'],
  star: ['M50 5 60 38 91 50 60 61 50 95 40 61 9 50 40 38Z','M50 14V50H18L41 40ZM50 86V50H82L59 60Z','M50 32 55 45 70 50 55 55 50 68 45 55 30 50 45 45Z'],
  gem: ['M50 6 79 23 83 56 50 94 17 56 21 23Z','M50 9 37 36 19 55 22 24ZM50 90 63 36 77 25 81 55ZM37 36 63 36 50 9Z','M24 25 48 12 37 32 22 48ZM38 38 60 38 48 62Z'],
  shield: ['M9 25Q28 24 50 8Q72 24 91 25L86 56Q80 78 50 94Q20 78 14 56Z','M50 19Q65 28 80 31Q79 65 50 82Q21 65 20 31Q36 28 50 19','M50 22V77Q28 61 24 34Z'],
  sword: ['M78 13 91 9 87 24 49 66 59 82 48 82 38 72 24 87 15 90 10 84 13 76 29 62 18 52 18 41 34 51Z','M87 14 42 61 49 64ZM21 54 39 58 49 79 37 68 23 84 16 80 32 62Z','M79 16 85 14 39 57 35 54ZM32 63 39 60 37 67Z'],
  arc: ['M86 7Q59 61 8 65L25 70 14 91Q80 78 86 7Z','M80 31Q71 68 27 86L34 68Z','M82 19Q70 53 27 64Q59 53 82 19Z'],
  arrow: ['M48 21 91 9 79 52 71 37 41 67 38 82 11 93 18 82 7 89 19 62 33 59 63 29Z','M89 12 73 34 78 44 80 27 32 76 17 86 26 74Z','M58 22 84 13 66 27 30 62 16 68 21 64 33 62Z'],
  feather: ['M10 94 28 62Q20 20 87 9Q86 34 75 47L60 48 68 55Q60 69 38 70Z','M23 80 78 19 54 49 61 55 38 65Z','M28 55Q30 25 73 15Q42 26 28 55Z'],
  wing: ['M10 83Q36 73 31 41Q62 37 92 7Q92 33 58 45Q75 43 90 31Q85 56 54 61Q71 62 78 55Q71 76 46 76Q56 81 62 79Q41 97 10 83Z','M85 20Q66 45 40 46L36 60 68 50 40 65 57 68 26 82Q34 71 35 45Z','M33 43Q53 37 86 15Q64 41 33 43Z'],
  heart: ['M50 90Q7 60 10 34Q15 2 50 24Q85 2 90 34Q93 60 50 90Z','M80 25Q90 47 49 72L22 56 50 85Q96 48 80 25Z','M19 40Q14 22 35 23L27 31ZM76 24 70 34 55 35Z'],
  drop: ['M50 6Q62 24 77 45C104 87 36 115 19 73Q11 54 29 33Z','M66 39Q83 70 41 85Q89 90 75 54Z','M49 19Q21 49 26 62L37 49Z'],
  heal: ['M37 10H63V37H90V63H63V90H37V63H10V37H37Z','M56 13H61V40H87L80 47H56ZM57 58H87V61H61V87H41L57 78Z','M41 14H48V47H14V41H41Z'],
  flame: ['M35 92Q3 78 18 39L34 52Q18 26 56 5Q47 30 68 40L71 24Q105 72 65 91Z','M22 48Q12 75 37 85Q20 68 22 48ZM53 12Q40 43 72 54Q78 47 75 34Q93 71 65 86Q83 63 56 44Q39 30 53 12Z','M44 88Q28 78 39 57L46 65 48 45Q83 77 57 89L51 74Z'],
  leaf: ['M18 74Q-2 30 49 21Q72 15 84 6Q95 72 49 79L26 78 12 92Z','M15 88 78 18 64 43 77 38 54 54 69 53 42 67 55 70 26 75Z','M22 65Q15 36 51 27Q29 37 22 65Z'],
  tree: ['M36 89 41 65Q-6 68 18 38Q13 23 33 23Q47 -5 66 20Q87 18 84 41Q104 67 58 65L65 84 78 91 54 87 48 92 40 87 24 91Z','M45 83 43 60 25 47 46 53 50 28 56 52 76 42 57 60 57 82Z','M27 30Q29 22 40 29Q45 12 59 20Q47 20 41 36Z'],
  creature: ['M9 12 36 27 52 22 66 27 91 12 79 49 83 61 68 75 62 87 38 87 31 75 17 61 21 49Z','M16 22 32 33 22 38ZM84 22 68 33 78 38ZM24 43 45 53 39 67 50 62 61 67 55 53 76 43 67 64 56 74 51 81 44 74 33 64Z','M27 48 41 55 33 56ZM73 48 59 55 67 56ZM40 69H60L50 75Z'],
  goblin: ['M18 52 6 25 30 36Q50 12 70 36L94 25 82 52 70 55Q70 85 50 86Q30 85 30 55Z','M11 32 27 39 23 49ZM89 32 73 39 77 49ZM26 42 45 50 40 58 30 54ZM74 42 55 50 60 58 70 54ZM32 63Q53 73 68 62L60 76 44 77Z','M30 48 41 53 34 54ZM70 48 59 53 66 54ZM36 73 34 59 43 74ZM64 73 66 59 57 74Z'],
  crown: ['M18 81 8 23 34 47 50 11 66 47 92 23 82 81Z','M20 68H80L78 77H22ZM23 61 14 36 38 60 50 28 62 60 86 36 77 61Z','M50 41 56 54 50 64 44 54ZM24 70H72L34 74Z'],
  horn: ['M8 64Q57 65 63 21L71 10Q91 21 92 48L80 57Q47 84 8 73Z','M68 21Q81 24 87 48L80 52Q68 36 68 21ZM13 70Q46 72 72 50L78 56Q37 81 13 70Z','M28 65Q58 57 60 35L66 43Q54 65 28 65Z'],
  banner: ['M24 93H15V18L20 6 26 17Q38 8 59 19Q74 28 94 20L78 40 89 57Q68 68 52 54Q39 47 24 57Z','M23 24Q40 12 57 25L50 49Q33 41 23 51ZM62 29Q72 34 84 28L73 41 81 53Q73 59 56 51Z','M17 19H21L19 89ZM43 20 48 31 54 34 44 36 39 45 35 35 27 30 36 29Z'],
  crack: ['M7 57 31 46 16 27 41 36 49 8 58 36 84 26 68 47 93 57 60 62 81 75 60 74 69 93 45 75 50 62 30 88 35 67 8 77 34 57Z','M49 22 54 41 75 34 59 48 76 54 52 55 65 67 49 61 31 72 42 56 25 54 40 49 29 36 46 41Z','M47 34 55 48 62 54 49 53 35 55 44 46Z'],
  bell: ['M19 73Q31 63 30 43Q28 25 45 23L46 12H55L57 23Q73 26 71 43Q72 64 84 73L80 81H20ZM41 83Q50 101 59 83Z','M57 28Q72 45 60 56L72 71H30L56 67Z','M35 53Q34 31 47 30L42 51ZM24 74H73L34 78Z'],
  note: ['M37 63V22L88 9V64Q80 87 60 79Q46 62 76 54V32L49 40V72Q38 97 17 88Q3 69 37 63Z','M42 32 85 21V26L44 38V77L27 87 38 76ZM82 34V62L72 74 83 68Z','M16 81Q16 68 32 70ZM58 71Q58 61 72 61ZM41 24 78 16 46 26Z'],
  tower: ['M17 10 31 10 31 25H43V10H57V25H69V10H83V40L74 48V75L84 81V91H16V81L26 75V48L17 40Z','M42 88V65Q50 50 58 65V88ZM22 38H79L70 49H30ZM64 52H71V75L78 81H64Z','M20 15H25V30L60 32H20ZM30 51H38L32 73H30Z'],
  dash: ['M6 42 43 37 43 16 94 50 43 84 43 64 6 58 26 50Z','M11 57 69 51 84 50 48 75 48 60Z','M23 43 48 41 48 27 70 42 53 37 53 48Z'],
  spiral: ['M88 17Q56 6 44 23Q99 24 85 76Q84 56 69 56Q70 98 13 85Q40 82 43 68Q-2 61 18 20Q18 44 31 41Q31 1 88 17Z','M45 28Q87 34 83 61Q67 34 45 43ZM59 57Q60 76 35 83Q49 75 48 60Z','M48 39Q68 43 59 54Q49 71 40 52Q38 43 48 39Z'],
  flask: ['M33 11H67V21H62V40C111 77 71 94 50 92C29 94 -11 77 38 40V21H33Z','M23 59Q34 52 46 58Q62 63 76 58Q93 87 50 87Q11 87 23 59Z','M37 14H61V18H37ZM43 24H48V44L29 55 43 42ZM28 62 37 61 29 75Z'],
  boot: ['M9 15H56L50 50 72 61Q91 56 91 79L68 88 36 80 16 89 10 70 20 51Z','M17 31 52 24 49 36 21 44ZM20 49 49 45 42 58 25 63ZM17 80V71L66 79 86 71 86 78 67 84 35 76Z','M14 19H47L17 26ZM30 64 49 54 59 58Z'],
  scroll: ['M21 16H77Q96 19 90 39H78V70Q80 87 62 88H15Q3 84 10 66H18V32Q15 23 21 16Z','M27 22H68Q80 23 80 35H72V74Q70 87 60 81L58 66H26ZM12 69H54L56 78H14Z','M33 31H62L32 37ZM33 42H66L32 48ZM33 53H58L32 59Z'],
  anchor: ['M46 30C25 20 37 5 50 5S75 20 54 30V38H69V47H54V75Q70 69 72 58L65 57 90 48 87 73 79 66 50 94 21 66 13 73 10 48 35 57 28 58Q30 69 46 75Z','M46 16Q50 9 55 16Q56 24 50 23Q44 23 46 16ZM51 32V85L74 68 54 79Z','M34 41H61L36 44ZM48 31H51L48 74Z'],
  glass: ['M21 10H79V19H74Q74 39 57 50Q74 60 74 81H79V90H21V81H26Q26 62 44 50Q26 39 26 19H21Z','M34 22H66Q62 40 50 47Q38 40 34 22ZM34 78Q38 60 50 53Q62 60 66 78Z','M36 28H63L50 42ZM50 63 64 77H36ZM25 14H72L26 17Z'],
  bow: ['M8 12Q39 21 58 46L89 10 91 40 78 34 55 54 65 66 53 88 45 84 53 68 46 61 27 75 31 92 8 91 13 69 23 71 41 55Q32 35 8 12Z','M23 22 50 49 45 53ZM84 18 24 81 17 79Z','M18 18 44 46 30 23ZM86 16 84 31 78 28Z'],
  magnet:['M13 44V11H37V49Q50 83 63 49V11H87V44Q87 90 50 90Q13 90 13 44','M16 35H34V50Q48 92 68 50V35H84V48Q80 83 52 85Q15 84 16 45Z','M16 15H34V29H16ZM66 15H84V29H66Z'],
  wave:['M4 78Q25 74 29 43Q43 -2 88 29Q67 23 62 40Q62 54 79 48Q78 69 52 67Q77 78 96 57Q81 93 47 84Z','M24 78Q36 66 37 45Q46 24 67 20Q34 55 59 70Q45 71 42 63L35 77Z','M34 44Q45 6 80 26Q44 21 34 44Z'],
  bomb:['M64 27 74 14 85 25 74 37Q99 65 65 86Q29 103 12 66Q4 22 47 24Z','M16 58Q34 86 72 64Q61 86 38 83Q17 78 16 58Z','M20 53Q22 30 47 30L41 40ZM73 21 81 26 71 30Z'],
  fang:['M15 21Q37 33 64 9Q94 44 67 71Q62 85 25 92Q66 59 15 21Z','M61 14Q92 64 35 86Q72 58 61 14Z','M26 29 52 25 43 43Z']
};

// Compositions are back to front: motif, x, y, scale %, rotation °, accent.
const wings=[['wing',27,45,-60],['wing',73,45,60]];
const pack=name=>[[name,25,39,53],[name,75,39,53],[name,50,60,83,0,1]];
const inset=(base,seal)=>[base,[seal,50,48,48,0,1]];
const cross=(name)=>[[name,50,50,-98],name];
const pair=(name)=>[[name,47,33,76],[name,54,66,76,0,1]];
const fan=name=>[[name,30,43,78,-36],[name,70,43,78,36],[name,50,40,80,0,1]];
const emblems={
  'blue-storm':['orbit','bolt'],forcefield:['orbit',['shield',50,47,78]],'spirit-warriors':pack('spirit'),
  'rift-step':['spiral',['star',50,49,62,12,1]],
  'dragon-flight':[...wings,['dragon',50,52,74,0,1]],'flame-ring':['orbit','flame'],
  'dragon-shield':inset('shield','flame'),'sky-cleave':pair('arc'),
  'healing-tree':['tree',['heal',50,36,44,0,1]],treants:inset('tree','creature'),bear:'bear',wolves:pack('creature'),
  'rose-light':['rose',['heal',50,50,62,0,1]],inspire:[...wings,['heart',50,53,57,0,1]],
  sanctuary:[...wings,['shield',50,57,66,0,1]],'seraph-lance':['star','sword'],
  'venom-arrow':['arrow',['drop',70,62,49,0,1]],'fan-arrows':fan('arrow'),
  'stun-bomb':['bomb',['crack',76,24,50,0,1]],'long-shot':['sight','arrow'],
  'shield-bash':['dash',['shield',34,50,80,9,1]],'amethyst-guard':inset('tower','gem'),
  'rampart-rush':['tower',['dash',55,62,94,0,1]],'royal-quake':['crack',['crown',50,37,74,0,1]],
  heartseeker:['heart','sword'],'cinder-dash':[['flame',42,46,102,-70],['dash',58,48,86,0,1]],
  'execution-cut':cross('sword'),'flicker-strike':['spiral','sword'],
  'glacial-sweep':['snow','arc'],wingburst:['wing',['star',29,54,47,0,1]],
  'northern-inspire':[...wings,['snow',50,53,63,0,1]],winterfall:'snow',
  screwshot:[['gear',37,63,71],'arrow'],'bolt-sentry':inset('tower','bolt'),
  'shock-mine':inset('bomb','bolt'),overclock:inset('gear','flame'),
  anchorline:'anchor','sea-legs':['wave',['boot',55,39,72,-8,1]],
  undertow:['spiral',['wave',50,63,90,0,1]],'captains-wake':['wave',['anchor',51,43,79,-17,1]],
  'split-shot':[['bullet',34,50,91,-25],['bullet',66,50,91,25,1]],
  sidestep:[['dash',42,33,-76],['dash',58,66,76,0,1]],'steady-aim':'sight','silver-volley':fan('bullet'),
  hourhand:inset('dial','bolt'),'time-ward':inset('shield','dial'),unwind:inset('spiral','dial'),
  'borrowed-seconds':['orbit','glass'],'rail-spike':['bolt',['bullet',52,48,110,47,1]],
  'scrap-barrier':inset('shield','gear'),'polarity-pulse':'magnet','lodestone-storm':inset('gear','magnet'),
  'piercing-note':['note',['star',23,34,42,0,1]],'sheltering-chime':inset('shield','bell'),
  skipbeat:['dash',['note',37,46,87,0,1]],'grand-finale':[...wings,['note',51,52,81,0,1]],
  'spore-dart':['rose','arrow'],'bramble-bed':fan('leaf'),'marsh-remedy':inset('leaf','heal'),'bloom-tide':'rose',
  'bronze-peal':'bell','bell-guard':inset('bell','shield'),'clapper-charge':['dash',['bell',33,49,78,-20,1]],
  'great-silence':['crack',['bell',50,46,83,0,1]],'returning-quill':['orbit','feather'],'wing-vault':'wing',
  slipstream:pair('feather'),'gale-cross':cross('feather'),
  'facet-bolt':[['gem',57,42,102,45],['star',28,71,48,0,1]],'mirror-veil':[['gem',33,52,71,-18],['gem',66,46,75,18,1]],
  'glass-fault':fan('gem'),'spectrum-cross':[['star',50,50,118,45],['star',50,50,86,0,1]],
  'call-horde':[['goblin',32,32,55,0,1],'horn'],'warlord-command':['banner',['goblin',52,34,45,0,1]],
  'kings-landing':['crack',['goblin',50,39,86,0,1]],'great-horde':[['banner',50,33,80],...pack('goblin')],
  // Armor, legendary gear and shared talent motifs
  dagger:'sword',blade:'sword',crystal:'gem',hourglass:'glass',sun:'star',seed:'leaf',lens:'sight',wick:'flame',
  vial:inset('flask','drop'),rime:'snow',plate:'shield',tome:inset('scroll','bolt'),well:'wave',greaves:['wing','boot'],
  gauntlet:inset('gear','sword'),censer:inset('bell','flame'),totem:'tree',sickle:'arc',journal:'scroll',
  contract:inset('scroll','crown'),brazier:['flame',['crown',50,70,64,0,1]],mask:'creature',compass:'dial',
  aegis:inset('shield','star'),greatsword:cross('sword'),scepter:['sword',['gem',69,29,58,0,1]],
  eternity:['spiral','glass'],font:inset('wave','star'),wings:[...wings,['gem',50,59,50,0,1]],
  crossbow:['bolt','bow'],staff:['sword',['tree',67,32,67,0,1]],relic:inset('gem','drop'),
  codex:inset('scroll','gem'),ransom:inset('crown','coin'),inferno:['flame',['heart',51,60,62,0,1]],
  pandemic:inset('gear','flask'),dominion:inset('crown','snow'),
  'horde-crown':[['goblin',50,59,89],['crown',50,27,66,0,1]],'phoenix-heart':[...wings,['flame',50,52,86,0,1]],
  conquest:'banner','radiant-standard':inset('banner','star'),'hunter-moon':inset('sight','creature'),
  'ice-mail':inset('shield','snow'),'wild-court':inset('tree','crown'),orchid:'rose',wilt:inset('crown','leaf'),
  storm:'bolt',range:'sight',mana:'drop',cooldown:'dial',lifesteal:inset('heart','fang'),damage:'sword',
  blink:'spiral',field:inset('orbit','shield'),health:'heart',slash:'arc',hunt:'sight',speed:'boot',
  fortress:'tower',treant:'tree',wolf:'creature',lance:'sword',haste:'dash',poison:'flask',arrows:fan('arrow'),
  bash:'shield',charge:'dash',quake:'crack',execute:cross('sword'),ambush:'spiral',frostblade:['snow','sword'],
  rally:'banner',snowflake:'snow',area:'orbit',cone:'wave','prism-mirror':'gem'
};
// A passive receives a compass rim. A hero's passive and an active ability
// can share an engine icon name while depicting different things.
const passives={
  'Azure Conduit':inset('gem','bolt'),'Kindled Claws':[['flame',45,50,98],['arc',74,52,71,0,1]],
  'Wild Bond':inset('heart','leaf'),Devotion:inset('heart','heal'),
  'Marked Quarry':['sight',['fang',52,50,67,0,1]],'Resolute Counter':['sword',['shield',40,62,72,0,1]],
  'Cinder Opening':['flame','sword'],'Winter Rhythm':inset('dial','snow'),
  'Field Mechanic':inset('gear','heal'),'Saltwater Resolve':inset('shield','wave'),
  'Six-Round Rhythm':inset('gear','bullet'),'Perfect Timing':'dial',
  'Scrap Orbit':inset('orbit','gear'),'Three-Note Score':'note',
  'Field Remedy':inset('flask','heal'),'Bronze Refrain':inset('bell','star'),
  Tailwind:'feather',Refraction:'gem','Strength in Numbers':'goblin'
};
const mythics={
  sunbreaker:['star','sword'],'void-star':['spiral',['gem',67,34,69,16,1]],
  'second-dawn':inset('glass','star'),sanctuary:inset('shield','heart'),
  cloudstep:[...wings,['boot',49,57,62,0,1]],arclight:['bow',['bolt',71,48,70,0,1]],
  aurora:['rose',['star',50,50,72,0,1]],executioner:['sight','arc'],
  leviathan:inset('gem','sight'),caldera:['crack','flame'],adder:['fang',['drop',27,54,52,0,1]],
  permafrost:['snow',['gem',50,52,53,0,1]]
};
Object.assign(carvings,{
  bullet:['M31 69V31Q49 -12 69 31V69ZM31 75H69V88H31Z','M56 18 64 32 64 65 53 65ZM34 79H65V82H34Z','M37 35 47 17 41 59 37 63Z'],
  dragon:['M4 61 31 35 26 12 44 28 91 9 70 31 94 32 76 42 88 56 67 52 79 90 43 81 53 58 35 73 28 69 17 80Z','M67 26 43 41 21 49 35 45 39 54 61 45 56 63 69 80 62 44ZM10 61 17 67 23 60Z','M38 41 56 32 44 45ZM56 67 61 76 51 77Z'],
  bear:['M16 40Q3 32 16 18Q25 11 34 21Q50 14 66 21Q75 11 84 18Q97 32 84 40L88 65 66 85 34 85 12 65Z','M23 39 43 46 39 53 30 50ZM77 39 57 46 61 53 70 50ZM38 61Q50 56 62 61L50 74Z','M20 38 26 25 43 23 32 28ZM41 63H52L47 67ZM35 69 41 76 38 79Z'],
  spirit:['M13 86Q24 76 20 53Q14 18 51 12Q82 13 82 51Q77 67 87 77L64 72 58 87 45 72Z','M28 37Q55 45 74 36Q70 67 50 67Q31 66 28 37Z','M33 44 45 49 40 56ZM69 44 57 49 62 56ZM24 33Q29 18 52 16Z']
});
const pathCache=new Map();
function path(d){
  if(!pathCache.has(d))pathCache.set(d,new Path2D(d));
  return pathCache.get(d);
}
function hueOf(color){
  if(!/^#[a-f\d]{6}$/i.test(color))return 190;
  const [r,g,b]=color.slice(1).match(/../g).map(s=>parseInt(s,16));
  const max=Math.max(r,g,b),delta=max-Math.min(r,g,b);
  return delta===0?207:60*(max===r?(g-b)/delta:max===g?2+(b-r)/delta:4+(r-g)/delta);
}
function stops(grad,colors){
  colors.forEach((color,i)=>grad.addColorStop(i/(colors.length-1),color));return grad;
}
function draw(canvas,kind,obj){
  const c=canvas.getContext('2d');
  const passive=kind==='passive', gear=kind==='item', talent=kind==='talent';
  const key=obj.id||obj.name||obj.icon||'',seed=[...key].reduce((n,ch)=>(31*n+ch.charCodeAt())>>>0,19);
  const primary=hueOf(obj.color)+(talent?seed%45-22:0), accent=primary>25&&primary<75?194:43;
  const hsl=(h,l,s=92)=>'hsl('+h+','+s+'%,'+l+'%)';
  const sigil=(passive&&passives[obj.name])||(gear&&mythics[obj.id])||emblems[obj.id]||emblems[obj.icon]||obj.icon||'star';
  const objects=typeof sigil==='string'?[sigil]:sigil;
  c.save();c.scale(canvas.width/100,canvas.height/100);
  c.lineJoin='round';c.lineCap='round';
  const circle=(x,y,r,fill,outline,width=2)=>{
    c.beginPath();c.arc(x,y,r,0,2*Math.PI);
    if(fill){c.fillStyle=fill;c.fill();}
    if(outline){c.strokeStyle=outline;c.lineWidth=width;c.stroke();}
  };
  const stroke=(d,color,width=2)=>{c.strokeStyle=color;c.lineWidth=width;c.stroke(path(d));};
  const fill=(d,color)=>{c.fillStyle=color;c.fill(path(d));};
  c.fillStyle=stops(c.createRadialGradient(48,45,0,52,52,64),[hsl(primary,61),hsl(primary+7,39,81),hsl(primary+19,20,71),'#050b18']);c.fillRect(0,0,100,100);
  c.save();c.translate(50,50);c.rotate(seed%127);c.globalAlpha=.22;
  for(let i=0;i<12;i++){c.rotate(Math.PI/6);fill('M0 -23 10 -71 -5 -68Z',i%2?hsl(primary-30,65):'#021735');}
  c.restore();
  circle(50,50,42,null,'#ffffff48',1);
  if(passive||gear&&obj.tier>=4)circle(50,50,39,null,'#ffdc7ca8',2);
  function stamp(name,x=50,y=50,size=99,angle=0,contrast=false){
    c.save();c.translate(x,y);c.rotate(angle*Math.PI/180);c.scale(size/100,Math.abs(size)/100);c.translate(-50,-50);
    const hue=contrast?accent:primary;
    const metal=stops(c.createLinearGradient(12,10,65,84),['#ffffff',hsl(hue-4,86),hsl(hue,59),hsl(hue+10,81)]);
    const ink=hsl(hue+29,11,73), shadow=hsl(hue+(hue>10&&hue<80?-26:19),30,86),light='#ffffef';
    if(['coin','sight','orbit','gear','dial'].includes(name)){
      const open=name==='sight'||name==='orbit';
      if(name==='gear'){
        c.save();c.translate(50,50);
        for(let i=0;i<8;i++){c.rotate(Math.PI/4);fill('M-9 -31V-45H9V-31Z',metal);}
        c.restore();
      }
      circle(50,50,35,open?null:shadow,ink,12);circle(50,50,35,null,metal,7);
      if(name==='dial')stroke('M50 23V50L66 61',light,7);
      if(name==='sight'){
        stroke('M50 5V28M50 95V72M5 50H28M95 50H72',light,6);
        circle(50,50,7,light,ink);
      }
      if(name==='coin')stamp('star',50,50,58,0,true);
      if(name==='orbit')stamp('star',77,24,43,0,true);
    }else if(name==='snow'||name==='rose'){
      c.save();c.translate(50,50);
      for(let i=0;i<6;i++){
        c.rotate(Math.PI/3);
        if(name==='rose') {fill('M0 0Q-31 -37 0 -45Q31 -37 0 0Z',metal);fill('M0 -5 -5 -29 0 -41Z',shadow);}
        else{
          const branch='M0 0V-43M-12 -35L0 -24 12 -35';
          stroke(branch,shadow,10);stroke(branch,light,5);
        }
      }
      c.restore();circle(50,50,10,metal,shadow,4);
    }else{
      const [base,shade,rim]=carvings[name]||carvings.gem;
      stroke(base,ink,6);fill(base,metal);fill(shade,shadow);
      stroke(base,hsl(hue,89),1.5);fill(rim,light);
    }
    c.restore();
  }
  if(passive||talent&&obj.evolution){
    stamp('star',50,50,110,45,true);
    circle(50,50,33,hsl(primary,20),hsl(accent,69),3);
    c.save();c.translate(14,14);c.scale(.72,.72);
  }
  for(const entry of objects)typeof entry==='string'?stamp(entry):stamp(...entry);
  if(passive||talent&&obj.evolution)c.restore();
  for(let i=0;i<6;i++) {
    const angle=seed%91+i*Math.PI/3;
    stamp('star',50+41*Math.cos(angle),50+41*Math.sin(angle),i%3===0?17:8,0,true);
  }
  c.beginPath();c.roundRect(1.5,1.5,97,97,9);
  c.strokeStyle=stops(c.createLinearGradient(0,0,20,97),['#fffadc',hsl(gear||passive?accent:primary,70),hsl(primary+20,22),'#d8c18a']);c.lineWidth=3;c.stroke();
  c.restore();
}

// Bounded cache for frequently repainted previews. Avoid generating data URLs.
const iconCache=new Map();
export function paintIcon(canvas,kind,obj){
  const width=canvas.width>=128&&canvas.width===canvas.height?canvas.width:128;
  if(canvas.width!==width||canvas.height!==width)canvas.width=canvas.height=width;
  const key=[width,kind,obj.id||obj.name,obj.icon,obj.color].join(':');
  let tile=iconCache.get(key);
  if(!tile){
    tile=document.createElement('canvas');tile.width=tile.height=width;draw(tile,kind,obj);
    if(iconCache.size>=128)iconCache.delete(iconCache.keys().next().value);
    iconCache.set(key,tile);
  }
  canvas.getContext('2d').drawImage(tile,0,0);
  return canvas;
}

// Keep each hero's plan independent of active game state. A stored suggestion
// is never applied automatically, even if all seven levels have been planned.
const plans=new Map();
const planKey=id=>'mania.legends.talents.'+id;
export function getTalentPlan(heroId){
  if(!plans.has(heroId)){
    let saved;
    try{saved=JSON.parse(localStorage.getItem(planKey(heroId)));}catch{}
    const entries=Object.entries(saved??{}).filter(([level,id])=>/^(3|5|8|10|12|15|18)$/.test(level)&&typeof id==='string');
    plans.set(heroId,Object.fromEntries(entries));
  }
  return {...plans.get(heroId)};
}
export function setTalentPlan(heroId,level,choiceId){
  const result=getTalentPlan(heroId);
  if(choiceId)result[level]=choiceId;
  else delete result[level];
  plans.set(heroId,result);
  try{localStorage.setItem(planKey(heroId),JSON.stringify(result));}catch{}
  return result;
}
