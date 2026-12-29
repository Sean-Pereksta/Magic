// Each line is one hand-drawn pixel mascot and four named regiments. Initials
// before each name select a costume below. Dots are transparent stitches.
const houses = [
  // Duck, cat, pizza, pig, fried egg
  ['...YYYYY/..YWWYYYY/..YYKYYKY/..YYYOOOO/.Y.YYYoo/YYYyYYYYYY/YyyYYYYYYYY/.YYYYYYYYy/..yyyyyyy', 'CThe Quackening','PDuck Buccaneers','DFowl Play','HDuck and Cover'],
  ['.W.......W/.WW.....WW/.WPWWWWWPW/.WWWWWWWWW/WWKWWWWWKWW/WWWwwPwwWWW/.WWWKWKWWW/..wwwwwww/...Ww.Ww','MThe Purrgeoisie','NClaw and Order','WCatnip Coven','UNoise Complaints'],
  ['SSSSSSSSSSS/TooTooooToT/.YYYRRYYYY/.YRRYYYRRY/..YRYYRRY/..YKYYYKY/...YYKYY/....YRY/.....YY/.....y','SPizza Witnesses','DCrust Issues','MUpper Crust','PSlice Raiders'],
  ['.PP.....PP/.PpPPPPPpP/WPPPPPPPPPW/WWPKPPPKPWW/.WPPpppPPW/.PPSPSPSPP/..PPpppPP/...PPPPP/...pP.Pp','AWhen Pigs Fly','VHam Hammers','BHam Air','CFine Swine'],
  ['...WWWW/...WWWWWW/.WWYYYYYWW/.WYYYYYYYWW/WWYKYYYKYWW/WWYYYOYYYWW/WWWYYYYYWW/.WWWWWWWWW/..wwwwww','HEggs Benedict','ASunny Side Up','FOver Hard','XUnidentified Fry'],
  // Frog, banana, ghost, toaster, sock
  ['.GGG...GGG/GWWWGGGWWWG/GWKWGGGWKWG/GWWWGGGWWWG/.GGGGGGGGG/.GKKKKKKKG/..gSSSSSg/.ggSSSSSgg/GG..ggg..GG','CHis Toad Highness','UAmphibian DJs','HToad Patrol','WAbracatoadbra'],
  ['.......TT/.......YY/.......YY/......YYY/.....YYYY/T..YYYYYy/TYYYYYYY/.YYYYYyy/..yyyy','PSplit Decisions','BSlippery Pilots','NPeel Team Six','FRipe for Revenge'],
  ['...WWWWW/..WWWWWWW/.WWWWWWWWW/.WWKWWWKWW/.WWKWWWKWW/.WWWWPWWWW/.WWWWWWWWW/.WWWWWWWWW/.WW.WWW.WW/.W...W...W','MBoo Holdings','JParty Poltergeists','AGhosted Again','NSheet Ninjas'],
  ['..ooooooo/..oSSSSSo/.DDDDDDDDD/.wWWWWWWWw/.wKKWWWKKwD/.wWWWPWWWwY/.wwwwwwwww/.DDDDDDDDD/..KK...KK','FMostly Toast','SToast Roast','XSmart Appliances','BPop-Up Squadron'],
  ['.....WWWWW/.....RRRRR/.....WWWWW/.....RRRRR/.....WKWWW/.....WWWWR/.WWWWWWWWR/RWWWWWWWW/RWWWWWWW/.wwwwww','WHaunted Socks','PLost in Laundry','JToe Jam Band','DSmells Like Trouble'],
  // Prawn, pickle, poop, mushroom, forklift
  ['....RRRR/..RRPPPPRR/.RPPRRRPPR/RPPR...RPPP/RRR..P.PKPP/.RPR.PPPPPP/..RPPRRRR/...RRR.RR/..PP.PP','HPrawn Patrol','PShrimpwrecked','SScampi Stampede','BCrustacean Station'],
  ['...GGGGG/..GGLGGGg/..GGGGgGg/..GKGgGKg/..GGGGGGg/..GgKKKGg/..GGGGgGg/..gGLGGGg/...ggggg','HThe Last Pickles','CBig Dill Energy','NDill or Be Dilled','MBrine Brokers'],
  ['.....T/....TTT/...TooTT/..TTTTTTT/..oTTTTTT/.TWWTTTWWT/.TWKTTTKWT/TTTTWWTTTTT/ToTTTTTTTTT/.TTTTTTTTT','CNumber Two','PStern Deposits','FHot Mess Express','ASacred Dung'],
  ['...RRRRR/..RWWRRRR/.RRWWRRWWR/RWWRRRRWWRR/RRRRRRRRRRR/.oooooooooo/...SSSSS/...SKSKS/...SSSSS/....TTT','SFungi Buffet','WSpore Sorcery','HMorel Support','DBad Morels'],
  ['.YYYYYY..D/.Y...Y...D/.Y.K.Y...D/.YKKKY...D/YYYYYYYY.D/YKYKYKYY.D/YYYYYYYY.DD/.KK..KK..DD/.wK..wK','HForklift Certified','MLift Management','FFast and Forklift','NStealth and Safety'],
  // Octopus, bee, snail, crab, dog
  ['...PPPPP/..PPPPPPP/.PPPppPPPP/.PPKPPPKPP/.PPPPoPPPP/..PPPPPPP/P.PP.P.PP.P/PP.P.P.P.PP/...P.P.P','CEight Tiny Crowns','PInk and Plunder','UTentacle Techno','XSpace Calamari'],
  ['.WWW...WWW/.WWW...WWW/..wYYYKw/.YYKYYKYY/YYKKYYKKYY/YKKYYYKKYY/.YYKYYKYY/..YYYYYYY/....KKK','CHive Nobility','UBass Buzzers','VBeezerkers','HBuzz Cut Brigade'],
  ['.W.W/.K.K..oooo/.G.G.oyyyyo/.GGG.ooyyyo/.GGGoyyooyo/.GKGoyyoyyo/.GGGoyyyyyo/.GGGGooooGG/.ggggggggg','BTurbo Snails','MExpress Escargot','HSlow Response','JLate to Everything'],
  ['R.R.....R.R/RRR.....RRR/.R.WW.WW.R/.R.WK.WK.R/..RRRRRRR/.RRRooRRRR/R.RRRRRRR.R/.R.RR.RR.R/R..R...R..R','PSideways Pirates','SButter Diplomacy','CCrabinet Ministers','DClawful Intent'],
  ['.TTTTTTTTT/TTooSSSooTT/TTSSSSSSSTT/TTSKSSSKSTT/TTSSSSSSSTT/.SSWWKWWSS/..SWWWWWS/...S.P.S/.....p','HGood Boys Only','PSalty Dogs','NUnleashed Agents','UBark Side Radio'],
  // Avocado, cactus, chicken, alien, fish
  ['....GGG/...GSSSG/..GSSSSSG/..GSKSKSG/.GSSSSSSSG/.GSTTTTTSG/.GSToTTTSG/.GSSTTTSSG/..GGGGGGG','SGuac This Way','MPit Bosses','ASaint Avocado','FExtra Spicy'],
  ['....GGG/...GGLGg/...GGGGg/G..GKGKKg.G/G..GGGGg.G/GGGGGGGggG/.ggGGGGggg/...GGLGg/...ggggg/..ooooooo','YPrickle Posse','RFree Hugs','DSharp Objects','XDesert Visitors'],
  ['....R.R/...RRRRR/..WWWWWWW/.WWWWWWWWW/.WWKWWWKWW/.WWWOOOWWW/..WWWRWWW/..wwwwwww/...O...O','VHen Vikings','SEmergency Nuggets','CHis Peckness','FFried Knights'],
  ['...CCCCC/..CCCCCCC/.CCCCCCCCC/CCKKCCCKKCC/CCKKCCCKKCC/CCCCCCCCCCC/..CCKKKCC/...CCCCC/....CCC','XDefinitely Human','MMartian Auditors','UArea Fifty-Funk','PAlien Looters'],
  ['....BBCC/..CCCCCCC/.CCCCCWWCC/CCCCCCWKCCW/..CCCWWCCCW/..BBBBBBBBW/.B...BBB..W/B....BB','PReef Thieves','SFriday Special','BEmergency Flounder','UHeavy Bass'],
  // Robot, shark, walrus, bear, raccoon
  ['.....Y/.....D/.DDDDDDDDD/.wWWWWWWWw/CwKKWWWKKwC/CwCCWWWCCwC/.wWWWWWWWw/.wKDKDKDKw/.DDDDDDDDD','XInput Required','HCaps Lock Corps','MOffice Printers','FOverclocked'],
  ['.....B/....BBB/...BBCCB/..BBBBBBB/.BBKBBBKBB/.BBRRRRRBB/..RWRWRWR/..RRWRWRR/...WWWWW','PLoan Sharks','DSharks and Wreck','VHammerhead Horde','CGreat Bite Sharks'],
  ['...TTTTT/..TooTTTT/.TTKTTTKTT/.TSSSKSSST/TTSSSSSSSTT/.TWToooTWT/..WTTTTTW/..W.....W/..W.....W','MThe Moustache Tax','VTusk Force','HWalrus Watch','ATusks of Glory'],
  ['.TTT...TTT/ToooTTToooT/.TTTTTTTTT/.TTTTTTTTT/.TTKTTTKTT/.TTTSSSTTT/.TTSKKKSTT/..TTSSSTT/...TTTTT','BBearly Airborne','YOutlaw Teddies','CBear Necessities','NGrizzly Business'],
  ['DD.......DD/DwDDDDDDDwD/.DDwwwwwDD/.wKKwwwKKw/wwKWKKKWKww/.wKKwwwKKw/..wWWKWWw/...wWWWw/....DDD','PTrash Pirates','NBin Bandits','MRefuse Collectors','CSir Rummage'],
  // Bread, taco, sushi, ice cream, cheese
  ['.ooooooooo/oSSSSSSSSSo/oSWWSSSSSSo/.oSSSSSSSo/.oSKSSSKSo/.oSSSSSSSo/.oSSKKKSSo/.oSSSSSSSo/.ooooooooo','SBread Winners','MThe Loafers','BUnbreaded Flight','FKnight Toast'],
  ['....GGG/...GGRGoR/.GGRRGGoGG/.YYYYYYYYY/YyyyyyyyyyY/YyKyyyyyKyY/YyyyyKyyyyY/YYYYYYYYYYY/ooooooooooo','YTaco Outlaws','SGuerrilla Grill','FHot Shell Shock','CThe Taco Court'],
  ['..KKKKKKK/.KWWWWWWWK/KWWWGGGWWWK/KWPRRRRRPWK/KWWRRRRRWWK/.KWWWWWWWK/.DKKKKKKKD/.DDKDDDKDD/..DDDDDDD','NRoll Assassins','PRaw Deal','SSoy Division','UMaki Mixers'],
  ['...PPPPP/..PWPPPPP/.PPPKPPPKP/.PPPPPPPPP/..PooPoooP/...oSySo/...oySyo/....oyo/....Sy/.....o','WCold Spells','JSprinkle Trouble','FThe Meltdown','ASundae Saints'],
  ['.....YYY/...YYyoYY/..YyoYYYYY/.YYYYYYYYYY/YYoooooooyo/YyYyyoyYyyo/YyKyyyKyyyo/Yyyyoyyyyyo/ooooooooooo','CThe Big Cheese','PBrie Booters','MMature Cheddar','VEdam Raiders'],
  // Penguin, owl, bunny, panda, bat
  ['...DDDDD/..DKKKKKD/..KWWKWWK/.DKWKWKWKD/.DKWWoWWKD/DDKWWWWWKDD/D.KWWWWWK.D/..DKWWWKD/..OO...OO','HFrost Patrol','MBlack Tie Birds','BPenguin Airlines','PThe Ice Breakers'],
  ['T.........T/TTTTTTTTTTT/ToooTTToooT/TWWWTTTWWWT/TWKWTTTWKWT/TWWWToTWWWT/.TTTToTTTT/..TSSSSST/...TTTTT','WWho Goes There','PNight Watch','UWho Let the DJs In','MOwl Accountants'],
  ['.WW.....WW/.WPW...WPW/.WPW...WPW/..WWWWWWW/.WWWWWWWWW/.WWKWWWKWW/.WWWWPWWWW/..WWWWWWW/...wwwww','JHop Til You Drop','NCarrot Commandos','CBunny Barons','BFloppy Air Corps'],
  ['.KKK...KKK/KKKKWWWKKKK/.WWWWWWWWW/WWKKWWWKKWW/WKKWWWWWKKW/WWKKWWWKKWW/.WWWKKKWWW/..WWWWWWW/...wwwww','SBamboo Buffet','HBlack Eye Battalion','RPolite Pandas','MEats Shoots Leaves'],
  ['...V...V/..VVVVVVV/VVVVVVVVVVV/VVVYVVVYVVV/V.VVVpVVV.V/...VVVVV/....W.W/....V.V','DNight Shift','PBat Tax','USonic Boomers','WThe Batsmiths'],
  // Slime, bomb, pineapple
  ['.....C/....CCC/...CCCCC/..CWWCCCC/.CWWCCCCCC/.CCKCCCKCC/CCCCCCCCCCC/CCCCKKKCCCC/..BBBBBBB','XGalactic Goo','WHocus Mucus','JThe Jelly Jamboree','HSlime and Punishment'],
  ['.......Y/.....TT/...DDDDD/..DwwDDDD/.DwDDDDDDD/.DDWDDDWDD/.DDDKKKDDD/..DDDDDDD/...KKKKK','FShort Fuses','HBomb Disposal','PTicking Loot','JSurprise Party'],
  ['....GG.G/...gGGGg/..ggGGGgg/..YYYYYYY/.YyYyYyYyY/.YYKYYYKYY/.YyYyYyYyY/.YYYKKKYYY/..yyyyyyy','CTropical Royalty','SPizza Crimes','NPineapple Ambush','YFruit Frontier'],
  // Capybara, dinosaur, whale
  ['.TTT...TTT/.oTTTTTTTo/..TTTTTTT/.TTTTTTTTT/.TTKTTTKTT/.ToooooooT/..oKoooKo/..ooooooo/...TTTTT','AChill Capybaras','CCapybara Cabinet','UCapybara FM','YRodent Rodeo'],
  ['....GGGGGG/...GGLGGGGG/...GGGKGGGG/..GGGGGGGGG/..GGGWWWW/G.GGGG/GGGGGGGGGG/.GGGGGGG/..GG..GG','VJurassic Jerks','FExtinction Event','BTiny Arms Airshow','MAncient Investors'],
  ['..C..C/..CCCC/....C/.BBBBBBB..B/BBBBCCBB.BB/BWKBBBBBBBB/BBBBBBBBBB./.WWWWWWWW/..wwwwww','PBlubber Bandits','UWhale Song Radio','CWhale of a King','BWhale Mail'],
  // Potion, coffee, carrot, rubber boot
  ['....ooo/....SSS/...wwwww/....W.W/...W...W/..WPPPPPW/.WPWPpPPPW/.WPPPKPPPW/..wwwwwww','WQuestionable Potions','FUnstable Mixtures','XLab Accident','SForbidden Soup'],
  ['...w..w/..w..w/.WWWWWWWWW/.WTTTTTTTW/..WWWWWWW.W/..WKWWWKW.W/..WWWPWWWW/..wwwwwww/.WWWWWWWWW','MCaffeinated Suits','NDecaf Intruders','SRoast Masters','FTriple Espresso'],
  ['.G...G/.GG.G.G/..GGGGG/...OOO/..OYOOOO/..OOKOKO/..OOOOO/..OoOO/..OO/..o','VRoot Raiders','CHigh-Carrot Court','XRabbit Experiments','HOrange Alert'],
  ['.YYYYYY/.yYYYYy/.yYYYYy/.yKYYKy/.yYYYYy/.yYYYYYYY/.yYYYYYYYYY/.yyyyyyyyyy/.KKK.KKKKKK','YMuddy Boots','HBoot Camp','PThe Booty Crew','RThese Boots Walk']
]

const hats = {
  C:'..Y..Y..Y/..yYYWYYy/..yYYRYYy/..yyyyyyy/..YYYYYYY',
  P:'...DDDDD/..DDWKWDD/.DDDDWDDDD/DDDDWKWDDDD/..RRRRRRR',
  D:'.R.......R/.RR.....RR/.oR.....Ro/.oRR...RRo/..RRRRRRR',
  H:'...GGGGG/..GLGGggG/.GLGGGGGgG/.GGggGGGGg/ggggggggggg',
  M:'...DDDDD/...DwDDD/...DwDDD/...RRRRR/.LLLLLLLLL',
  N:'.....D/...DDDDD/..DDDDDDD.R/.RRRRYRRRRR/RRRRRRRRR.R',
  W:'......V/....VVV/...VYVVV/..VVVVYVV/.VVVYVVVVV/VVVVVVVVVVV',
  U:'...YYYYY/..Y.....Y/.y.......y/y.........y/y.........y/YY.......YY/Yy.......yY/Yy.......yY',
  S:'..WW.WW.W/WWWWWWWWWW/WwWWWWwWWWW/..WWwWWwW/..wwwwwww',
  A:'...YYYYY/.YY.....YY/.YY.....YY/...YYYYY',
  V:'W.........W/W...YYY...W/WW.DDYDD.WW/.WDDDYDDDW/.yyyyyyyyy',
  B:'..RR...RR/...RR.RR/.....Y/...RRRBB/..RRRRBBB/.YYYYYYYYY',
  F:'.....R...R/..R.RR..RR/..RORR.RR/.RROOOROR/.ROYYOOOR/..YYYYYOO',
  X:'.G.......G/GGG.....GGG/.G.......G/..g.....g/...ggggg',
  J:'.....P/....PYP/....YRY/...RRRRP/...CCCCC/..YYPPPYY',
  Y:'...ooooo/..ooSSooo/..ooooooo/T.TTTTTTT.T/oOOOOOOOOOo',
  R:'..PP...PP/.PppP.PppP/.PPPRRRPPP/.PpP.R.PpP/..P.....P'
}
const thread = {
  W:'#fffde8', w:'#b9d9f1', K:'#140f2e', D:'#5f6385', S:'#ffd484', T:'#aa6748',
  Y:'#ffed48', y:'#ffaf17', R:'#ff414e', O:'#ff9238', o:'#e5682c', P:'#ffa8c9',
  p:'#ea4d91', B:'#498afa', C:'#64ffef', L:'#d7ff96', V:'#be83fc', G:'#89f459', g:'#2cba72'
}
const digits = ['75557','26227','71747','71717','55711','74717','74757','71111','75757','75717']
const rect = (x,y,w,h) => 'M'+x+' '+y+'h'+w+'v'+h+'h-'+w+'Z'
const stitches = [
  ['#0052ac','#008cf3','#70edff','#151839'],
  ['#9f1842','#e72c52','#ff9671','#301334']
]
function makeBadge(squad,side) {
  const [sprite,...names]=houses[(squad+side*17)%50]
  const entry=names[2*Math.floor(squad/50)+side], name=entry.slice(1)
  const grid=Array.from({length:18},()=>Array(18).fill('.'))
  function sew(sprite,y0) {
    sprite.split('/').forEach((row,y)=>{
      for(let x=0;x<row.length;x++) if(row[x]!=='.')grid[y+y0][x+3]=row[x]
    })
  }
  sew(sprite,6)
  sew(hats[entry[0]],1)
  const colors = new Map()
  for(let y=0;y<18;y++) {
    for(let x=0;x<18;) {
      const ch=grid[y][x], start=x
      while(x<18 && grid[y][x]===ch) x++
      if(ch==='.')continue
      const color=thread[ch]
      colors.set(color,(colors.get(color)||'')+rect(start,y,x-start,1))
    }
  }
  const [shadow,base,light,ink]=stitches[side]
  const layers=[[ink,rect(0,0,18,18)],
    [shadow,rect(0,0,18,1)+rect(0,17,18,1)+rect(0,0,1,18)+rect(17,0,1,18)],
    [light,rect(1,1,2,1)+rect(15,1,2,1)+rect(1,16,2,1)+rect(15,16,2,1)],...colors]
  return {squad,side,name,layers,base,shadow,light,ink}
}
const registry=Array.from({length:200},(_,i)=>makeBadge(i%100,i>=100?1:0))
export const insignia = (squad=0,side=0) => registry[side*100+squad]
export const squadName = (squad,side=0) => insignia(squad,side).name

// All atlas cells and gallery pennants use the very same paths. Coordinates are
// integral atlas texels, including the five-row numbers, so no font must load.
export function pennantPaths(squad,side=0) {
  const {layers,base,shadow,light,ink}=insignia(squad,side)
  const number=String(squad+1).padStart(2,'0')
  const unit=number.length===3?5:7
  const x0=Math.round(91-(number.length*4-1)*unit/2)
  const y0=Math.round(37-5*unit/2)
  let numerals='',drop='',stitch=''
  for(let i=0;i<number.length;i++) for(let y=0;y<5;y++) for(let x=0;x<3;x++) {
    if(!(digits[+number[i]][y]&(4>>x)))continue
    const px=x0+(4*i+x)*unit, py=y0+y*unit
    drop+=rect(px+2,py+3,unit,unit)
    numerals+=rect(px,py,unit,unit)
  }
  for(let x=68;x<=119;x+=8)stitch+=rect(x,11,4,2)+rect(x,59,4,2)
  return [
    [ink,'M2 1H139L126 36 139 71H2Z'],
    [shadow,'M5 4H134L121 36 134 68H5Z'],
    [base,'M5 4H134L121 36 130 60H5Z'],
    [light,'M5 4H134L132 8H5Z'+rect(5,8,3,54)],
    [shadow,'M124 9H132L122 36 131 62H124L115 36Z'],
    [light,stitch],['#ffd549',rect(5,4,5,7)+rect(5,61,5,7)],
    [ink,drop],['#fff9dc',numerals],
    ...layers.map(([fill,d])=>[fill,d,10,9,3])
  ]
}
const markup = layers=>layers.map(([fill,d,x,y,k])=>
  '<path fill="'+fill+'" '+(k?'transform="translate('+x+' '+y+') scale('+k+')" ':'')+'d="'+d+'"/>').join('')
function image(cls,squad,side,w,h,vw,vh,paths) {
  const title=squadName(squad,side)+' · '+(side?'Black':'White')+' '+(squad+1)
  return '<svg class="'+cls+'" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="'+title+
    '" width="'+w+'" height="'+h+'" viewBox="0 0 '+vw+' '+vh+
    '" style="stroke:none;shape-rendering:crispEdges"><title>'+title+'</title>'+markup(paths)+'</svg>'
}
export function insigniaSVG(squad,size=24,side=0) {
  return image('insignia',squad,side,size,size,18,18,insignia(squad,side).layers)
}
export function bannerSVG(squad,width=140,side=0) {
  return image('banner',squad,side,width,Math.round(width*72/140),140,72,pennantPaths(squad,side))
}
