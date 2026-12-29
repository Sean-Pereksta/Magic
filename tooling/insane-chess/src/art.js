import { ArrowLeft, ArrowRight, BookOpen, Settings, Volume2, VolumeX, Maximize, Minimize, X, Plus, Minus, Crosshair, RotateCcw, RotateCw, Swords, Globe, Cpu, Users, Crown, Flag, Copy, Menu, Play, Pause, Castle, ChevronRight, Undo2, Target, Map, Check, Flame, Sparkles, List, MousePointerClick, Move, MoveRight, LocateFixed, Camera, Skull, Eye, Shield, Home } from 'lucide'
const paths = {ArrowLeft,ArrowRight, BookOpen,Settings,Volume2,VolumeX,Maximize,Minimize,X,Plus,Minus,Crosshair,RotateCcw,RotateCw,Swords,Globe,Cpu,Users,Crown,Flag,Copy,Menu,Play,Pause,Castle,ChevronRight,Undo2,Target,Map,Check,Flame,Sparkles,List,MousePointerClick,Move,MoveRight,LocateFixed,Camera,Skull,Eye,Shield,Home}
export function icon(id){
  return '<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'+paths[id].map(([tag,attrs])=>'<'+tag+' '+Object.entries(attrs).map(([k,v])=>k+'="'+v+'"').join(' ')+'/>').join('')+'</svg>'
}
export function pixels(rows, palette={}) {
  const colors={o:'#170d37',w:'#fffbe7',s:'#b7c6ed',b:'#54629f',r:'#e62c53',p:'#ff8891',g:'#ffb122',y:'#ffef83',k:'#3c285e',...palette}
  return '<svg class="pixels" shape-rendering="crispEdges" viewBox="0 0 '+rows[0].length+' '+rows.length+'" aria-hidden="true">'+rows.map((row,y)=>[...row].map((c,x)=>colors[c]?'<path fill="'+colors[c]+'" d="M'+x+' '+y+'h1v1h-1z"/>':'').join('')).join('')+'</svg>'
}
export const heart = (empty=false)=>pixels(['.rrr..rrr.','rppprrpppr','rwwprrpprr','rwprrrrrrr','rrrrrrrrrg','.rrrrrrrg.','..rrrrrg..','...rrrg...','....rg....'],empty?{r:'#494364',p:'#5a5379',w:'#71688d',g:'#282141'}:{r:'#ff3559',p:'#ff7081',g:'#bc153f'})
const crossed=['ooo............ooo','owoo..........oowo','oswwo........owwso','.oswwo......owwso.','..oswwo....owwso..','...oswwo..owwso...','....oswwooowso....','.....oswwowso.....','...o..oswwso..o...','..oyo.owswwo.oyo..','..oggowsooswoggo..','...oggoo..ooggo...','..okoggo..oggooo..','.orboogo..ogoobro.','oyro..o....o..oryo','ogo............ogo','.o..............o.']
const men=['....ooo............','...owwso....ooo....','..owwwsso..obkko...','..owwwsso.obkkkko..','..owwsbso.obkkkko..','...osbbo...okkoo...','..owwwsso.obbkkko..','..ossbbbo.okkkkko..','...owso....obkko...','...owso....obkko...','..owwsoo..obkkkko..','.owwwssboobkkkkkko.','.ossbbbboobkkkkkko.','owwwwwwssoobbbbkkko','osssssbbboobkkkkooo','ooooooooooooooooooo']
const cat=['.ww.........ww.','.www.......www.','.wpww.....wwpw.','.wppwwwwwwwppw.','.wwwwwwwwwwwww.','wwwwwwwwwwwwwww','wwwookwwwwookww','wwwookwwwwookww','wwwwwwwrwwwwwww','.wwwwwwwwwwwww.','..sswwwwwwwss..','....sssssss....']
const shapes={
 I:[7,'M0 0H7V3H5V9H7V12H0V9H2V3H0Z'],
 N:[10,'M0 0H4V2H5V4H6V6H7V0H10V12H6V10H5V8H4V6H3V12H0Z'],
 S:[10,'M1 0H10V3H3V4.5H9V5.5H10V11H9V12H0V9H7V7.5H1V6.5H0V1H1Z'],
 A:[10,'M2 0H8V1H9V3H10V12H7V9H3V12H0V3H1V1H2ZM3 3V6H7V3Z'],
 E:[9,'M0 0H9V3H3V4.5H8V7.5H3V9H9V12H0Z'],
 C:[10,'M1 0H9V1H10V4H7V3H3V9H7V8H10V11H9V12H1V11H0V1H1Z'],
 H:[10,'M0 0H3V4.5H7V0H10V12H7V7.5H3V12H0Z']
}
function word(str,group,x,y,scale){
 let w=0
 const letters=[...str].map(c=>{const [size,path]=shapes[c],left=w;w+=size+1;return '<path fill-rule="evenodd" transform="translate('+left+')" d="'+path+'"/>'}).join('')
 return '<g transform="translate('+x+' '+y+') scale('+scale+' 1)"> <defs><g id="'+group+'">'+letters+'</g></defs>'+
   [[2.55,'#0a0622',2.6],[1.7,'#0a0622',2.6],[0,'#0a0622',2.65],[1.7,group==='ice'?'#864194':'#c02333',0.48],[1.05,group==='ice'?'#ad73c5':'#fb5520',0.45],[0.5,group==='ice'?'#ddc7ef':'#fff17d',0.16],[0,'url(#'+group+'Paint)',0]].map(([dy,color,stroke])=>'<use href="#'+group+'" transform="translate(0 '+dy+')" stroke="'+color+'" stroke-width="'+stroke+'" fill="'+color+'"/>').join('')+'</g>'
}
function logo(){
 const star=(x,y,s)=>'<path fill="#fff394" transform="translate('+x+' '+y+') scale('+s+')" d="M-1 -4H1V-1H3V1H1V4H-1V1H-3V-1H-1Z"/>'
 return '<svg viewBox="0 0 79 42" aria-hidden="true"><defs><linearGradient id="icePaint" x2="0" y2="1"><stop stop-color="#fff"/><stop offset=".53" stop-color="#fffce7"/><stop offset=".54" stop-color="#efe6ff"/><stop offset="1" stop-color="#c8c3ff"/></linearGradient><linearGradient id="firePaint" x2="0" y2="1"><stop stop-color="#ffffbb"/><stop offset=".14" stop-color="#ffef64"/><stop offset=".54" stop-color="#ffcf26"/><stop offset=".55" stop-color="#ffb817"/><stop offset="1" stop-color="#ff8612"/></linearGradient></defs>'+
  '<g transform="translate(10 7) rotate(-4 28 14) skewX(-10)">'+word('INSANE','fire',0,0,1)+word('CHESS','ice',0,15.3,1.15)+'</g>'+
  star(6,7,.54)+star(2,12,.26)+star(70,25,.65)+star(73.5,20,.28)+star(62,33,.34)+
  '<g transform="translate(60.5 0) scale(.54) rotate(12 7 7)" stroke-linejoin="miter"><path fill="#ffbb10" stroke="#1e0a35" stroke-width="2.6" paint-order="stroke" d="M0 2H3V4H5V6H7V3H8V0H11V3H12V6H14V4H16V2H19V6H18V10H17V14H2V10H1V6H0Z"/><path fill="#fff595" d="M0 2H3V5H0ZM8 0H11V3H8ZM16 2H19V5H16ZM2 11H17V12H2Z"/><path fill="#ff5314" d="M2 13H17V14H2Z"/><path fill="#dc214a" d="M8 6H11V10H8Z"/></g></svg>'
}
export function mountArt(){
 document.getElementById('swords').innerHTML=pixels(crossed)
 document.getElementById('chessmen').innerHTML=pixels(men)
 document.getElementById('mascot').innerHTML=pixels(cat)
 document.getElementById('logo').innerHTML=logo()
 document.querySelectorAll('[data-icon]').forEach(el=>el.innerHTML=icon(el.dataset.icon))
 const reduced=matchMedia('(prefers-reduced-motion:reduce)').matches
 if(!reduced) document.getElementById('embers').innerHTML=Array.from({length:30},(_,i)=>'<i style="left:'+(i*37%95+3)+'%;bottom:'+(i*13%68)+'%;animation-delay:-'+(i*3.7%10)+'s;animation-duration:'+(5+i%7)+'s"></i>').join('')
}
