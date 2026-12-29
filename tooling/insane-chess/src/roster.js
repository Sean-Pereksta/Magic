import { squadName, bannerSVG } from './insignia.js'
import { icon } from './art.js'

// The match is paused while the modal is open. One scan supplies both tabs.
export function showSquads({panel,game,selected,score,jump,back}){
 const total=game?.squads||100
 const all=[0,1].map(side=>Array.from({length:total},(_,id)=>({
   id,side,name:squadName(id,side),units:[],points:score?.roster[side].get(id)?.score||0
 })))
 for(const p of game?.pieces||[])all[p.side][p.squad].units.push(p)
 let team=selected?.side||0, start=selected?.squad||0
 const root=document.getElementById('modal')
 panel('roster','Squad banners','Flag',`<div class="lookup">
   <div class="sides">${['White','Black'].map((title,i)=>`<button data-team="${i}">${title} <small>${total}</small></button>`).join('')}</div>
   <input id="squadSearch" type="search" autocomplete="off" aria-label="Find a squad" placeholder="Name or number">
 </div><div id="cards"></div>
 <div class="pager"><button id="prevSheet" class="tool" aria-label="Previous page">${icon('ArrowLeft')}</button>
 <div><b id="pageLabel" role="status"></b>${game?'<small>Pick a banner to locate its troops</small>':''}</div>
 <button id="nextSheet" class="tool" aria-label="Next page">${icon('ArrowRight')}</button></div>`,back,true)
 root.classList.add('squadBook')
 const $=id=>root.querySelector('#'+id)
 const size=innerWidth<600?8:12
 start=Math.floor(start/size)*size
 const tabs=[...root.querySelectorAll('[data-team]')]
 function render(){
   const query=$('squadSearch').value.toLowerCase().trim().replace(/^#/,'')
   const members=all[team].filter(s=>!query||s.name.toLowerCase().includes(query)||Number(query)===s.id+1)
   for(const [i,tab] of tabs.entries())tab.setAttribute('aria-pressed',String(i===team))
   $('cards').innerHTML=members.slice(start,start+size).map(({name,side,id,units,points})=>{
     const active=side===selected?.side&&id===selected?.squad
     const tag=game?'button':'div'
     return `<${tag} class="bannerCard${active?' current':''}" data-unit="${id}" ${game&&!units.length?'disabled':''}>
     ${bannerSVG(id,113,side)}<b>${name}</b>
     ${game?`<small>${units.length?units.length+' left':'Eliminated'} · ${points} pts</small>`:''}</${tag}>`
   }).join('')||'<p>No squad found on this team.</p>'
   $('prevSheet').disabled=start===0
   $('nextSheet').disabled=start+size>=members.length
   $('pageLabel').textContent=members.length?`${start+1}–${Math.min(members.length,start+size)} of ${members.length}`:'0 results'
 }
 tabs.forEach((tab,i)=>tab.onclick=()=>{team=i;start=0;render()})
 $('squadSearch').oninput=()=>{start=0;render()}
 $('prevSheet').onclick=()=>{start=Math.max(0,start-size);render()}
 $('nextSheet').onclick=()=>{start+=size;render()}
 if(game)$('cards').onclick=e=>{
   const btn=e.target.closest('[data-unit]')
   if(!btn||btn.disabled)return
   const unit=all[team][Number(btn.dataset.unit)]
   // Center on a piece with legal moves, including after a formation has split.
   jump(unit.units.find(p=>game.moves(p).length)||unit.units[0])
 }
 render()
}
