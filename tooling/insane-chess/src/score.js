import { squadName } from './insignia.js'
const value={p:1,b:3,n:3,r:5,q:9,k:10}
const names={p:'Pawn',b:'Bishop',n:'Knight',r:'Rook',q:'Queen',k:'King'}
const rank=(a,b)=>b.score-a.score||b.hits-a.hits||b.captures-a.captures||b.claims-a.claims||a.id-b.id
const line=(side,id,label)=>({side,id,label,score:0,captures:0,hits:0,claims:0,queens:0,moves:0})
export class Score {
 constructor(game){
  this.war=!game.classic
  this.sides=['White','Black']
  this.roster=[new Map(),new Map()]
  if(this.war) for(const [side,rows] of this.roster.entries()){
   for(let i=0;i<game.squads;i++)rows.set(i,line(side,i,squadName(i,side)))
  }
 }
 record(events){
  for(const e of events){
   const p=e.piece
   if(!p)continue
   const id=this.war?p.squad:p.id
   const rows=this.roster[p.side]
   if(!rows.has(id))rows.set(id,line(p.side,id,names[p.type]+' · '+'abcdefgh'[e.from.x]+(8-e.from.y)))
   const member=rows.get(id)
   if(e.kind==='move'){
    member.moves++
    if(e.captured){member.score+=value[e.captured.type];member.captures++}
    if(e.promotion){member.score+=5;if(!this.war)member.label=names[p.type]+' · '+member.label.split(' · ')[1]}
   }
   if(e.kind==='capital'){member.hits++;member.score+=25}
   if(e.kind==='site'){member.claims++;member.score+=5}
   if(e.kind==='spawn'&&e.site){member.queens++;member.score+=3}
   if(e.kind==='mate'){member.hits++;member.score+=25}
  }
 }
 static classic(game){
  const book=new Score(game)
  for(const events of game._animations)book.record(events)
  if(game.chess.isCheckmate()&&game.lastMove)book.record([{kind:'mate',piece:game.lastMove.piece}])
  return book
 }
 result(winner){
  const teams=this.roster.map((rows,side)=>{
   const list=Array.from(rows.values()).sort(rank)
   const totals=line(side,0,this.sides[side])
   for(const member of list)for(const field of ['score','captures','moves','claims','queens','hits'])totals[field]+=member[field]
   return {...totals,list}
  })
  const mvp=teams.map(t=>t.list[0]).filter(m=>m?.score>0).sort((a,b)=>rank(a,b)||Number(b.side===winner)-Number(a.side===winner))[0]
  return {teams,mvp}
 }
}
