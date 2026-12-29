// Cache colors, armies and sites once a wave. Only repaint the camera while panning.
const land={meadow:'#749756',forest:'#317765',coast:'#2993ae',marsh:'#657a42',twilight:'#755d99',desert:'#b77748',glacier:'#589ac0',volcanic:'#764353'}
export class Atlas {
 constructor(canvas,game,jump){
  this.canvas=canvas;this.game=game
  this.back=document.createElement('canvas')
  this.s=420;this.k=this.s/game.size
  canvas.width=this.back.width=canvas.height=this.back.height=this.s
  this.rebuild()
  const move=e=>{
   const r=canvas.getBoundingClientRect(), n=this.game.size
   const at=f=>Math.max(0,Math.min(n-1,Math.floor(f*n)))
   jump(at((e.clientX-r.x)/r.width),at((e.clientY-r.y)/r.height))
  }
  canvas.onpointerdown=e=>{canvas.setPointerCapture(e.pointerId);move(e)}
  canvas.onpointermove=e=>{if(canvas.hasPointerCapture(e.pointerId))move(e)}
 }
 rebuild(){
  const {back,k,game:g}=this,ctx=back.getContext('2d')
  ctx.fillStyle='#171330';ctx.fillRect(0,0,this.s,this.s)
  for(const r of g.regions){
   ctx.fillStyle=land[r.biome];ctx.fillRect(r.x*k+1,r.y*k+1,r.w*k-2,r.h*k-2)
  }
  const size=Math.max(3.1,k*.82)
  const team=['#e1ffff','#ff5068']
  for(const p of g.pieces){
   ctx.fillStyle=team[p.side]
   ctx.fillRect((p.x+.5)*k-size/2,(p.y+.5)*k-size/2,size,size)
  }
  for(const s of g.sites){
   ctx.save();ctx.translate((s.x+.5)*k,(s.y+.5)*k);ctx.rotate(Math.PI/4)
   ctx.fillStyle=team[s.owner]||'#ffdf24';ctx.strokeStyle='#2a123c';ctx.lineWidth=3
   ctx.fillRect(-7,-7,14,14);ctx.strokeRect(-7,-7,14,14);ctx.restore()
  }
  for(const p of g.capitals){
   ctx.save();ctx.translate((p.x+.5)*k,(p.y+.5)*k);ctx.lineWidth=6
   ctx.fillStyle=team[p.side];ctx.strokeStyle='#150b25'
   const rook=new Path2D('M-12 11V-1H-15V-13H-8V-7H-3V-13H3V-7H8V-13H15V-1H12V11Z')
   ctx.stroke(rook);ctx.fill(rook);ctx.restore()
  }
  if(this.view)this.draw(this.view)
 }
 draw(v){
  this.view=v
  const {canvas,k}=this,ctx=canvas.getContext('2d')
  ctx.drawImage(this.back,0,0)
  ctx.save();ctx.translate((v.x+.5)*k,(v.y+.5)*k);ctx.rotate(-v.angle)
  const w=Math.max(v.span*k,9),h=Math.max(v.height*k,9)
  ctx.lineWidth=6;ctx.strokeStyle='#171127';ctx.strokeRect(-w/2,-h/2,w,h)
  ctx.lineWidth=3;ctx.strokeStyle='#fff';ctx.strokeRect(-w/2,-h/2,w,h);ctx.restore()
 }
}
