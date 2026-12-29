import * as T from 'three'
import { Batches, disposeTree, shadowMaterial, pennants } from './batches.js'
import { sides, soldier, heights, crown, castle } from './models.js'
import { landscape, sky, cullLandscape } from './terrain.js'
import { Fireworks, hitTime, approachDistance, victimPose, faceTarget } from './fireworks.js'
import { attackDeck } from './attacks.js'
import { splitAt } from './shatter.js'

const clamp=(v,lo,hi)=>Math.max(lo,Math.min(v,hi))
const smooth=t=>t*t*(3-2*t)
const flat=geo=>geo.rotateX(-Math.PI/2)
const sq=()=>flat(new T.PlaneGeometry(1,1))
const ring=(lo,hi,n=32)=>flat(new T.RingGeometry(lo,hi,n))
const same=(point,x,y)=>point?.x===x&&point?.y===y
const PI=Math.PI

export class World {
  constructor(container,{onClick,onHover,onView}={}) {
    Object.assign(this,{container,onClick,onHover,onView})
    this.scene=new T.Scene()
    this.scene.background=sky()
    this.camera=new T.OrthographicCamera(-1,1,1,-1,.1,1700)
    this.renderer=new T.WebGLRenderer({antialias:true,alpha:false,powerPreference:'high-performance'})
    this.canvas=this.renderer.domElement
    Object.assign(this.canvas.style,{display:'block',width:'100%',height:'100%',touchAction:'none',cursor:'grab'})
    this.canvas.setAttribute('aria-label','3D chessboard')
    this.container.append(this.canvas)
    this.insets={}
    this.effects=true
    this.paused=false
    this._lite=false
    this.light=new T.DirectionalLight(0xffeed4,1.97)
    this.rim=new T.DirectionalLight(0xd9d9ff,1.03)
    this.material=new T.MeshLambertMaterial({vertexColors:true})
    this.scene.add(new T.HemisphereLight(0xfffcf7,0xc4a4cd,1.62),this.light,this.rim)
    this.armies=new Batches(this.scene)
    this.marks=new Batches(this.scene)
    this.fortresses=new Batches(this.scene)
    this.fx=new Fireworks(this.scene,this.material)
    this._models()
    this._motions=new Map()
    this._touches=new Map()
    this._controls()
    this.frame=0
    this.now=0
    this.last=performance.now()
    this.target={x:0,y:0,angle:0,span:12}
    this.eye={...this.target}
    this._observer=new ResizeObserver(()=>this._resize())
    this._observer.observe(container)
    this._resize()
    this.render=t=>this._tick(t)
    this.frame=requestAnimationFrame(this.render)
  }

  _models() {
    const a=this.armies,f=this.fortresses,m=this.marks
    for(const side of [0,1]) {
      for(const type in heights) {
        a.add(type+side,soldier(type,side),this.material)
        a.add('l'+type+side,soldier(type,side,true),this.material)
      }
      f.add('fort'+side,castle(side),this.material)
    }
    for(const side of [null,0,1]) f.add('crown'+side,crown(side),this.material)
    const basic=new T.MeshBasicMaterial()
    const overlay=new T.MeshBasicMaterial({transparent:true,opacity:.52,depthWrite:false})
    a.add('shadow',sq(),shadowMaterial(),128,1)
    a.add('blip',flat(new T.CircleGeometry(.52,8)),basic,256)
    this.badges=pennants(a)
    f.add('pad',new T.CylinderGeometry(.487,.492,.055,8),this.material.clone())
    f.data.get('pad').material.vertexColors=false
    f.add('band',ring(.387,.468,8),basic)
    f.add('pip',new T.OctahedronGeometry(),basic)
    f.add('guard',new T.SphereGeometry(.57,12,8),new T.MeshBasicMaterial({transparent:true,opacity:.21,depthWrite:false}))
    m.add('fill',sq(),overlay,32,2)
    m.add('dot',flat(new T.CircleGeometry(.191,16)),basic)
    m.add('halo',ring(.367,.448),basic)
    m.add('outline',flat(new T.RingGeometry(.627,.699,4,1,Math.PI/4)),basic)
    m.add('path',sq(),basic)
  }

  get lite() {return this._lite}
  set lite(value) {
    if(this._lite===!!value) return
    this._lite=!!value
    this._resize(true)
  }
  setGame(game,flipped=false) {
    this._resize()
    if(this.land) disposeTree(this.land,this.material)
    this.game=game
    this.classic=game.size===8
    this.flipped=flipped
    this.land=landscape(game,this.material)
    this.scene.add(this.land)
    this.fx.clear()
    this.select(null)
    this._motions.clear()
    this._hover=null
    this._lastMove=null
    this.home(true)
    this.sync()
  }
  _resize(force=false) {
    const w=Math.max(1,this.container.clientWidth), h=Math.max(1,this.container.clientHeight)
    if(!force&&w===this.w&&h===this.h) return
    this.w=w;this.h=h
    this.renderer.setPixelRatio(Math.min(devicePixelRatio||1,this.lite?1:1.8,Math.sqrt(3100000/(w*h))))
    this.renderer.setSize(w,h,false)
    if(this.game&&this.atHome) this.home(true)
    this._dirty=true
  }
  _fit() {
    const {left=0,right=0,top=0,bottom=0}=this.insets
    const spaceX=Math.max(this.w*.5,this.w-left-right)
    const spaceY=Math.max(this.h*.5,this.h-top-bottom)
    const x=this.classic?9.66:this.packed?12.74:11.68
    const y=this.classic?9.9:this.packed?23.5:9.3
    return Math.max(x*this.w/spaceX,y*this.w*this.sine/spaceY)
  }
  home(immediate=false) {
    if(!this.game) return
    this.elevation=(this.classic?54:52)*PI/180
    this.sine=Math.sin(this.elevation)
    this.target.angle=this.flipped?PI:0
    const {x,y}=this.game.focus
    this.packed=this.game.size===300&&y>this.game.size*.8
    if(this.packed) this.focus(x-.5,(this.game.capitals[0].y+y)/2-1.04,this._fit(),immediate)
    else this.focus(x,y-(this.flipped?-1:1)*(this.classic?.214:.47),this._fit(),immediate)
    this.atHome=true
  }
  tilt(degrees=52) {
    this.elevation=clamp(degrees,18,82)*PI/180
    this.sine=Math.sin(this.elevation)
    this.atHome=false
    this._dirty=true
  }
  _limit() {
    const t=this.target,n=this.game.size, pad=(n===8?1:.6)
    t.x=clamp(t.x,-pad,n-1+pad)
    t.y=clamp(t.y,-pad,n-1+pad)
    t.span=clamp(t.span,Math.max(3.2,this.w/this.h*2.97),Math.max(this._fit(),(n===8?1.6:1.12)*n*Math.max(1,this.w*this.sine/this.h)))
  }
  focus(x,y,span=this.target.span,immediate=false) {
    if(!this.game) return
    this.atHome=false
    Object.assign(this.target,{x,y,span})
    this._limit()
    if(immediate) Object.assign(this.eye,this.target)
    this._dirty=true
  }
  rotate(direction=1) {
    this.target.angle+=direction*PI/2
    this._dirty=true
  }
  zoom(factor) {
    if(factor>0) this.focus(this.target.x,this.target.y,this.target.span/factor)
  }
  view() {
    return {...this.eye,height:this.eye.span*this.h/this.w/(this.sine||1)}
  }
  _camera() {
    const {x,y,angle,span,height}=this.view()
    const c=this.c=Math.cos(angle), s=this.s=Math.sin(angle),d=Math.cos(this.elevation)
    const {top=0,bottom=0,left=0,right=0}=this.insets
    const dx=(right-left)*.5*span/this.w, dz=(bottom-top)*.5*height/this.h
    this.cx=x+dx*c+dz*s
    this.cy=y-dx*s+dz*c
    this.xLimit=span*.5
    this.zLimit=height*.5
    const cam=this.camera
    cam.left=-span*.5;cam.right=span*.5
    cam.top=span*.5*this.h/this.w;cam.bottom=-cam.top
    const r=600
    cam.position.set(this.cx+s*d*r,this.sine*r,this.cy+c*d*r)
    cam.lookAt(this.cx,0,this.cy)
    cam.updateProjectionMatrix()
    cam.updateMatrixWorld()
    this.light.position.set(-4*c+2*s,7,4*s+2*c)
    this.rim.position.set(3*c-6*s,3,-3*s-6*c)
    this.ppu=this.w/span
    cullLandscape(this.land,this)
    this.onView?.(this.view())
  }
  visible(x,y,pad=1.6) {
    const dx=x-this.cx,dy=y-this.cy
    return Math.abs(dx*this.c-dy*this.s)<this.xLimit+pad && Math.abs(dx*this.s+dy*this.c)<this.zLimit+pad
  }
  _pick(e) {
    if(!this.game) return null
    const bounds=this.canvas.getBoundingClientRect()
    const a=(e.clientX-bounds.left-this.w*.5)/this.ppu
    const b=(e.clientY-bounds.top-this.h*.5)/(this.ppu*this.sine)
    // Inverse orthographic ray/board intersection, then account for raised
    // pieces so the visible helmet as well as the foot of a piece is clickable.
    const u=this.cx+a*this.c+b*this.s, v=this.cy-a*this.s+b*this.c
    let x=Math.round(u),y=Math.round(v)
    if(!this._moves.some(m=>same(m,x,y))) {
      let best=Infinity
      for(let j=y-1;j<=y+1;j++) for(let i=x-1;i<=x+1;i++) {
        if(i<0||j<0||i>=this.game.size||j>=this.game.size) continue
        const p=this.game.at(i,j)
        if(!p) continue
        const dx=(u-i)*this.c-(v-j)*this.s,dz=(u-i)*this.s+(v-j)*this.c
        const h=heights[p.type]/Math.tan(this.elevation)
        const score=(dx/.37)**2+((dz+h*.396)/(.29+h*.51))**2
        if(score<1&&score<best) { x=i;y=j;best=score }
      }
    }
    return x>=0&&x<this.game.size&&y>=0&&y<this.game.size?{x,y}:null
  }
  _controls() {
    const canvas=this.canvas, touches=this._touches
    const drag=(dx,dy,scale=1)=>{
      const {x,y,span}=this.eye
      const a=dx/this.ppu,b=dy/(this.ppu*this.sine)
      this.focus(x-a*this.c-b*this.s,y+a*this.s-b*this.c,span/scale,true)
    }
    const pair=()=>{
      const [a,b]=touches.values()
      return {x:(a.x+b.x)/2,y:(a.y+b.y)/2,d:Math.max(10,Math.hypot(a.x-b.x,a.y-b.y))}
    }
    canvas.oncontextmenu=e=>e.preventDefault()
    canvas.onpointerdown=e=>{
      if(!this.game) return
      canvas.setPointerCapture(e.pointerId)
      touches.set(e.pointerId,{x:e.clientX,y:e.clientY})
      this._press={x:e.clientX,y:e.clientY,drag:touches.size>1||e.button!==0}
    }
    canvas.onpointermove=e=>{
      if(!this.game) return
      const point=touches.get(e.pointerId)
      if(!point) {
        const hit=this._pick(e)
        if(!hit?!this._hover:same(this._hover,hit.x,hit.y)) return
        this._hover=hit
        this._markersDirty=true
        canvas.style.cursor=hit?'pointer':'grab'
        if(hit) this.onHover?.(hit.x,hit.y)
        return
      }
      const start=this._press
      if(Math.hypot(e.clientX-start.x,e.clientY-start.y)>5) start.drag=true
      if(!start.drag) return
      this._hover=null
      canvas.style.cursor='grabbing'
      const before=touches.size>1?pair():{...point,d:1}
      point.x=e.clientX;point.y=e.clientY
      const after=touches.size>1?pair():{...point,d:1}
      drag(after.x-before.x,after.y-before.y,after.d/before.d)
    }
    canvas.onpointerup=e=>{
      if(!touches.delete(e.pointerId)) return
      canvas.style.cursor='grab'
      if(this._press?.drag||touches.size) return
      const hit=this._pick(e)
      if(hit) this.onClick?.(hit.x,hit.y)
      if(e.pointerType!=='mouse') this._hover=null
    }
    canvas.onpointercancel=canvas.onlostpointercapture=e=>touches.delete(e.pointerId)
    canvas.onpointerleave=()=>{this._hover=null;this._markersDirty=true}
    canvas.addEventListener('wheel',e=>{
      if(!this.game) return
      e.preventDefault()
      const rect=canvas.getBoundingClientRect()
      const fractionX=(e.clientX-rect.left-this.w*.5)/this.w
      const fractionZ=(e.clientY-rect.top-this.h*.5)/(this.w*this.sine)
      const old=this.target.span
      this.zoom(Math.exp(clamp(-e.deltaY*(e.deltaMode===1?.052:.0019),-.65,.65)))
      const d=old-this.target.span
      this.target.x+=d*(fractionX*this.c+fractionZ*this.s)
      this.target.y+=d*(-fractionX*this.s+fractionZ*this.c)
      this._limit()
    },{passive:false})
  }
  select(piece,moves=[],orders=[],lastMove=this.game?.lastMove) {
    this._piece=piece
    this._moves=moves
    this._orders=orders instanceof Map?[...orders.values()]:orders
    this._lastMove=lastMove
    this._markersDirty=true
  }
  _markers() {
    const m=this.marks
    m.begin()
    const mark=(key,p,c,h=.024,scale=1)=>m.put(key,p.x,h,p.y,scale,1,scale,0,c)
    const last=this._lastMove
    if(last?.from) {
      mark('fill',last.from,0xffdf5e,.014)
      mark('fill',last.to||last,0xffdc3c,.014)
    }
    if(this.game.inCheck) {
      const king=this.game.pieces.find(p=>p.side===this.game.turn&&p.type==='k')
      if(king) mark('fill',king,0xff1846,.03)
    }
    for(const o of this._orders||[]) {
      const a=o.from||o.piece,b=o.to||o
      if(!a||!b) continue
      const dx=b.x-a.x,dz=b.y-a.y,d=Math.hypot(dx,dz)
      m.put('path',(a.x+b.x)/2,.09,(a.y+b.y)/2,.052,1,d,Math.atan2(dx,dz),0x77ffff)
      mark('outline',b,0x9affff,.101)
      mark('dot',b,0x0ee7ef,.099,.69)
    }
    if(this._piece) {
      mark('fill',this._piece,0xffed34,.077)
      mark('outline',this._piece,0xfffe94,.083)
      for(const p of this._moves) {
        const capture=p.capture||this.game.at(p.x,p.y)
        mark('fill',p,capture?0xff354b:0x28fde9,.066)
        if(capture) {
          mark('outline',p,0xff303d,.089)
          mark('halo',p,0xfff8b8,.097)
        } else {
          mark('dot',p,0x00686d,.087,1.08)
          mark('dot',p,0x79ffff,.092,.737)
        }
      }
    }
    if(this._hover) mark('outline',this._hover,0xffffff,.117)
    m.end()
    this._markersDirty=false
  }
  sync(events=[]) {
    if(!this.game) return
    let featured=null
    if(this._dirty&&events?.length) this._camera()
    if(this.classic&&this._round>this.game.round) {
      this._motions.clear()
      this.fx.clear()
    }
    this._round=this.game.round
    this._lastMove=this.game.lastMove
    const candidates=[]
    for(const e of events||[]) {
      if(e.kind==='move'&&e.from) {
        this._motions.set(e.piece.id,{...e,t:this.now})
        if(e.captured&&this.visible(e.x,e.y,2.2)) candidates.push(e)
      }
      if(e.kind==='spawn') this._motions.set(e.piece.id,{...e,t:this.now,x:e.piece.x,y:e.piece.y})
      if(this.effects&&(e.kind==='capital'||e.kind==='site')) {
        const p=e.capital||e.site
        if(p&&this.visible(p.x,p.y)) this.fx.start(p.x,p.y,e.piece.type,e.piece.side,3,this.now,null,true)
      }
    }
    const distance=e=>Math.hypot(e.x-this.cx,e.y-this.cy)
    const big=[]
    if(this.effects) candidates.sort((a,b)=>distance(a)-distance(b)).slice(0,this.lite?6:28).forEach(e=>{
      const major=big.length<(this.lite?1:5)&&this.ppu>(this.lite?27:22)&&this.visible(e.x,e.y,0)&&
        big.every(other=>Math.hypot(e.x-other.x,e.y-other.y)>3.95)
      const style=e.style??(major?this._nextAttack():2)
      const job=this.fx.start(e.x,e.y,e.piece.type,e.piece.side,style,this.now,e.from,major,false,e.captured)
      const motion=this._motions.get(e.piece.id)
      if(motion&&major) {
        big.push(e)
        const offset=(e.x-this.cx)*this.c-(e.y-this.cy)*this.s
        const margin=approachDistance(style)+.48
        job.stageSide=offset>this.xLimit-margin?1:offset<margin-this.xLimit?-1:
          (job.dx*this.c-job.dz*this.s<0?-1:1)
        faceTarget(job,this.c,this.s)
        motion.style=style
        motion.effect=job
        if(!featured) featured={style,impact:hitTime(style)}
      }
    })
    this._dirty=true
    this._markersDirty=true
    return featured
  }
  _nextAttack=attackDeck()
  preview(x,y,kind='p',side=0,style=0,target={x:x+1,y:y-1}) {
    if(this.effects) this.fx.start(target.x,target.y,kind,side,style,this.now,{x,y},true,true)
  }
  _sites() {
    const f=this.fortresses
    f.begin()
    this._visibleForge=false
    const k=clamp(24/this.ppu,1,5.4)
    for(const p of this.game.sites) {
      if(!this.visible(p.x,p.y,k)) continue
      this._visibleForge=true
      const owner=p.owner,color=owner==null?0xffcb33:owner?0xff4254:0x0085ed
      f.put('pad',p.x,.028,p.y,k,1,k,0,0x623867)
      f.put('band',p.x,.057,p.y,k,1,k,0,color)
      const occupied=!!this.game.at(p.x,p.y)
      const s=(occupied?.53:1.15)*k
      const h=(occupied?1.32:.313)+.081*Math.sin(this.now*3.9)
      f.put('crown'+owner,p.x,h,p.y,s,s,s,this.now*.73)
      for(let i=0;i<4;i++) f.put('pip',p.x+k*(i%2?.306:-.306),.119,p.y+k*(i<2?.306:-.306),.074,.129,.074,0,i<p.progress?0xffffff:color)
    }
    for(const p of this.game.capitals) {
      if(!this.visible(p.x,p.y,2*k)) continue
      const color=p.side?0xff3850:0x28dbff
      f.put('band',p.x,.029,p.y,k*1.6,1,k*1.6,0,color)
      const occupied=!!this.game.at(p.x,p.y)
      const s=(occupied?.53:1)*k
      f.put('fort'+p.side,p.x,occupied?1.23:.01,p.y,s,s,s)
      if(p.shield) f.put('guard',p.x,.45,p.y,1.311,2.284,1.311,0,color)
      for(let i=0;i<3-p.hits;i++) f.put('pip',p.x+(i-1)*.24,.235,p.y+.517,.091,.13,.091,0,0xffe871)
    }
    f.end()
  }
  _pieces() {
    const batch=this.armies, angle=this.eye.angle, detail=this.ppu>(this.lite?27:22), dots=this.ppu<9
    batch.begin()
    // Orthographic projection preserves the screen position along the view
    // ray. Lift both actors and props together so a foreground rank or tower
    // cannot cover the performance. Shadows stay on the board.
    const along=6*Math.cos(this.elevation),ox=this.s*along,oy=6*this.sine,oz=this.c*along
    this.fx.batch.group.position.set(ox,oy,oz)
    let actors=this.game.pieces
    for(const [id,motion] of this._motions) {
      const elapsed=this.now-motion.t
      const duration=motion.effect ? hitTime(motion.style)+.99 : motion.kind==='spawn' ? .52 : .321
      if(elapsed>duration) {this._motions.delete(id);continue}
      if(!motion.effect)continue
      faceTarget(motion.effect,this.c,this.s)
      // Successful capital raiders leave the logical board immediately.
      if(motion.piece.dead) {
        if(actors===this.game.pieces)actors=actors.slice()
        actors.push(motion.piece)
      }
    }
    for(const motion of this._motions.values()) {
      const victim=motion.captured
      if(!victim||!detail||motion.style==null||!this.visible(victim.x,victim.y)) continue
      const t=this.now-motion.t,impact=motion.style<2?splitAt(motion.style):hitTime(motion.style)
      if(t>=impact) continue
      if(motion.style>=4){
        const pose=victimPose(motion.effect,t,angle)
        if(pose){
          const {x,y,z,sx=1,sy=1,sz=1,ry=0,rx=0,rz=0}=pose
          const shadow=clamp((1-y*.46)*sx,0,1.1)
          if(shadow>.01)batch.put('shadow',x+.09,.009,z-.03,1.11*shadow,1,.943*shadow)
          batch.put(victim.type+victim.side,x+ox,y+oy,z+oz,sx,sy,sz,ry,null,rx,rz)
        }
        continue
      }
      const size=motion.style<2?1:clamp((impact-t)/.085,0,1),shake=t>.852?1:0
      const facing=Math.atan2(-motion.effect.dx,-motion.effect.dz)
      const yaw=facing-.388*Math.sin(facing-angle)
      batch.put('shadow',victim.x+.09,.009,victim.y-.03,1.11,1,.943)
      batch.put(victim.type+victim.side,motion.x+ox+shake*Math.sin(t*81)*.036,.01+oy,motion.y+oz,size,size,size,yaw,null,shake*Math.sin(t*93)*.142)
    }
    for(const p of actors) {
      let x=p.x,z=p.y,h=0,scale=1,spin=0,lean=0
      const motion=this._motions.get(p.id)
      if(motion) {
        const t=this.now-motion.t
        if(motion.kind==='spawn') scale=smooth(Math.min(t/.52,1))
        else {
          const u=smooth(clamp(t/.321,0,1))
          x=motion.from.x*(1-u)+x*u; z=motion.from.y*(1-u)+z*u
          h=Math.sin(u*PI)*(p.type==='n'?.932:.319)
          if(motion.effect) {
            const {dx,dz,d}=motion.effect
            const launch=hitTime(motion.style)+.67
            const arrive=smooth(clamp(t/.175,0,1)),finish=smooth(clamp((t-launch)/.288,0,1))
            x=motion.from.x*(1-arrive)+(p.x-dx*d*(1-finish))*arrive
            z=motion.from.y*(1-arrive)+(p.y-dz*d*(1-finish))*arrive
            h=Math.sin(PI*arrive)*.31+Math.sin(PI*finish)*.289
            if(p.dead)scale=1-finish
            const turn=smooth(clamp(t/.2,0,1))*smooth(clamp((launch+.34-t)/.236,0,1))
            const facing=Math.atan2(dx,dz)
            const yaw=facing-.394*Math.sin(facing-angle)
            spin=(yaw-(p.side?PI:0))*turn
            if(motion.style===2) spin+=arrive*PI*2
            else if(motion.style>=4) {
              lean=-.115*Math.sin(PI*clamp((t-.09)/.54,0,1))+.17*Math.sin(PI*clamp((t-.63)/.24,0,1))
            } else if(t>.854&&t<(motion.style===0?1.75:2.95)) {
              if(motion.style===0) lean=-.138*Math.abs(Math.cos((t-.854)*48.94))
              else lean=.191*Math.sin((t-.85)*26.55-1.57)
            } else if(t<.85) lean=-.126*Math.sin(PI*t/.85)
          }
        }
      }
      if(!this.visible(x,z)) continue
      if(dots) {
        batch.put('blip',x,.103,z,1,1,1,0,p.side?0xbf173f:0xffffff)
        continue
      }
      if(detail) batch.put('shadow',x+.108*this.c-.047*this.s,.009,z-.108*this.s-.047*this.c,1.199,1,.918,angle-.39)
      if(motion?.effect) { x+=ox;h+=oy;z+=oz }
      const ry=(p.side?PI:0)+spin
      batch.put((detail?'':'l')+p.type+p.side,x,h,z,scale,scale,scale,ry,null,lean)
      if(!this.classic&&(detail||this.ppu>=12)&&scale>.9) {
        const y=heights[p.type]+.114,ax=x+.196*this.c-.188*this.s,az=z-.196*this.s-.188*this.c
        batch.put('pole',ax,h+y*.5,az,.024,y,.024,angle)
        if(detail) batch.put('tip',ax,h+y,az,.045,.06,.045)
        const i=batch.put('flag',ax+.276*this.c,h+y-.167,az-.276*this.s,.563,.303,1,angle,null,-this.elevation*.891)
        this.badges.array[i]=p.side*100+p.squad
      }
    }
    this.badges.needsUpdate=true
    batch.end()
  }
  _tick(time) {
    this.frame=requestAnimationFrame(this.render)
    if(!this.game||document.hidden||!this.container.clientWidth) {this.last=time;return}
    const delta=(time-this.last)/1000
    const moving=this._dirty||this._motions.size||this.fx.active
    const rate=moving||this._markersDirty?(this.lite?30:60):(this.lite?8:22)
    if(delta<1/rate-.0015) return
    this.last=time
    if(!this.paused) this.now+=Math.min(.1,delta)
    let redraw=false
    if(this._dirty) {
      this._dirty=false
      const fraction=1-Math.exp(-16*delta)
      for(const key of ['x','y','span','angle']) {
        const d=this.target[key]-this.eye[key]
        if(Math.abs(d)<.0005) this.eye[key]=this.target[key]
        else { this.eye[key]+=d*fraction; this._dirty=true }
      }
      this._camera()
      redraw=true
    }
    if(redraw||this._motions.size) { this._pieces();redraw=true }
    if(this._markersDirty) { this._markers();redraw=true }
    if(this.fx.active) { this.fx.draw(this.now,this.lite,this.eye.angle,this);redraw=true }
    if(redraw||(!this.paused&&this._visibleForge)) {
      this._sites()
      this.renderer.render(this.scene,this.camera)
    }
  }
  destroy() {
    cancelAnimationFrame(this.frame)
    this._observer.disconnect()
    disposeTree(this.scene)
    this.scene.background.dispose()
    this.renderer.dispose()
    this.canvas.remove()
    this.game=null
  }
}
