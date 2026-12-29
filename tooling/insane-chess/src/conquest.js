// Conquest uses the same orientation as the 8x8 board: white starts at high y.
// A step is a five-second team turn. Black opens, White follows.
const FILES = {
  48: [5, 4, 3],
  120: [11, 10, 10, 9],
  300: Array(10).fill(10),
}
export const ROUND_MS = 5000
export const FORGE_ROUNDS = 4
export const CAPITAL_HITS = 3
const SHIELD_ROUNDS = 2
const ORTHO = [[1,0],[-1,0],[0,1],[0,-1]]
const DIAG = [[1,1],[1,-1],[-1,1],[-1,-1]]
const ALL = ORTHO.concat(DIAG)
const KNIGHT = [[1,2],[2,1],[2,-1],[1,-2],[-1,-2],[-2,-1],[-2,1],[-1,2]]
const VALUE = {p:1,n:3,b:4,r:6,k:3,q:10}
const LAND = {
  m: ['meadow', 'Crownfields', 'Windmill Plain', 'Honeyvale', 'Kingsmead'],
  f: ['forest', 'Oakheart', 'Thornwood', 'Pine Hollow', 'Elderwood'],
  c: ['coast', 'Siren Bay', 'Tidewatch', 'Saltwind', 'Azure Strand'],
  s: ['marsh', 'Ghostfen', 'Murkmoor', 'Reedwater', 'Bog Hollow'],
  t: ['twilight', 'Moonfall', 'Duskmoor', 'Starfall', 'Eclipse Vale'],
  d: ['desert', 'Sunspire', 'Amber Dunes', 'Glass Mesa', 'Dust Bowl'],
  g: ['glacier', 'Frostfang', 'Rimewall', 'Ice Crown', 'Winterkeep'],
  v: ['volcanic', 'Cinder Peak', 'Ember Crags', 'Ashen Pass', 'Flame Ridge'],
}
// The heartland is intentionally offset on the even-width middle map.
const MAPS = {
  48: {rows:['gvt','fdm','scf'], edges:[0,16,32,48]},
  120: {rows:['ftvm','svtd','cdgf','gsfc'], edges:[0,24,48,90,120]},
  300: {rows:['cgvtf','gsvdf','tfmmc','cdsfv','dgtsm'], edges:[0,60,120,180,240,300]},
}

const distance = (x,y,q) => Math.max(Math.abs(q.x-x),Math.abs(q.y-y))
const cost = (x,y,q) => distance(x,y,q) + 0.25*(Math.abs(q.x-x)+Math.abs(q.y-y))

export class Conquest {
  constructor(size=300, difficulty='normal', seed=42) {
    if (!Object.hasOwn(FILES,size)) throw new RangeError('Choose a 48, 120 or 300 square map')
    this.size = Number(size)
    this.difficulty = difficulty
    this.squads = FILES[size].reduce((a,b)=>a+b)
    this.round = 0
    this.winner = null
    this.focus = {x:size/2,y:size/2}
    this.orders = new Map()
    this.pieces = []
    this.counts = [0,0]
    this.sites = []
    this.capitals = [0,1].map(side=>({
      side,x:size/2,y:side ? 3 : size-4,hits:0,shield:0,
    }))
    this._seed = seed >>> 0
    this._serial = 0
    this._board = new Array(size*size).fill(null)
    this._forges = new Array(size*size).fill(null)
    this._danger = [new Uint8Array(size*size),new Uint8Array(size*size)]
    this._lanes = [new Uint8Array(size*size),new Uint8Array(size*size)]
    this._armies = [0,1].map(()=>Array.from({length:this.squads},()=>[]))
    this._guards = new Set()
    this._initiative = Array.from({length:this.squads},(_,i)=>i)
    this._makeMap()
    this._deploy()
    this._placeSites()
  }

  get turn() { return (this.round+1)&1 }

  _random() {
    this._seed = (Math.imul(this._seed,1664525)+1013904223) >>> 0
    return this._seed / 4294967296
  }

  _makeMap() {
    const {rows,edges} = MAPS[this.size]
    const used = {}
    this.regions = []
    rows.forEach((row,j)=>Array.from(row,(code,i)=>{
      const index = used[code] = (used[code] || 0)+1
      this.regions.push({
        x:edges[i],y:edges[j],w:edges[i+1]-edges[i],h:edges[j+1]-edges[j],
        biome:LAND[code][0],name:LAND[code][index],
      })
    }))
  }

  regionAt(x,y) {
    return this.regions.find(r=>x>=r.x && y>=r.y && x<r.x+r.w && y<r.y+r.h)
  }

  _deploy() {
    const files = FILES[this.size], mid = this.size/2
    // Ten formations deep, each a pawn rank and an officer rank. Two clear
    // files between squads let both columns deploy through the same aisle
    // without blocking one another. The first squad leads the center file.
    const packed = this.size===300
    const front = this.capitals[0].y - 2*(files.length-1)
    if (packed) this.focus.y = front-1
    let base = 0
    for (let row=0; row<files.length; row++) {
      const cols = files[row], center = cols>>1
      const depth = Math.round((mid-6)*Math.pow(row/(files.length-1),1.35))
      for (let col=0; col<cols; col++) {
        const squad = base + (col-center+cols)%cols
        const x = packed ? mid+10*(col-center) : Math.min(this.size-5,Math.floor((col+0.5)*this.size/cols))
        const stagger = row!==0 && row<files.length-1 ? ((col*3+row)%5)-2 : 0
        const y = packed ? front+2*row : mid+2+depth+stagger
        if (row===files.length-1) {
          if (col===center) this._guard = squad
          if (Math.abs(col-center)<=(packed ? 1 : 0)) this._guards.add(squad)
        }
        for (let side=0; side<2; side++) {
          const dir = side ? -1 : 1
          const back = side ? this.size-1-y : y
          const anchor = packed && side ? this.size-x : x
          for (let file=0; file<8; file++) {
            const px = anchor + dir*(file-4)
            // Only the two smaller maps open with scouts already in contact.
            const scout = !packed && !row && (file===2 || file===5)
            this._add(side,squad,'rnbqkbnr'[file],px,back)
            this._add(side,squad,'p',px,back-dir*(scout ? 2 : 1))
          }
        }
      }
      base+=cols
    }
  }

  _placeSites() {
    const mid = this.size/2
    const sites = [[0,0],[0.6,0.55],[-0.6,-0.55]]
    if (this.size>48) sites.push([-0.58,0.55],[0.58,-0.55],[-0.73,0],[0.73,0])
    if (this.size===300) sites.push([0,0.42],[0,-0.42],[0.34,0.78],[-0.34,-0.78],[-0.34,0.78],[0.34,-0.78])
    for (const [dx,dy] of sites) {
      const x = mid+Math.round(dx*mid)
      let y = mid+Math.round(dy*mid)
      while (this.at(x,y)) y += dy<0 ? 1 : -1
      const site = {x,y,owner:null,progress:0,name:this.regionAt(x,y).name}
      this.sites.push(site)
      this._forges[y*this.size+x] = site
    }
  }

  _add(side,squad,type,x,y) {
    const piece = {id:++this._serial,side,squad,type,x,y,moved:false}
    this._board[y*this.size+x] = piece
    this._armies[side][squad].push(piece)
    this.pieces.push(piece)
    this.counts[side]++
    return piece
  }

  _remove(piece) {
    const army = this._armies[piece.side][piece.squad]
    army.splice(army.indexOf(piece),1)
    this._board[piece.y*this.size+piece.x] = null
    this.counts[piece.side]--
    piece.dead = true
  }

  at(x,y) {
    return x>=0 && y>=0 && x<this.size && y<this.size ? this._board[y*this.size+x] : null
  }

  // Shared ray walk for human move hints, squad orders and threat maps.
  // Attack maps include the first friendly blocker and pawn diagonals only.
  _scan(p,attacks,visit) {
    const {x,y,side,type} = p
    const n = this.size, board = this._board
    const enemy = this.capitals[1-side]
    const shield = enemy.shield>0 ? enemy.y*n+enemy.x : -1
    if (type==='p') {
      const dy = side ? 1 : -1
      const ny = y+dy
      if (ny<0 || ny>=n) return
      const i = ny*n+x
      if (!attacks && !board[i] && i!==shield) {
        visit(x,ny,null,i)
        const j = i+dy*n
        if (!p.moved && j>=0 && j<n*n && j!==shield && !board[j]) visit(x,ny+dy,null,j)
      }
      for (let dx=-1; dx<=1; dx+=2) {
        if (x+dx<0 || x+dx>=n || i+dx===shield) continue
        const target = board[i+dx]
        if (attacks || (target && target.side!==side)) visit(x+dx,ny,target,i+dx)
      }
      return
    }
    const dirs = type==='r' ? ORTHO : type==='b' ? DIAG : type==='n' ? KNIGHT : ALL
    const step = type==='k' || type==='n'
    for (let d=0; d<dirs.length; d++) {
      const dx = dirs[d][0], dy = dirs[d][1]
      let tx = x+dx, ty = y+dy
      while (tx>=0 && ty>=0 && tx<n && ty<n) {
        const idx = ty*n+tx, target = board[idx]
        if (idx===shield) break
        if (attacks || !target || target.side!==side) visit(tx,ty,target,idx)
        if (target || step) break
        tx+=dx
        ty+=dy
      }
    }
  }

  moves(piece) {
    if (this.winner!==null || !piece || this.at(piece.x,piece.y)!==piece) return []
    const list = []
    this._scan(piece,false,(x,y,target)=>list.push({x,y,capture:!!target}))
    return list
  }

  queue(piece,x,y) {
    if (piece?.side!==0 || !this.moves(piece).some(m=>m.x===x && m.y===y)) return false
    for (const [squad,order] of this.orders) if (order.x===x && order.y===y) this.cancel(squad)
    this.orders.set(piece.squad,{piece,x,y})
    return true
  }

  cancel(squad) { return this.orders.delete(squad) }

  _threats() {
    const maps = this._danger
    maps[0].fill(0)
    maps[1].fill(0)
    let map
    function mark(x,y,target,idx) { map[idx]++ }
    for (const p of this.pieces) {
      if (p.dead) continue
      map = maps[p.side]
      this._scan(p,true,mark)
    }
    // Read open lines once per wave. Bit 1 is a file/rank, 2 a diagonal,
    // and 4 marks a square where a blocker can stop an immediate raid.
    for (const base of this.capitals) {
      const lanes = this._lanes[base.side]
      lanes.fill(0)
      for (let i=0; i<ALL.length; i++) {
        const [dx,dy] = ALL[i], kind = i<4 ? 1 : 2
        let x=base.x+dx, y=base.y+dy
        while (x>=0 && y>=0 && x<this.size && y<this.size) {
          lanes[y*this.size+x]=kind
          const unit = this.at(x,y)
          if (unit) {
            if (unit.side!==base.side && (unit.type==='q' || unit.type===(kind===1 ? 'r' : 'b'))) {
              while (x!==base.x || y!==base.y) {
                lanes[y*this.size+x]|=4
                x-=dx
                y-=dy
              }
            }
            break
          }
          x+=dx
          y+=dy
        }
      }
    }
  }

  _objective(side,squad,army) {
    const base = this.capitals[side], enemy = this.capitals[1-side]
    if (this._guards.has(squad)) return base
    const assault = side && this.difficulty==='hard' ? 2 : 3
    if (squad%assault===1 && !enemy.shield) return enemy
    // Each squad rallies toward the nearest uncaptured forge. A reserved
    // fraction of squads keeps pressing the capital, even in a close fight.
    let goal = enemy, best = Infinity
    for (const site of this.sites) {
      if (site.owner===side) continue
      for (const p of army) {
        const d = cost(p.x,p.y,site)
        if (d<best) { best=d; goal=site }
      }
    }
    return goal
  }

  _choose(side,squad) {
    const army = this._armies[side][squad]
    if (!army.length) return null
    const home = this.capitals[side], enemy = this.capitals[1-side]
    const goal = this._objective(side,squad,army)
    const hostile = this._danger[1-side], allied = this._danger[side]
    const defense = this._lanes[side], attack = this._lanes[1-side]
    const guard = this._guards.has(squad)
    const skill = !side ? 1 : this.difficulty==='easy' ? 0 : this.difficulty==='hard' ? 2 : 1
    const noise = [100,19,7][skill], caution = [0.2,0.8,1][skill]
    let best = -Infinity, piece, tx, ty
    let p, oldCost, exposed, oldValue, onForge, defending, strike
    const evaluate = (x,y,target,idx)=>{
      if (x===enemy.x && y===enemy.y) {
        best = Infinity
        piece=p; tx=x; ty=y
        return
      }
      const site = this._forges[idx]
      const gain = oldCost-cost(x,y,goal)
      let score = Math.min(42,gain*5) + this._random()*noise
      if (site && site.owner!==side) score+=site===goal ? 246 : 190
      if (onForge) score-=28
      if (target) {
        score+=62+VALUE[target.type]*19
        if (distance(x,y,home)<=3) score+=150
      }
      if (hostile[idx]) {
        const loss = allied[idx]>1 ? oldValue*10 : 18+oldValue*15
        score-=loss*caution
      } else if (exposed) score+=(12+oldValue*6)*caution
      if (guard && distance(x,y,home)>4) score-=100
      if (defending && distance(x,y,home)>1) score-=guard ? 120 : 32
      if ((defense[idx]&4) && !home.shield) score+=skill===2 ? 270 : skill===1 ? 170 : 30
      if (skill===2 && (strike&attack[idx]) && !enemy.shield) score+=125
      // Against twenty ranks a head-on advance can stall indefinitely.
      // Assault squads use the side aisles to flank the last line, clear
      // defenders and line up a direct capture from behind the capital.
      if (this.size===300 && goal===enemy && !enemy.shield && strike && skill) {
        if (strike&attack[idx]) score+=160
        if (side ? y>=enemy.y : y<=enemy.y) score+=skill===2 ? 105 : 85
        if (target && distance(x,y,enemy)<10) score+=130
      }
      if (p.type==='p' && (y===0 || y===this.size-1)) score+=175
      if (x===p.lastX && y===p.lastY) score-=36
      if (p.lastRound===this.round-2) score-=9
      const dx = Math.abs(goal.x-x), dy = Math.abs(goal.y-y)
      if (p.type==='r' || p.type==='b' || p.type==='q') {
        if ((p.type!=='b' && (!dx || !dy)) || (p.type!=='r' && dx===dy)) score+=16
      }
      if (score>best) { best=score; piece=p; tx=x; ty=y }
    }
    for (let i=0; i<army.length && best!==Infinity; i++) {
      p = army[i]
      if (guard && p.x===home.x && p.y===home.y) continue
      const idx = p.y*this.size+p.x
      oldCost = cost(p.x,p.y,goal)
      exposed = hostile[idx]>0
      oldValue = VALUE[p.type]
      onForge = this._forges[idx]
      defending = distance(p.x,p.y,home)===1
      strike = p.type==='q' ? 3 : p.type==='r' ? 1 : p.type==='b' ? 2 : 0
      this._scan(p,false,evaluate)
    }
    return piece ? {piece,x:tx,y:ty} : null
  }

  _forge(site,events) {
    const side = site.owner
    if (side===null || ++site.progress<FORGE_ROUNDS) return
    const dir = side ? 1 : -1
    // Spawns use the capturing squad's flag. Search one more ring if crowded.
    for (let radius=1; radius<=3; radius++) {
      for (let dy=radius; dy>=-radius; dy--) {
        for (let dx=-radius; dx<=radius; dx++) {
          if (Math.max(Math.abs(dx),Math.abs(dy))!==radius) continue
          const x = site.x+dir*dx, y = site.y+dir*dy
          if (x<0 || y<0 || x>=this.size || y>=this.size || this.at(x,y)) continue
          if (this.capitals.some(c=>c.x===x && c.y===y) || this._forges[y*this.size+x]) continue
          const piece = this._add(side,site.squad,'q',x,y)
          events.push({kind:'spawn',piece,site})
          site.progress=0
          return
        }
      }
    }
    site.progress=FORGE_ROUNDS-1
  }

  _breach(piece,capital,events) {
    capital.hits++
    events.push({kind:'capital',piece,capital})
    if (capital.hits===CAPITAL_HITS) {
      this.winner=piece.side
      return
    }
    // A successful raider is spent. Restore defenders and block the capital
    // through the next two attacking turns, even if the king is moved away.
    this._remove(piece)
    capital.shield=SHIELD_ROUNDS
    capital.breached=this.round
    const {side,x,y} = capital
    const dy = side ? 1 : -1
    for (const [px,py,type] of [[x,y,'k'],[x-1,y,'r'],[x+1,y,'r'],[x,y+dy,'p'],[x-1,y+dy,'p'],[x+1,y+dy,'p']]) {
      if (this.at(px,py)) continue
      const unit = this._add(side,this._guard,type,px,py)
      events.push({kind:'spawn',piece:unit})
    }
  }

  _apply({piece,x,y},events) {
    const from = {x:piece.x,y:piece.y}
    const captured = this.at(x,y)
    if (captured) this._remove(captured)
    this._board[from.y*this.size+from.x]=null
    this._board[y*this.size+x]=piece
    piece.lastX=from.x
    piece.lastY=from.y
    piece.lastRound=this.round
    piece.moved=true
    piece.x=x
    piece.y=y
    const promotion = piece.type==='p' && (y===0 || y===this.size-1)
    if (promotion) piece.type='q'
    events.push({kind:'move',piece,from,x,y,captured,promotion})
    const capital = this.capitals[1-piece.side]
    if (x===capital.x && y===capital.y) this._breach(piece,capital,events)
    const site = this._forges[y*this.size+x]
    if (site && site.owner!==piece.side) {
      site.owner=piece.side
      site.squad=piece.squad
      site.progress=0
      events.push({kind:'site',site,piece})
    }
  }

  step() {
    if (this.winner!==null) return []
    const events = [], side = this.turn
    this.round++
    // White can plan on either clock. Apply orders only when White moves and
    // allow the squad bot to play if an earlier move closed the ordered route.
    if (side===0) for (const [squad,order] of this.orders) {
      if (this.winner!==null) break
      if (this.moves(order.piece).some(m=>m.x===order.x && m.y===order.y)) this._apply(order,events)
      else this.cancel(squad)
    }
    this._threats()
    // Randomize squad priority within the active army only.
    const ids = this._initiative
    for (let i=ids.length-1; i>0; i--) {
      const j = Math.floor(this._random()*(i+1))
      const tmp=ids[i]; ids[i]=ids[j]; ids[j]=tmp
    }
    for (const squad of ids) {
      if (this.winner!==null) break
      if (side===0 && this.orders.has(squad)) continue
      const move = this._choose(side,squad)
      if (move) this._apply(move,events)
    }
    const target = this.capitals[1-side]
    if (target.shield && target.breached!==this.round) target.shield--
    if (this.winner===null) for (const site of this.sites) {
      if (site.owner===side) this._forge(site,events)
    }
    if (side===0 || this.winner!==null) this.orders.clear()
    else for (const [squad,order] of this.orders) {
      if (!this.moves(order.piece).some(m=>m.x===order.x && m.y===order.y)) this.cancel(squad)
    }
    this.pieces=this.pieces.filter(p=>!p.dead)
    return events
  }
}
