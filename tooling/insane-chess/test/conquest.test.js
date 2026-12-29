import {test} from 'node:test'
import assert from 'node:assert/strict'
import {Conquest, ROUND_MS} from '../src/conquest.js'

function checkBoard(game) {
  const seen = new Set()
  const counts = [0,0]
  for (const p of game.pieces) {
    assert.equal(game.at(p.x,p.y),p)
    assert.ok(!p.dead && p.squad>=0 && p.squad<game.squads)
    assert.ok(!seen.has(p.id))
    seen.add(p.id)
    counts[p.side]++
  }
  assert.deepEqual(counts,game.counts)
  assert.equal(game._board.filter(Boolean).length,game.pieces.length)
  for (const site of game.sites) assert.ok(site.progress>=0 && site.progress<4)
}

function activate(game,side) {
  assert.equal(game.turn,side)
  const before=game.round
  const events=game.step()
  assert.equal(game.round,before+1)
  if (game.winner===null) assert.equal(game.turn,1-side)
  const squads=new Set()
  for (const e of events) {
    if (e.kind!=='move') continue
    assert.equal(e.piece.side,side)
    assert.ok(!squads.has(e.piece.squad))
    squads.add(e.piece.squad)
  }
  return events
}

// Controlled positions isolate a single rule from the 12–100 automatic orders.
function position() {
  const game = new Conquest(48)
  for (const p of game.pieces) game._remove(p)
  game.pieces=[]
  game._choose=()=>null
  return game
}

test('all maps deploy 16-piece squads, distinct regions and a fighting front',()=>{
  assert.equal(ROUND_MS,5000)
  for (const [n,squads,regions,sites] of [[48,12,9,3],[120,40,16,7],[300,100,25,13]]) {
    const g = new Conquest(n)
    checkBoard(g)
    assert.equal(g.squads,squads)
    assert.deepEqual(g.counts,[squads*16,squads*16])
    for (const side of g._armies) for (const squad of side) {
      assert.equal(squad.map(p=>p.type).sort().join(''),'bbknnppppppppqrr')
    }
    assert.equal(g.regions.length,regions)
    assert.equal(new Set(g.regions.map(r=>r.name)).size,regions)
    assert.equal(g.regions.reduce((a,r)=>a+r.w*r.h,0),n*n)
    assert.equal(g.sites.length,sites)
    for (const site of g.sites) {
      assert.ok(site.name)
      assert.equal(g.at(site.x,site.y),null)
    }
    for (const capital of g.capitals) {
      const king = g.at(capital.x,capital.y)
      assert.equal(king.side,capital.side)
      assert.equal(king.type,'k')
    }
    assert.equal(g.round,0)
    const moves = []
    for (const side of [1,0]) {
      const wave=activate(g,side).filter(e=>e.kind==='move')
      assert.equal(wave.length,squads)
      moves.push(...wave)
      checkBoard(g)
    }
    if (n!==300) assert.ok(moves.some(e=>e.captured && Math.abs(e.x-n/2)<5 && Math.abs(e.y-n/2)<5))
    checkBoard(g)
  }
})

test('300 board opens at home in 20 mirrored ranks with 10 squads across and two-file aisles',()=>{
  const g = new Conquest(300)
  assert.deepEqual(g.focus,{x:150,y:277})
  assert.equal(new Set(g.sites.map(s=>s.y*g.size+s.x)).size,13)
  for (const s of g.sites) {
    assert.equal(g.at(s.x,s.y),null)
    assert.ok(!g.capitals.some(c=>c.x===s.x && c.y===s.y))
  }
  for(const side of [0,1]) {
    const rows=new Map()
    for (const p of g.pieces.filter(p=>p.side===side)) {
      if (!rows.has(p.y)) rows.set(p.y,[])
      rows.get(p.y).push(p)
      const peer=g.at(300-p.x,299-p.y)
      assert.equal(peer.side,1-side)
      assert.equal(peer.type,p.type)
      assert.equal(peer.squad,p.squad)
    }
    assert.equal(rows.size,20)
    for(let i=0;i<20;i++) {
      const row=rows.get(side ? i+3 : 296-i)
      assert.equal(row.length,80)
      assert.equal(new Set(row.map(p=>p.squad)).size,10)
      assert.equal(row.every(p=>p.type==='p'),i%2===1)
      row.sort((a,b)=>a.x-b.x)
      for (let j=1;j<row.length;j++) {
        assert.equal(row[j].x-row[j-1].x,j%8===0 ? 3 : 1)
      }
    }
    for (const squad of g._armies[side]) {
      assert.equal(new Set(squad.map(p=>p.y)).size,2)
      assert.equal(new Set(squad.map(p=>p.x)).size,8)
      assert.ok(squad.some(p=>g.moves(p).length))
    }
  }
  const pawn=g.at(g.focus.x,g.focus.y)
  assert.equal(pawn.type,'p')
  assert.equal(pawn.side,0)
  assert.equal(pawn.squad,0)
  assert.equal(g.at(150,22).squad,0)
  assert.ok(g.queue(pawn,150,275))
  const opening=activate(g,1).filter(e=>e.kind==='move')
  assert.equal(opening.length,100)
  assert.equal(pawn.y,277)
  assert.equal(g.orders.get(pawn.squad).piece,pawn)
  const moves=activate(g,0).filter(e=>e.kind==='move')
  assert.equal(moves.length,100)
  assert.equal(moves[0].piece,pawn)
  assert.equal(new Set([...opening,...moves].map(e=>e.piece.side*100+e.piece.squad)).size,200)
  assert.equal(pawn.y,275)
  assert.equal(g.orders.size,0)
  checkBoard(g)
})

test('home formations engage rapidly and preserve alternating initiative',()=>{
  for (const difficulty of ['easy','normal','hard']) {
    const game=new Conquest(300,difficulty)
    let capture=false, site=false
    // Each side gets the same four activations as in the simultaneous format.
    for (let i=1;i<=8;i++) {
      const events=activate(game,i%2)
      const moves=events.filter(e=>e.kind==='move')
      assert.equal(moves[0].piece.side,i%2)
      capture ||= moves.some(e=>e.captured)
      site ||= events.some(e=>e.kind==='site')
    }
    assert.ok(capture && site)
    checkBoard(game)
  }
})

test('manual orders replace earlier orders within a squad and respect board occupancy',()=>{
  const g = new Conquest(48)
  const choose=g._choose.bind(g)
  g._choose=(side,squad)=>side ? null : choose(side,squad)
  const a = g.at(22,24), b = g.at(25,24), enemy = g.at(23,23)
  assert.equal(a.squad,b.squad)
  assert.ok(!g.queue(enemy,a.x,a.y))
  assert.ok(!g.queue(a,22,25))
  assert.ok(g.queue(a,23,23))
  assert.ok(g.queue(b,26,23))
  assert.equal(g.orders.size,1)
  assert.equal(g.orders.get(a.squad).piece,b)
  assert.ok(g.cancel(a.squad))
  assert.ok(g.queue(a,23,23))
  assert.deepEqual(activate(g,1),[])
  assert.equal(g.orders.get(a.squad).piece,a)
  const actions=activate(g,0)
  assert.equal(actions[0].piece,a)
  assert.equal(actions[0].captured,enemy)
  assert.ok(!g.pieces.includes(enemy))
  assert.equal(g.orders.size,0)
  assert.equal(actions.filter(e=>e.kind==='move' && e.piece.side===0 && e.piece.squad===a.squad).length,1)
  checkBoard(g)
})

test('Black invalidates captured pieces, blocked rays and vanished captures but preserves legal White orders',()=>{
  const g=position()
  const victim=g._add(0,0,'n',3,6)
  const rook=g._add(0,1,'r',10,10)
  const pawn=g._add(0,2,'p',19,15)
  const safe=g._add(0,3,'p',30,20)
  const raid=g._add(1,0,'r',3,2)
  const blocker=g._add(1,1,'r',13,7)
  const runner=g._add(1,2,'r',20,14)
  const attacks=[
    {piece:raid,x:3,y:6},
    {piece:blocker,x:10,y:7},
    {piece:runner,x:21,y:14}
  ]
  g._choose=(side,squad)=>side ? attacks[squad]??null : null
  assert.ok(g.queue(victim,4,8))
  assert.ok(g.queue(rook,10,4))
  assert.ok(g.queue(pawn,20,14))
  assert.ok(g.queue(safe,30,18))
  assert.equal(g.orders.size,4)
  const moves=activate(g,1).filter(e=>e.kind==='move')
  assert.equal(moves.length,3)
  assert.equal(g.at(3,6),raid)
  assert.equal(g.at(10,7),blocker)
  assert.equal(g.at(20,14),null)
  assert.equal(g.at(30,20),safe)
  assert.deepEqual([...g.orders.keys()],[safe.squad])
  assert.equal(g.orders.get(safe.squad).piece,safe)
  assert.deepEqual(activate(g,0).map(e=>e.piece),[safe])
  assert.equal(g.at(30,18),safe)
  assert.equal(g.at(10,10),rook)
  assert.equal(g.at(19,15),pawn)
  assert.equal(g.orders.size,0)
  checkBoard(g)
})

test('a White order blocking another route restores the blocked squad’s bot activation',()=>{
  const g=position()
  const first=g._add(0,0,'r',4,8)
  const second=g._add(0,1,'r',8,12)
  activate(g,1)
  assert.ok(g.queue(first,8,8))
  assert.ok(g.queue(second,8,5))
  const considered=[]
  g._choose=(side,squad)=>{
    considered.push(squad)
    return squad===1 ? {piece:second,x:9,y:12} : null
  }
  const events=activate(g,0)
  assert.ok(!considered.includes(0))
  assert.ok(considered.includes(1))
  assert.deepEqual(events.map(e=>e.piece),[first,second])
  assert.equal(g.at(8,8),first)
  assert.equal(g.at(8,5),null)
  assert.equal(g.at(9,12),second)
  assert.equal(g.orders.size,0)
  checkBoard(g)
})

test('pawns advance, cannot jump, capture diagonally and promote at the far edge',()=>{
  const g = position(), pawn=g._add(0,1,'p',8,3)
  const block=g._add(0,1,'p',8,2)
  assert.deepEqual(g.moves(pawn),[])
  g._remove(block)
  assert.ok(g.queue(pawn,8,1))
  assert.deepEqual(activate(g,1),[])
  activate(g,0)
  const foe=g._add(1,2,'r',9,0)
  assert.ok(g.queue(pawn,9,0))
  assert.deepEqual(activate(g,1),[])
  const [event]=activate(g,0)
  assert.ok(event.promotion)
  assert.equal(event.captured,foe)
  assert.equal(pawn.type,'q')
  checkBoard(g)
})

test('sliders stop at the first blocker and knights can jump',()=>{
  const g=position()
  const rook=g._add(0,0,'r',2,1)
  const knight=g._add(0,1,'n',3,1)
  g._add(1,2,'b',2,3)
  assert.ok(g.moves(rook).some(m=>m.x===2 && m.y===3 && m.capture))
  assert.ok(!g.moves(rook).some(m=>m.y>3 || m.x>2))
  assert.ok(g.moves(knight).some(m=>m.x===2 && m.y===3 && m.capture))
})

test('only owner turns count toward four-turn queen production and recapture resets progress',()=>{
  const g = position()
  const first = g._add(0,4,'r',24,27)
  assert.ok(g.queue(first,24,24))
  activate(g,1)
  activate(g,0)
  const site=g.sites[0]
  assert.equal(site.owner,0)
  assert.equal(site.progress,1)
  assert.ok(g.queue(first,24,30))
  assert.deepEqual(activate(g,1),[])
  assert.equal(site.progress,1)
  activate(g,0)
  assert.equal(site.progress,2)
  const second=g._add(1,3,'b',22,22)
  g._apply({piece:second,x:24,y:24},[])
  assert.equal(site.owner,1)
  assert.equal(site.progress,0)
  for (let i=1;i<=3;i++) {
    assert.deepEqual(activate(g,1),[])
    assert.equal(site.progress,i)
    assert.deepEqual(activate(g,0),[])
    assert.equal(site.progress,i)
  }
  const [event]=activate(g,1)
  assert.equal(event.kind,'spawn')
  assert.equal(event.site,site)
  assert.equal(event.piece.squad,3)
  assert.equal(event.piece.side,1)
  assert.equal(event.piece.type,'q')
  assert.equal(site.progress,0)
  checkBoard(g)
})

test('a capital rebuilds and remains shielded for two full enemy turns, third hit wins',()=>{
  const g=position()
  const c=g.capitals[1]
  g._add(1,2,'k',c.x,c.y)
  for (let hits=1;hits<=3;hits++) {
    const rook=g._add(0,0,'r',c.x,c.y-1)
    assert.ok(g.queue(rook,c.x,c.y))
    assert.deepEqual(activate(g,1),[])
    assert.equal(c.hits,hits-1)
    const events=activate(g,0)
    assert.equal(events.filter(e=>e.kind==='capital').length,1)
    assert.equal(c.hits,hits)
    if (hits===3) break
    assert.equal(g.winner,null)
    assert.equal(g.at(c.x,c.y).type,'k')
    assert.ok(!g.pieces.includes(rook))
    const next=g._add(0,0,'r',c.x,0)
    for (let shield=2;shield>0;shield--) {
      assert.equal(c.shield,shield)
      assert.ok(!g.queue(next,c.x,c.y))
      assert.deepEqual(activate(g,1),[])
      assert.equal(c.shield,shield)
      assert.ok(!g.queue(next,c.x,c.y))
      assert.deepEqual(activate(g,0),[])
      assert.equal(c.shield,shield-1)
    }
    assert.equal(c.shield,0)
    assert.ok(g.queue(next,c.x,c.y))
    g.cancel(0)
    g._remove(next)
  }
  assert.equal(g.winner,0)
  assert.deepEqual(g.step(),[])
  assert.deepEqual(g.moves(g.pieces[0]),[])
  checkBoard(g)
})

test('White capital shields also expire only after two subsequent Black attacks',()=>{
  const g=position()
  const home=g.capitals[0]
  g._add(0,0,'k',home.x,home.y)
  const raider=g._add(1,1,'r',home.x,home.y+1)
  g._choose=(side,squad)=>side===1 && squad===1 ? {piece:raider,x:home.x,y:home.y} : null
  activate(g,1)
  assert.equal(home.hits,1)
  assert.equal(home.shield,2)
  const next=g._add(1,2,'r',home.x,home.y+2)
  const canCapture=()=>g.moves(next).some(m=>m.x===home.x && m.y===home.y)
  g._choose=()=>null
  for (const left of [2,1]) {
    assert.equal(canCapture(),false)
    activate(g,0)
    assert.equal(home.shield,left)
    assert.equal(canCapture(),false)
    activate(g,1)
    assert.equal(home.shield,left-1)
  }
  assert.equal(canCapture(),true)
  checkBoard(g)
})

test('a bot rallies to a forge and retakes it when the enemy occupies it',()=>{
  const g=position()
  delete g._choose
  const rook=g._add(0,0,'r',28,24)
  const site=g.sites[0]
  g._threats()
  assert.deepEqual(g._choose(0,0),{piece:rook,x:site.x,y:site.y})
  const enemy=g._add(1,3,'n',site.x,site.y)
  site.owner=1
  const choose=g._choose.bind(g)
  g._choose=(side,squad)=>side ? null : choose(side,squad)
  activate(g,1)
  const events=activate(g,0)
  assert.equal(events[0].captured,enemy)
  assert.equal(site.owner,0)
  assert.equal(site.squad,rook.squad)
  checkBoard(g)
})

test('bots take an open capital and defenders interpose on a threatened file',()=>{
  for (const level of ['normal','hard']) {
    const g=position()
    delete g._choose
    g.difficulty=level
    const home=g.capitals[1]
    const defender=g._add(1,g._guard,'r',26,6)
    const raider=g._add(0,1,'r',24,10)
    g._add(1,g._guard,'k',home.x,home.y)
    g._threats()
    assert.deepEqual(g._choose(0,1),{piece:raider,x:home.x,y:home.y})
    const counter=g._choose(1,g._guard)
    assert.deepEqual(counter,{piece:defender,x:24,y:6})
    g._apply(counter,[])
    assert.ok(!g.moves(raider).some(m=>m.x===home.x && m.y===home.y))
    checkBoard(g)
  }
})

test('automated matches are reproducible, activate at most once per squad, and finish',()=>{
  for (const [size,level] of [[48,'easy'],[120,'normal'],[300,'hard']]) {
    const g=new Conquest(size,level,117)
    const twin=new Conquest(size,level,117)
    // Up to 120 activations per side, now in distinct five-second turns.
    while (g.round<240 && g.winner===null) {
      const events=activate(g,(g.round+1)%2)
      const activated=new Set()
      for (const e of events) {
        if (e.kind!=='move') continue
        const key=e.piece.side*g.squads+e.piece.squad
        assert.ok(!activated.has(key))
        activated.add(key)
      }
      if (g.round<=2) assert.deepEqual(events,activate(twin,g.round%2))
      checkBoard(g)
    }
    assert.notEqual(g.winner,null)
    assert.equal(g.capitals[1-g.winner].hits,3)
    assert.ok(g.capitals[g.winner].hits<3)
  }
})
