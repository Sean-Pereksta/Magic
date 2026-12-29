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

// Controlled positions isolate a single rule from the 24–200 automatic orders.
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
    const moves = g.step().filter(e=>e.kind==='move')
    assert.equal(moves.length,squads*2)
    if (n!==300) assert.ok(moves.some(e=>e.captured && Math.abs(e.x-n/2)<5 && Math.abs(e.y-n/2)<5))
    checkBoard(g)
  }
})

test('300 board opens at home in eight straight mirror ranks with one-file squad aisles',()=>{
  const g = new Conquest(300)
  assert.deepEqual(g.focus,{x:150,y:289})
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
    assert.equal(rows.size,8)
    for(let i=0;i<8;i++) {
      const row=rows.get(side ? i+3 : 296-i)
      assert.equal(row.length,200)
      assert.equal(new Set(row.map(p=>p.squad)).size,25)
      assert.equal(row.every(p=>p.type==='p'),i%2===1)
      row.sort((a,b)=>a.x-b.x)
      for (let j=1;j<row.length;j++) {
        assert.equal(row[j].x-row[j-1].x,j%8===0 ? 2 : 1)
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
  assert.ok(g.queue(pawn,150,287))
  const moves=g.step().filter(e=>e.kind==='move')
  assert.equal(moves.length,200)
  assert.equal(moves[0].piece,pawn)
  assert.equal(new Set(moves.map(e=>e.piece.side*100+e.piece.squad)).size,200)
  assert.equal(pawn.y,287)
  checkBoard(g)
})

test('home formations engage rapidly and preserve alternating initiative',()=>{
  for (const difficulty of ['easy','normal','hard']) {
    const game=new Conquest(300,difficulty)
    let capture=false, site=false
    for (let i=1;i<=4;i++) {
      const events=game.step()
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
  const actions=g.step()
  assert.equal(actions[0].piece,a)
  assert.equal(actions[0].captured,enemy)
  assert.ok(!g.pieces.includes(enemy))
  assert.equal(g.orders.size,0)
  assert.equal(actions.filter(e=>e.kind==='move' && e.piece.side===0 && e.piece.squad===a.squad).length,1)
  checkBoard(g)
})

test('pawns advance, cannot jump, capture diagonally and promote at the far edge',()=>{
  const g = position(), pawn=g._add(0,1,'p',8,3)
  const block=g._add(0,1,'p',8,2)
  assert.deepEqual(g.moves(pawn),[])
  g._remove(block)
  assert.ok(g.queue(pawn,8,1))
  g.step()
  const foe=g._add(1,2,'r',9,0)
  assert.ok(g.queue(pawn,9,0))
  const [event]=g.step()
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

test('four rounds under a flag produce a queen with the capturing squad number',()=>{
  const g = position()
  const first = g._add(0,4,'r',24,27)
  assert.ok(g.queue(first,24,24))
  g.step()
  const site=g.sites[0]
  assert.equal(site.owner,0)
  assert.equal(site.progress,1)
  assert.ok(g.queue(first,24,30))
  g.step()
  const second=g._add(1,3,'b',22,22)
  g._apply({piece:second,x:24,y:24},[])
  assert.equal(site.owner,1)
  assert.equal(site.progress,0)
  for (let i=0;i<3;i++) assert.equal(g.step().length,0)
  const [event]=g.step()
  assert.equal(event.kind,'spawn')
  assert.equal(event.site,site)
  assert.equal(event.piece.squad,3)
  assert.equal(event.piece.side,1)
  assert.equal(event.piece.type,'q')
  assert.equal(site.progress,0)
  checkBoard(g)
})

test('a capital rebuilds and remains shielded for two complete waves, third hit wins',()=>{
  const g=position()
  const c=g.capitals[1]
  g._add(1,2,'k',c.x,c.y)
  for (let hits=1;hits<=3;hits++) {
    const rook=g._add(0,0,'r',c.x,c.y-1)
    assert.ok(g.queue(rook,c.x,c.y))
    const events=g.step()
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
      g.step()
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
  const events=g.step()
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
    while (g.round<120 && g.winner===null) {
      const events=g.step()
      const activated=new Set()
      for (const e of events) {
        if (e.kind!=='move') continue
        const key=e.piece.side*g.squads+e.piece.squad
        assert.ok(!activated.has(key))
        activated.add(key)
      }
      if (g.round===1) assert.deepEqual(events,twin.step())
      checkBoard(g)
    }
    assert.notEqual(g.winner,null)
    assert.equal(g.capitals[1-g.winner].hits,3)
    assert.ok(g.capitals[g.winner].hits<3)
  }
})
