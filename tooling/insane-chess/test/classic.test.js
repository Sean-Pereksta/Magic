import test from 'node:test'
import assert from 'node:assert/strict'
import { Classic } from '../src/classic.js'
import { chooseMove } from '../src/classicBot.js'
import { Chess } from 'chess.js'

const coords = square => [square.charCodeAt(0)-97,8-Number(square[1])]
const at = (g,square) => g.at(...coords(square))
async function line(game,moves) {
  for (const m of moves.split(' ')) {
    assert.equal(await game.move(at(game,m),...coords(m.slice(2)),m[4]),true,m)
    assert.equal(game.pieces.length,game.counts[0]+game.counts[1])
    for (const p of game.pieces) {
      assert.equal(game.chess.get('abcdefgh'[p.x]+(8-p.y)).type,p.type)
    }
  }
}

test('Local game alternates seats and permits only legal moves', async () => {
  const game = new Classic()
  const pawn=at(game,'e2')
  assert.equal(game.canPlay,true)
  assert.equal(game.mySide,0)
  assert.deepEqual(game.moves(pawn.id).map(m=>m.y),[5,4])
  assert.deepEqual(game.moves(at(game,'e7')),[])
  assert.equal(await game.move(pawn,4,3),false)
  await line(game,'e2e4')
  assert.equal(game.mySide,1)
  assert.equal(at(game,'e4'),pawn)
  assert.equal(await game.move(pawn,4,3),false)
  assert.equal(game.undo(),true)
  assert.equal(at(game,'e2'),pawn)
  assert.equal(game.undo(),false)
})

test('Checkmate ends play, undo restores the game and resignation awards the right seat', async () => {
  const game = new Classic()
  await line(game,'f2f3 e7e5 g2g4 d8h4')
  assert.equal(game.winner,1)
  assert.equal(game.inCheck,true)
  assert.equal(game.canPlay,false)
  assert.equal(game.history.at(-1),'Qh4#')
  assert.equal(game.undo(),true)
  assert.equal(game.inCheck,false)
  assert.equal(game.canPlay,true)
  await game.resign()
  assert.equal(game.winner,0)
})

test('Repetition produces a draw', async () => {
  const game = new Classic()
  await line(game,'g1f3 g8f6 f3g1 f6g8 g1f3 g8f6 f3g1 f6g8')
  assert.equal(game.over,true)
  assert.equal(game.winner,null)
  assert.match(game.result,/Threefold/)
})

test('Castling emits both movements and undoes both atomically', async () => {
  let events
  const game = new Classic({onChange:e=>events=e})
  await line(game,'e2e4 e7e5 g1f3 b8c6 f1c4 g8f6 e1g1')
  assert.deepEqual(events.map(e=>e.piece.type),['k','r'])
  assert.equal(at(game,'f1').type,'r')
  game.undo()
  assert.equal(at(game,'e1').type,'k')
  assert.equal(at(game,'h1').type,'r')
})

test('En passant marks the empty square and captures the correct pawn', async () => {
  const game = new Classic()
  await line(game,'e2e4 a7a6 e4e5 d7d5')
  const pawn = at(game,'d5')
  assert.equal(game.moves(at(game,'e5')).find(m=>m.x===3 && m.y===2).capture,true)
  await line(game,'e5d6')
  assert.equal(game.lastMove.captured,pawn)
  assert.equal(at(game,'d5'),null)
  game.undo()
  assert.equal(at(game,'d5'),pawn)
})

test('Promotions use a single target, including underpromotions', async () => {
  const game = new Classic()
  await line(game,'a2a4 h7h5 a4a5 h5h4 a5a6 h4h3 a6b7 h3g2')
  const targets=game.moves(at(game,'b7'))
  assert.equal(targets.length,2)
  assert.ok(targets.every(m=>m.promotion))
  for (const piece of 'nbrq') {
    await line(game,'b7a8'+piece)
    assert.equal(at(game,'a8').type,piece)
    assert.equal(game.lastMove.promotion,true)
    game.undo()
    assert.equal(at(game,'b7').type,'p')
    assert.equal(at(game,'a8').type,'r')
  }
})

test('Bot mode rejects opponent input, responds once and undoes a pair',async () => {
  const game = new Classic({mode:'bot',difficulty:'easy'})
  await line(game,'e2e4')
  assert.equal(await game.move(at(game,'e7'),4,3),false)
  await new Promise(resolve=>game.onChange=resolve)
  assert.equal(game.round,2)
  assert.equal(game.undo(),true)
  assert.equal(game.round,0)
  await line(game,'d2d4')
  game.destroy()
  assert.equal(game.canPlay,false)
})

test('All three bot levels find immediate mate', () => {
  const c = new Chess()
  for (const m of ['f3','e5','g4']) c.move(m)
  for (const level of ['easy','normal','hard']) {
    assert.equal(chooseMove(c.fen(),level),'d8h4')
  }
})

test('Normal and hard take a hanging queen', () => {
  const fen = '4k3/8/8/4q3/8/8/4R3/4K3 w - - 0 1'
  for (const level of ['normal','hard']) assert.equal(chooseMove(fen,level),'e2e5')
})

test('Hard finds forced mate in two against every legal reply', () => {
  const c = new Chess('7k/8/5K2/8/8/8/8/3Q4 w - - 0 1')
  assert.ok(!c.moves().some(m=>m.endsWith('#')))
  c.move(chooseMove(c.fen(),'hard'))
  const defenses = c.moves()
  assert.ok(defenses.length)
  for (const reply of defenses) {
    c.move(reply)
    c.move(chooseMove(c.fen(),'hard'))
    assert.ok(c.isCheckmate())
    c.undo()
    c.undo()
  }
})
