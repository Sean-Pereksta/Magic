import { Chess } from 'chess.js'

// Keep the search and all of its chess.js allocations off the animation thread.
const value = { p:100, n:315, b:330, r:500, q:900, k:20000 }
const mate = 1e6
const timeout = Symbol('time budget')
const nameOf = s => typeof s==='number' ? 'abcdefgh'[s & 7]+(8 - (s>>4)) : s
const lanOf = m => nameOf(m.from)+nameOf(m.to)+(m.promotion||'')

function squareValue(piece, square, color) {
  const x = typeof square==='number' ? square & 7 : square.charCodeAt(0) - 97
  const rank = typeof square==='number' ? square >> 4 : 8 - Number(square[1])
  const y = color === 'w' ? 7 - rank : rank
  const center = 7 - Math.abs(3.5 - x) - Math.abs(3.5 - y)
  switch (piece) {
    case 'p': return y * y + center * 3 + (y >= 3 && (x === 3 || x === 4) ? 14 : 0)
    case 'n': return center * 7 - (y === 0 ? 14 : 0)
    case 'b': return center * 4 - (y === 0 ? 10 : 0)
    case 'r': return y === 6 ? 20 : center
    case 'q': return center * 2
    case 'k': return y === 0 && (x <= 2 || x >= 6) ? 28 : -center * 5
  }
}

function gain(move) {
  return (value[move.captured] || 0)
    + (move.promotion ? value[move.promotion] - value.p : 0)
    + squareValue(move.promotion || move.piece, move.to, move.color)
    - squareValue(move.piece, move.from, move.color)
}

// A search visits thousands of positions, but only one needs display notation.
// chess.js 1.4 exposes the underlying 0x88 search moves in its JS build. If a
// future version changes them, fall back to the public API, still time-limited.
function searchBoard(game) {
  if (typeof game._moves === 'function' && typeof game._makeMove === 'function' &&
      typeof game._undoMove === 'function' && typeof game._moves()[0]?.from === 'number') {
    return {
      moves: () => game._moves(),
      push: m => game._makeMove(m),
      pop: () => game._undoMove()
    }
  }
  return {
    moves: () => game.moves({verbose:true}),
    push: m => game.move(m),
    pop: () => game.undo()
  }
}

// Iterative deepening retains a complete result even on very slow devices.
export function chooseMove(fen, difficulty, budget = difficulty === 'hard' ? 900 : 180) {
  const game = new Chess(fen)
  const end = performance.now() + budget
  const legal = game.moves({verbose:true})
  if (!legal.length) return null
  const winning = legal.find(m => m.san.endsWith('#'))
  if (winning) return winning.lan
  if (difficulty === 'easy') {
    const captures = legal.filter(m => m.captured || m.promotion)
    const pool = captures.length && Math.random() < 0.45 ? captures : legal
    return pool[Math.floor(Math.random() * pool.length)].lan
  }

  const board = searchBoard(game)
  const pieces = game.board().flat().filter(Boolean)
  const balance = pieces.reduce((score,p) => score + (p.color===game.turn() ? 1 : -1)
    * (value[p.type]+squareValue(p.type,p.square,p.color)),0)
  const hard = difficulty==='hard'
  const cache = new Map()
  const maxDepth = hard ? 6 : 2
  let nodes = 0
  function rank(m) {
    return gain(m) + (m.captured ? 2000-value[m.piece]/30 : 0)
  }
  function search(depth, score, alpha, beta, ply) {
    if ((++nodes & 7)===0 && performance.now() >= end) throw timeout
    const check = game.inCheck()
    const quiet = depth<=0 && !check
    const key = depth>0 ? game.hash() : null
    const saved = key && cache.get(key)
    if (saved && saved.depth>=depth && saved.ply===ply) return saved.score
    let moves = board.moves()
    if (!moves.length) return check ? ply - mate : 0
    if (game.isDrawByFiftyMoves() || (pieces.length<=8 && game.isInsufficientMaterial())) return 0
    if (depth<=-4 || (!hard && depth<=0)) return score
    // In hard mode continue trades, promotions and forced check evasions
    // past the horizon instead of treating the last capture as free material.
    if (quiet) {
      if (score>=beta) return score
      alpha = Math.max(alpha,score)
      moves = moves.filter(m=>m.captured || m.promotion)
    }
    const lower = alpha
    let best = quiet ? score : -Infinity
    for (const m of moves) m.priority=rank(m)
    moves.sort((a,b)=>b.priority-a.priority)
    for (const m of moves) {
      board.push(m)
      const result = -search(depth-1,-score-gain(m),-beta,-alpha,ply+1)
      board.pop()
      best = Math.max(best, result)
      alpha = Math.max(alpha, best)
      if (alpha >= beta) return best
    }
    if (key && best>lower && cache.size<16000) cache.set(key,{depth,ply,score:best})
    return best
  }
  const candidates = board.moves().map(m => ({
    m,
    // Small tie-breaks give different openings without hiding tactical losses.
    noise: Math.random() * (hard ? 4 : 24),
    score: rank(m)
  }))
  candidates.sort((a,b) => b.score + b.noise - a.score - a.noise)
  let best = candidates[0].m
  try {
    for (let depth = 2; depth <= maxDepth; depth++) {
      let alpha = -Infinity
      for (const entry of candidates) {
        const { m, noise } = entry
        board.push(m)
        entry.score = -search(depth - 1, -balance-gain(m), -Infinity, -alpha + noise, 1) + noise
        board.pop()
        alpha = Math.max(alpha, entry.score)
      }
      candidates.sort((a,b) => b.score - a.score)
      best = candidates[0].m
      if (alpha > mate / 2) break
    }
  } catch (err) {
    if (err !== timeout) throw err
  }
  const choice = lanOf(best)
  return legal.some(m=>m.lan===choice) ? choice : legal[0].lan
}

if (typeof WorkerGlobalScope !== 'undefined' && self instanceof WorkerGlobalScope) {
  self.onmessage = ({data}) => self.postMessage(chooseMove(data.fen, data.difficulty))
}
