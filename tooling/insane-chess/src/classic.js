import { Chess } from 'chess.js'

const square = (x,y) => 'abcdefgh'[x] + String(8-y)
const coords = s => ({ x:s.charCodeAt(0)-97, y:8-Number(s[1]) })
const side = color => color === 'w' ? 0 : 1
const army = ['White','Black']
const validUci = /^[a-h][1-8][a-h][1-8][qrbn]?$/
const asMove = uci => ({from:uci.slice(0,2), to:uci.slice(2,4), promotion:uci[4]})
const other = s => 1-s
const letters = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'
const invite = () => Array.from(crypto.getRandomValues(new Uint8Array(10)), n=>letters[n%32]).join('')
const roomError = e => e.code === 'permission-denied'
  ? Error('Room unavailable. Check the code or use the original browser to reconnect.')
  : e.code === 'auth/operation-not-allowed'
    ? Error('Guest access is disabled. Sign in on Catnmice and try again.')
    : e

export class Classic {
  constructor({ mode='local', difficulty='normal', onChange=()=>{}, onError=console.error }={}) {
    this.classic = true
    this.size = 8
    this.focus = { x:3.5,y:3.5 }
    this.mode = mode
    this.difficulty = difficulty
    this.onChange = onChange
    this.onError = onError
    this.squads = 1
    this.orders = new Map()
    this.sites = []
    this.capitals = []
    this.regions = []
    this.chess = new Chess()
    this.pieces = this.chess.board().flat().filter(Boolean).map(({square,color,type},i) =>
      ({ id:i+1, ...coords(square), side:side(color), type, squad:0 }))
    this.counts = [16,16]
    this.history = []
    this._log = []
    this._animations = []
    this._seat = 0
    this._closed = false
    this._playerJoined = false
    this._thinking = 0
    this.busy = false
    this.inCheck = false
    this.over = false
    this.winner = null
    this.result = ''
    this.roomCode = ''
    this.connected = mode !== 'online'
  }

  get round() { return this.history.length }
  get turn() { return side(this.chess.turn()) }
  get mySide() { return this.mode === 'local' ? this.turn : this._seat }
  get waiting() { return this.mode === 'online' && !this._playerJoined && !this.over }
  get canPlay() {
    return !this._closed && !this.over && !this.busy && this.connected &&
      !this.waiting && this.turn === this.mySide
  }
  get lastMove() { return this._animations.at(-1)?.[0] ?? null }
  at(x,y) { return this.pieces.find(p => p.x===x && p.y===y) ?? null }
  _find(piece) { return this.pieces.find(p => p.id === (piece?.id ?? piece)) }
  _legal(piece) {
    const p = this._find(piece)
    if (!p || !this.canPlay || p.side !== this.turn) return []
    return this.chess.moves({square:square(p.x,p.y),verbose:true})
  }
  moves(piece) {
    // Only one marker per square. The UI asks which piece on the last rank.
    return this._legal(piece).filter(m => !m.promotion || m.promotion==='q').map(m =>
      ({...coords(m.to),capture:!!m.captured,promotion:!!m.promotion}))
  }
  async move(piece,x,y,promotion='q') {
    if (!Number.isInteger(x) || !Number.isInteger(y) || x<0 || x>7 || y<0 || y>7) return false
    const m = this._legal(piece).find(m => m.to===square(x,y) && (!m.promotion || m.promotion===promotion))
    if (!m) return false
    if (this.mode==='online') return this._submit(m.lan)
    const events = this._apply(m.lan)
    this.onChange(events)
    if (this.mode==='bot' && this.turn===1 && !this.over && !this._closed) this._think()
    return true
  }

  _apply(uci) {
    if (this.over || !validUci.test(uci)) throw Error('Invalid move in room history.')
    const m = this.chess.move(asMove(uci))
    const {x,y} = coords(m.to)
    const from = coords(m.from)
    const piece = this.at(from.x,from.y)
    const captured = m.captured ? this.at(x,m.isEnPassant() ? from.y : y) : null
    if (captured) {
      this.pieces.splice(this.pieces.indexOf(captured),1)
      this.counts[captured.side]--
    }
    Object.assign(piece,{ x,y,type:m.promotion || piece.type })
    const events = [{kind:'move',piece,from,x,y,captured,promotion:!!m.promotion}]
    if (m.isKingsideCastle() || m.isQueensideCastle()) {
      const rook = this.at(x===6 ? 7 : 0,y)
      const start = {x:rook.x,y}
      rook.x = x===6 ? 5 : 3
      events.push({kind:'move',piece:rook,from:start,x:rook.x,y,captured:null,promotion:false})
    }
    this._animations.push(events)
    this._log.push(m.lan)
    this.history.push(m.san)
    this.inCheck = this.chess.inCheck()
    if (this.chess.isCheckmate()) this._finish(other(this.turn),'Checkmate')
    else if (this.chess.isStalemate()) this._finish(null,'Stalemate')
    else if (this.chess.isInsufficientMaterial()) this._finish(null,'Insufficient material')
    else if (this.chess.isThreefoldRepetition()) this._finish(null,'Threefold repetition')
    else if (this.chess.isDrawByFiftyMoves()) this._finish(null,'Fifty-move rule')
    return events
  }
  _finish(winner,reason) {
    this.winner = winner
    this.over = true
    this.result = reason + ' · ' + (winner===null ? 'Draw' : army[winner]+' wins')
    this._stopThinking()
  }
  undo() {
    if (this.mode==='online' || this._closed || !this.round) return false
    this._stopThinking()
    // Undo both sides when the bot has already replied.
    do {
      this.chess.undo()
      for (const {piece,from,captured,promotion} of this._animations.pop()) {
        Object.assign(piece,from)
        if (promotion) piece.type='p'
        if (captured) {
          this.pieces.push(captured)
          this.counts[captured.side]++
        }
      }
      this.history.pop()
      this._log.pop()
    } while (this.mode==='bot' && this.turn===1 && this.round)
    this.over = false
    this.winner = null
    this.result = ''
    this.inCheck = this.chess.inCheck()
    this.onChange([])
    return true
  }
  async resign() {
    if (this.over || this._closed || this.busy || !this.connected) return false
    if (this.mode==='online') return this._submit(null)
    this._finish(other(this.mySide),army[this.mySide]+' resigned')
    this.onChange([])
    return true
  }
  _stopThinking() {
    this._thinking++
    clearTimeout(this._timer)
    this._worker?.terminate()
    this._worker = null
  }
  _think() {
    const token = ++this._thinking
    const query = {fen:this.chess.fen(), difficulty:this.difficulty}
    const reply = uci => {
      if (this._thinking !== token) return
      this._stopThinking()
      this.onChange(this._apply(uci))
    }
    // Short delay lets the human move land before Black responds.
    this._timer = setTimeout(() => {
      const fallback = async () => {
        const {chooseMove} = await import('./classicBot.js')
        if (token === this._thinking) reply(chooseMove(query.fen,query.difficulty,35))
      }
      try {
        this._worker = new Worker(new URL('./classicBot.js', import.meta.url), { type:'module' })
        this._worker.onmessage = e => reply(e.data)
        this._worker.onerror = fallback
        this._worker.postMessage(query)
      } catch { fallback() }
    },Math.max(430, this.presentationDelay||0))
  }
  // Load online dependencies only after the player starts or joins a room.
  // Accept a FirebaseApp too, so tests can use distinct isolated clients.
  async connect(config, code='') {
    if (this._closed || this.mode !== 'online' || this.roomCode || this.busy) throw Error('Room already closed or in use.')
    const room = String(code ?? '').trim().toUpperCase()
    if (room && !/^[A-HJ-NP-Z2-9]{10}$/.test(room)) throw Error('Enter a 10-character room code.')
    this.busy = true
    try {
      const [apps,accounts,store] = await Promise.all([
        import('firebase/app'),import('firebase/auth'),import('firebase/firestore')
      ])
      const app = config?.options && config.name ? config :
        apps.getApps().find(a => a.name==='[DEFAULT]' && a.options.projectId===config.projectId)
          ?? apps.initializeApp(config)
      const auth = accounts.getAuth(app)
      await auth.authStateReady()
      if (this._closed) throw Error('Connection cancelled.')
      const user = auth.currentUser ?? (await accounts.signInAnonymously(auth)).user
      this._uid = user.uid
      this._db = store.getFirestore(app)
      this._run = store.runTransaction
      const id = room || invite()
      this._ref = store.doc(this._db,'chessRoomsV1',id)
      const result = await this._run(this._db,async tx => {
        const snap = await tx.get(this._ref)
        if (this._closed) throw Error('Connection cancelled.')
        if (!room) {
          if (snap.exists()) throw Error('Room code taken. Please try again.')
          const start = {white:user.uid,black:null,created:store.serverTimestamp(),plies:[],resigned:null}
          tx.set(this._ref,start)
          return start
        }
        if (!snap.exists()) throw Error('Room not found. Check the invite code.')
        const data = snap.data()
        if (data.white===user.uid || data.black===user.uid) return data
        if (data.black !== null || data.resigned !== null) throw Error('Room already full or closed.')
        tx.update(this._ref,{black:user.uid})
        return {...data,black:user.uid}
      })
      if (this._closed) throw Error('Connection cancelled.')
      this._seat = result.white===user.uid ? 0 : 1
      this.roomCode = id
      this.connected = true
      this.busy = false
      this._sync(result,true)
      let initial = true
      if (!this._closed) this._unsubscribe = store.onSnapshot(this._ref,{includeMetadataChanges:true},snap => {
        if (this._closed || snap.metadata.hasPendingWrites) return
        const old = this.connected
        // Ignore the cache replay before the listener's first live snapshot.
        if (snap.metadata.fromCache) {
          if (!initial && old) {
            this.connected = false
            this.onChange([])
          }
          return
        }
        initial = false
        this.connected = true
        if (snap.exists()) this._sync(snap.data(),false,!old)
      },err => {
        if (this._closed) return
        this.connected = false
        this.onChange([])
        this.onError(roomError(err))
      })
      return id
    } catch (err) {
      this.busy = false
      throw roomError(err)
    }
  }

  _sync(data,initial=false,refresh=false) {
    if (this._closed || this.over) return
    const waiting = this.waiting
    this._playerJoined = data.black !== null
    const count = this.round
    let events = []
    // No board or winner supplied by another player is ever trusted.
    // Replaying the append-only log restores castling rights and repetition.
    for (let i = count; i<data.plies.length && !this.over; i++) {
      try {
        events = this._apply(data.plies[i])
      } catch {
        this._finish(other(i%2),'Illegal move forfeiture')
      }
    }
    if (!this.over && data.resigned !== null) {
      if (!this._playerJoined) {
        this.over = true
        this.result = 'Invitation cancelled'
      } else this._finish(other(data.resigned),army[data.resigned]+' resigned')
    }
    if (initial || refresh || this.over || this.round!==count || waiting!==this.waiting) {
      this.onChange(initial || this.round-count>1 ? [] : events)
    }
  }
  async _submit(uci) {
    const count = this.round
    this.busy = true
    try {
      const next = await this._run(this._db,async tx => {
        const snap = await tx.get(this._ref)
        if (!snap.exists() || this._closed) throw Error('Room closed.')
        const room = snap.data()
        if (room.plies.length !== count || room.resigned !== null ||
            (room.black !== null) !== this._playerJoined ||
            (this._seat===0 ? room.white : room.black) !== this._uid) {
          throw Error('The game changed. Check the board and try again.')
        }
        const patch = uci ? {plies:[...room.plies,uci]} : {resigned:this._seat}
        tx.update(this._ref,patch)
        return {...room,...patch}
      })
      this.busy = false
      if (this.round <= next.plies.length) this._sync(next)
      return true
    } catch (err) {
      this.busy = false
      if (!this._closed) {
        this.onChange([])
        this.onError(roomError(err))
      }
      return false
    }
  }
  destroy() {
    this._closed = true
    this._unsubscribe?.()
    this._stopThinking()
    this.connected = false
  }
}
