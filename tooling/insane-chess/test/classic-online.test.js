import test from 'node:test'
import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { Classic } from '../src/classic.js'

// Run against the local Firebase demo emulators only, never production.
const run = process.env.FIRESTORE_EMULATOR_HOST === '127.0.0.1:18099'
  && process.env.FIREBASE_AUTH_EMULATOR_HOST === '127.0.0.1:19099'

async function until(check) {
  for (let n = 0; n < 200; n++) {
    if (check()) return
    await sleep(30)
  }
  assert.fail('Timed out waiting for the other seat to synchronize')
}

test('Private match, reconnect, turn ownership and cancellation', {skip:!run}, async t => {
  const {initializeApp,deleteApp} = await import('firebase/app')
  const {getAuth,connectAuthEmulator,signInAnonymously} = await import('firebase/auth')
  const {getFirestore,connectFirestoreEmulator,doc,getDocFromServer,updateDoc,
    collection,getDocs,deleteDoc,setLogLevel} = await import('firebase/firestore')
  setLogLevel('silent')
  function client(name) {
    const app = initializeApp({projectId:'demo-chess-local',apiKey:'test-key',appId:'local-test'},name)
    const auth = getAuth(app)
    connectAuthEmulator(auth,'http://127.0.0.1:19099',{disableWarnings:true})
    const db = getFirestore(app)
    connectFirestoreEmulator(db,'127.0.0.1',18099)
    return {app,auth,db}
  }
  const clients = ['one','two','three'].map(client)
  const [a,b,c] = clients
  const games = []
  function play() {
    const game = new Classic({mode:'online', onError:assert.fail})
    games.push(game)
    return game
  }
  t.after(async () => {
    games.forEach(g=>g.destroy())
    await Promise.all(clients.map(({app})=>deleteApp(app)))
  })
  const white=play(), black=play()
  const code = await white.connect(a.app)
  assert.equal(code.length,10)
  assert.equal(white.waiting,true)
  assert.equal(white.canPlay,false)
  const ref = db=>doc(db,'chessRoomsV1',code)
  const denied = {code:'permission-denied'}
  await assert.rejects(getDocFromServer(ref(c.db)),denied)
  await assert.rejects(updateDoc(ref(a.db),{plies:['e2e4']}),denied)
  await assert.rejects(updateDoc(ref(a.db),{black:a.auth.currentUser.uid}),denied)
  await assert.rejects(updateDoc(ref(a.db),{white:'new-host'}),denied)
  await assert.rejects(getDocs(collection(a.db,'chessRoomsV1')),denied)
  await black.connect(b.app,code.toLowerCase())
  await until(()=>white.canPlay)
  assert.equal(black.mySide,1)
  assert.equal(black.canPlay,false)
  await signInAnonymously(c.auth)
  await assert.rejects(getDocFromServer(ref(c.db)),denied)
  await assert.rejects(play().connect(c.app,code),/unavailable/)
  await assert.rejects(updateDoc(ref(b.db),{plies:['e2e4']}),denied)
  await assert.rejects(updateDoc(ref(a.db),{plies:['e2e4'],extra:1}),denied)
  await assert.rejects(updateDoc(ref(a.db),{plies:['e2e4','e7e5']}),denied)
  await assert.rejects(updateDoc(ref(a.db),{plies:['bad']}),denied)
  await assert.rejects(updateDoc(ref(a.db),{resigned:1}),denied)
  await assert.rejects(deleteDoc(ref(a.db)),denied)
  assert.equal(await white.move(white.at(4,6),4,4),true)
  await until(()=>black.canPlay)
  assert.deepEqual(black.history,['e4'])
  await assert.rejects(updateDoc(ref(b.db),{plies:['d2d4','d7d5']}),denied)
  assert.equal(await black.move(black.at(3,1),3,3),true)
  await until(()=>white.canPlay)
  assert.equal(await white.move(white.at(4,4),3,3),true)
  await until(()=>black.canPlay)
  black.destroy()
  const reconnect = play()
  await reconnect.connect(b.app,code)
  assert.equal(reconnect.mySide,1)
  assert.deepEqual(reconnect.history,['e4','d5','exd5'])
  assert.deepEqual(reconnect.counts,[16,15])
  assert.equal(reconnect.undo(),false)
  assert.equal(await reconnect.resign(),true)
  await until(()=>white.over)
  assert.equal(white.winner,0)
  await assert.rejects(updateDoc(ref(b.db),{plies:['e2e4','d7d5','e4d5','d8d5']}),denied)
  const cancel = play()
  const abandoned = await cancel.connect(a.app)
  assert.equal(await cancel.resign(),true)
  assert.equal(cancel.result,'Invitation cancelled')
  await assert.rejects(play().connect(c.app,abandoned),/unavailable/)
})
