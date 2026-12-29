import test from 'node:test'
import assert from 'node:assert/strict'
import * as THREE from 'three'
import { attacks, attackDeck, attackName } from '../src/attacks.js'
import { Fireworks, hitTime, victimPose } from '../src/fireworks.js'
import { disposeTree } from '../src/batches.js'
import { World } from '../src/world.js'

const styles = [0, 1, 2, 4, 5, 6, 7, 8, 9, 10]
const deckSize = attacks.length
const units = ['p','r','n','b','q','k']
const props = {4:'boxing', 5:'ufo', 6:'piano', 7:'mhsnout', 8:'mhrocket', 9:'gripPop', 10:'gripRip'}
const specials = ['Bomb toss','Meteor drop','Lightning','Violet storm','Crown crash','Royal strike']

test('each shuffled deck uses every attack once and never repeats across decks', () => {
  const expected = new Set(attacks)
  assert.equal(expected.size,deckSize)
  assert.ok(!expected.has(3),'landmark effects must not enter the capture deck')
  for (const style of styles) assert.ok(expected.has(style))
  let seed = 104729
  const next = attackDeck(() => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed / 2**32
  })
  const orders = new Set()
  let previous
  for (let i=0; i<100; i++) {
    const round = Array.from({length:deckSize}, next)
    assert.notEqual(round[0], previous)
    assert.deepEqual(new Set(round), expected)
    previous = round.at(-1)
    orders.add(round.join())
  }
  assert.ok(orders.size > 1)

  // Keep the first bag in order, then shuffle its final draw to the top.
  // A second bag without the explicit boundary guard would repeat it.
  let draw = 0
  const forced = attackDeck(() => draw++ === deckSize-1 ? 0 : .999)
  const first = Array.from({length:deckSize}, forced)
  const second = Array.from({length:deckSize}, forced)
  assert.notEqual(first.at(-1), second[0])
  assert.deepEqual(new Set(second), expected)
})

test('the attack gallery labels all choices, including each piece’s signature', () => {
  for (const [i,type] of units.entries()) {
    const labels = attacks.map(style=>attackName(style,type))
    assert.ok(labels.every(s=>typeof s==='string' && s.trim().length))
    assert.equal(new Set(labels).size,deckSize)
    assert.deepEqual(styles.map(style=>attackName(style,type)), [
      'Uzi burst', 'Machete', specials[i], 'Spring punch', 'UFO snatch',
      'Piano drop', 'Shark attack', 'Rocket ride', 'Chokehold', 'Rip apart'
    ])
  }
})

function checkMeshes(fx) {
  for (const [name,mesh] of fx.batch.data) {
    assert.equal(mesh.visible, mesh.count>0)
    assert.ok(mesh.count <= mesh.instanceMatrix.count)
    for (const attr of [mesh.instanceMatrix, mesh.instanceColor]) {
      if (!attr) continue
      const used = mesh.count*attr.itemSize
      for (let i=0; i<used; i++) {
        if (!Number.isFinite(attr.array[i])) assert.fail(name+' has a non-finite transform or color')
      }
    }
  }
}

function checkIdle(fx) {
  assert.equal(fx.active,false)
  assert.equal(fx.jobs.length,0)
  for (const mesh of fx.batch.data.values()) {
    assert.equal(mesh.count,0)
    assert.equal(mesh.visible,false)
  }
}

// Exercise real Three.js instance matrices without a browser or GPU. Reuse
// the renderer across jobs to catch props left behind by a previous capture.
for (const style of styles) {
  test(attackName(style,'p')+' animates both sides and every piece, then cleans up', t => {
    const scene = new THREE.Scene()
    const fx = new Fireworks(scene, new THREE.MeshLambertMaterial({vertexColors:true}))
    t.after(()=>disposeTree(scene))
    const hit = hitTime(style)
    assert.ok(hit > 0 && hit+1.35 < 5)
    for (const side of [0,1]) for (const [index,type] of units.entries()) {
      const dir = side ? -1 : 1
      const from = {x:5-dir*[1,0,2,1,8,1][index], y:4+dir*[1,4,1,0,8,0][index]}
      const victim = {x:5,y:4,type:units[(index+1)%units.length],side:1-side}
      const lite = (index+side)%2 === 1
      const angle = side*Math.PI + index*Math.PI/4
      const start = 50+index*5
      const job = fx.start(5,4,type,side,style,start,from,true,false,victim)
      assert.equal(fx.active,true)
      let propSeen=false, victimSeen=false, victimHidden=false, explosion=false
      for (let frame=0; frame<=(hit+1.35)*20; frame++) {
        const elapsed = frame/20
        fx.draw(start+elapsed,lite,angle)
        checkMeshes(fx)
        if (elapsed>=hit && fx.batch.data.get('shock').count) explosion=true
        if (style<4) continue
        if (fx.batch.data.get(props[style]).count) propSeen=true
        const pose = victimPose(job,elapsed,angle)
        if (!pose) { victimHidden=true; continue }
        assert.equal(victimHidden,false,'the captured piece must not reappear')
        victimSeen=true
        for (const key of ['x','y','z','sx','sy','sz','rx','ry','rz']) {
          assert.ok(Number.isFinite(pose[key]),type+' invalid pose '+key)
        }
      }
      assert.ok(explosion)
      if (style>=4) {
        assert.ok(propSeen)
        assert.ok(victimSeen && victimHidden)
      }
      fx.draw(start+hit+1.36,lite,angle)
      checkIdle(fx)
    }
  })
}

test('interrupting concurrent captures removes all props and expired off-screen jobs', t => {
  const scene = new THREE.Scene()
  const fx = new Fireworks(scene, new THREE.MeshLambertMaterial({vertexColors:true}))
  t.after(()=>disposeTree(scene))
  for (const style of styles) fx.start(10,8,'p',0,style,0,{x:9,y:9},true)
  fx.draw(1.13,false,0)
  checkMeshes(fx)
  assert.ok(fx.batch.data.get('piano').count)
  fx.clear()
  checkIdle(fx)
  for (const style of styles) fx.start(10,8,'p',1,style,0,{x:10,y:7},false)
  fx.draw(5,true,Math.PI,{visible:()=>false})
  checkIdle(fx)
})

test('the attacking piece stays in frame through impact when the camera rotates', t => {
  const scene=new THREE.Scene()
  t.after(()=>disposeTree(scene))
  const fx=new Fireworks(scene,new THREE.MeshLambertMaterial({vertexColors:true}))
  const bodies=[]
  const armies={begin(){bodies.length=0},end(){},put(key,x,h,z,scale){
    if(key!=='shadow')bodies.push({key,x,h,z,scale})
  }}
  const piece={id:1,x:4,y:4,side:0,type:'p'}
  const victim={id:2,x:4,y:4,side:1,type:'r'}
  const world=Object.assign(Object.create(World.prototype),{
    cx:4,cy:4,ppu:100,xLimit:4.5,zLimit:4.5,effects:true,classic:true,
    fx,armies,badges:{},_motions:new Map(),eye:{angle:0},game:{round:1,pieces:[piece]}
  })
  for(const style of styles) for(const dead of [false,true]) {
    fx.clear()
    Object.assign(world,{_dirty:false,now:0,c:1,s:0})
    world.game.pieces=dead?[]:[piece]
    piece.dead=dead
    world.sync([{kind:'move',piece,x:4,y:4,from:{x:4,y:7},captured:victim,style}])
    for(const time of [.25,hitTime(style)*.73,hitTime(style),hitTime(style)+.51]) {
      world.now=time
      for(let i=0;i<8;i++){
        world.eye.angle=i*Math.PI/4
        world.c=Math.cos(world.eye.angle)
        world.s=Math.sin(world.eye.angle)
        world.elevation=(i%2?29:52)*Math.PI/180
        world.sine=Math.sin(world.elevation)
        world._pieces()
        const pawn=bodies.find(p=>p.key==='p0')
        assert.ok(pawn&&pawn.scale===1)
        const screenX=(pawn.x-4)*world.c-(pawn.z-4)*world.s
        const screenY=((pawn.x-4)*world.s+(pawn.z-4)*world.c)*world.sine-pawn.h*Math.cos(world.elevation)
        assert.ok(Math.abs(screenX)>1.4 && Math.abs(screenX)<2)
        assert.ok(Math.abs(screenY)<.001)
      }
    }
    world.now=hitTime(style)+1.1
    world._pieces()
    assert.equal(bodies.length,dead?0:1)
    if(!dead)assert.deepEqual(bodies[0],{key:'p0',x:4,h:0,z:4,scale:1})
  }
})
