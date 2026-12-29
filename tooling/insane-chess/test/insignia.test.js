import test from 'node:test'
import assert from 'node:assert/strict'
import { Group } from 'three'
import { insignia, squadName, insigniaSVG, bannerSVG, pennantPaths } from '../src/insignia.js'
import { Batches, pennants, disposeTree } from '../src/batches.js'

test('each regiment has a distinct name and stitched mascot, independent of color frame and number',()=>{
  const names=new Set(), art=new Set()
  for (const side of [0,1]) for (let squad=0;squad<100;squad++) {
    const name=squadName(squad,side)
    assert.ok(name.length>=5 && name.length<=24)
    names.add(name.toLowerCase())
    const mascot=insignia(squad,side).layers.slice(3)
    const pixels=Array.from({length:18},()=>Array(18).fill(''))
    for (const [color,path] of mascot) {
      assert.match(color,/^#[a-f0-9]{6}$/i)
      for (const [,x,y,width] of path.matchAll(/M(\d+) (\d+)h(\d+)v1h-\d+Z/g)) {
        assert.ok(+x>=0 && +x+Number(width)<=18 && +y>=0 && +y<18)
        pixels[y].fill(color,+x,+x+Number(width))
      }
    }
    assert.ok(pixels.flat().filter(Boolean).length>32)
    art.add(JSON.stringify(pixels))
  }
  assert.equal(names.size,200)
  assert.equal(art.size,200)
})

test('HUD and scalable gallery SVG use the same paths as the board, including squad 100',()=>{
  const labels=[new Set(),new Set()]
  for (const side of [0,1]) for (let i=0;i<100;i++) {
    const paths=pennantPaths(i,side)
    const big=bannerSVG(i,280,side), small=insigniaSVG(i,28,side)
    assert.ok(big.includes('width="280" height="144"'))
    assert.ok(small.includes('width="28" height="28"'))
    assert.ok(big.includes(squadName(i,side)) && small.includes(squadName(i,side)))
    assert.doesNotMatch(big+small,/undefined|NaN|Infinity|<script/)
    for (const [fill,d,,,scale] of paths) {
      assert.ok(big.includes('d="'+d+'"'))
      if (scale) assert.ok(small.includes('d="'+d+'"'))
      if (fill==='#fff9dc') labels[side].add(d)
    }
  }
  assert.equal(labels[0].size,100)
  assert.deepEqual(labels[0],labels[1])
})

test('all 200 atlas cells are painted once and 3200 flags share a single instanced mesh',t=>{
  const original=[globalThis.document,globalThis.Path2D]
  t.after(()=>{[globalThis.document,globalThis.Path2D]=original})
  const cells=new Set()
  const ctx={
    save(){},restore(){},scale(){},
    translate(x,y){if (x%140===0 && y%72===0) cells.add(x+','+y)},
    fill(path){assert.ok(path.d.startsWith('M'))}
  }
  globalThis.document={createElement:()=>({getContext:()=>ctx})}
  globalThis.Path2D=class {constructor(d){this.d=d}}
  const parent=new Group(), batch=new Batches(parent)
  const ids=pennants(batch)
  assert.equal(cells.size,200)
  batch.begin()
  for(let i=0;i<3200;i++) ids.array[batch.put('flag',i,1,1)]=i%200
  batch.end()
  assert.equal(batch.data.get('flag').count,3200)
  assert.equal(batch.group.children.filter(obj=>obj.visible).length,1)
  assert.equal(batch.data.get('flag').geometry.getAttribute('badge'),ids)
  disposeTree(batch.group)
})
