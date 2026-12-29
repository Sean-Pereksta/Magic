import assert from 'node:assert/strict'
import test from 'node:test'
import { Score } from '../src/score.js'
import { Classic } from '../src/classic.js'
import { Conquest } from '../src/conquest.js'
import { squadName } from '../src/insignia.js'

test('Objective points and material rank the right squads',()=>{
 const score=new Score({squads:100})
 const piece={side:1,squad:8}
 score.record([{kind:'move',piece,captured:{type:'p'}},{kind:'capital',piece},{kind:'site',piece},
  {kind:'spawn',site:{},piece},{kind:'move',piece:{side:1,squad:15},captured:{type:'q'}}])
 const {mvp,teams}=score.result(1)
 assert.equal(mvp.label,squadName(8,1))
 assert.notEqual(mvp.label,squadName(8,0))
 assert.equal(mvp.score,34)
 assert.equal(teams[1].score,43)
 assert.equal(teams[1].list[1].id,15)
})
test('Complete game credits all three breaches',()=>{
 const g=new Conquest(300),s=new Score(g)
 while(g.winner===null&&g.round<150)s.record(g.step())
 const {teams,mvp}=s.result(g.winner)
 assert.equal(teams[g.winner].hits,3)
 assert.ok(mvp.score>=teams[0].list[0].score && mvp.score>=teams[1].list[0].score)
})
test('Mate is credited and removed after takeback',async()=>{
 const g=new Classic()
 for(const [x,y,a,b] of [[5,6,5,5],[4,1,4,3],[6,6,6,4],[3,0,7,4]])await g.move(g.at(x,y),a,b)
 assert.equal(Score.classic(g).result(1).mvp.label,'Queen · d8')
 g.undo()
 assert.equal(Score.classic(g).result(null).mvp,undefined)
})
