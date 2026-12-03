const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
test('district habitats and timed reclamation with a harvest cooldown',()=>{
 const c=require('./performance-harness.cjs').loadEngine();
 vm.runInContext(fs.readFileSync(__dirname+'/../habitats.js','utf8'),c);
 const g=new c.ATSGame('GROVE'),h=c.ATSHabitats,s={id:'grove',cleared:true,x:g.king.x,y:g.king.y,conquestReward:{claimedAt:10}};
 assert.equal(h.growth(s,130),.5);assert.equal(h.growth(s,250),1);
 const labels=new Set();for(let x=-12000;x<12000;x+=450)for(let y=-8000;y<8000;y+=700)labels.add(h.label(g.world,x,y));
 assert.equal(labels.size,7);
 g.world.sites.set(s.id,s);g.time=250;const before=g.food;g.tickColonies();g.time+=6;g.tickColonies();assert.equal(g.food,before+8);
});
