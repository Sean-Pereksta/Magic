const test=require('node:test'),assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
test('painted cities, stockpiles, terrain and seven directional specialists have distinct bounded frames',()=>{
 const manifest={ascendant:require('../assets/visual/ascendant.json')},frames=manifest.ascendant.frames;
 assert.equal(frames.length,70);
 for(const [x,y,w,h] of frames)assert(x>=0&&y>=0&&w>0&&h>0&&x+w<=1280&&y+h<=3584);
 const world={ATSVisualAssets:{manifest,get:()=>({})}};world.window=world;
 vm.runInNewContext(fs.readFileSync(__dirname+'/../painted.js','utf8'),world);
 const art=world.ATSPainted,used=new Set(),ctx={save(){},restore(){},scale(){},rotate(){},translate(){},transform(){},drawImage(im,x,y){used.add(x+','+y)}};
 for(const frontier of art.names)for(let direction=0;direction<8;direction++){
   assert(art.actor(ctx,{frontier},{direction},1,false));
   assert(art.actor(ctx,{frontier},{direction},1,false,.9));
 }
 assert.equal(used.size,35);
});
