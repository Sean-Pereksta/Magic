const {chromium}=require('playwright'),path=require('path'),assert=require('assert/strict');
(async()=>{let b=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH});try{
const p=await b.newPage(),errors=[];p.on('pageerror',e=>errors.push(e.message));
await p.goto(require('url').pathToFileURL(path.resolve(__dirname,'../../apes-together-strong.html')).href);await p.click('#newRun');await p.waitForFunction(()=>ATS.screen==='play'&&ATSWallArt.get('wall3'));
const result=await p.evaluate(()=>{
 const r=ATS.renderer,g=ATS.game;r._tribalGame=g;r.actorSpriteBudget=100;
 const canvas=document.createElement('canvas');canvas.width=canvas.height=460;const c=canvas.getContext('2d',{willReadFrequently:true});
 function draw(f){c.clearRect(0,0,460,460);c.save();c.translate(230,230);f();c.restore();const d=c.getImageData(0,0,460,460).data;let n=0,hash=0;for(let i=3;i<d.length;i+=4)if(d[i]>60){n++;hash=(Math.imul(hash,31)+d[i-2])|0}if(n<300)throw Error('empty art');return hash}
 const walls=[],towers=[];
 for(const gate of [false,true])for(const vertical of [false,true])for(const wallTier of [1,2,3]){
   const o={id:'test',x:0,y:0,w:vertical?16:110,h:vertical?110:16,team:'ape',kind:'basic',fortification:true,type:'apeBarricade',hp:200,maxHp:200,gate,wallTier};
   walls.push(draw(()=>r.drawObject(c,o)));
 }
 for(const kind of ['spearTower','spearBattery','spearBallista'])for(const towerTier of [1,2,3]){
   const o={id:'tower',kind,towerTier,stage:4,hp:150,maxHp:200};
   r.cityOwners??=new WeakMap();r.cityOwners.set(o,{population:350});towers.push(draw(()=>r.drawSettlementProp(c,o)));
 }
 return {walls:new Set(walls).size,towers:new Set(towers).size,keys:r.barrierSprites.size};
});
console.log(result,errors);assert.deepEqual(errors,[]);assert.equal(result.walls,12);assert.equal(result.towers,9)
}finally{await b.close()}})().catch(e=>{console.error(e);process.exitCode=1})
