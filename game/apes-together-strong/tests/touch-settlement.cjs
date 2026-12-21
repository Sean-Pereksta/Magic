'use strict';
// Enter the settlement submenu through a real long press and radial swipe.
module.exports=async function openSettlementActions(page){
 const session=await page.context().newCDPSession(page);
 try{
  await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[{x:190,y:340,id:1}]});
  await page.waitForFunction(()=>ATS.mobileCommands.gesture?.open);
  const point=await page.evaluate(()=>{
   const g=ATS.mobileCommands.gesture,i=g.items.findIndex(x=>x[0]==='settlement');
   const a=g.offset+i*Math.PI*2/g.items.length;
   return {x:g.cx+82*Math.cos(a),y:g.cy+82*Math.sin(a),id:1};
  });
  await session.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[point]});
  await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});
  await page.locator('#mobileSettlementActions').waitFor({state:'visible'});
 }finally{await session.detach()}
};
