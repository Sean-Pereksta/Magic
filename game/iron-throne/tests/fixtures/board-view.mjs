// Watch the live camera so pointer tests work across pitches, zoom levels and viewports.
export async function observeBoard(page){
  await page.evaluate(async()=>{
    const {WorldMap,hexPixel}=await import('./map.mjs');
    const render=WorldMap.prototype.render;
    WorldMap.prototype.render=function(...args){
      if(this.canvas.id==='map')window.__board=this;
      return render.apply(this,args);
    };
    window.__boardPoint=(id,label=false)=>{
      const m=window.__board,p=hexPixel(m.getState().tiles[id]),box=m.canvas.getBoundingClientRect();
      if(label){
        const h=m.hits.filter(item=>item.tile===id).sort((a,b)=>(b.right-b.left)-(a.right-a.left))[0];
        if(!h)throw Error('No visible label for '+id);
        p.x=h.right-(h.right-h.left)*.16;
        p.y=h.bottom-2/(m.zoom*m.pitch);
      }
      return {x:box.left+m.width/2+(p.x-m.x)*m.zoom,y:box.top+m.height/2+(p.y-m.y)*m.zoom*m.pitch};
    };
  });
}
