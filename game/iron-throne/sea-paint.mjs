import { SIDE, STEP, PAD, CELLS } from './coast-field.mjs';

function canvas(width,height=width){
  const c=document.createElement('canvas');c.width=width;c.height=height;return c;
}

// Crossfade the wrap once. The grain belongs to the world, not a hex.
export function seamlessTile(image){
  let source=image;
  const overlap=Math.floor(Math.min(image.width,image.height)/8);
  for(const horizontal of [true,false]){
    const dx=horizontal?overlap:0,dy=horizontal?0:overlap;
    const tile=canvas(source.width-dx,source.height-dy),c=tile.getContext('2d');
    c.drawImage(source,0,0);
    const fade=c.createLinearGradient(0,0,dx,dy);
    fade.addColorStop(0,'#000');fade.addColorStop(1,'#0000');
    c.globalCompositeOperation='destination-out';c.fillStyle=fade;c.fillRect(0,0,tile.width,tile.height);
    c.globalCompositeOperation='destination-over';c.drawImage(source,horizontal?-tile.width:0,horizontal?0:-tile.height);
    source=tile;
  }
  return source;
}
const cuts=new WeakMap();
export function paintedTexture(image,index){
  if(!cuts.has(image))cuts.set(image,[]);
  const tiles=cuts.get(image);
  if(!tiles[index]){
    const w=Math.floor(image.width/2),h=Math.floor(image.height/2),patch=canvas(w-10,h-10);
    patch.getContext('2d').drawImage(image,(index%2)*w+5,(index>>1)*h+5,w-10,h-10,0,0,w-10,h-10);
    tiles[index]=seamlessTile(patch);
  }
  return tiles[index];
}
export function pattern(c,tile,x,y){
  const p=c.createPattern(tile,'repeat');p.setTransform(new DOMMatrix().scale(x,y));return p;
}

// Sample fine brushwork in the output canvas, independent of the coarser
// depth grid. The river and sea share this world-space texture across mouths.
const surfacesByImage=new WeakMap(),distantSeas=new WeakMap();
export function waterSurface(c,sheets,zoom=1){
  const image=sheets?.basin||sheets?.tide;
  if(!image)return;
  if(zoom<.65){
    // At world scale tiny crests collapse into bright single-pixel noise.
    // Reduce the painting once, keeping the broad swells and fading the chop.
    if(!distantSeas.has(image)){
      const source=seamlessTile(image),coarse=canvas(360,240),g=coarse.getContext('2d');
      g.imageSmoothingQuality='high';
      g.drawImage(source,0,0,coarse.width,coarse.height);
      distantSeas.set(image,pattern(c,coarse,3.2,2.4));
    }
    return distantSeas.get(image);
  }
  if(!surfacesByImage.has(image)){
    const calm=image===sheets.basin;
    surfacesByImage.set(image,pattern(c,seamlessTile(image),calm?.129:.121,calm?.098:.087));
  }
  return surfacesByImage.get(image);
}

// Bound the raster LRU separately from the much smaller field cache. Water
// textures are never read back. Only the low-resolution alpha grids change.
export class SeaPaint {
  constructor(field,surfaces,swell,mobile=false,tide=null){
    this.field=field;this.tiles=new Map();this.limit=mobile?12:24;
    this.surfaces=surfaces;this.swell=swell;
    const target=canvas(1).getContext('2d');
    this.deep=pattern(target,paintedTexture(surfaces,2),.166,.131);
    this.shelf=pattern(target,paintedTexture(surfaces,3),.135,.128);
    this.tide=tide;
    this.crests=tide?pattern(target,seamlessTile(tide),.147,.105):swell&&pattern(target,swell,.275,.218);
    this.mask=canvas(CELLS);this.image=this.mask.getContext('2d').createImageData(CELLS,CELLS);
  }
  paintChunk(ix,iy,res){
    const key=ix+','+iy+'/'+res,old=this.tiles.get(key);
    if(old){this.tiles.delete(key);this.tiles.set(key,old);return old;}
    const f=this.field.chunk(ix,iy),size=CELLS*STEP*res;
    const tile=canvas(size),c=tile.getContext('2d');
    const begin=(ctx,texture)=>{
      ctx.setTransform(res,0,0,res,-res*f.x0,-res*f.y0);
      ctx.fillStyle=texture;ctx.fillRect(f.x0,f.y0,CELLS*STEP,CELLS*STEP);
      ctx.resetTransform();
    };
    const masked=(texture,weights,opacity)=>{
      let layer=this.layer;
      if(!layer||layer.width!==size)this.layer=layer=canvas(size);
      const a=layer.getContext('2d');
      a.globalCompositeOperation='copy';begin(a,texture);
      a.globalCompositeOperation='destination-in';
      for(let i=0;i<weights.length;i++)this.image.data[4*i+3]=weights[i];
      this.mask.getContext('2d').putImageData(this.image,0,0);
      a.drawImage(this.mask,0,0,size,size);
      c.globalAlpha=opacity;c.drawImage(layer,0,0);c.globalAlpha=1;
    };
    begin(c,this.deep);
    if(this.crests){
      masked(this.crests,f.exposure,this.tide?.85:.59);
      c.fillStyle='#08484917';c.fillRect(0,0,size,size);
    }
    if(f.coastal)masked(this.shelf,f.shelf,.95);
    if(this.tiles.size>=this.limit)this.tiles.delete(this.tiles.keys().next().value);
    this.tiles.set(key,tile);
    return tile;
  }
  draw(c,zoom,tiles,pixel,geography,outer=false){
    const res=zoom>4?4:zoom>1.5?2:1;
    // At world scale a single continuous texture avoids churning the LRU.
    const m=c.getTransform();
    c.fillStyle=zoom<.65?'#0c383d':this.deep;
    c.fillRect(-m.e/m.a-1,-m.f/m.d-1,c.canvas.width/m.a+2,c.canvas.height/m.d+2);
    if(zoom<.65)return;
    const x1=Math.floor(-m.e/m.a/SIDE),y1=Math.floor(-m.f/m.d/SIDE);
    const x2=Math.floor((c.canvas.width-m.e)/m.a/SIDE),y2=Math.floor((c.canvas.height-m.f)/m.d/SIDE);
    const seen=new Set(),offset=STEP*PAD*res;
    const draw=(x,y)=>{
      const chunk=this.paintChunk(x,y,res);
      c.drawImage(chunk,offset-1,offset-1,SIDE*res+2,SIDE*res+2,x*SIDE-1/res,y*SIDE-1/res,SIDE+2/res,SIDE+2/res);
    };
    if(outer){
      // At wide zoom the common deep layer keeps the horizon continuous
      // without allocating a raster for every chunk across an empty sea.
      if((x2-x1+1)*(y2-y1+1)<=this.limit){
        for(let y=y1;y<=y2;y++)for(let x=x1;x<=x2;x++)draw(x,y);
        return;
      }
    }
    for(const tile of tiles){
      if(tile.fog==='unknown'||tile.terrain!=='water'&&!geography.get(tile.id)?.coastMask)continue;
      const p=pixel(tile);
      for(let y=Math.max(y1,Math.floor((p.y-25)/SIDE));y<=Math.min(y2,Math.floor((p.y+25)/SIDE));y++)
        for(let x=Math.max(x1,Math.floor((p.x-25)/SIDE));x<=Math.min(x2,Math.floor((p.x+25)/SIDE));x++){
          const key=x*4096+y;
          if(seen.has(key))continue;
          seen.add(key);
          draw(x,y);
        }
    }
  }
}
