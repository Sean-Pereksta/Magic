import { neighborId } from './geography.mjs';
import { pattern, seamlessTile } from './sea-paint.mjs';

// Anchor the clouds in world coordinates. The edge depends solely on what
// the viewer has surveyed, so hidden resources and armies cannot change it.
const materials=new WeakMap();
function material(c,image){
  let brush=materials.get(image);
  if(!brush){
    const tile=seamlessTile(image),g=tile.getContext('2d');
    g.fillStyle='rgba(5,33,42,.38)';g.fillRect(0,0,tile.width,tile.height);
    brush={near:pattern(c,tile,335/tile.width,290/tile.height),
      far:pattern(c,tile,1587/tile.width,1374/tile.height)};
    materials.set(image,brush);
  }
  return brush;
}

export function mistEdge(tiles,t,edge){
  const adjacent=tiles[neighborId(t,edge)];
  return !!adjacent && adjacent.fog!=='unknown';
}

function circle(p,x,y,r){p.moveTo(x+r,y);p.arc(x,y,r,0,Math.PI*2);p.closePath();}
export function drawMist(c,image,hidden,tiles,pixel,zoom){
  if(!hidden.length)return;
  const area=new Path2D(),outer=[];
  for(const t of hidden){
    const {x,y}=pixel(t);
    // A single opaque surface covers the entire uncharted hex. Keep the
    // inner terrain private, even while the texture is still loading.
    area.moveTo(x,y-25.45);
    area.lineTo(x+22.04,y-12.725);area.lineTo(x+22.04,y+12.725);
    area.lineTo(x,y+25.45);area.lineTo(x-22.04,y+12.725);area.lineTo(x-22.04,y-12.725);area.closePath();
    if(zoom<.38)continue;
    for(let i=0;i<6;i++){
      if(!mistEdge(tiles,t,i))continue;
      const a=i*Math.PI/3,dx=Math.cos(a),dy=Math.sin(a);
      for(let j=-1;j<=1;j++){
        const phase=x*.119-y*.092+i*5+j*21;
        const d=14+Math.sin(phase)*1.75,side=j*9;
        outer.push({x:x+dx*d-dy*side,y:y+dy*d+dx*side,r:10.8+Math.cos(phase*1.7)*1.5});
      }
    }
  }
  c.save();
  const ink=image&&material(c,image);
  const far=Math.min(1,Math.max(0,(1.86-zoom)/1.17));
  c.fillStyle=ink?(far===1?ink.far:ink.near):'#102b30';
  if(outer.length){
    // Feather a few world units onto surveyed soil without blurring the
    // brushwork, drawing each band once even where the shapes overlap.
    for(const [delta,alpha] of [[9,.05],[7,.095],[5,.16],[3,.25],[1,.4],[-1,.68]]){
      const bank=new Path2D();
      for(const p of outer)circle(bank,p.x,p.y,p.r+delta);
      c.globalAlpha=alpha;c.fill(bank);
    }
  }
  c.globalAlpha=1;c.fill(area);
  if(ink&&far>0){
    if(far<1){c.globalAlpha=far;c.fillStyle=ink.far;c.fill(area);}
    c.globalAlpha=far*.37;c.fillStyle='#031c22';c.fill(area);
  }
  c.restore();
}
