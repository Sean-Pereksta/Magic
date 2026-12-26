import { flowFlecks, flowLines } from './current-lights.mjs';
import { CoastField } from './coast-field.mjs';
import { drawWatercourse, currentFan } from './river-paint.mjs';
import { SeaPaint, seamlessTile, waterSurface } from './sea-paint.mjs';
import { bankRuns, drawBanks, seaWash, riverBanks, drawSprings } from './banks.mjs';
import { waterfronts, portShadows, portLights, drawWaterfront, hasWaterfront } from './waterfront.mjs';
import { HEX_PATH, hexVertex, shoreGeometry } from './geography-art.mjs';
import { WaterMotion } from './water-motion.mjs';
import { riverCurrents } from './currents.mjs';
import { paintEstuary } from './estuary.mjs';
import { maskEdges, neighborId } from './geography.mjs';

const paths=new Map();
function coastPaths(mask){
  if(!paths.has(mask)){
    const runs=shoreGeometry(mask);
    paths.set(mask,{
      shore:new Path2D(runs.map(g=>g.shore).join(' ')),
      water:new Path2D(runs.map(g=>g.water).join(' '))
    });
  }
  return paths.get(mask);
}

// Move the centre of a coastal grove inland, away from each wet edge.
export function inland(mask,distance=6){
  let x=0,y=0;
  for(const side of maskEdges(mask)){
    x-=Math.cos(side*Math.PI/3);y-=Math.sin(side*Math.PI/3);
  }
  const scale=distance/Math.max(1,Math.hypot(x,y));
  return {x:x*scale,y:y*scale};
}

function stroke(c,path,color,width,dash=[]){
  c.setLineDash(dash);c.strokeStyle=color;c.lineWidth=width;c.stroke(path);
}

// Use the same curved geometry for the painted shore and the final water mask.
// Filling the sea last also covers tall artwork from two or more hexes away.
export class Shore {
  constructor(update){
    this.hex=new Path2D(HEX_PATH);
    const sheet=new Image();
    sheet.onload=()=>{this.sheet=sheet;update();};
    sheet.src=new URL('./littoral.webp',import.meta.url).href;
    const image=new Image();
    image.onload=()=>{this.image=image;update();};
    image.src=new URL('./ocean.webp',import.meta.url).href;
  }
  prepare(visible,geography,pixel,tiles,art){
    this.art=art;this.pixel=pixel;
    if(this.geography!==geography&&tiles){
      this.field=new CoastField(tiles,geography,pixel);
      this.waterPaint=null;
    }
    if(this.geography===geography&&this.tiles?.length===visible.length&&visible.every((t,i)=>t===this.tiles[i]))return;
    this.tiles=visible;this.geography=geography;
    this.channel=null;
    this.crossingTiles=new Set(visible.filter(t=>t.road&&t.river&&t.fog!=='unknown').map(t=>t.id));
    this.runs=tiles?riverCurrents(tiles,geography,visible,pixel):[];
    this.mouths=this.runs.filter(run=>run.mouth);
    this.springs=visible.filter(t=>t.fog!=='unknown'&&geography.get(t.id)?.hasRiver&&!geography.get(t.id).riverMask)
      .map(t=>({id:t.id,...pixel(t)}));
    const sea=new Path2D(),surf=new Path2D(),turf=new Path2D(),sand=new Path2D(),rock=new Path2D();

    // Open water extends beyond the last playable hex. Form one continuous
    // mask around the visible land instead of chopping the texture at the
    // zigzag map perimeter. Off-board ocean is paint only.
    const outer=tiles&&visible.some(t=>t.q===0||t.r===0||!tiles[neighborId(t,0)]||!tiles[neighborId(t,1)]);
    this.perimeter=outer?new Path2D():null;
    if(outer)sea.rect(-50000,-50000,100000,100000);
    let wet=outer;
    for(const t of visible){
      const g=geography.get(t.id);
      if(outer){
        const p=pixel(t);
        if(t.fog==='unknown'||t.terrain!=='water')sea.addPath(this.hex,new DOMMatrix().translate(p.x,p.y));
        for(let i=0;i<6;i++)if(!tiles[neighborId(t,i)]){
          const [x,y]=hexVertex(i),[u,v]=hexVertex(i+1);
          this.perimeter.moveTo(p.x+x,p.y+y);this.perimeter.lineTo(p.x+u,p.y+v);
        }
      }
      if(t.fog==='unknown'||(!g.coastMask&&t.terrain!=='water'))continue;
      wet=true;
      const p=pixel(t),matrix=new DOMMatrix().translate(p.x,p.y);
      if(t.terrain==='water'){if(!outer)sea.addPath(this.hex,matrix);continue;}
      const paths=coastPaths(g.coastMask);
      sea.addPath(paths.water,matrix);
      surf.addPath(paths.shore,matrix);
      if(g.ground!=='desert')turf.addPath(paths.shore,matrix);
      const cliff=['hills','mountain'].includes(g.ground);
      (cliff?rock:sand).addPath(paths.shore,matrix);
    }
    this.banks=this.field?bankRuns(this.field,visible,this.mouths):[];
    this.sea=wet?sea:null;this.surf=surf;this.turf=turf;this.sand=sand;this.rock=rock;
    this.land=new Path2D(sea);
    this.land.rect(-1000,-1000,20000,20000);
  }

  // Measure the actual curved shore in board coordinates, including bends in
  // neighbouring hexes. Keep the gate close to its hex and prefer full size.
  cityPlacement(c,spot,size,pitch){
    if(!this.sea||size<=54)return spot;
    if(this.placementSea!==this.sea||this.placementSize!==size||this.placementPitch!==pitch){
      this.placementSea=this.sea;this.placementSize=size;this.placementPitch=pitch;
      this.citySpots=new Map();
    }
    const key=spot.x+','+spot.y;
    if(this.citySpots.has(key))return this.citySpots.get(key);
    c.save();c.resetTransform();
    let best=Infinity,chosen=spot;
    const probes=[[0,.075,8],[-.24,.105,4],[.24,.105,4],[-.36,.185,3],[.36,.185,3],
      [-.41,.30,2],[.41,.30,2],[-.386,.45,2],[.386,.45,2],[-.324,.59,1],[.324,.59,1],
      [-.24,.7,1],[.24,.7,1],[0,.82,1]];
    for(const ratio of [1,.9,.8,.68,.55]){
      const width=size*ratio;
      for(const dx of [0,9,-9,18,-18,26,-26])for(const dy of [0,9,-9,16,-16]){
        const x=spot.x+dx,y=spot.y+dy;
        let cost=Math.hypot(dx,dy*1.4)+(1-ratio)*74;
        if(cost>=best)continue;
        for(const [u,v,weight] of probes){
          if(c.isPointInPath(this.sea,x+width*u,y+(17-width*v)/pitch,'evenodd'))cost+=weight*19;
          if(cost>=best)break;
        }
        if(cost<best){chosen={x,y,size:width};best=cost;}
      }
      if(!best)break;
    }
    c.restore();
    this.citySpots.set(key,chosen);
    return chosen;
  }

  plan(s,visible,places,pixel,zoom,pitch){
    this.pitch=pitch;
    this.docks=this.field?waterfronts(this,s,visible,places,pixel,zoom,pitch):new Map();
    for(const d of this.docks.values())d.ready=hasWaterfront(this.art,d);
    this.fronts=[...this.docks.values()].filter(d=>d.ready).sort((a,b)=>a.body.y+a.body.ry-b.body.y-b.body.ry);
    this.siteKey=this.fronts.map(d=>[d.t.id,d.t.owner,d.width,d.x,d.y,d.level,d.style,d.flip,d.river,d.nx,d.ny,d.working,d.arcade].join(':')).join(',');
  }
  streamBanks(c,zoom,pitch,verges){
    if(this.springs.length&&this.art?.tide)drawSprings(c,this.springs,this.art,waterSurface(c,this.art),zoom,pitch);
    if(!this.runs.length)return;
    this.materials(c);drawWatercourse(c,this,zoom);
    riverBanks(c,this.runs,this.art,zoom,pitch,this.crossingTiles,verges);
  }
  foreground(c,zoom,raised=[],targeting=false){
    if(this.perimeter){
      // Mark exactly the playable boundary when choosing a destination.
      c.save();c.lineCap='round';
      stroke(c,this.perimeter,targeting?'#ffe9a3af':'#ccece138',(targeting?1.8:1)/zoom,[2.3/zoom,5.2/zoom]);
      c.restore();
    }
    if(this.sea)drawBanks(c,this.banks,this.art,zoom,this.pitch,this.fronts,this.paints);
    // Keep roofs and flags above the water mask even when the water lies
    // behind the building. Merge two already depth-sorted lists.
    let count=0;
    for(const d of this.fronts){
      while(count<raised.length&&raised[count].depth<d.body.y+d.body.ry)raised[count++].paint();
      drawWaterfront(c,d,this.art,zoom);
    }
    while(count<raised.length)raised[count++].paint();
  }
  shine(c,zoom,phase){
    seaWash(c,this.banks,this.fronts,zoom,phase);
    portLights(c,this.fronts,zoom,phase);
  }
  materials(c){
    if(!this.sheet||this.paints)return;
    const w=this.sheet.width/2,h=this.sheet.height/2;
    this.paints=[.17,.185,.135,.21].map((scale,i)=>{
      const tile=document.createElement('canvas');
      tile.width=w-8;tile.height=h-8;
      tile.getContext('2d').drawImage(this.sheet,w*(i%2)+4,h*Math.floor(i/2)+4,
        w-8,h-8,0,0,w-8,h-8);
      const pattern=c.createPattern(seamlessTile(tile),'repeat');
      pattern.setTransform(new DOMMatrix().scale(scale,scale*.86));
      return pattern;
    });
  }
  margin(c,zoom){
    if(!this.sea)return;
    this.materials(c);
    const [sand,rock,,grass]=this.paints||['#edcf94','#968466',null,'#b5ac70'];
    c.save();c.lineCap='round';c.lineJoin='round';c.setLineDash([]);
    // The stroke is in board coordinates, so neighbouring tiles share the
    // same grains, stones and grass even on long coastlines and inlets.
    // Feather the round ends as well as the inland edge of each material.
    // Every pass uses one path so neighbouring caps of the same material
    // share coverage instead of leaving dark spots where the hexes meet.
    const detail=this.art?.surfaces?(zoom>4?9:4):zoom>2?12:zoom>.6?8:4;
    const feather=(path,texture,width,weight,steps=detail)=>{
      c.strokeStyle=texture;
      for(let i=0;i<steps;i++){
        const t=i/steps;
        c.globalAlpha=Math.min(.85,weight/steps*Math.min(1,.09+2.4*t));
        c.lineWidth=width*(1-t);
        c.stroke(path);
      }
    };
    if(zoom>.6)feather(this.turf,grass,this.art?.surfaces?19:35,2.8,Math.ceil(detail*.75));
    feather(this.sand,sand,this.art?.surfaces?10:25,this.art?.surfaces?2.6:5.5);
    feather(this.rock,rock,this.art?.surfaces?14:30,this.art?.surfaces?3.1:6.4);
    c.globalAlpha=.18;
    stroke(c,this.surf,'#583916',3);
    c.restore();
  }
  beginMotion(c,zoom,enabled,mill=false){
    this.motion?.stop();
    if(!enabled||zoom<.65||!c.canvas.isConnected||c.canvas.width*c.canvas.height>6000000){
      if(zoom>=1.18&&this.runs?.length)flowFlecks(c,flowLines(this.runs),0,zoom);
      return;
    }
    if(!mill&&!this.runs?.length&&!(this.sea&&this.image))return;
    this.motion??=new WaterMotion();
    return this.motion.begin(c,this,zoom);
  }
  water(c,zoom,animation){
    if(!this.sea)return;
    // Sprites can redraw several times a second. Reuse the water while
    // geography, view, and loaded textures stay the same.
    const {width,height}=c.canvas,matrix=c.getTransform();
    const key=[width,height,matrix.a,matrix.d,matrix.e,matrix.f,!!this.image,!!this.paints,!!this.art?.surfaces,!!this.art?.tide,!!this.art?.basin,this.siteKey,!!animation].join('/');
    if(width*height>6000000){this.paintWater(c,zoom);return;}
    const buffer=this.buffer??=document.createElement('canvas');
    if(this.cachedSea!==this.sea||key!==this.waterKey){
      if(buffer.width!==width||buffer.height!==height){buffer.width=width;buffer.height=height;}
      const layer=buffer.getContext('2d');
      layer.resetTransform();layer.clearRect(0,0,width,height);
      layer.setTransform(matrix);
      this.paintWater(layer,zoom,!!animation);
      this.cachedSea=this.sea;this.waterKey=key;
    }
    c.save();c.resetTransform();
    if(animation){
      // Punch the exact same coast out of the foreground so vegetation
      // cannot sit on the waves and the viewport never needs a pixel read.
      animation.ground.drawImage(buffer,0,0);
      c.globalCompositeOperation='destination-out';
    }
    c.drawImage(buffer,0,0);c.restore();
  }
  paintWater(c,zoom,animated=false){
    if(this.image&&!this.pattern){
      this.surface=seamlessTile(this.image);
      this.pattern=c.createPattern(this.surface,'repeat');
      this.pattern.setTransform(new DOMMatrix().scale(.205,.162));
    }
    c.save();c.clip(this.sea,'evenodd');
    if(this.art?.surfaces&&this.field){
      if(!this.waterPaint||this.waterPaint.swell!==this.surface||this.waterPaint.surfaces!==this.art.surfaces||this.waterPaint.tide!==(this.art.tide||null)){
        this.waterPaint=new SeaPaint(this.field,this.art.surfaces,this.surface,c.canvas.width<980,this.art.tide||null);
      }
      this.waterPaint.draw(c,zoom,this.tiles,this.pixel,this.geography,!!this.perimeter);
      const water=waterSurface(c,this.art,zoom);
      if(water){
        c.globalAlpha=zoom<.65?.64:this.art.basin?.52:.4;c.fillStyle=water;c.fill(this.sea,'evenodd');
        c.globalAlpha=1;
      }
      c.restore();
      for(const run of this.mouths){
        if(water)currentFan(c,run);
        else paintEstuary(c,run);
      }
      c.save();c.clip(this.sea,'evenodd');
      portShadows(c,this.fronts,zoom,this.art);
      if(!animated)this.shine(c,zoom,0);
      c.restore();return;
    }
    c.fillStyle=this.pattern||'#1b627d';c.fill(this.sea,'evenodd');
    c.lineCap='round';c.lineJoin='round';
    // Each pass follows the entire connected coast so hex joins don't darken.
    const steps=zoom>1?28:8;
    for(let i=steps;i>0;i--){
      const fraction=i/steps;
      const tone=fraction>.45?'#1cc7c1':fraction>.2?'#4adfce':'#c0ffe0';
      c.globalAlpha=(.35+2.1*(1-fraction)**2)/steps;
      stroke(c,this.surf,tone,58*fraction**1.5);
    }
    c.globalAlpha=1;
    if(this.paints&&zoom>.6){
      const foam=this.paints[2];
      for(let i=14;i>0;i--){
        c.globalAlpha=.04+.46*(1-i/14)**2;
        stroke(c,this.surf,foam,1.35*i);
      }
      c.globalCompositeOperation='screen';
      c.globalAlpha=.41;
      stroke(c,this.surf,foam,4,[4,1.5,1.5,3,7,1]);
    }
    c.restore();
    for(const run of this.mouths||[])paintEstuary(c,run);
  }
}
