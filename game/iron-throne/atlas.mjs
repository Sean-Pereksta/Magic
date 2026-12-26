import { drawKeep } from './keep.mjs';
import { loadPaint, drawWatchtower, shadow, paintFrame, pennant } from './painted.mjs';
import { buildingLevel } from './economy.mjs';
import { paintedTexture, pattern } from './sea-paint.mjs';
import { inland } from './shore.mjs';
import { neighborId } from './geography.mjs';
import { hexVertex } from './geography-art.mjs';

// A settlement belongs to its landscape. Conquest changes only its colours.
export function cityStyle(tiles,t){
  const near=Array.from({length:6},(_,i)=>tiles[neighborId(t,i)]?.terrain);
  const count=type=>near.filter(n=>n===type).length;
  if(t.terrain==='coast'||near.includes('water'))return 'harbor';
  if(t.terrain==='desert'||count('desert')>=3)return 'sandstone';
  if(t.terrain==='mountain'||count('mountain')>=2||t.terrain==='hills'&&count('mountain'))return 'highland';
  if(t.terrain==='forest'||count('forest')>=3)return 'woodland';
  return 'lowland';
}
const structures={town:1,fort:2,farm:3,lumber:8,quarry:9,mine:10,ranch:1};
const washes={plains:'#8aaa563b',forest:'#47673589',mountain:'#8f886576',hills:'#9ba45048'};
export class Atlas {
  constructor(update){
    this.paint=loadPaint(update);
    for(const name of ['atlas','emberkeep','biomes','grass','dunes','ridges','woodland','citadels','southern-keeps','wards','frontier','miniatures','shipyard']){
      const image=new Image();
      image.onload=()=>{this[name]=image;if(name==='shipyard')this.paint.scaffolds=image;update();};
      image.src=new URL('./'+name+'.webp',import.meta.url).href;
    }
  }
  // Two rows of three, aligned at ground / water level in each cell.
  works(c,index,size,foot){
    const image=this.shipyard,n=image.width/3;
    c.imageSmoothingQuality='high';
    c.drawImage(image,index%3*n,Math.floor(index/3)*n,n,n,-size/2,foot-.974*size,size,size);
  }
  stamp(c,index,x,y,size,img=this.atlas,n=4){
    if(!img)return false;
    const unit=img.width/n,height=img.height/n;
    c.drawImage(img,index%n*unit+1,Math.floor(index/n)*height+1,unit-2,height-2,x-size/2,y+size/2-size*height/unit,size,size*height/unit);
    return true;
  }
  // Submit each continuous surface in a single draw. Repeating the same
  // texture under hundreds of tiny hex clips makes panning very expensive.
  landscape(c,tiles,geography,pixel){
    if(!this.grass||!this.paint.surfaces||!tiles.length)return false;
    this.pattern??=pattern(c,this.grass,.48,.48);
    this.meadow??=pattern(c,paintedTexture(this.paint.surfaces,0),.239,.203);
    this.moss??=pattern(c,paintedTexture(this.paint.surfaces,1),.176,.154);
    if(this.dunes)this.sand??=pattern(c,this.dunes,.245,.215);
    const groups=new Map();
    function poly(name,x,y){
      let path=groups.get(name);
      if(!path){path=new Path2D();groups.set(name,path);}
      path.moveTo(x,y-25.45);
      path.lineTo(x+22.04,y-12.725);path.lineTo(x+22.04,y+12.725);
      path.lineTo(x,y+25.45);
      path.lineTo(x-22.04,y+12.725);path.lineTo(x-22.04,y-12.725);
      path.closePath();
    }
    for(const t of tiles){
      const {x,y}=pixel(t);
      const ground=geography.get(t.id).ground;
      if(ground==='water'||ground==='desert'||t.fog==='unknown'){
        poly(t.fog==='unknown'?'unknown':ground,x,y);
        continue;
      }
      poly('base',x,y);
      if(ground==='forest'||ground==='mountain')poly(ground,x,y);
    }
    c.save();
    const layer=(name,texture,alpha=1)=>{
      const mask=groups.get(name);
      if(!mask)return;
      c.fillStyle=texture;c.globalAlpha=alpha;c.fill(mask);
    };
    layer('unknown','#26383e');
    layer('base',this.pattern);
    layer('base',this.meadow,.54);
    layer('mountain',this.moss,.21);
    layer('forest',this.moss,.43);
    layer('desert',this.sand||'#e5bc76');
    layer('water','#16496b');
    c.restore();
    return true;
  }
  ground(c,t,x,y,zoom){
    if(t.terrain==='water'){
      c.fillStyle='#16496b';c.fillRect(x-26,y-26,52,52);
      return;
    }
    if(t.terrain==='desert'){
      // Sample one continuous painted dune field in world coordinates. Never
      // restart the grain, highlights or slopes at a hex boundary.
      if(this.dunes&&!this.sand){
        this.sand=c.createPattern(this.dunes,'repeat');
        this.sand.setTransform(new DOMMatrix().scale(.245,.215));
      }
      c.fillStyle=this.sand||'#e5bc76';c.fillRect(x-26,y-26,52,52);
      return;
    }
    if(this.grass&&!this.pattern){
      this.pattern=c.createPattern(this.grass,'repeat');
      this.pattern.setTransform(new DOMMatrix().scale(.48));
    }
    c.fillStyle=this.pattern||'#c8bc75';c.fillRect(x-26,y-26,52,52);
    if(this.paint?.surfaces){
      this.meadow??=pattern(c,paintedTexture(this.paint.surfaces,0),.239,.203);
      this.moss??=pattern(c,paintedTexture(this.paint.surfaces,1),.176,.154);
      c.globalAlpha=.54;c.fillStyle=this.meadow;c.fillRect(x-26,y-26,52,52);
      if(t.terrain==='forest'||t.terrain==='mountain'){
        c.fillStyle=this.moss;c.globalAlpha=t.terrain==='forest'?.43:.21;c.fillRect(x-26,y-26,52,52);
      }
      c.globalAlpha=1;
    }else{c.fillStyle=washes[t.terrain]||washes.plains;c.fillRect(x-26,y-26,52,52);}
  }
  sandMargins(c,tiles,geography,pixel,zoom){
    if(!this.sand||zoom<.55)return;
    // One shared stroke per falloff step prevents the corners of adjoining
    // tiles building up dark, doubled ridges. Beaches have their own paint.
    let rim;
    for(const t of tiles){
      if(t.fog==='unknown'||geography.get(t.id)?.ground!=='desert')continue;
      const p=pixel(t);
      for(let i=0;i<6;i++){
        const next=geography.get(neighborId(t,i))?.ground;
        if(!next||next==='desert'||next==='water')continue;
        const [x,y]=hexVertex(i),[u,v]=hexVertex(i+1);
        const bend=Math.sin(t.q*7+t.r*3+i*1.7)*.17;
        rim??=new Path2D();
        rim.moveTo(p.x+x,p.y+y);
        rim.quadraticCurveTo(p.x+(x+u)/2+(y-v)*bend,p.y+(y+v)/2+(u-x)*bend,p.x+u,p.y+v);
      }
    }
    if(!rim)return;
    c.save();c.lineCap='round';c.strokeStyle=this.sand;
    // Narrower, less opaque passes keep the dune colours from forming
    // concentric bands at close range. Use fewer passes when zoomed out.
    const steps=zoom>2?16:10;
    for(let i=0;i<steps;i++){
      c.lineWidth=24*(1-i/steps);
      c.globalAlpha=(.25+8.8*(i/(steps-1))**2)/steps;
      c.stroke(rim);
    }
    c.restore();
  }
  terrain(c,t,p,zoom,pitch=1,g={},spot=null){
    if(t.fog==='unknown'||t.building||t.project)return;
    const mix=Math.imul(t.q+121,73856093)^Math.imul(t.r+173,19349663);
    const seed=((mix^(mix>>>16))>>>0)%97;
    const terrain=t.terrain==='coast'?g.ground:t.terrain;
    const id=terrain==='forest'?(seed%3?4:5):terrain==='mountain'?6:terrain==='hills'?7:null;
    if(id===null||zoom<.55&&seed%2)return;
    const shore=g.coastMask,offset=inland(shore||0);
    const size=spot?.size??(shore?(id===6?32:26)-seed%5:(id===6?59:id===7?47:51)-seed%14);
    const x=spot?.x??(p.x+(shore?offset.x:seed%9-4));
    const y=spot?spot.y-size*.29:p.y+(shore?offset.y*pitch:16-size*.48+(seed%7-3));
    c.save();c.translate(p.x,p.y);c.scale(1,1/pitch);c.translate(-p.x,-p.y);
    // Let the sun catch the ridge and ground its shaded foot on the board.
    if(zoom>1.1){
      c.save();c.translate(x+size*.055,y+size*(id===7 ? .14 : .25));c.scale(1,.32);
      const shade=c.createRadialGradient(0,0,0,0,0,size*.5);
      shade.addColorStop(0,'#3a2c1754');shade.addColorStop(1,'#493d1900');
      c.fillStyle=shade;c.fillRect(-size/2,-size/2,size,size);c.restore();
    }
    if(this.paint?.country){
      const frame=id===6?(seed%3?'peak':'ridge'):id===7?'hill':'pine';
      const width=size*(id===6?1.24:1.04);
      paintFrame(c,this.paint,frame,x,y+size*.45,width);
    }else if(this.ridges&&seed%5){
      const variant=id===6?[0,2,2,1][seed%4]:id===7?6+seed%2:3+seed%3;
      this.stamp(c,variant,x,y,size,this.ridges,3);
    }else this.stamp(c,id,x,y,size*.89);
    c.restore();
  }
  flag(c,x,y,color,sigil){
    c.save();c.translate(x,y);c.strokeStyle='#523b1e';c.lineWidth=1;
    c.beginPath();c.moveTo(0,0);c.lineTo(0,-21);c.stroke();
    c.beginPath();c.moveTo(0,-20);c.bezierCurveTo(7,-23,12,-16,19,-19);
    c.lineTo(16,-14);c.lineTo(19,-9);c.bezierCurveTo(12,-6,7,-13,0,-10);c.closePath();
    c.fillStyle=color||'#e4bd67';c.fill();c.lineWidth=.65;c.stroke();
    c.textAlign='center';c.textBaseline='middle';c.font='bold 8px Georgia';c.fillStyle='#352611';c.fillText(sigil||'♛',7,-15);c.restore();
  }
  foundations(c,sites,pitch,zoom,verges){
    if(zoom<.75)return;
    for(const {x,y,width} of sites.values()){
      c.save();c.translate(x,y);c.scale(width,width/pitch);
      shadow(c,.079,-.163,.604,.293,'#392912b3');
      shadow(c,.01,-.094,.46,.143,'#453012d8');
      if(this.paint.limestone&&zoom>1.17){
        // Loose talus between the dressed walls and the native meadow.
        for(const sign of [-1,1])for(let j=0;j<9;j++){
          const seed=x*.71+y*.29+j*46.85+sign*37.7;
          const r=.5+.5*Math.sin(seed);
          const u=sign*(.092+j*.051+r*.014),v=.031+r*.029-u*u*.71;
          const w=(j===8?.102:.045)+r*.044;
          const id=['scrub','shale','tussock','boulder','scrub','gravel','boulder','scrub','shale'][j];
          if(verges.overlaps(x+u*width,y+(v-w*.29)*width/pitch,w*width*.53,w*width*.42/pitch))continue;
          shadow(c,u+.012,v,w*.57,w*.16);
          paintFrame(c,this.paint,id,u,v,w);
        }
      }
      c.restore();
    }
  }
  structure(c,s,t,p,house,scale=1,pitch=1,placement=null,motion=null){
    if(t.building==='watchtower'){
      drawWatchtower(c,this.paint,placement||p,buildingLevel(t,'watchtower'),house,pitch);
      return true;
    }
    if(this.paint?.hamlets&&['lumber','mine','quarry','ranch','town','fort'].includes(t.building)){
      const site=placement||p,w=site.size||(t.building==='town'?41:33);
      const y=site.y+7/pitch;
      shadow(c,site.x+w*.071,y-w*.051,w*.58,w*.18);
      paintFrame(c,this.paint,t.building,site.x,y,w,pitch);
      if(house&&['fort','town'].includes(t.building)){
        const [dx,dy]=t.building==='fort'?[.147,.632]:[.074,.563];
        pennant(c,site.x+w*dx,y-dy*w/pitch,w*.264,house);
      }
      return true;
    }
    const tier=Math.min(3,buildingLevel(t,t.building));
    const extra={fishingDock:'fisher'+tier,tradeOutpost:'outpost',shipyard:(s.shipQueues?.some(q=>q.tile===t.id)?'yard':'dockyard')+tier,ranch:'farm'};
    if(extra[t.building]){
      const spot=placement||p,width=Math.min(spot.size||33,24+buildingLevel(t,t.building)*3);
      shadow(c,spot.x+1,spot.y+5,width*.61,width*.17);
      const frame=extra[t.building];
      if(!paintFrame(c,this.paint,frame,spot.x,spot.y+8/pitch,width,pitch))
        paintFrame(c,this.paint,t.building==='shipyard'?'slip':'outpost',spot.x,spot.y+8/pitch,width,pitch);
      return true;
    }
    if(!this.atlas&&t.building!=='city')return false;
    const city=t.building==='city',i=structures[t.building];
    if(!city&&i===undefined)return false;
    const {x,y}=placement||p,size=city?(placement?.size||scale):placement?.size||(t.building==='town'?42:33);
    const style=city?cityStyle(s.tiles,t):null;
    c.save();
    c.translate(x,y);c.scale(1,1/pitch);c.translate(-x,-y);
    const contact=y+(city?4:size*.24);
    c.save();c.translate(x,contact);c.scale(1,.38);
    const groundShade=c.createRadialGradient(0,0,0,0,0,size*.49);
    groundShade.addColorStop(0,'#48371699');groundShade.addColorStop(1,'#59411f00');
    c.fillStyle=groundShade;c.fillRect(-size/2,-size/2,size,size);c.restore();
    if(t.building==='farm'&&this.paint?.country){
      const level=buildingLevel(t,'farm'),variant=(t.q*17+t.r*23)%7;
      const art=this.paint;
      const base=y+size*.33;
      if(level>=3&&art.hamlets){
        const w=size*1.1;
        const mill=(ctx,time)=>{
          ctx.save();ctx.translate(x,y);ctx.scale(1,1/pitch);ctx.translate(-x,-y);
          paintFrame(ctx,art,'millhouse',x,base,w);
          // The axle is drawn into the masonry at source pixel (333,792).
          // The solid sail assembly turns about that point, above the door.
          ctx.translate(x+w*.162,base-w*.493);
          ctx.rotate(time*(.41+.022*variant)+.12*variant);
          paintFrame(ctx,art,'vanes',0,w*.335,w*.684);
          ctx.restore();
        };
        if(motion&&!t.project)motion.wakes.push(mill);
        else{
          c.save();c.translate(x,y);c.scale(1,pitch);c.translate(-x,-y);
          mill(c,0);c.restore();
        }
      }else{
        const field=art.pastures
          ?level>=3?'mill':level===2?['farm','vines','farmhouse','vines','farm','olives','farmhouse'][variant]:
            ['wheatRail','wheatField','wheatField','harvest','wheatRail','farm','wheat'][variant]
          :level>=3?'mill':level===2||variant===1?'farm':'wheat';
        paintFrame(c,art,field,x,base,size*(field==='mill'?1.05:1));
      }
    }else if(city){
      const base=y+17;
      drawKeep(c,this,t,style,x,base,size,house);
    }else{
      this.stamp(c,i,x,y-size*.12,size);
      if(house&&(t.building==='town'||t.building==='fort')){
        c.save();c.translate(x+size*.08,y-size*.28);c.scale(size/95,size/95);
        this.flag(c,0,0,house.color,house.sigil);c.restore();
      }
    }
    c.restore();return true;
  }
  nameplate(c,label,x,y,zoom,pitch,secondary=false,color='#e7b64b',garrison=0,selected=false){
    const k=1/zoom,font=Math.min(24,Math.max(13,zoom*(secondary?5.9:7.25)));
    c.save();c.translate(x,y);c.scale(k,k/pitch);
    c.textAlign='center';c.textBaseline='middle';c.font='bold '+font+'px Georgia,serif';
    const mark=garrison?font*.93+c.measureText(garrison).width:0;
    const h=font*.81,w=Math.min(142,c.measureText(label).width*.5+font*.79)+mark*.5,clip=h*.42;
    const m=c.getTransform?.();
    if(m&&m.a>0&&c.canvas?.width){
      const screen=m.e/m.a,frame=c.canvas.width/m.a;
      if(screen< -w*.38||screen>frame+w*.38){c.restore();return {x,y,width:0,height:0};}
      const dx=Math.max(w+6,Math.min(frame-w-6,screen))-screen;
      c.translate(dx,0);x+=dx*k;
    }
    const paint=c.createLinearGradient(0,-h,0,h);paint.addColorStop(0,'#14423c');paint.addColorStop(1,'#001919');
    c.beginPath();
    c.moveTo(-w+clip,-h);c.lineTo(w-clip,-h);c.lineTo(w,-h+clip);
    c.lineTo(w,h-clip);c.lineTo(w-clip,h);c.lineTo(-w+clip,h);c.lineTo(-w,h-clip);
    c.lineTo(-w,-h+clip);c.closePath();
    c.lineJoin='round';c.lineWidth=4.4;c.strokeStyle='#331d0c';c.stroke();
    c.fillStyle=paint;c.fill();c.lineWidth=selected?2.6:1.8;c.strokeStyle=selected?'#ffe57e':color;c.stroke();
    c.fillStyle='#fff6e1';c.fillText(label,-mark/2,1,w*2-font-mark);
    if(garrison){
      c.fillStyle='#f4cb72';c.fillText(String(garrison),w-mark*.5-font*.14,1);
      c.fillStyle='#eac076a8';c.fillRect(w-mark-font*.21,-h*.58,1.2,h*1.16);
    }
    c.restore();return {x,y,width:w*k,height:h*k/pitch};
  }
  ribbon(c,label,color,level=1){
    c.font='bold 10px Georgia';c.textAlign='center';c.textBaseline='middle';
    const w=Math.min(49,c.measureText(label).width/2+7),royal=level===4;
    c.lineWidth=.55;c.strokeStyle='#75512b';
    if(level===1){
      // A simple plank fixed to the stockade.
      const oak=c.createLinearGradient(0,-6,0,6);
      oak.addColorStop(0,'#dda969');oak.addColorStop(.15,'#a36b38');
      oak.addColorStop(.22,'#815033');oak.addColorStop(1,'#512d1b');
      c.beginPath();c.roundRect(-w,-6.5,w*2,12,1.8);
      c.fillStyle=oak;c.fill();c.strokeStyle='#422514';c.stroke();
      for(const side of [-1,1]){
        c.fillStyle='#efc26d';c.beginPath();c.arc(side*(w-3),-.35,.85,0,Math.PI*2);c.fill();
      }
      c.fillStyle='#fff2cf';c.fillText(label,0,-.45,w*2-10);return w;
    }
    for(const side of [-1,1]){
      c.save();c.scale(side,1);c.fillStyle=level===2?'#c8a16a':color||'#dfbb7c';
      c.beginPath();c.moveTo(w-4,-4);c.lineTo(w+8,-6);c.lineTo(w+5,0);
      c.lineTo(w+8,6);c.lineTo(w-4,8);c.closePath();c.fill();c.stroke();
      c.fillStyle='#855526';c.beginPath();c.moveTo(w-4,8);c.lineTo(w,6);c.lineTo(w-4,4);c.fill();c.restore();
    }
    const paper=c.createLinearGradient(-w,0,w,0);
    const stops=royal?['#b77619','#ffe68a','#fff3bb','#ffe68a','#b77619']
      :['#cba564','#fff0c9','#fff5d9','#f8e5b9','#be9656'];
    [0,.1,.5,.9,1].forEach((t,i)=>paper.addColorStop(t,stops[i]));
    c.fillStyle=paper;c.beginPath();c.moveTo(-w,-7);c.quadraticCurveTo(0,-9,w,-7);
    c.quadraticCurveTo(w-1,0,w,6);c.quadraticCurveTo(0,4,-w,6);c.quadraticCurveTo(-w+1,0,-w,-7);
    c.closePath();c.fill();c.stroke();c.fillStyle='#261e13';c.fillText(label,0,-.6,2*w-5);
    if(royal){
      const metal=c.createLinearGradient(0,-18,0,-7);
      metal.addColorStop(0,'#ffd862');metal.addColorStop(.5,'#c98316');metal.addColorStop(.7,'#ffdf73');metal.addColorStop(1,'#a9580c');
      c.fillStyle=metal;c.strokeStyle='#63310b';c.lineWidth=.5;c.beginPath();
      c.moveTo(-7,-7.6);c.lineTo(-9,-16);c.lineTo(-4,-12.5);c.lineTo(0,-18);
      c.lineTo(4,-12.5);c.lineTo(9,-16);c.lineTo(7,-7.6);c.closePath();c.fill();c.stroke();
      for(const side of [-1,0,1]){
        c.fillStyle='#fff1a3';c.beginPath();c.arc(side*9,side?-16:-18,1,0,Math.PI*2);c.fill();c.stroke();
      }
      c.fillStyle=color||'#ddac56';c.beginPath();c.arc(0,-11,1.6,0,Math.PI*2);c.fill();c.stroke();
    }
    return w+6;
  }

  army(c,unit,x,y,color,sigil){
    if(!this.atlas)return false;
    const id={mounted:12,infantry:13,ranged:14,siege:15}[unit]??13;
    this.flag(c,x-11,y-10,color,sigil);
    return this.stamp(c,id,x,y-3,34);
  }
}
