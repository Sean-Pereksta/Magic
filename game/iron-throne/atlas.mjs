import { inland } from './shore.mjs';
import { neighborId } from './geography.mjs';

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
const styles=['highland','woodland','harbor','sandstone'];
const structures={town:1,fort:2,farm:3,lumber:8,quarry:9,mine:10,ranch:1};
const washes={plains:'#8aaa563b',forest:'#47673589',mountain:'#8f886576',hills:'#9ba45048',desert:'#eab967b0'};
export class Atlas {
  constructor(update){
    for(const name of ['atlas','emberkeep','biomes','grass','ridges']){
      const image=new Image();
      image.onload=()=>{this[name]=image;update();};
      image.src=new URL('./'+name+'.webp',import.meta.url).href;
    }
  }
  stamp(c,index,x,y,size,img=this.atlas,n=4){
    if(!img)return false;
    const unit=img.width/n,height=img.height/n;
    c.drawImage(img,index%n*unit+1,Math.floor(index/n)*height+1,unit-2,height-2,x-size/2,y+size/2-size*height/unit,size,size*height/unit);
    return true;
  }
  ground(c,t,x,y,zoom){
    if(t.terrain==='water'){
      c.fillStyle='#16496b';c.fillRect(x-26,y-26,52,52);
      return;
    }
    if(this.grass&&!this.pattern){
      this.pattern=c.createPattern(this.grass,'repeat');
      this.pattern.setTransform(new DOMMatrix().scale(.48));
    }
    c.fillStyle=this.pattern||'#c8bc75';c.fillRect(x-26,y-26,52,52);
    c.fillStyle=washes[t.terrain]||washes.plains;c.fillRect(x-26,y-26,52,52);
  }
  terrain(c,t,p,zoom,pitch=1,g={}){
    if(t.fog==='unknown'||t.building||t.project)return;
    const mix=Math.imul(t.q+121,73856093)^Math.imul(t.r+173,19349663);
    const seed=((mix^(mix>>>16))>>>0)%97;
    const terrain=t.terrain==='coast'?g.ground:t.terrain;
    const id=terrain==='forest'?(seed%3?4:5):terrain==='mountain'?6:terrain==='hills'?7:null;
    if(id===null||zoom<.55&&seed%2)return;
    const shore=g.coastMask,offset=inland(shore||0);
    const size=shore?(id===6?32:26)-seed%5:(id===6?59:id===7?47:51)-seed%14;
    const x=p.x+(shore?offset.x:seed%9-4);
    const y=p.y+(shore?offset.y*pitch:16-size*.48+(seed%7-3));
    c.save();c.translate(p.x,p.y);c.scale(1,1/pitch);c.translate(-p.x,-p.y);
    if(this.ridges&&seed%5){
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
  structure(c,s,t,p,house,scale=1,pitch=1,placement=null){
    if(!this.atlas)return false;
    const city=t.building==='city',i=structures[t.building];
    if(!city&&i===undefined)return false;
    const {x,y}=placement||p,size=city?scale:placement?.size||(t.building==='town'?42:33);
    const style=city?cityStyle(s.tiles,t):null;
    c.save();
    c.translate(x,y);c.scale(1,1/pitch);c.translate(-x,-y);
    const contact=y+(city?4:size*.24);
    c.save();c.translate(x,contact);c.scale(1,.38);
    const shadow=c.createRadialGradient(0,0,0,0,0,size*.49);
    shadow.addColorStop(0,'#48371699');shadow.addColorStop(1,'#59411f00');
    c.fillStyle=shadow;c.fillRect(-size/2,-size/2,size,size);c.restore();
    if(city){
      const idx=styles.indexOf(style);
      const base=y+17;
      const placed=idx<0?this.stamp(c,0,x,base-size/2,size,this.emberkeep,1):this.stamp(c,idx,x,base-size/2,size,this.biomes,2);
      if(!placed)this.stamp(c,0,x,base-size/2,size);
      if(idx>=0||house?.id!=='ashen')this.flag(c,x+size*.24,base-size*.58,house?.color,house?.sigil);
    }else this.stamp(c,i,x,y-size*.12,size);
    c.restore();return true;
  }
  ribbon(c,label){
    c.font='bold 10px Georgia';c.textAlign='center';c.textBaseline='middle';
    const w=Math.min(49,c.measureText(label).width/2+7);
    c.lineWidth=.55;c.strokeStyle='#75512b';
    for(const side of [-1,1]){
      c.save();c.scale(side,1);c.fillStyle='#dfbb7c';
      c.beginPath();c.moveTo(w-4,-4);c.lineTo(w+8,-6);c.lineTo(w+5,0);
      c.lineTo(w+8,6);c.lineTo(w-4,8);c.closePath();c.fill();c.stroke();
      c.fillStyle='#855526';c.beginPath();c.moveTo(w-4,8);c.lineTo(w,6);c.lineTo(w-4,4);c.fill();c.restore();
    }
    const paper=c.createLinearGradient(-w,0,w,0);
    for(const [t,v] of [[0,'#cba564'],[.1,'#fff0c9'],[.5,'#fff5d9'],[.9,'#f8e5b9'],[1,'#be9656']])paper.addColorStop(t,v);
    c.fillStyle=paper;c.beginPath();c.moveTo(-w,-7);c.quadraticCurveTo(0,-9,w,-7);
    c.quadraticCurveTo(w-1,0,w,6);c.quadraticCurveTo(0,4,-w,6);c.quadraticCurveTo(-w+1,0,-w,-7);
    c.closePath();c.fill();c.stroke();c.fillStyle='#261e13';c.fillText(label,0,-.6,2*w-5);
    return w+6;
  }
  army(c,unit,x,y,color,sigil){
    if(!this.atlas)return false;
    const id={mounted:12,infantry:13,ranged:14,siege:15}[unit]??13;
    this.flag(c,x-11,y-10,color,sigil);
    return this.stamp(c,id,x,y-3,34);
  }
  route(c,tiles,ids,pixel){
    if(!ids?.length)return;
    const points=ids.map(id=>tiles[id]).filter(Boolean).map(pixel);
    if(points.length<2)return;
    c.save();c.lineCap='round';c.lineJoin='round';
    c.beginPath();for(const p of points)c.lineTo(p.x,p.y);
    c.setLineDash([.2,6]);c.lineWidth=4;c.strokeStyle='#56370f';c.stroke();
    c.lineWidth=2.9;c.strokeStyle='#ffdd69';c.stroke();c.setLineDash([]);
    const b=points.at(-1),a=points.at(-2);
    c.translate(b.x,b.y);c.rotate(Math.atan2(b.y-a.y,b.x-a.x));
    c.beginPath();c.moveTo(4,0);c.lineTo(-7,-6);c.lineTo(-4,0);c.lineTo(-7,6);c.closePath();
    c.strokeStyle='#6e4814';c.lineWidth=1;c.stroke();c.fillStyle='#ffde64';c.fill();c.restore();
  }
}
