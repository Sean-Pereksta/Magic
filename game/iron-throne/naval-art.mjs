import { ART } from './asset-manifest.mjs';
import { SPRITE_ANIMATIONS, spriteVisible } from './sprite-animations.mjs';
import { cargoCount, fleetCapacity } from './naval-state.mjs';
export function drawFleets(map,c,s,hexPixel,inView,colors) {
  const groups=new Map();
  for(const f of s.fleets||[]){const key=`${f.node}:${f.owner}`;if(!groups.has(key))groups.set(key,[]);groups.get(key).push(f);}
  const rows=new Map();
  for(const group of groups.values()){
    const f=group[0],tile=s.tiles[f.tile];if(!spriteVisible(tile))continue;const p=hexPixel(tile);if(!inView(p))continue;
    const row=rows.get(f.tile)||0;rows.set(f.tile,row+1);
    const ships=group.flatMap(f=>f.ships),type=ships.some(v=>v.type==='warship')?'warship':ships.some(v=>v.type==='transport')?'transport':'warCanoe';
    const y=p.y+row*27+(f.node.startsWith('river:')?14:0),scale=Math.max(1,.65/map.zoom);
    const troops=group.some(f=>f.cargoUnknown)?'?':group.reduce((n,f)=>n+cargoCount(f),0);
    const capacity=group.reduce((n,f)=>n+fleetCapacity(f),0);
    const label=ships.length+(ships.length===1?' ship':' ships')+' · '+troops+'/'+capacity;
    if(map.atlas?.shipyard){
      const size=f.node.startsWith('river:')?23:35;
      const motion=map.spritePlayback.resolve('fleet',group,map.spriteNow);
      let rise=0;
      if(!map.spriteReduced&&map.zoom>1&&motion.action!=='idle'&&map.spriteNow-motion.start<1250){
        map.spriteScheduler.use(SPRITE_ANIMATIONS.ships[type],motion.action,map.spriteNow-motion.start);
        rise=Math.sin((map.spriteNow-motion.start)/380)*.6;
      }
      c.save();c.translate(p.x,y);c.scale(1,1/map.pitch);
      c.save();c.translate(0,6+rise);
      for(let i=0;i<3;i++){
        c.beginPath();c.ellipse(0,0,size*(.46+i*.018),size*(.08+i*.019),0,0,Math.PI*2);
        if(!i){c.fillStyle='#08263399';c.fill();}
        c.lineWidth=.38;c.strokeStyle='#eafff2b0';c.stroke();
      }
      map.atlas.works(c,{warCanoe:3,transport:4,warship:5}[type],size,size*.04);c.restore();
      c.translate(0,11);const k=Math.max(.64,1.14/map.zoom);c.scale(k,k);
      c.font='bold 8px Georgia';c.textAlign='center';c.textBaseline='middle';
      const w=c.measureText(label).width+10;
      c.beginPath();c.roundRect(-w/2,-6,w,12,4);
      c.fillStyle='#0b232ffd';c.fill();c.strokeStyle=colors[f.owner];c.lineWidth=1.25;c.stroke();
      c.fillStyle='#fff2d1';c.fillText(label,0,.45);c.restore();
      const half=Math.max(w*k,size)/2;
      map.hits.push({tile:f.tile,left:p.x-half,right:p.x+half,top:y-(size-7)/map.pitch,bottom:y+(11+7*k)/map.pitch});
      continue;
    }
    c.save();c.translate(p.x,y);c.scale(scale,scale);c.strokeStyle=colors[f.owner];c.lineWidth=1.8;c.beginPath();c.ellipse(0,4,20,10,0,0,Math.PI*2);c.stroke();
    const animation=map.spritePlayback?.resolve('fleet',group,map.spriteNow)||{action:'idle',start:0};
    if(!map.spriteArt?.(c,SPRITE_ANIMATIONS.ships[type],animation,-20,-22,40,32) && !map.assets.draw(c,ART.ships[type],-20,-22,40,32)){c.fillStyle=colors[f.owner];c.font='22px Georgia';c.textAlign='center';c.fillText('⚓',0,2);}
    c.fillStyle='#102932';c.fillRect(-25,11,50,12);c.fillStyle='#fff1d0';c.font='bold 8px system-ui';c.textAlign='center';
    c.fillText(label,0,20);c.restore();
    map.hits.push({tile:f.tile,left:p.x-25*scale,right:p.x+25*scale,top:y-22*scale,bottom:y+24*scale});
  }
  for(const f of s.lastSeenFleets||[]){const t=s.tiles[f.tile];if(!t)continue;const p=hexPixel(t);if(!inView(p))continue;c.save();c.globalAlpha=.5;c.fillStyle=colors[f.owner];c.font='12px Georgia';c.textAlign='center';c.fillText(`⚓ T${f.turn}`,p.x,p.y);c.restore();}
}
