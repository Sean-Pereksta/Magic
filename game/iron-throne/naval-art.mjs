import { charge, dyed, livery } from './armorial.mjs';
import { hullPose } from './harbor-life.mjs';
import { FRAMES, paintFrame, pennant, shadow } from './painted.mjs';
import { reflection, ripples } from './waterfront.mjs';
import { ART } from './asset-manifest.mjs';
import { SPRITE_ANIMATIONS, spriteVisible } from './sprite-animations.mjs';
import { cargoCount, fleetCapacity } from './naval-state.mjs';
export function drawFleets(map,c,s,hexPixel,inView,colors,waterMotion=null) {
  const groups=new Map();
  for(const f of s.fleets||[]){const key=`${f.node}:${f.owner}`;if(!groups.has(key))groups.set(key,[]);groups.get(key).push(f);}
  const rows=new Map(),occupancy=new Map();
  for(const [f] of groups.values())occupancy.set(f.tile,(occupancy.get(f.tile)||0)+1);
  for(const group of groups.values()){
    const f=group[0],tile=s.tiles[f.tile];if(!spriteVisible(tile))continue;const p=hexPixel(tile);if(!inView(p))continue;
    const row=rows.get(f.tile)||0;rows.set(f.tile,row+1);
    const ships=group.flatMap(f=>f.ships),type=ships.some(v=>v.type==='warship')?'warship':ships.some(v=>v.type==='transport')?'transport':'warCanoe';
    const y=p.y+row*27+(f.node.startsWith('river:')?14:0),scale=Math.max(1,.65/map.zoom);
    const troops=group.some(f=>f.cargoUnknown)?'?':group.reduce((n,f)=>n+cargoCount(f),0);
    const capacity=group.reduce((n,f)=>n+fleetCapacity(f),0);
    const label=ships.length+(ships.length===1?' ship':' ships')+' · '+troops+'/'+capacity;
    if(map.atlas?.paint?.arsenal&&map.atlas.shipyard&&map.zoom>.72){
      const river=f.node.startsWith('river:');
      const art=map.atlas.paint;
      const size=river?(type==='warCanoe'?19:18):type==='warCanoe'?29:type==='warship'?36:33;
      const anchor={...p};
      if(river){
        const run=map.shore?.runs?.find(r=>r.tileId===tile.id);
        if(run)Object.assign(anchor,run.points[Math.round((run.points.length-1)*(tile.road?.77:.5))]);
      }
      const base=anchor.y+row*9+size*.039/map.pitch;
      const motion=map.spritePlayback.resolve('fleet',group,map.spriteNow);
      const moving=!map.spriteReduced&&motion.action==='sailing'&&map.spriteNow-motion.start<1200;
      const owner=s.kingdoms.find(h=>h.id===f.owner);
      const afloat=waterMotion&&map.zoom>=1.4&&!map.aiming&&!river&&
        map.selected!==f.tile&&!map.previewOrder&&occupancy.get(f.tile)===1&&waterMotion.addParticles;
      const exposure=afloat?map.shore.field?.exposureAt(anchor.x,anchor.y)?.exposure??0:0;
      const pose=time=>hullPose(anchor.x,anchor.y,size,exposure,time);
      const light=(ctx,time)=>{
        ctx.save();if(!river&&map.shore?.sea)ctx.clip(map.shore.sea,'evenodd');
        ctx.translate(anchor.x,base);ctx.scale(1,1/map.pitch);
        if(afloat)ctx.translate(0,pose(time).heave);
        shadow(ctx,1,0,size*.64,size*.16,'#021e1efa');
        if(!river)for(let i=-2;i<=2;i++){
          reflection(ctx,i*size*.064,0,size*.17,size*(.46-.077*Math.abs(i)),i%2?'#f5ba48':'#fff1b6',time+i*.6,.9);
        }
        ripples(ctx,0,-.43,river?size*.24:size*.591,time);
        if(moving){
          const wake=Math.max(0,1-(time*1000-motion.start)/1200);
          ctx.globalAlpha=.62*wake;ctx.strokeStyle='#c6fded';ctx.lineWidth=.51;
          for(const side of [-1,1]){
            ctx.beginPath();ctx.moveTo(0,-1);
            ctx.quadraticCurveTo(size*.39,-1+side*2,size*(.55+.31*wake),-1+side*7);ctx.stroke();
          }
        }
        ctx.restore();
      };
      if(waterMotion)waterMotion.wakes.push(light);else light(c,map.spriteReduced?0:map.spriteNow*.001);
      c.save();c.translate(anchor.x,base);c.scale(1,1/map.pitch);
      let mast=0,height=0,paint;
      if(type==='transport'&&owner?.id==='ashen'&&art.landmarks){
        paint=ctx=>paintFrame(ctx,art,'cog',0,0,size);
        height=.758;
      }else{
        const [sheet,x,y,w,h,waterline]=FRAMES[type];
        const image=dyed(art[sheet],[x,y,w,h],livery(owner),type+(art.charges?'/charged':''),b=>{
          if(type==='transport'&&owner?.id!=='ashen'){
            // Cover the erstwhile royal device on the sail after capture.
            b.fillStyle=livery(owner);b.strokeStyle='#dbaf4b';b.lineWidth=6;b.beginPath();
            b.moveTo(181,149);b.lineTo(302,141);b.lineTo(302,235);
            b.quadraticCurveTo(296,276,240,292);b.quadraticCurveTo(185,275,181,235);
            b.closePath();b.fill();b.stroke();charge(b,art,owner,241,210,87);
          }
        });
        paint=ctx=>ctx.drawImage(image,-size/2,-size*h*waterline/w,size,size*h/w);
        height=type==='warCanoe'?.266:h*waterline/w-.016;
        mast=type==='warCanoe'?.32:type==='warship'?-.074:.042;
      }
      const hull=(ctx,now)=>{
        ctx.save();
        if(afloat){
          const {heave,roll}=pose(now*.001);
          ctx.translate(0,heave);ctx.rotate(roll);
        }
        ctx.imageSmoothingQuality='high';
        paint(ctx);
        pennant(ctx,mast*size,-size*height,size*(river?.288:.216),owner);
        ctx.restore();
      };
      if(afloat)waterMotion.addParticles(c,hull);
      else hull(c,0);
      const k=Math.max(.19,Math.min(.86,2.08/map.zoom));
      const selected=map.selected===f.tile;
      const info=selected||map.layer==='supply'||ships.length>1||troops;
      const caption=info?label:'';
      if(caption){
        c.save();c.translate(0,4+k*7);c.scale(k,k);c.textAlign='center';c.textBaseline='middle';
        c.font='bold 8px Georgia';const w=c.measureText(caption).width+10;
        c.beginPath();c.roundRect(-w/2,-6,w,12,4);c.fillStyle='#082a2b';c.fill();
        c.strokeStyle=colors[f.owner];c.lineWidth=.74;c.stroke();
        c.fillStyle='#fff2d1';c.fillText(caption,0,.45);c.restore();
      }
      c.restore();
      const half=info?Math.max(size*.5,38*k):size*.5;
      map.hits.push({tile:f.tile,left:anchor.x-half,right:anchor.x+half,top:base-size*(height+.04)/map.pitch,bottom:base+(info?5+14*k:2)/map.pitch});
      continue;
    }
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
