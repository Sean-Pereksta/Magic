// Painted equipment resting beside the order's hex. Cache the embroidered
// cloth for each House, keeping its ink outline and candlelit folds intact.
import {battleFlag,charge,deviceId,livery,rgb} from './armorial.mjs';
import {shadow} from './painted.mjs';

const cuts={
  rally:[137,9,241,485],guard:[571,15,387,475],attack:[1073,42,385,443],
  move:[100,533,345,465],letter:[635,516,237,486],survey:[1108,539,362,459]
};
// Only the founding House and original site are public. No keep tier,
// defenses, current ownership or garrison is inferred from another court.
export function capitalStandard(board,c,t,p,h,flagOnly=false){
  if(!h||!board.atlas?.nameplate)return;
  const {zoom,pitch}=board,compact=flagOnly||zoom<.255&&board.hovered!==t.id&&board.selected!==t.id;
  const width=compact?Math.max(20,zoom*96):Math.max(35,Math.min(80,zoom*23));
  const y=compact?(flagOnly?-4:0):Math.min(21,7+zoom*5);
  c.save();c.translate(p.x,p.y);c.scale(1/zoom,1/(zoom*pitch));
  c.globalAlpha=.94;
  battleFlag(c,board.atlas.paint,h,-width*.32,y-width-(compact?0:4),width,y);
  c.restore();
  const label=compact?null:board.atlas.nameplate(c,t.name,p.x,p.y+y/(zoom*pitch),zoom,pitch,true);
  if(board.selectionOnly||board.aiming)return;
  board.hits.push({tile:t.id,left:p.x-width*.36/zoom,right:p.x+width*.68/zoom,
    top:p.y+(y-width-(compact?0:4))/(zoom*pitch),bottom:p.y+y/(zoom*pitch)});
  if(label?.width)board.hits.push({tile:t.id,left:label.x-label.width,right:label.x+label.width,
    top:label.y-label.height,bottom:label.y+label.height});
}

const models=new WeakMap();
function prop(art,kind,h){
  if(!art?.objectives||!art.charges)return;
  const source=art.objectives;
  let cache=models.get(source);if(!cache)models.set(source,cache=new Map());
  const heraldic=kind==='rally'||kind==='guard';
  const key=kind+(heraldic?deviceId(h):'');
  if(cache.has(key))return cache.get(key);
  const [u,v,w,height]=cuts[kind],surface=document.createElement('canvas');
  surface.width=w;surface.height=height;
  const c=surface.getContext('2d',{willReadFrequently:kind==='rally'});
  c.drawImage(source,u,v,w,height,0,0,w,height);
  if(kind==='rally'){
    const pic=c.getImageData(0,0,w,height),a=pic.data,color=rgb(h.id==='ashen'?'#a95b06':livery(h));
    for(let y=100;y<388;y++)for(let x=50;x<196;x++){
      const j=(x+y*w)*4;
      if(!a[j+3]||y>388-Math.abs(x-124)*.78)continue;
      // Only tint the ivory cloth, never the metal hem, finial or pole.
      const blend=Math.max(0,Math.min(1,(75-(a[j]-a[j+2]))/34));
      const luminance=(a[j+1]+a[j+2])*.0023;
      for(let k=0;k<3;k++)a[j+k]+=blend*(color[k]*luminance+Math.max(0,luminance-.94)*170-a[j+k]);
    }
    c.putImageData(pic,0,0);
    c.shadowColor='#301806';c.shadowBlur=6;
    charge(c,art,h,124,218,96);
  }
  if(kind==='guard')charge(c,art,h,190,244,123);
  // Downsample once, for fine gilding and straight edges at ordinary zoom.
  const medium=document.createElement('canvas');medium.height=148;medium.width=Math.round(w/height*148);
  const brush=medium.getContext('2d');brush.imageSmoothingQuality='high';
  brush.drawImage(surface,0,0,medium.width,medium.height);
  const pair={surface,medium};cache.set(key,pair);return pair;
}
function kindOf(type){
  if(['defend','hold','reinforce'].includes(type))return 'guard';
  if(['move','flank'].includes(type))return 'move';
  return type in cuts?type:'attack';
}
export function fieldMarker(board,c,marker,h,t,spot,offset=0,verges=null){
  const {zoom,pitch}=board,kind=kindOf(marker.type);
  const art=prop(board.atlas?.paint,kind,h);
  if(!art)return;
  const standard=kind==='rally',survey=kind==='survey',building=t.building==='city'||t.building==='town';
  const base=standard?25:kind==='letter'?18:16;
  const size=Math.max(survey?18:16,Math.min(survey?76:112,zoom*base))/zoom;
  const im=size*zoom*board.dpr>160?art.surface:art.medium;
  const w=size*im.width/im.height;
  // A point beside the gate leaves the masonry, steps and approach legible.
  const bank=t.river&&t.road,front=board.shore?.docks?.get(t.id)?.ready;
  const reach=spot.size||43;
  const positions=building?(front?[[-.39*reach,-1],[.39*reach,-1]]:
    [[.32*reach,9],[.31*reach,5],[-.32*reach,8],[.42*reach,14],[-.4*reach,12]]):
    bank?[[-23,-7],[-25,8],[23,-6],[22,10]]:
    survey?[[-14,4],[14,5],[-9,-6],[10,-5],[-6,11]]:[[10,-6],[-9,-8],[11,10],[-12,7],[16,-12],[-17,9]];
  const [dx,dy]=positions.find(([x,y])=>!verges?.overlaps(spot.x+x+offset,spot.y+y/pitch,Math.min(4,w*.31),1.9))||positions[0];
  const x=spot.x+dx+offset,y=spot.y+dy/pitch;
  c.save();c.translate(x,y);c.scale(1,1/pitch);
  if(marker.remembered)c.globalAlpha*=.66;
  if(t.fog!=='unknown'&&t.terrain!=='water')shadow(c,w*.09,-.4,w*.56,size*.077,'#35260fa3');
  if(survey){c.shadowColor='#ffda75b0';c.shadowBlur=3*board.dpr;}
  c.drawImage(im,-w/2,-size*.967,w,size);
  c.restore();
  const half=Math.max((survey?13:10)/zoom,w*.5);
  // The telescope inspects the tile. Only orders and letters open a court.
  board.hits.push({tile:t.id,left:x-half,right:x+half,top:y-size/pitch,bottom:y+1/pitch,
    ...(survey?{survey:true}:{strategic:marker})});
}
