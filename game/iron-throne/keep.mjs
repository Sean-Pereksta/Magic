import { houseCell, drawStandard } from './heraldry.mjs';
import { buildingLevel } from './economy.mjs';

// Map cells and the construction catalog share the same artwork and orientation.
const landscapes=['lowland','highland','woodland','harbor','sandstone'];
// Readable at a distance: timber enclosure, stone ward, terraced city, palace.
export const keepScale=level=>[0,.68,.80,.91,1][level]||1;
export function keepFrame(style,level){
  const row=Math.max(0,landscapes.indexOf(style));
  if(level<=1)return {sheet:'frontier',cols:3,rows:2,index:row};
  // Keep the harbor road dry. Its old terrace has painted water across the gate.
  if(level===3&&style==='harbor')return {sheet:'southern-keeps',cols:3,rows:2,index:1};
  if(level===3)return row===0?{sheet:'emberkeep',cols:1,rows:1,index:0}
    :{sheet:'biomes',cols:2,rows:2,index:row-1};
  return {sheet:row<3?'citadels':'southern-keeps',cols:3,rows:row<3?3:2,
    index:(row%3)*3+(level===2?0:2)};
}


// Positions are measured from the gate, in fractions of the illustrated width.
// Leave the central road, the ribbon across the middle and the keep spire clear.
// The array order is also the cell order on the five-column sheet.
const wards=[
  ['wall',             -.387,.336,.152],
  ['market',           -.041,.307,.123],
  ['envoyOffice',      -.075,.500,.112],
  ['chancery',          .072,.522,.130],
  ['workshop',          .251,.325,.115],
  ['shipyard',          .323,.308,.136],
  ['intelligenceOffice',-.294,.565,.126],
  ['storehouse',       -.251,.315,.106],
  ['merchantGuild',     .163,.475,.114],
  ['harbor',           -.356,.502,.153],
  ['barracks',         -.173,.510,.117],
  ['range',             .254,.485,.116],
  ['stable',           -.151,.301,.112],
  ['siegeWorks',        .338,.488,.116],
  ['armory',            .060,.302,.100],
  ['greatGranary',     -.260,.477,.124],
  ['royalArsenal',     -.195,.606,.123],
  ['greatStable',       .158,.298,.123],
  ['siegeFoundry',      .264,.579,.126]
].map(([id,x,height,width],index)=>({id,x,height,width,index}));
const skyline=wards.slice().sort((a,b)=>b.height-a.height);
export function wardFrame(id){
  const slot=wards.find(w=>w.id===id);
  return slot?{sheet:'wards',cols:5,rows:4,index:slot.index}:null;
}
export function completedWards(tile){
  if(tile.building!=='city'||tile.knownCapital)return [];
  const result=[];
  for(const slot of skyline){
    const level=buildingLevel(tile,slot.id);
    if(!level)continue;
    result.push({...slot,level,width:slot.width*(.84+.064*(level-1))});
  }
  return result;
}

export function drawFrame(c,img,frame,x,base,width,house){
  if(!img)return false;
  const {cols,rows,index}=frame;
  const w=img.width/cols,h=img.height/rows,height=width*h/w;
  const cell=houseCell(img,frame,house);
  c.drawImage(cell||img,cell?1:index%cols*w+1,cell?1:Math.floor(index/cols)*h+1,
    w-2,h-2,x-width/2,base-height,width,height);
  drawStandard(c,frame,house,x,base,width);
  return true;
}

export function drawKeep(c,atlas,tile,style,x,base,size,house){
  const level=buildingLevel(tile,'city');
  const frame=keepFrame(style,level);
  if(!drawFrame(c,atlas[frame.sheet],frame,x,base,size,house)){
    atlas.stamp(c,0,x,base-size/2,size);
    return;
  }

  if(!atlas.wards||size<=55)return;
  c.save();c.globalAlpha*=.92;
  for(const slot of completedWards(tile)){
    // Early wards are lower and set inside the palisade.
    const early=level===1,px=x+size*slot.x,py=base-size*(early?slot.height*.87:slot.height);
    const w=size*slot.width*(early ? .88:1);
    // The front row sits behind the sloping rampart. Hide the foundations
    // where they meet the wall and keep the gatehouse completely exposed.
    const front=!early&&slot.height<.37;
    if(front){
      c.save();c.beginPath();c.moveTo(x-size*.5,base-size);
      c.lineTo(x+size*.5,base-size);
      c.lineTo(x+size*.5,base-size*.415);
      c.lineTo(x,base-size*.302);
      c.lineTo(x-size*.5,base-size*.415);
      c.closePath();c.clip();
    }
    c.fillStyle='rgba(51,32,16,.27)';
    c.beginPath();c.ellipse(px+w*.04,py-w*.065,w*.45,w*.088,0,0,Math.PI*2);c.fill();
    drawFrame(c,atlas.wards,wardFrame(slot.id),px,py,w,house);
    if(front)c.restore();
  }
  c.restore();
}

