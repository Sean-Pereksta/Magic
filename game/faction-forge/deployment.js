import {painting} from './painting.js';

// Use the exact formation already computed by rebuildFieldFromRoster. Random
// spawn IDs and clocks are excluded so the HUD can refresh without DOM churn.
export function paintDeployment(field,troops,viewer,cell,gap){
  const layer=document.getElementById('deployment');
  const signature=JSON.stringify([viewer,field.width,field.units.map(u=>[u.p,u.x,u.y,u.type,u.lvl])]);
  if(layer.dataset.formation===signature)return;
  layer.dataset.formation=signature;
  layer.replaceChildren();
  for(const side of [0,1]){
    const list=document.getElementById('army'+side),counts=new Map();
    const header=document.createElement('strong');
    header.textContent=side===viewer?'Your army':'Opponent';
    list.replaceChildren(header);
    for(const u of field.units){
      if(u.p!==side)continue;
      const name=troops[u.type]?.name||u.type;
      const label=name+' '+(['','I','II','III'][u.lvl]||'I');
      counts.set(label,(counts.get(label)||0)+1);
      const tile=document.createElement('div');
      tile.className='ff-deployed side-'+side;
      tile.title=label;
      const size=(cell+gap)*(u.size||1)-gap;
      Object.assign(tile.style,{left:u.x*(cell+gap)+'px',top:u.y*(cell+gap)+'px',width:size+'px',height:size+'px'});
      tile.innerHTML=painting(u.type);
      if(!tile.firstChild)tile.textContent=troops[u.type]?.emoji||'◆';
      layer.append(tile);
    }
    if(!counts.size)counts.set('No recruits yet',0);
    for(const [label,n] of counts){
      const row=document.createElement('span');
      row.textContent=(n>1?n+'× ':'')+label;
      list.append(row);
    }
  }
}
