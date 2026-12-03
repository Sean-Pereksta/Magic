const flip=s=>s==='player'?'ai':s==='ai'?'player':s;
// Present the south army as the north AI. Preserve piece IDs and turn both
// points and telegraph origins, then map the selected action back to the board.
export function northView(s) {
  const view={...s};
  const rotate=p=>{
    const q={...p,x:s.width-1-p.x,y:s.height-1-p.y};
    if('side' in p)q.side=flip(p.side);
    if('owner' in p)q.owner=flip(p.owner);
    if('fromX' in p){q.fromX=s.width-1-p.fromX;q.fromY=s.height-1-p.fromY}
    return q;
  };
  for(const [k,v] of Object.entries(s)){
    if(Array.isArray(v)&&v[0]&&Number.isFinite(v[0].x))view[k]=v.map(rotate);
    else if(v&&typeof v==='object'&&'player' in v&&'ai' in v)view[k]={player:v.ai,ai:v.player};
  }
  if(s.deployments)view.deployments={player:s.deployments.ai.map(rotate),ai:s.deployments.player.map(rotate)};
  if('activeSide' in s)view.activeSide=flip(s.activeSide);
  view.tiles.reverse();
  return view;
}

