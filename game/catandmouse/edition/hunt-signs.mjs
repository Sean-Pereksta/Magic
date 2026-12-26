// Shared battlefield markings for WebGL and the canvas fallback. Dynamic
// contacts come only from the host's filtered snapshot.
export function drawSigns(board, unit, reduced) {
  const {ctx:c, map, state} = board;
  const seen = p => state.visible?.[p.y * map.size + p.x];
  const project = p => board.project(p.x,p.y);
  const t = reduced ? 0 : state.time / 1000;
  c.save();
  c.lineCap = 'round';
  c.font = 'bold 11px system-ui';
  c.textAlign = 'center';
  function oval(x,y,w,h,color) {
    c.fillStyle = color;
    c.beginPath();
    c.ellipse(x,y,w,h,0,0,2*Math.PI);
    c.fill();
  }
  function tag(x,y,label,color) {
    c.lineWidth = 4;
    c.strokeStyle = '#0a141b';
    c.strokeText(label,x,y);
    c.fillStyle = color;
    c.fillText(label,x,y);
  }
  // A short facing arc helps time a crossing while sneaking. It is
  // deliberately local and doesn't reveal patrols behind the fog.
  const player = state.players.find(p=>p.id===board.localId);
  if (player?.sneak) for (const e of state.enemies) {
    if (e.type==='vulture' || Math.hypot(e.x-player.x,e.y-player.y)>10) continue;
    const half = Math.acos(e.type==='cat' ? .14 : .48);
    c.beginPath();
    let pen = false;
    for (let j=0;j<=16;j++) {
      const a=e.facing+half*(j/8-1), x=e.x+Math.cos(a)*1.32, y=e.y+Math.sin(a)*1.32;
      const tile={x:Math.round(x),y:Math.round(y)};
      if (!seen(tile) || '#~'.includes(map.tiles[tile.y]?.[tile.x])) {pen=false;continue;}
      const screen=board.project(x,y);
      if (pen) c.lineTo(...screen); else c.moveTo(...screen);
      pen=true;
    }
    c.lineWidth=2; c.strokeStyle=e.suspicion?'#ff8f63':'#ffd396bc'; c.stroke();
  }
  for (const p of map.creaks || []) if (seen(p)) {
    const [x,y] = project(p);
    c.strokeStyle = '#492918'; c.lineWidth = 3;
    c.beginPath(); c.moveTo(x-unit*.31,y+2); c.lineTo(x,y-3); c.lineTo(x+unit*.26,y+3); c.stroke();
    c.lineWidth=1; c.strokeStyle='#ffcf83'; c.stroke();
  }
  for (const p of map.hides || []) if (seen(p)) {
    const [x,y] = project(p);
    oval(x,y,unit*.59,unit*.32,'#0d282ad9');
    tag(x,y+4,'HIDE','#a4f1d2');
  }
  for (const p of map.holes || []) if (seen(p)) {
    const [x,y] = project(p);
    oval(x,y,unit*.46,unit*.26,'#c9975b');
    oval(x,y,unit*.39,unit*.2,'#1a1210');
    const [tx,ty] = board.project(p.tx,p.ty);
    const angle = Math.atan2(ty-y,tx-x);
    c.save(); c.translate(x,y); c.rotate(angle);
    c.lineWidth=2.4; c.strokeStyle='#ffdf96'; c.beginPath();
    c.moveTo(-3,-4); c.lineTo(3,0); c.lineTo(-3,4); c.stroke(); c.restore();
  }
  for (const p of state.nests || []) {
    const [x,y] = project(p);
    const blocked = p.phase === 'blocked';
    const hot = ['active','releasing'].includes(p.phase);
    const stirring = hot || p.phase === 'stirring';
    const color = blocked ? '#8de9cb' : hot ? '#ff8763' : '#ffd893';
    const r = unit*(.94 + (stirring ? .05*Math.sin(t*13) : 0));
    oval(x,y,r,r*.54,'#382315');
    oval(x,y,r*.91,r*.48,'#906033');
    oval(x,y,r*.77,r*.39,'#160f10');
    if (blocked) {
      c.strokeStyle='#dbb477'; c.lineWidth=5;
      for (const sign of [-1,1]) {
        c.beginPath(); c.moveTo(x-r*.6,y+sign*r*.28); c.lineTo(x+r*.6,y-sign*r*.28); c.stroke();
      }
    } else if (stirring) {
      for (const sign of [-1,1]) oval(x+sign*r*.19,y,r*.075,r*.053,color);
      for (let j=0;j<7;j++) oval(x+Math.sin(j*29+t)*r,y-r*((j/7+t)%1)*.58,2,2,'#ffe5b597');
    }
    const label = blocked ? 'Sealed '+Math.ceil((p.blockedUntil-state.time)/1000)+'s'
      : ({dormant:'Nest',stirring:'Scratching…',active:'Incoming!',releasing:'Rats!',exhausted:'Quiet'})[p.phase];
    tag(x,y+r*.62+9,label,color);
  }
  c.restore();
}

export function hunterLabel(e,time) {
  if (e.signalUntil > time) return '! Calling';
  if (e.intent === 'reporting') return '⚑ To nest';
  if (e.intent === 'digging') return 'Digging';
  if (e.suspicion) return '? ' + Math.round(100*e.suspicion) + '%';
  if (e.intent === 'searching' || e.intent === 'investigating') return '?';
  if (e.intent === 'ambushing' || e.intent === 'listening') return e.intent;
  return '';
}
