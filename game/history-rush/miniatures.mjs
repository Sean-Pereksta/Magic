// Miniatures use a local 3-D figure rig. Eight camera headings and eight poses per
// action are painted on demand and reused by every soldier in the formation.
const TAU = Math.PI * 2;
const TEAM = ['#f6b96b', '#86dbea', '#c6e085', '#f4a5ad'];
const INK = '#372d2b';
const IRON = '#a8aba2';
const BRONZE = '#c2a159';
const WOOD = '#74503a';
const OCHRE = '#ebc877';
const sceneCaches = new WeakMap();
const themes = {
  aegean:['greek','persian','greek','greek'],
  revolution:['continental','british','french','oneida'],
  mediterranean: ['roman', 'punic', 'greek', 'numidian'],
  'north-sea': ['saxon', 'norse', 'saxon', 'briton'],
  'silk-road': ['han', 'steppe', 'oasis', 'steppe'],
  andes: ['inca', 'chimu', 'inca', 'chimu'],
  mexico: ['mexica', 'tlaxcalan', 'mexica', 'tlaxcalan']
};

function dye(hex, light) {
  if (!/^#[a-f\d]{6}$/i.test(hex)) return hex;
  const value = parseInt(hex.slice(1), 16);
  const channels = [value >> 16, value >> 8 & 255, value & 255];
  return 'rgb(' + channels.map(c => Math.round(light < 0 ? c * (1 + light) : c + (255 - c) * light)).join(',') + ')';
}

function stable(text) {
  let n = 13;
  for (const ch of String(text)) n = Math.imul(n, 31) + ch.charCodeAt(0) | 0;
  return n >>> 0;
}

function polygon(ctx, points, fill, edge, width = .65) {
  ctx.beginPath();
  ctx.moveTo(...points[0]);
  for (let i = 1; i < points.length; i++) ctx.lineTo(...points[i]);
  ctx.closePath();
  if (fill) { ctx.fillStyle = fill; ctx.fill(); }
  if (edge) { ctx.strokeStyle = edge; ctx.lineWidth = width; ctx.stroke(); }
}

function stroke(ctx, points, color, width) {
  ctx.beginPath();
  ctx.moveTo(...points[0]);
  for (let i = 1; i < points.length; i++) ctx.lineTo(...points[i]);
  ctx.strokeStyle = color;
  ctx.lineWidth = width;
  ctx.stroke();
}

function oval(ctx, x, y, rx, ry, fill, edge, width = .7, angle = 0) {
  ctx.beginPath();
  ctx.ellipse(x, y, rx, ry, angle, 0, TAU);
  ctx.fillStyle = fill;
  ctx.fill();
  if (edge) { ctx.lineWidth = width; ctx.strokeStyle = edge; ctx.stroke(); }
}

function rod(ctx, a, b, fill, width) {
  stroke(ctx, [a,b], INK, width + .85);
  stroke(ctx, [a,b], fill, width);
}

function cultureFor(map, seat, i, chapter) {
  if (map.theme === 'aegean' || map.theme === 'revolution') return themes[map.theme][i % 4];
  const capital = map.territories.find(t => t.id === seat.capital);
  const faction = chapter?.factions?.[i];
  const id = [faction?.id, faction?.name, capital?.nation].filter(Boolean).join(' ').toLowerCase();
  const named = [
    [/rome|roman/, 'roman'], [/carthage|punic/, 'punic'], [/athen|greek|syracus|macedon|spart/, 'greek'],
    [/massyli|numid/, 'numidian'], [/wessex|saxon|mercia/, 'saxon'], [/guthrum|norse|viking|dan(e|ish)/, 'norse'],
    [/gwynedd|welsh/, 'briton'], [/han\b/, 'han'], [/xiongnu|yuezhi|wusun/, 'steppe'], [/loulan/, 'oasis'],
    [/incas?\b|chachapoya/, 'inca'], [/chim[uú]|chincha/, 'chimu'],
    [/mexica|aztec|tenoch|triple-alliance|texcoco|tlacopan/, 'mexica'], [/tlax/, 'tlaxcalan']
  ].find(([pattern]) => pattern.test(id));
  return named?.[1] ?? (themes[map.theme] ?? themes.mediterranean)[i % 4];
}

function cacheFor(map, scene) {
  let cache = sceneCaches.get(scene);
  if (!cache || cache.map !== map) {
    const lands = new Map(map.territories.map(r => [r.id, r]));
    const routes = new Map();
    for (const route of map.routes) {
      routes.set(route.from + '/' + route.to, route);
      routes.set(route.to + '/' + route.from, route);
    }
    cache = {map, lands, routes, sprites:new Map(), profiles:new Map()};
    sceneCaches.set(scene, cache);
  }
  return cache;
}

function makeProfile(culture, color) {
  const america = ['inca','chimu','mexica','tlaxcalan'].includes(culture);
  const feathered = culture === 'mexica' || culture === 'tlaxcalan';
  const armored = ['roman', 'greek', 'punic', 'han', 'norse', 'saxon'].includes(culture);
  const coats = {continental:'#345471',british:'#994e45',french:'#d7d4bf',oneida:'#826b53'};
  const coat = coats[culture];
  return {
    firearm:Boolean(coat), culture, color, america, feathered, armored, mounted:culture === 'steppe' || culture === 'numidian',
    metal:['greek','punic','roman'].includes(culture) ? BRONZE : IRON,
    skin:america || culture === 'numidian' || culture === 'oneida' ? '#b77950' : ['han','steppe','oasis','punic','persian'].includes(culture) ? '#cb936d' : '#dfaa82',
    armor:culture === 'han' ? '#564b42' : culture === 'greek' || culture === 'punic' ? '#c7b593' : '#7c8380',
    trim:coat ? dye(coat,.23) : dye(color,.28), textile:coat ?? dye(color,-.29), shade:dye(coat ?? color,-.53)
  };
}

// A circular, faceted taper viewed from the same light as the board.
function taper(ctx, project, z0, z1, bottom, top, colors, forward = 0) {
  const face = (i, z, dims) => {
    const a = (i + .5) * TAU / 8;
    return project(Math.cos(a) * dims[0], forward + Math.sin(a) * dims[1], z);
  };
  const faces = [];
  for (let i = 0; i < 8; i++) {
    const a = face(i,z0,bottom), b = face(i + 1,z0,bottom);
    const c = face(i + 1,z1,top), d = face(i,z1,top);
    faces.push({y:(a[1] + b[1]) / 2, x:(a[0] + b[0]) / 2, points:[a,b,c,d]});
  }
  faces.sort((a,b) => a.y - b.y);
  for (let i = 0; i < faces.length; i++) {
    const side = faces[i];
    polygon(ctx, side.points, colors[side.x < -.55 ? 0 : side.x > .85 ? 2 : 1]);
  }
  polygon(ctx, Array.from({length:8}, (_,i) => face(i,z1,top)), colors[0]);
}

function horse(ctx, step, forward, project, color) {
  // Render the back pair of legs first. The mane and bent neck stay readable
  // even on a diagonal or when a mounted band turns toward the viewer.
  for (const side of [-1,1]) for (const end of [-1,1]) {
    const drift = Math.sin(step + (side === end ? 0 : Math.PI));
    const hip = project(side * 1.6, end * 4.5, 7.3);
    const knee = project(side * 1.75, end * 4.6 + drift * 1.3, 3.5 + Math.max(0,drift));
    const foot = project(side * 1.8, end * 4.7 + drift * 2.3, .8);
    rod(ctx, hip, knee, '#77503b', 1.65);
    rod(ctx, knee, foot, '#694739', 1.25);
    stroke(ctx,[foot,project(side * 1.8,end * 4.7 + drift * 2.3 + .65,.7)],INK,1.4);
  }
  const rump = project(0,-5.3,7.6), shoulder = project(0,4.4,8.3);
  rod(ctx, rump, shoulder, color, 5.6);
  stroke(ctx,[project(0,-5.2,8.5),project(0,-7.3,6.8),project(0,-8,3.6)], '#44362f',2.15);
  const crown = project(0,5.9,12.3), nose = project(0,8.7,11.0);
  rod(ctx,shoulder,crown,color,3.3);
  rod(ctx,crown,nose,color,2.4);
  const ear = project(.2,5.8,14);
  polygon(ctx,[crown,ear,project(0,6.8,12.5)],'#4a3830');
  stroke(ctx,[project(0,3.1,8.7),project(0,5.15,12.8)],'#4b372f',1.2);
  const eye = project(forward > 0 ? 1.15 : -.9,6.65,12.55);
  oval(ctx,...eye,.33,.34,INK);
}

function headgear(ctx, p, h, kit, facing, forward) {
  const {culture, skin, metal, trim, color} = kit;
  const head = p(0,forward,h);
  oval(ctx, head[0],head[1],2.45,2.9,skin,INK,.68);
  const [x,y] = head;
  const nearFront = Math.sin(facing) > -.25;
  if (nearFront) {
    const eye = p(Math.cos(facing) > 0 ? .67 : -.67,forward + 1.7,h + .15);
    oval(ctx,...eye,.42,.37,INK);
    if (['norse','saxon','briton'].includes(culture)) {
      polygon(ctx,[[x-2.13,y+.65],[x-.35,y+1.45],[x+1.95,y+.64],[x+1.50,y+2.38],[x+.1,y+3.03],[x-1.75,y+2.14]],'#73513e');
    }
  }
  if (kit.firearm) {
    if(culture === 'oneida') {
      polygon(ctx,[[x-2.4,y-1],[x-1.8,y-2.8],[x+1.2,y-3.1],[x+2.3,y-1.6],[x+1.8,y-.8]],'#493629',INK,.45);
      stroke(ctx,[[x-2.2,y-.9],[x,y-1.35],[x+2.2,y-.95]],color,.78);
    } else {
      polygon(ctx,[[x-3.8,y-2.2],[x-1.2,y-2.5],[x,y-4.7],[x+1.8,y-2.7],[x+3.65,y-2.4],[x+2.05,y-.7],[x-1.6,y-.7]],'#3d3933',INK,.6);
      stroke(ctx,[[x-3.4,y-2.15],[x-1.5,y-.9],[x+1.9,y-.95],[x+3.5,y-2.25]],culture==='french'?'#e9d8ae':'#c6ad79',.5);
      oval(ctx,x-1.65,y-1.45,.67,.73,color,INK,.25);
    }
    return;
  }
  if (culture === 'persian') {
    polygon(ctx,[[x-2.65,y+.4],[x-2.3,y-2.65],[x-.6,y-4.5],[x+1.4,y-4],[x+1.4,y-2.95],[x+2.35,y-1.55],[x+2.25,y+2.2],[x+.95,y+.45]],'#c69e73',INK,.58);
    stroke(ctx,[[x-2.2,y-.75],[x,y-1.2],[x+1.9,y-.9]],color,.72);
    return;
  }
  if (kit.america || ['oasis','steppe','briton','numidian'].includes(culture)) {
    polygon(ctx,[[x-2.5,y-.3],[x-2.2,y-2.1],[x-.8,y-3.1],[x+1.6,y-2.7],[x+2.4,y-1.2],[x+2.5,y-.15]], '#47362c',INK,.45);
    if(culture === 'briton' || culture === 'numidian'){
      stroke(ctx,[[x-2.05,y-.55],[x-.25,y-1.2],[x+2.1,y-.65]],culture==='briton'?trim:'#d8c8a3',.75);
      return;
    }
    if (culture === 'steppe' || culture === 'oasis') {
      polygon(ctx,[[x-2.9,y-.35],[x-1.85,y-3.0],[x+.2,y-4.1],[x+2.1,y-2.25],[x+2.8,y-.3]], culture === 'steppe'?'#806549':color,INK);
      stroke(ctx,[[x-2.5,y-.65],[x+.2,y-1.1],[x+2.55,y-.55]],'#d7bc89',1.05);
    } else {
      stroke(ctx,[[x-2.15,y-1.1],[x,y-1.45],[x+2.15,y-1.0]],trim,1.1);
      const featherColors = kit.feathered ? ['#d3aa4f',color,'#2f7269'] : ['#bd9250',trim];
      for (let i=0;i<featherColors.length;i++) {
        const offset=i-(featherColors.length-1)/2;
        polygon(ctx,[[x+offset*.5,y-1.75],[x+offset*2.5-.55,y-4.75+Math.abs(offset)*.5],
          [x+offset*2.9,y-6.55+Math.abs(offset)*.8],[x+offset*2.4+.6,y-4.5],[x+offset*.5+.3,y-1.85]],featherColors[i],INK,.35);
      }
    }
    return;
  }
  const peak = ['saxon','norse','han'].includes(culture) ? 4 : 3;
  polygon(ctx,[[x-2.8,y-.15],[x-2.3,y-2.15],[x-.3,y-peak],[x+1.5,y-2.85],[x+2.4,y-1.8],[x+2.75,y+.1]],metal,INK);
  stroke(ctx,[[x-2.65,y-.15],[x-.6,y-.52],[x+2.65,y-.1]],'#635c50',.85);
  stroke(ctx,[[x-1.82,y-1.7],[x-.55,y-peak+.75]],'#f8e9b6',.7);
  if (culture === 'greek') {
    stroke(ctx,[p(0,forward-2,h+2.6),p(0,forward-.6,h+4.4),p(0,forward+1.5,h+4)],kit.textile,1.7);
  } else if (culture === 'roman') {
    oval(ctx,x,y-3,.65,.65,'#eddca4',INK,.35);
  }
  if (nearFront && ['saxon','norse','greek'].includes(culture)) {
    stroke(ctx,[p(0,forward+1.8,h+.55),p(0,forward+2,h-1)],metal,.72);
  }
}

function shield(ctx, hand, kit, facing) {
  const [x,y]=hand;
  const rx = (kit.culture === 'roman' ? 3.0 : 3.65) * (.69 + .31 * Math.abs(Math.sin(facing)));
  const ry = kit.culture === 'roman' ? 4.5 : 3.75;
  const box = ['roman','inca','chimu','han','persian'].includes(kit.culture);
  const base = kit.textile;
  if (box) {
    polygon(ctx,[[x-rx,y-ry+.65],[x-.4,y-ry],[x+rx,y-ry+.45],[x+rx-.2,y+ry-.8],[x,y+ry],[x-rx+.25,y+ry-.45]],base,INK,.9);
    stroke(ctx,[[x-rx+.3,y-ry+.8],[x-.3,y-ry+.3],[x+rx-.5,y-ry+.65]],OCHRE,.65);
    if (kit.culture==='persian') {
      for(let s=-2;s<=2;s++) stroke(ctx,[[x-rx+.55,y+s*1.2],[x+rx-.55,y+s*1.2]],'#ceb489',.46);
    } else if (kit.america) {
      for (const s of [-1,1]) polygon(ctx,[[x-rx+.5,y+s*1.65],[x,y+s*3.35],[x+rx-.5,y+s*1.65],[x,y+s*2.4]],kit.trim);
    } else {
      for (const s of [-1,1]) stroke(ctx,[[x,y-.1],[x+s*rx*.7,y-2.75],[x+s*rx*.35,y-.9]],OCHRE,.6);
    }
  } else {
    oval(ctx,x,y,rx,ry,base,INK,1.0);
    oval(ctx,x,y,rx-.32,ry-.32,base,'#d6b77c',.7);
    if (kit.feathered) {
      stroke(ctx,[[x-rx*.68,y-.35],[x-rx*.2,y-1.65],[x+.2,y+.35],[x+rx*.65,y-.65]],'#eac377',1.0);
      for (let i=-1;i<=1;i++) stroke(ctx,[[x+i*rx*.55,y+ry-.45],[x+i*rx*.65,y+ry+1.3]],kit.trim,.75);
    } else {
      polygon(ctx,[[x,y],[x-rx+.55,y],[x-rx*.67,y-ry*.6],[x-.1,y-ry+.48]],kit.trim);
      polygon(ctx,[[x,y],[x+rx-.48,y],[x+rx*.63,y+ry*.6],[x+.05,y+ry-.5]],kit.trim);
    }
  }
  if (!kit.feathered) oval(ctx,x,y,.85,1.0,'#ddc78e','#655342',.5);
}

function weapon(ctx, hand, tip, kind, kit) {
  const [x,y]=hand;
  const dx=tip[0]-x, dy=tip[1]-y, len=Math.hypot(dx,dy)||1;
  const ex=dx/len, ey=dy/len, sx=-ey, sy=ex;
  const w=(n,side=0)=>[x+ex*n+sx*side,y+ey*n+sy*side];
  if (kind === 'musket') {
    polygon(ctx,[w(-3.5,-.8),w(-1,-.75),w(1,-.3),w(len*.55,-.35),w(len*.55,.48),w(1,.62),w(-2.8,1.15)],'#926b4d',INK,.45);
    rod(ctx,w(1,-.5),w(len,-.5),'#a6aea1',.68);
    return;
  }
  rod(ctx,w(-1.2), w(len-.6), WOOD, kind==='spear'?.9:1.15);
  if (kind === 'spear') {
    polygon(ctx,[w(len+1.2),w(len-2.8,1),w(len-3.35),w(len-2.8,-.9)],'#d6d9cb',INK,.48);
  } else if (kind === 'sword') {
    stroke(ctx,[w(1.0,-1.2),w(1.0,1.2)],BRONZE,.85);
    polygon(ctx,[w(1.28,-.58),w(len-1.2,-.65),w(len+.4),w(len-1.2,.68),w(1.28,.7)],'#dadace',INK,.45);
  } else if (kind === 'axe') {
    polygon(ctx,[w(len-.3,-.2),w(len+.35,2.3),w(len-1.1,3.05),w(len-2.65,2.9),w(len-1.7,.35)],IRON,INK,.6);
  } else if (kind === 'mace') {
    const point=w(len);
    polygon(ctx,Array.from({length:12},(_,i)=>[point[0]+Math.cos(i*TAU/12)*(i%2?.95:2.0),point[1]+Math.sin(i*TAU/12)*(i%2?.95:2.0)]),'#b99e70',INK,.55);
  } else if (kind === 'club') {
    polygon(ctx,[w(1.2,-.7),w(len-1.0,-1.08),w(len+.3,-.45),w(len+.25,.85),w(len-1.0,1.15),w(1.2,.75)],'#b58b50',INK,.55);
    for (let i=2;i<len-.4;i+=1.65) for (const sign of [-1,1]) {
      stroke(ctx,[w(i,sign*.97),w(i+.7,sign*1.03)],'#262c28',.78);
    }
  }
}

function paintSoldier(ctx, kit, heading, action, pose, variant) {
  const face=heading*TAU/8, cs=Math.cos(face), sn=Math.sin(face);
  const phase=pose*TAU/8, walk=action==='walk', fight=action==='fight';
  const beat=walk?Math.sin(phase):0;
  const lunge=fight?Math.max(0,Math.cos(phase))**2:0;
  const bob=walk?Math.abs(Math.cos(phase))*.6:fight?lunge*.4:0;
  const lift=kit.mounted?5.4:0;
  const stride=kit.mounted?.46:1;
  const bodyF=fight?lunge*2.0:0;
  const p=(side,forward,z)=>[forward*cs-side*sn, (forward*sn+side*cs)*.50-z];
  const up=(side,forward,z)=>p(side,forward+bodyF,z+bob+lift);
  oval(ctx,1.7,1.05,kit.mounted?6.9:4.55,kit.mounted?2.3:1.6,'rgba(23,24,17,.31)');
  const far=cs>=0?-1:1, near=-far;
  if (kit.mounted) horse(ctx,walk?phase:0,cs,p,variant?'#9f7153':'#9c684b');
  function leg(side) {
    const displacement=walk?beat*side*2.70*stride:fight?side*1.45+bodyF*.3:side*.45;
    const footLift=walk?Math.max(0,Math.cos(phase)*side)*1.65:0;
    const hip=up(side*1.05,0,6.2);
    const knee=kit.mounted?up(side*2.35,1.1,4.45):p(side*1.3,displacement*.40+.5,3.2+footLift);
    const foot=kit.mounted?p(side*2.55,.65,4.7):p(side*1.5,displacement,.75+footLift);
    rod(ctx,hip,knee,kit.america?kit.skin:'#77654d',1.8);
    rod(ctx,knee,foot,kit.america?kit.skin:'#584c42',1.35);
    stroke(ctx,[foot,[foot[0]+cs*1.4,foot[1]+sn*.55]],'#46372c',1.55);
  }
  leg(far); leg(near);
  const kind=kit.firearm?'musket':kit.feathered?'club':kit.america?(variant?'spear':'mace'):
    ['roman','saxon'].includes(kit.culture)&&!variant?'sword':kit.culture==='norse'&&!variant?'axe':'spear';
  function arm(side) {
    const shieldArm=side===-1 && !kit.mounted && !kit.firearm;
    const swing=walk?-beat*side*.95:0;
    const thrust=fight&&!shieldArm?lunge*2.8:0;
    const shoulder=up(side*2.1,0,10.4);
    const elbow=up(side*2.5,.15+swing*.4,8.35);
    const hand=up(side*(shieldArm?2.4:2.65),1.1+swing+thrust,8.55+(fight?(1-lunge)*1.45:0));
    rod(ctx,shoulder,elbow,kit.textile,1.85);
    rod(ctx,elbow,hand,kit.skin,1.37);
    if (shieldArm) {
      shield(ctx,[hand[0],hand[1]+.2],kit,face);
    } else if (side===1) {
      const pole=kind==='spear' || kit.firearm;
      const run=fight?2.2+lunge*(pole?8.5:4.6):pole?2.1:2.8;
      const rise=fight?(pole?7.8:5)*(1-lunge)+1.4:pole?10.8:5.3;
      const extension=kit.firearm && fight ? 9-lunge : run;
      const height=kit.firearm && fight ? 2.8+lunge : rise;
      weapon(ctx,hand,[hand[0]+cs*extension,hand[1]+sn*extension*.5-height],kind,kit);
    }
    oval(ctx,...hand,.72,.66,kit.skin);
  }
  arm(far);
  taper(ctx,up,5.05,8.5,[2.60,1.72],[1.63,1.32],[kit.trim,kit.textile,kit.shade]);
  taper(ctx,up,7.4,10.90,[1.72,1.33],[2.20,1.45],kit.armored?[dye(kit.armor,.12),kit.armor,dye(kit.armor,-.26)]:[kit.trim,kit.textile,kit.shade]);
  if (kit.firearm && sn>-.55) {
    stroke(ctx,[up(-1.85,1.38,10.5),up(1.6,1.42,7.3)],'#e8dac0',.83);
    if(kit.culture!=='oneida') stroke(ctx,[up(1.8,1.37,10.5),up(-1.55,1.42,7.4)],'#cbbda7',.7);
  } else if (kit.america && sn>-.5) {
    for(let i=0;i<3;i++) for(let j=0;j<2;j++) if((i+j)%2===0) {
      const u=-1.75+i*1.13, h=8.30+j*.86;
      polygon(ctx,[up(u,1.36,h),up(u+1.05,1.36,h),up(u+1.05,1.36,h+.82),up(u,1.36,h+.82)],OCHRE);
    }
  } else if (kit.culture==='han') {
    for(const h of [8.0,9.1,10.2]) stroke(ctx,[up(-1.78,1.25,h),up(1.78,1.25,h)],'#c3a780',.45);
  }
  taper(ctx,up,7.1,7.65,[1.94,1.40],[1.87,1.39],[OCHRE,'#755739','#5a4333']);
  headgear(ctx,up,13.0,kit,face,0);
  arm(near);
}

const spriteWidth=48, spriteHeight=43, originX=24, originY=35, density=2;
function sprite(ctx, cache, kit, heading, action, pose, variant) {
  const key=[kit.culture,kit.color,heading,action,pose,variant].join('/');
  const found=cache.sprites.get(key);
  if (found) return found;
  const sheet=typeof OffscreenCanvas==='function'
    ?new OffscreenCanvas(spriteWidth*density,spriteHeight*density)
    :ctx.canvas.ownerDocument.createElement('canvas');
  sheet.width=spriteWidth*density; sheet.height=spriteHeight*density;
  const brush=sheet.getContext('2d');
  brush.setTransform(density,0,0,density,originX*density,originY*density);
  brush.lineJoin='round'; brush.lineCap='round';
  paintSoldier(brush,kit,heading,action,pose,variant);
  if(cache.sprites.size>=384) cache.sprites.delete(cache.sprites.keys().next().value);
  cache.sprites.set(key,sheet);
  return sheet;
}

function standard(ctx,x,y,kit,t,heading,count) {
  const flutter=Math.sin(t)*.9;
  const fly=Math.cos(heading*TAU/8)>.55?-1:1;
  const lean=fly*1.0;
  const px=x+lean, py=y-24;
  rod(ctx,[x,y],[px,py],WOOD,1.05);
  oval(ctx,px,py-.8,.95,.95,OCHRE,'#493c32',.4);
  if (kit.culture==='roman' && !count) {
    stroke(ctx,[[px-3.1,py+1.1],[px+3.1,py+1.1]],OCHRE,.85);
    polygon(ctx,[[px-2.65,py+1.35],[px+2.65,py+1.35],[px+2.6+flutter*.3,py+6.3],[px+flutter*.3,py+7.55],[px-2.65,py+6.35]],kit.textile,INK,.7);
    stroke(ctx,[[px-1.4,py+3],[px,py+4.8],[px+1.4,py+3]],kit.trim,.85);
  } else {
    const width=count?10.5:7.7;
    polygon(ctx,[[px,py+1.25],[px+fly*width*.53,py+1.05+flutter],[px+fly*width,py+2.05+flutter],[px+fly*(width-1.1),py+4.3+flutter],[px+fly*width,py+7+flutter],[px+fly*(width*.53),py+6+flutter],[px,py+6.7]],kit.textile,INK,.75);
    stroke(ctx,[[px+fly,py+1.8],[px+fly*width*.55,py+1.55+flutter],[px+fly*(width-.65),py+2.35+flutter]],kit.trim,.8);
    if(count){
      ctx.font='bold 6px system-ui';
      ctx.textAlign='center';
      ctx.fillStyle='#fff1c7';
      ctx.fillText(String(count),px+fly*width*.46,py+6.45+flutter*.45);
    }else{
      polygon(ctx,[[px+3.25*fly,py+2.3],[px+4.75*fly,py+3.8],[px+3.35*fly,py+5.1],[px+1.85*fly,py+3.7]],OCHRE);
    }
  }
}

function addFormation(list, center, kit, n, heading, action, seed, clock, options={}) {
  if(n<1)return;
  const scale=options.scale ?? 1.12, shown=Math.min(10,n);
  // Keep a marching column long enough to read in profile. On reaching an
  // enemy the front rank holds the contact line while reserves stay behind it.
  const columns=action==='walk' ? Math.min(shown,2) : Math.min(3,Math.ceil(Math.sqrt(shown)));
  const rows=Math.ceil(shown/columns);
  const a=heading*TAU/8, cx=Math.cos(a), cy=Math.sin(a);
  const gap=kit.mounted?12:action==='fight'?10.1:9.1;
  const rankGap=kit.mounted?12:action==='fight'?9.25:8.2;
  for(let i=0;i<shown;i++){
    const row=Math.floor(i/columns);
    const countInRow=Math.min(columns,shown-row*columns);
    const across=(i%columns-(countInRow-1)/2)*gap;
    const along=(action==='fight'?-row:(rows-1)/2-row)*rankGap;
    const stagger=across*.26+((row%2)-.5)*1.05;
    const jitter=action==='fight'?Math.sin(seed+i*51.7)*.6:0;
    const x=center.x+((along+stagger)*cx-across*cy)*scale+jitter;
    const y=center.y+((along+stagger)*cy+across*cx)*.65*scale;
    const phase=action==='idle'?0:Math.floor(clock/(action==='fight'?91:107)+(i%3)*.55+(seed%7))%8;
    list.push({kind:'soldier',x,y,kit,heading,action,pose:(phase+8)%8,variant:(i+seed)%3===0?1:0,scale});
  }
  if(options.banner){
    const back=action==='fight'?Math.max(2.5,(rows-1)*rankGap+3.5):(rows+1)*2.1;
    list.push({kind:'flag',x:center.x-back*cx-(columns*.5+1)*cy,
      y:center.y-back*cy*.5+(columns*.5+1)*cx*.5-.1,kit,heading,t:clock/290+seed,scale, count:options.count});
  }
}

function boat(ctx, shape) {
  const {x,y,heading,kit,clock,n}=shape;
  const a=heading*TAU/8, cs=Math.cos(a), sn=Math.sin(a);
  const p=(s,f,z)=>[x+cs*f-sn*s,y+(sn*f+cs*s)*.53-z];
  const longship=kit.culture==='norse'||kit.culture==='saxon';
  const length=Math.min(15,9+n*.75);
  const wake=clock/345;
  for(const side of [-1,1]) {
    stroke(ctx,[p(side*2.6,-length+1,.15),p(side*(3.8+Math.sin(wake)*.5),-length-2,0),p(side*5.1,-length-4.6,0)],'rgba(224,242,216,.67)',.95);
  }
  polygon(ctx,[p(0,-length,3.8),p(-3.4,-length*.48,2),p(-3.7,length*.38,2),p(0,length,4.4),p(3.7,length*.38,2),p(3.4,-length*.48,2)],'#bf8e59',INK,1);
  for(let i=0;i<Math.min(5,n);i++) {
    const f=(i-(Math.min(5,n)-1)/2)*3.5;
    stroke(ctx,[p(-4.55,f-.8,0),p(-1.25,f,1.6),p(4.9,f+1.45,.3)],'#e8c99a',.72);
    const [sx,sy]=p(i%2?.9:-.8,f,3.2);
    oval(ctx,sx,sy,1.1,1.3,kit.textile,INK,.5);
    oval(ctx,sx,sy-1.35,.75,.72,kit.skin,INK,.42);
  }
  const near=cs>0?1:-1;
  polygon(ctx,[p(0,-length,3.8),p(near*3.4,-length*.48,2),p(near*3.7,length*.38,2),p(0,length,4.4),p(0,length*.81,.6),p(near*2.75,length*.28,-.6),p(near*2.8,-length*.42,-.6),p(0,-length*.81,.55)],'#76503c',INK,.65);
  if(longship){
    for(let i=-1;i<=1;i++) {const [sx,sy]=p(near*3.5,i*3.5,1.8);oval(ctx,sx,sy,1.18,1.18,i%2?kit.color:OCHRE,INK,.5);}
    stroke(ctx,[p(0,length,4),p(0,length+1.5,6.7),p(0,length+.7,7.7)],'#ab8153',1.3);
  }
  const mast=p(0,0,12.8);
  rod(ctx,p(0,0,2.55),mast,WOOD,.9);
  polygon(ctx,[p(-2.1,-.2,11.7),p(2.15,.25,12.05),p(2.5,1.16,6.45),p(-2.35,.85,6.1)],kit.color,INK,.58);
}

/** Paint troops with an authoritative view and the same camera as the terrain. */
export function drawMiniatures(ctx,map,view,scene,{now=view.now,reducedMotion=false,toneForSeat}={}) {
  const cache=cacheFor(map,scene), units=[];
  const chapter=map.chapters?.find(entry=>entry.id===view.chapterId)??map.chapters?.[0];
  const bySeat=new Map();
  for(const [i,seat] of view.seats.entries()){
    const color=toneForSeat?.(seat.id)??TEAM[i%4];
    const key=seat.id+'/'+color+'/'+(chapter?.id??'')+'/'+seat.capital;
    let kit=cache.profiles.get(key);
    if(!kit){ kit=makeProfile(cultureFor(map,seat,i,chapter),color); cache.profiles.set(key,kit); }
    bySeat.set(seat.id,kit);
  }
  const clock=reducedMotion?0:now;
  for(const region of map.territories){
    const state=view.territories[region.id];
    if(!state)continue;
    const anchor=scene.center(region.id);
    const center={x:anchor.x,y:anchor.y-6};
    const seed=stable(region.id);
    const conflict=view.contests?.[region.id];
    const sides=Object.entries(conflict?.forces??{}).filter(([id,n])=>bySeat.has(id)&&n>0);
    if(sides.length>1){
      const axis=seed%2 ? Math.PI/4 : 0;
      for(let i=0;i<sides.length;i++){
        const [id,n]=sides[i];
        const angle=axis+i*TAU/sides.length;
        const heading=Math.round((angle+Math.PI)*8/TAU)%8;
        const separation=sides.length===2?5.75:9.8;
        addFormation(units,{x:center.x+Math.cos(angle)*separation,y:center.y+Math.sin(angle)*separation*.62},bySeat.get(id),n,
          heading,'fight',seed+i*3,clock,{scale:1.15,banner:n>=4});
      }
      // A brief glint and dust at the point of contact rather than a flash
      // across the tile, so ownership colors remain visible under a fight.
      if(!reducedMotion) units.push({kind:'contact',x:center.x,y:center.y+.5,t:clock/850+seed%11});
    }else{
      const [id,n]=sides[0]??[state.owner,state.troops];
      const kit=bySeat.get(id);
      if(!kit||!n)continue;
      const heading=region.x>map.viewBox[2]*.53?3:1;
      const capital=view.seats.some(s=>s.capital===region.id);
      addFormation(units,center,kit,n,heading,'idle',seed,clock,{banner:capital||!!conflict});
    }
  }
  for(const march of view.marches??[]){
    const from=cache.lands.get(march.from),to=cache.lands.get(march.to),kit=bySeat.get(march.seatId);
    if(!from||!to||!kit)continue;
    const progress=Math.max(0,Math.min(1,(now-march.startedAt)/Math.max(1,march.arrivesAt-march.startedAt)));
    const wx=from.x+(to.x-from.x)*progress,wy=from.y+(to.y-from.y)*progress;
    const along=t=>scene.routePoint?.(from.id,to.id,t);
    const a=along(Math.max(0,progress-.025))??scene.center(from.id);
    const b=along(Math.min(1,progress+.025))??scene.center(to.id);
    const heading=(Math.round(Math.atan2((b.y-a.y)*1.5,b.x-a.x)*8/TAU)+8)%8;
    const route=cache.routes.get(from.id+'/'+to.id);
    const sailing=['sea','canoe','ferry'].includes(route?.kind)&&progress>.18&&progress<.82;
    const projected=along(progress)??(sailing?scene.project(wx,wy,0):scene.project(wx,wy));
    if(sailing)units.push({kind:'boat',...projected,heading,kit,n:march.troops,clock});
    else addFormation(units,{x:projected.x,y:projected.y-4},kit,march.troops,heading,'walk',stable(march.id),clock,{scale:1.19,banner:march.troops>=2,count:march.troops});
  }
  units.sort((a,b)=>a.y-b.y);
  ctx.save();
  ctx.lineCap='round';ctx.lineJoin='round';
  for(const unit of units){
    if(unit.kind==='soldier'){
      const {kit,heading,action,pose,variant,scale}=unit;
      const pic=sprite(ctx,cache,kit,heading,action,pose,variant);
      ctx.drawImage(pic,unit.x-originX*scale,unit.y-originY*scale,spriteWidth*scale,spriteHeight*scale);
    }else if(unit.kind==='flag'){
      standard(ctx,unit.x,unit.y,unit.kit,unit.t,unit.heading,unit.count);
    }else if(unit.kind==='boat'){
      boat(ctx,unit);
    }else{
      const beat=unit.t%1, px=unit.x+Math.sin(Math.floor(unit.t)*2.3)*1.85;
      const y=unit.y-10.5;
      if(beat<.23){
        ctx.globalAlpha=(1-beat/.23)*.86;
        for(let i=0;i<4;i++) {const a=i*TAU/4+.42;stroke(ctx,[[px+Math.cos(a),y+Math.sin(a)],[px+Math.cos(a)*3.25,y+Math.sin(a)*3.25]],'#fff3b0',.85);}
        ctx.globalAlpha=1;
      }
    }
  }
  ctx.restore();
}
