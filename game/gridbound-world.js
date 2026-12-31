// Havenfall and the outer realms. Loaded inside the game after the living-world hooks.
// The map carries only the deterministic stage. All animation and lighting are client-side.
(() => {
  const town = generateTown, dungeon = generateDungeon;
  const district = {
    arcane:[8,4], 'arcanist-home':[16,5], spellbroker:[23,3],
    forge:[36,4], weapons:[43,5], armor:[50,4],
    alchemy:[8,14], chapel:[16,13], guildhall:[23,10],
    quartermaster:[33,10], provisions:[41,14], commonstock:[49,13],
    wayfinder:[16,28], lockbox:[25,27], relic:[35,28]
  };
  const bridge = x => [4,16,30,43,55].some(b => Math.abs(x-b)<=1);
  const tint = {crypt:'#67f5c2',goblin:'#ffb95c',crystal:'#73eaff',ember:'#ff7b4a',
    cult:'#ff597a',infernal:'#ff9651',brood:'#b7fa87',plague:'#9edb61',fey:'#8df8a8',
    void:'#ab8bff',eclipse:'#dd92ff',worldscar:'#ff8263',frostspire:'#b3f8ff',
    stormbreak:'#abafff',leviathan:'#47d9d8',arcane:'#be9bff'};
  const variant = (x,y) => ((x*73856093 ^ y*19349663)>>>0);
  const codex = {
    guildhall:'Guildhall', chapel:'Chapel', quartermaster:'Market', forge:'Forge',
    'arcanist-home':'Rune House', spellbroker:'Spellbooks', weapons:'Weapons',
    lockbox:'Stash', arcane:'Enchanting', armor:'Armory', alchemy:'Alchemy',
    provisions:'Potions', commonstock:'Materials', relic:'Relics', wayfinder:'Maps'
  };
  generateTown = function(...args) {
    const m=town(...args);
    const ground=m.ground=[],props=m.scenery=[];
    m.spawn={x:30,y:20};
    for(let y=0;y<m.h;y++){
      ground[y]=[];
      for(let x=0;x<m.w;x++){
        const edge=x<2||y<2||x>=m.w-2||y>=m.h-2;
        const radius=Math.hypot(x-30,y-17);
        const path=Math.abs(x-30)<=1||Math.abs(y-19)<=1||Math.abs(y-9)<=1||y===33||
          bridge(x)||x<=5||x>=54;
        const surface = y===24||y===25 ? bridge(x)?'bridge':'water'
          : radius<6 ? (radius>5||radius<2.5?'gold':'plaza') : path?'path':'grass';
        m.tiles[y][x]=Number(edge||surface==='water');
        ground[y][x]=surface;
      }
    }
    for(const hut of m.huts){
      const [x,y]=district[hut.id]||[hut.x,hut.y];
      Object.assign(hut,{x,y,doorX:x+2,doorY:y+hut.h-1});
      for(let j=y;j<y+hut.h;j++) for(let i=x;i<x+hut.w;i++) m.tiles[j][i]=1;
      // A paved apron in front of the door leads to the nearest cross street.
      for(let j=hut.doorY+1;j<=Math.min(35,hut.doorY+5);j++) for(let i=x+1;i<x+4;i++){
        if(ground[j][i]==='grass') ground[j][i]='path';
      }
    }
    for(const n of m.npcs){
      const home=m.huts.find(h=>h.id===n.homeId);
      if(home) Object.assign(n,{x:home.doorX,y:home.doorY+1});
      if(n.id==='bounty') Object.assign(n,{x:45,y:31});
    }
    function prop(kind,x,y){
      if(m.tiles[y][x]||m.npcs.some(n=>n.x===x&&n.y===y))return;
      // Leave a clear line of sight to vendors standing in front of the shops.
      if(kind!=='fountain'&&m.npcs.some(n=>x+y>=n.x+n.y&&x+y<n.x+n.y+7&&Math.abs(x-y-n.x+n.y)<2))return;
      m.tiles[y][x]=1;
      props.push({kind,x,y});
    }
    prop('fountain',30,17);
    for(const [x,y] of [[26,15],[34,15],[26,21],[34,21],[28,23],[32,23],[28,26],[32,26],
      [14,23],[18,23],[41,23],[45,23],[14,26],[18,26],[41,26],[45,26],[26,6],[34,6]])prop('lamp',x,y);
    for(const [x,y] of [[23,16],[24,15],[37,15],[37,16],[24,22],[36,22],[21,21],[39,21],
      [6,10],[6,16],[7,21],[13,21],[14,14],[21,12],[20,23],[9,27],[14,30],[7,32],
      [21,30],[23,28],[40,10],[47,11],[48,21],[52,23],[39,27],[41,31],[49,28],[51,30],[52,32]]) prop('tree',x,y);
    for(const x of [7,14,21,25,35,39,46,52]) for(const y of [2,35])prop('tree',x,y);
    m.underlay=[];
    for(let y=0;y<m.h;y++)for(let x=0;x<m.w;x++)if(m.tiles[y][x])m.underlay.push({x,y});
    return m;
  };

  generateDungeon = function(...args) {
    const m=dungeon(...args);
    if(m.isTown||m.isArena) return m;
    // Only carve new floor, preserving all legacy spawn points, room ids and exits.
    const open=(x,y)=>{if(x>1&&y>1&&x<m.w-2&&y<m.h-2)m.tiles[y][x]=0};
    for(const room of m.rooms) {
      const {x,y,w,h,index,type}=room;
      if(type==='boss'){
        for(let i=x-1;i<=x+w;i++)for(let j=y-2;j<=y+h+1;j++)open(i,j);
      }else if(index>0&&index%2===0){
        // An outer lane around a strip of pillars, accessible from either end.
        const sign=y>m.h/2?-1:1,edge=sign===1?y+h-1:y;
        for(let i=x+1;i<x+w-1;i++)for(let j=1;j<=3;j++){
          if(j>1||i===x+1||i===x+w-2)open(i,edge+sign*j);
        }
      }
    }
    m.accent=tint[m.difficulty.id]||'#e6cc84';
    return m;
  };

  const oldVisibility=isVisibleTile,oldChunks=visibleStaticChunks,oldActors=depthSortedActors;
  isVisibleTile=(x,y)=>map?.isTown||oldVisibility(x,y);
  const project=(x,y,z=0)=>worldToScreen(x,y,z);
  const onscreen=(p,pad)=>p.x>-pad&&p.y>-pad&&p.x<cssW+pad&&p.y<cssH+pad;
  visibleStaticChunks=function(bounds){
    const data=oldChunks(bounds);
    if(map.isTown){
      data.walls=[];
      for(const tile of map.underlay)data.floors.push(tile);
    }
    return data;
  };
  let lastActors;
  depthSortedActors=function(...args){
    const list=oldActors(...args);
    if(map.isTown&&lastActors!==list){
      lastActors=list;
      for(const d of map.scenery)list.push({kind:'scenery',data:d,order:d.x+d.y+.15});
      list.sort((a,b)=>a.order-b.order);
    }
    return list;
  };

  // Small sprite atlas at world resolution. Never allocate a new bitmap per zoom level.
  const atlas=new Map();
  const art=Object.create(null);
  // Source rectangles are normalized to the native 1254 x 1254 sheets. The
  // spire and the lower-left staff cross the nominal quadrant boundaries.
  const sheets={
    props:[[2,0,615,598],[628,0,616,598],[9,600,603,650],[771,599,336,645]],
    monsters:[[0,0,602,608],[632,16,620,593],[0,637,607,615],[610,608,644,642]],
    buildings:[[12,0,600,589],[634,8,608,602],[37,591,544,650],[630,630,609,611]],
    actors:[[0,0,592,602],[600,0,654,602],[0,604,643,650],[583,604,671,650]]
  };
  function paintRegion(g,sheet,index,x,y,w,h){
    const img=art[sheet],s=img.naturalWidth/1254;
    const [u,v,r,b]=sheets[sheet][index];
    g.imageSmoothingEnabled=true;g.imageSmoothingQuality='high';
    g.drawImage(img,u*s,v*s,r*s,b*s,x,y,w,h);
  }
  function sprite(key,w,h,paint){
    let bitmap=atlas.get(key);
    if(!bitmap){
      bitmap=document.createElement('canvas'); bitmap.width=w;bitmap.height=h;
      paint(bitmap.getContext('2d'));
      if(atlas.size>=320)atlas.delete(atlas.keys().next().value);
      atlas.set(key,bitmap);
    }
    return bitmap;
  }
  function stamp(img,p,base=img.height,scale=1){
    const s=cam.zoom*scale;
    ctx.drawImage(img,p.x-img.width*s/2,p.y-base*s,img.width*s,img.height*s);
  }
  function poly(g,c,...pts){
    g.fillStyle=c;g.beginPath();g.moveTo(pts[0],pts[1]);
    for(let i=2;i<pts.length;i+=2)g.lineTo(pts[i],pts[i+1]);
    g.closePath();g.fill();
  }
  function line(g,c,w,...pts){
    g.strokeStyle=c;g.lineWidth=w;g.beginPath();g.moveTo(pts[0],pts[1]);
    for(let i=2;i<pts.length;i+=2)g.lineTo(pts[i],pts[i+1]);
    g.stroke();
  }
  function oval(g,c,x,y,w,h){
    g.fillStyle=c;g.beginPath();g.ellipse(x,y,w,h,0,0,Math.PI*2);g.fill();
  }
  function rect(g,c,x,y,w,h){g.fillStyle=c;g.fillRect(x,y,w,h)}
  function shading(g,x,y,w,...colors){
    const gradient=g.createLinearGradient(x,y,x+w,y);
    colors.forEach((c,i)=>gradient.addColorStop(i/(colors.length-1),c));
    return gradient;
  }
  const bronze=['#57362b','#ecb95b','#915428','#613925','#d9a459'];
  const limestone=['#60545a','#b69d78','#ffe2b1','#b19878','#77655f'];
  function glow(p,color,size){
    const light=sprite('light:'+color,96,96,g=>{
      const grad=g.createRadialGradient(48,48,0,48,48,48);
      grad.addColorStop(0,color+'a0');grad.addColorStop(.38,color+'4a');grad.addColorStop(1,color+'00');
      rect(g,grad,0,0,96,96);
    });
    stamp(light,p,48,size/48);
  }
  const slate='#162630', honey='#ffd780';
  function paving(g,kind,seed){
    const rand=rngFrom(1729+seed),grass=kind==='grass',water=kind==='water',stone=kind==='stone';
    const base={grass:'#54834e',water:'#247d86',path:'#a18f71',plaza:'#918872',gold:'#be995f',
      bridge:'#955d41',fog:'#14212c',stone:map.palette?.[0]||'#324355'}[kind];
    const fill=shadeColor(base,seed*2-6);
    poly(g,fill,33,0,66,17,33,34,0,17);g.clip();
    if(kind==='fog')return;
    if(art.terrain&&kind==='bridge'){
      g.drawImage(art.terrain,692,53,432,214,0,0,66,34);
      rect(g,'#481f1e84',0,0,66,34);
    }
    if(art.terrain&&kind!=='bridge'){
      const unit=art.terrain.naturalWidth/2;
      const u=(grass||stone?0:unit)+4,v=(water||stone?unit:0)+4;
      const size=grass?290:stone?370:470;
      const sx=u+(unit-size-8)*rand(),sy=v+(unit-size*.51-8)*rand();
      g.imageSmoothingQuality='high';
      g.drawImage(art.terrain,sx,sy,size,size*.51,0,0,66,34);
      rect(g,stone?base+'70':water?'#14547430':grass?'#235b4080':kind==='gold'?'#faa83055':kind==='plaza'?'#65648655':'#60484748',0,0,66,34);
      if(!grass&&!water){
        line(g,stone?'#a7ccdf58':'#ffe6ad60',1,1,17,33,1,65,17);
        line(g,'#2c253d55',1,1,17,33,33,65,17);
      }
      return;
    }
    if(grass||water){
      for(let i=0;i<24;i++){
        const x=rand()*66|0,y=rand()*32|0;
        rect(g,i%2?'#12383f29':'#cef67b22',x,y,water?13:4,water?1:2);
        if(grass&&i%3===0)rect(g,'#28452b68',x+2,y-2,1,3);
      }
      if(grass&&seed<2)for(let i=0;i<4;i++){
        const x=rand()*28+16|0,y=rand()*12+12|0;
        rect(g,'#366244',x,y,2,4);rect(g,seed?'#fff2ad':'#f29184',x-1,y-1,3,2);
      }
      return;
    }
    g.translate(33,1);g.transform(1,.5,-1,.5,0,0);
    const width=stone?32:kind==='bridge'?8:16;
    for(let x=0;x<32;x+=width)for(let y=0;y<32;y+=width===8?32:width){
      const h=width===8?32:width;
      line(g,'#0f1c304b',1.6,x,y+h,x,y,x+width,y);
      line(g,'#fff4ce36',1,x+1,y+h-1,x+1,y+1,x+width-1,y+1);
      rect(g,'#10182115',x+3,y+3,width*.3,2);
    }
    if(stone&&seed===0)line(g,'#0d172945',1,4,0,12,9,9,11,15,17);
    if(stone&&seed===6){
      g.strokeStyle=(map.accent||'#95c7fa')+'50';g.lineWidth=1;g.strokeRect(12,12,8,8);
      rect(g,map.accent||'#95c7fa',15,15,2,2);
    }
  }
  drawFloor=function(x,y){
    const p=project(x,y),visible=isVisibleTile(x,y);
    if(!onscreen(p,34*cam.zoom)||(!visible&&!discovered.has(keyXY(x,y))))return;
    const kind=!visible?'fog':map.isTown?map.ground[y][x]:'stone';
    const v=variant(x,y)%8;
    const key=kind==='stone'?(map.difficulty?.id||'arena'):kind;
    stamp(sprite('floor:'+key+v,66,34,g=>paving(g,kind,v)),p,17);
    if(kind==='water'){
      const offset=(now()/110+variant(x,y))%24;
      rect(ctx,'#a1f7f4aa',p.x+(offset-15)*cam.zoom,p.y,6*cam.zoom,1);
    }
    if(kind==='stone'&&!map.isArena){
      const id=map.difficulty.id,color=map.accent;
      if(tileAt(x-1,y)===1||tileAt(x,y-1)===1)drawDiamond(x,y,'#02091b30');
      if(id==='crypt'||id==='leviathan'||id==='frostspire'){
        // Reflections only along submerged masonry.
        if((tileAt(x,y+1)||tileAt(x+1,y))&&v%3){
          drawDiamond(x,y,'#40bfb926');
          rect(ctx,'#91fcdf4d',p.x-10,p.y+2,18,1);
          rect(ctx,'#82e7f23d',p.x-3,p.y+5,10,1);
        }
      }
      if(/infernal|ember|worldscar/.test(id)&&v===0){
        line(ctx,color+'77',1,p.x-9,p.y-5,p.x+3,p.y-1,p.x-1,p.y+1,p.x+8,p.y+5);
      }
      if(/brood|plague|fey/.test(id)&&v<=2){
        for(let k=0;k<6;k++)rect(ctx,color+'82',p.x+k*5-14,p.y+Math.sin(k)*5,2,3);
      }
      if(Math.abs(x-map.endRoom.cx)+Math.abs(y-map.endRoom.cy)===3)drawDiamond(x,y,color+'20',color+'4a');
    }
    if(map.isArena&&Math.abs(x-12)+Math.abs(y-12)===4)drawDiamond(x,y,'#dcac5724','#cfb07188');
  };



  function terrainWall(g,color,seed){
    // Split-faced masonry and beveled cap.
    g.translate(34,28);
    for(const side of [-1,1]){
      g.save();g.scale(side,1);
      poly(g,shadeColor(color,side===1?-26:-10),0,16,32,0,32,22,0,38);
      line(g,'#13132185',1,0,27,32,11);
      line(g,'#10112380',1,8,12,8,23,8,12);
      line(g,'#10112380',1,23,16,23,26);
      line(g,'#0a132844',3,0,20,32,4);
      g.restore();
    }
    poly(g,shadeColor(color,seed*4),0,-16,32,0,0,16,-32,0);
    line(g,'#a6b0bd99',1,-30,0,0,15,30,0);
    line(g,'#0f1b3090',1,-30,0,0,-15,30,0);
    if(seed===2)line(g,'#1218296e',1,-12,-10,-3,-2,-8,1,4,5);
    if(art.terrain){
      g.globalCompositeOperation='source-atop';g.globalAlpha=.48;
      g.drawImage(art.terrain,20+seed*44,710,320,320,-34,-26,68,68);
    }
  }
  drawWall=function(x,y){
    const p=project(x,y),v=variant(x,y),base=map.difficulty?.wall||'#65768b';
    if(!onscreen(p,84))return;
    stamp(sprite('wall:'+base+v%4,68,68,g=>terrainWall(g,base,v%4)),p,50);
    if(v%7===1&&isVisibleTile(x,y)){
      const c=map.accent||'#ffd885',s=Math.sin(now()/420+x);
      const a=project(x,y,33);
      glow(a,c,35+5*s);
      ctx.save();ctx.translate(a.x,a.y);ctx.scale(cam.zoom,cam.zoom);
      if(/crypt|cult|infernal|goblin|ember|worldscar/.test(map.difficulty?.id)){
        poly(ctx,'#392c35',-8,5,8,5,4,10,-4,10);
        poly(ctx,c,-5,4,-7,-4,-4,0,2+s*2,-15,6,-3,5,4);
        poly(ctx,'#ffefaf',-3,3,1,-6,3,3);
      }else{
        poly(ctx,c,-6,0,0,-12,6,0,0,8);
        poly(ctx,'#ffffff99',-6,0,0,-12,0,8);
      }
      ctx.restore();
    }
  };
  const roofs={
    guildhall:'#376994',forge:'#a24e36',weapons:'#904b37',armor:'#5b6978',chapel:'#408576',
    quartermaster:'#b5633d',arcane:'#604f91','arcanist-home':'#8b5888',spellbroker:'#665486',
    lockbox:'#6f7695',wayfinder:'#36767e',relic:'#814e68',commonstock:'#c47543',alchemy:'#538174',provisions:'#a34c50'
  };
  function home(g,h){
    if(art.buildings){
      const style=['guildhall','chapel','lockbox'].includes(h.id)?0:
        ['forge','weapons','armor'].includes(h.id)?1:
        ['arcane','arcanist-home','spellbroker','relic'].includes(h.id)?2:3;
      const height=style===2?232:style===3?199:214;
      const width=style===2?200:style===3?217:230;
      g.save();
      g.shadowColor='#100e22a8';g.shadowBlur=16;g.shadowOffsetY=6;
      oval(g,'#231e29a8',150,177,104,40);
      g.restore();
      paintRegion(g,'buildings',style,150-width/2,235-height,width,height);
      return;
    }
    const color=roofs[h.id]||'#776497',tower=['guildhall','chapel','arcane','spellbroker'].includes(h.id);
    const merchant=['quartermaster','provisions','commonstock','wayfinder'].includes(h.id);
    const roofH=tower?64:44,log='#563a32';
    g.translate(150,168);
    oval(g,'#10192e70',2,10,132,51);
    // Timbered walls
    for(const side of [-1,1]){
      g.save();g.transform(side,-.5,0,1,0,62);
      rect(g,slate,0,-76,118,77);
      rect(g,side>0?'#ad7b59':'#eed29c',2,-74,114,63);
      rect(g,side>0?'#5f5751':'#998279',2,-11,114,10);
      line(g,log,5,1,-9,1,-74,115,-74,115,-9);
      line(g,log,5,1,-12,115,-12);
      line(g,log,4,2,-53,116,-53);
      for(const u of [16,56,96]){
        line(g,log,4,u,-11,u,-72,u+13,-54);
        if(u===96)continue;
        if(side===-1&&u===56){
          rect(g,'#322533',60,-48,32,48);
          rect(g,'#844938',64,-46,24,46);
          for(const x of [66,71,76,81])rect(g,'#653534',x,-44,1,43);
          rect(g,'#d8b363',60,-44,32,3);
          rect(g,'#fae095',67,-21,4,4);
          rect(g,'#afa39a',56,-3,40,4);
        }else{
          rect(g,log,u+6,-46,26,26);
          for(const dx of [9,20])for(const dy of [-43,-32])
            rect(g,side<0?'#fff1ad':'#ffa946',u+dx,dy,9,9);
          rect(g,'#462f34',u+4,-20,30,4);
          rect(g,'#dcac66',u+5,-20,28,1);
        }
      }
      rect(g,'#21162742',0,-70,116,11);
      if(merchant&&side<0){
        for(let i=0;i<9;i++){
          const x=8+i*12;
          poly(g,i%2?'#ffe3ad':color,x,-53,x+12,-53,x+8,-39,x-4,-39);
          rect(g,i%2?'#c9a677':shadeColor(color,-32),x-4,-39,12,4);
        }
      }
      g.restore();
    }
    const peak=-77-roofH;
    for(const side of [-1,1]){
      g.save();g.scale(side,1);
      poly(g,log,0,0,129,-64,129,-72,0,-8);
      for(let i=7;i>0;i--){
        const r=i/7,q=(i-1)/7,y=peak+(peak*-1-8)*r,b=peak+(peak*-1-8)*q;
        poly(g,shadeColor(color,(side<0?11:-24)+i%3*4),0,y,130*r,y-65*r,130*q,b-65*q,0,b);
        line(g,'#1c122a73',2,0,y,130*r,y-65*r);
        line(g,'#fff1b430',1,0,y-2,130*r,y-65*r-2);
        for(let j=0;j<i;j++)line(g,'#1a172d33',1,17*j+6,y-j*8.5-3,17*j+1,y-j*8.5-10);
      }
      line(g,'#edc182',3,128,-72,0,peak,0,-7);
      g.restore();
    }
    if(tower){
      rect(g,'#403a43',-2,peak-33,4,40);
      poly(g,honey,0,peak-31,28,peak-27,20,peak-21,26,peak-15,0,peak-17);
      oval(g,'#ffdf83',0,peak-33,4,4);
    }else{
      rect(g,slate,39,-125,22,41);rect(g,'#ac7162',41,-124,12,38);
      rect(g,'#ffca88',36,-125,27,5);
      for(let i=0;i<3;i++)rect(g,log,41,-114+i*9,14,2);
    }
    poly(g,'#583533',0,-37,14,-25,0,-9,-14,-25);
    poly(g,honey,0,-34,10,-25,0,-13,-10,-25);
    poly(g,color,0,-30,6,-24,0,-17,-6,-24);
  }
  function plaque(x,y,text,color=honey,small=false){
    const size=small?10:12;
    ctx.save();ctx.font='600 '+size+'px system-ui';ctx.textAlign='center';ctx.textBaseline='middle';
    const w=ctx.measureText(text).width+16;
    ctx.fillStyle='#101b2aea';ctx.strokeStyle=color+'88';ctx.lineWidth=1;
    ctx.beginPath();ctx.roundRect(Math.floor(x-w/2)+.5,Math.floor(y)-size+.5,Math.ceil(w),size*2,5);ctx.fill();ctx.stroke();
    ctx.fillStyle=color;ctx.fillText(text,x,y);ctx.restore();
  }
  drawHut=function(h){
    const x=h.x+2,y=h.y+1.5,p=project(x,y);
    if(!onscreen(p,230))return;
    ctx.save();
    if(localPlayer.x+localPlayer.y<x+y&&Math.abs((localPlayer.x-localPlayer.y)-(x-y))<4&&distance(localPlayer,{x,y})<7)ctx.globalAlpha=.38;
    stamp(sprite('h:'+h.id,300,240,g=>home(g,h)),p,168);
    if(['forge','weapons','armor'].includes(h.id)){
      const t=now()/2400;
      for(let i=0;i<4;i++){
        const a=(t+i/4)%1;
        oval(ctx,'#efdebf45',p.x+(58+a*10+Math.sin(a*6)*3)*cam.zoom,p.y-(137+35*a)*cam.zoom,(5+6*a)*cam.zoom,(4+6*a)*cam.zoom);
      }
    }
    if(cam.zoom>.74||distance(localPlayer,{x,y})<6)plaque(p.x,p.y-139*cam.zoom,codex[h.id]||h.name);
    ctx.restore();
  };
  function tree(g,seed){
    const rand=rngFrom(seed+45);
    const colors=seed%3?['#163333','#38582b','#557c2b','#7da637','#b3c74b','#ebdd78']
      :['#442c28','#813424','#b44823','#d7711c','#eda532','#ffdc64'];
    g.translate(58,116);
    for(let i=16;i>0;i--)oval(g,'#0611290a',i*.28,0,i*2.9,i*.94);
    const trunk=shading(g,-10,0,21,'#402932','#956348','#542f2b','#2f1b20');
    poly(g,trunk,-15,2,-7,-11,-5,-27,-8,-68,7,-68,5,-36,8,-8,15,4,4,1,1,5,-3,0);
    for(const side of [-1,1])line(g,'#462f28',5,0,-23,side*17,-42,side*22,-64);
    line(g,'#cd9365',1,-7,0,0,-17,-3,-61);
    for(const [x,y,w] of [[0,-47,36],[-22,-53,25],[19,-66,26],[-18,-80,21],[1,-89,22]]){
      for(let i=0;i<55;i++){
        const a=rand()*Math.PI*2,r=Math.sqrt(rand()),dx=Math.cos(a)*r*w,dy=Math.sin(a)*r*18;
        const tone=clamp(Math.round(1-dy/18-dx/w*.55+rand()),0,3);
        oval(g,colors[tone],x+dx,y+dy,5+rand()*4,4+rand()*4);
      }
      for(let i=0;i<330;i++){
        const a=rand()*Math.PI*2,r=Math.sqrt(rand()),dx=Math.cos(a)*r*w,dy=Math.sin(a)*r*19;
        const tone=clamp(Math.floor(1.2-dy/10-dx/w*.85+rand()*2.35),0,5);
        g.save();g.translate(x+dx,y+dy);g.rotate(rand()*2-1);
        oval(g,colors[tone]+'d8',0,0,1+rand()*4,1+rand());
        g.restore();
      }
    }
  }
  function scenery(d){
    const p=project(d.x,d.y),s=cam.zoom,t=now()/1000;
    if(!onscreen(p,150))return;
    if(art.props){
      const index=d.kind==='tree'?(d.x%3?0:1):d.kind==='lamp'?3:2;
      const w=[128,131,106,42][index],h=[124,127,114,81][index];
      const img=sprite('prop'+index,w*2,h*2,g=>paintRegion(g,'props',index,0,0,w*2,h*2));
      ctx.save();
      if(localPlayer.x+localPlayer.y<d.x+d.y&&distance(localPlayer,d)<4&&
        Math.abs(localPlayer.x-localPlayer.y-d.x+d.y)<2)ctx.globalAlpha=.4;
      oval(ctx,'#13243055',p.x,p.y,w*.34*s,h*.085*s);
      stamp(img,p,(h-(index===2?20:8))*2,.5);
      if(index===3)glow({x:p.x+11*s,y:p.y-49*s},'#ffc457',31+2*Math.sin(t*3));
      if(index===2){
        glow(project(d.x,d.y,80),'#96feff',29+6*Math.sin(t*2));
        for(let i=0;i<10;i++){
          const phase=(t*1.7+i*.26)%1;
          oval(ctx,'#ebfffeb3',p.x+Math.sin(i*4)*37*s,p.y+s*(-46+phase*39),1.3*s,1.7*s);
        }
      }
      ctx.restore();return;
    }
    if(d.kind==='tree'){
      ctx.save();
      if(localPlayer.x+localPlayer.y<d.x+d.y&&distance(localPlayer,d)<4)ctx.globalAlpha=.52;
      stamp(sprite('tree'+d.x%3,116,136,g=>tree(g,d.x)),p,116);ctx.restore();return;
    }
    ctx.save();ctx.translate(p.x,p.y);ctx.scale(s,s);
    if(d.kind==='lamp'){
      oval(ctx,'#111e3245',3,1,13,5);
      const iron=shading(ctx,-4,0,8,...bronze),brass=shading(ctx,-10,0,20,...bronze);
      rect(ctx,iron,-3,-52,6,53);
      poly(ctx,brass,-9,-61,9,-61,6,-42,-6,-42);
      rect(ctx,shading(ctx,-6,0,12,'#e67826','#ffffc4','#fca035'),-6,-59,12,14);
      poly(ctx,brass,-12,-60,0,-71,12,-60);
      rect(ctx,'#fffab1',-2,-55,4,8);rect(ctx,brass,-7,-4,14,3);
      for(const y of [-43,-36,-8])oval(ctx,brass,0,y,6,2);
      oval(ctx,honey,0,-71,2,3);
    }else{
      oval(ctx,'#21213752',1,2,50,24);
      const rim=shading(ctx,-47,0,94,...limestone);
      oval(ctx,rim,0,-3,47,21);
      oval(ctx,'#ffe5b5',0,-10,47,21);
      oval(ctx,rim,0,-10,46,20);
      oval(ctx,'#257a84',0,-10,39,17);
      if(art.terrain){
        ctx.save();oval(ctx,'#53c7c6',0,-8,38,15);ctx.clip();
        ctx.drawImage(art.terrain,701+Math.sin(t)*21,765,451,211,-38,-23,76,31);ctx.restore();
      }
      rect(ctx,shading(ctx,-8,0,16,...limestone),-8,-47,16,38);
      for(const y of [-12,-20,-36])oval(ctx,shading(ctx,-12,0,24,...limestone),0,y,12,5);
      oval(ctx,shading(ctx,-22,0,44,...limestone),0,-41,22,10);
      oval(ctx,'#ffe2ae',0,-45,24,10);oval(ctx,'#409da5',0,-46,19,7);
      for(const i of [-1,1]){
        line(ctx,'#ceffffba',3,0,-58,14*i,-63,25*i,-50,30*i,-11);
        oval(ctx,'#c9ffffb0',30*i,-10,5+2*Math.sin(t*5),2);
        line(ctx,'#c8fffec7',3,i*9,-43,i*12,-14);
      }
      const y=Math.sin(t*2)*3;
      poly(ctx,'#38c6d2',-9,-67+y,0,-89+y,9,-67+y,0,-55+y);
      poly(ctx,'#cbfbff',-9,-67+y,0,-89+y,0,-55+y);
    }
    ctx.restore();
    glow(project(d.x,d.y,d.kind==='lamp'?51:70),d.kind==='lamp'?'#ffb138':'#63e5ff',39+4*Math.sin(t*3));
  }


  const cloth=['#428391','#b95b40','#6f73ae','#459578','#a8794a','#c6697c'];
  // World art is local. Inventory thumbnails still resolve on demand.
  preloadGraphics=async function(){
    // One decode per sheet, with independent fallback when an asset is absent.
    await Promise.all(['terrain','buildings','actors','props','monsters'].map(async key=>{
      try{
        const img=new Image();
        img.src='./gridbound-'+key+'.webp';
        await img.decode();
        art[key]=img;
      }catch(e){console.warn('Using fallback art for '+key,e)}
    }));
    atlas.clear();
    for(const id of Object.keys(district))sprite('h:'+id,300,240,g=>home(g,{id}));
    if(!art.props)for(let i=0;i<3;i++)sprite('tree'+i,116,136,g=>tree(g,i));
  };
  function actorImage(color,weapon,pose,style){
    return sprite('actor:'+color+weapon+pose+style,36,35,g=>{
      const shadow=shadeColor(color,-48),light=shadeColor(color,54);
      const ink='#181a31',skin=style==='bone'?'#e4d8bf':'#df9b65',eye=style==='bone'?'#86ffe1':'#1d1b2b';
      const r=(c,x,y,w,h)=>rect(g,c,x,y,w,h);
      const block=(c,x,y,w,h)=>{r(ink,x-1,y-1,w+2,h+2);r(c,x,y,w,h)};
      if(style==='blob'){
        block(shadow,6,22,24,10);block(color,9,17,18,12);
        r(light,13,17,10,2);r('#fffabb',12,20,3,2);
        r(ink,11,24,3,4);r(ink,20,24,3,4);r(light,7,30,20,1);return;
      }
      if(style==='beast'){
        for(const side of [-1,1])for(let i=0;i<3;i++){
          const x=18+side*(10+i*2);block(shadow,x,18+i*3,2,10);r(ink,x-1,27+i*3,4,2);
        }
        block(shadow,8,15,20,13);block(color,10,20,16,10);
        r(light,13,16,10,3);r(ink,11,22,14,5);
        for(const x of [12,15,21,24])r('#ff694c',x,23,1,2);
        r('#e2d3ba',13,28,2,4);r('#e2d3ba',20,28,2,4);return;
      }
      if(style==='ghost'){
        block(shadow,8,13,19,13);block(color,11,8,13,15);
        for(let x=7;x<28;x+=4)r(color,x,21,3,6+x%5);
        r(light,12,8,10,2);r(ink,12,13,11,6);
        for(const x of [14,19])r('#c4fffc',x,15,2,2);
        r('#eed5fa',16,21,3,3);return;
      }
      // Boots, cape, belt, pauldrons and a separate weapon silhouette.
      block(shadow,10,16,15,14);r(color,11,21,3,9);r(light,10,28,15,1);
      for(const x of [12,19]){
        const dy=pose===(x===12?1:2)?-2:0;
        block('#513339',x,27+dy,4,6);r('#926044',x,30+dy,4,1);
      }
      block(color,12,18,11,9);r(light,13,19,7,2);r(ink,12,24,11,2);r(honey,16,24,3,2);
      for(const x of [8,23]){
        block(skin,x,20,4,5);block(color,x-1,18,5,4);r(light,x,18,4,1);
      }
      if(style==='boss'||style==='plate'){
        block('#647797',11,8,13,9);r('#d5dfda',12,8,10,2);r(ink,11,12,13,3);
        r('#aeeaff',13,13,9,1);r('#c8d6d6',16,10,2,8);
        r(style==='boss'?honey:'#bd4c36',16,5,7,3);
        if(style==='boss')for(const x of [9,24]){
          block('#b18a45',x,5,2,6);r(honey,x,3,1,4);r('#ed7754',x,12,2,2);
        }
      }else{
        block(skin,12,8,11,9);
        r(eye,13,13,2,2);r(eye,20,13,2,2);
        if(style==='bone'){
          r('#292d45',13,12,3,3);r('#292d45',19,12,3,3);r('#93faed',14,13,1,1);r('#93faed',20,13,1,1);
          r('#fff0d1',13,8,8,2);
        }else{
          block(shadow,10,7,15,4);r(color,12,6,11,4);r(light,14,6,6,1);
          r(shadow,10,11,2,6);r(shadow,23,11,2,6);r(honey,11,10,13,1);
          if(style==='mage'){r(color,15,4,9,3);r(shadow,18,2,6,2);r(light,23,2,4,2);block(color,8,8,19,2)}
          if(style==='scout'){r('#b56338',12,11,4,1);r(ink,17,6,2,4);r(honey,17,8,2,2)}
        }
      }
      if(!weapon)return;
      if(/bow/.test(weapon)){
        line(g,honey,1.5,27,11,32,17,32,23,27,30);
        line(g,'#ede3bb',.7,27,11,27,30);r('#956748',24,22,8,1);r('#eeeeee',32,21,2,2);
      }else if(/staff|wand|tome/.test(weapon)){
        block('#83432d',27,12,2,18);block(honey,25,10,6,3);
        r('#39c6de',26,6,4,5);r('#f3ffff',27,6,2,4);r(light,25,8,6,1);
      }else if(/hammer|axe|mace/.test(weapon)){
        block('#a75d3a',27,14,2,14);block('#7e8298',24,9,9,7);
        r('#cac8cd',24,10,9,2);r(honey,27,9,2,8);
      }else{
        block('#805331',27,16,2,weapon==='spear'?16:10);
        block('#b1becb',27,7,3,13);r('#fbffff',27,7,1,12);r('#99c8ec',28,5,1,3);
        block(honey,25,20,7,1);
      }
    });
  }
  function paintedCharacter(style,weapon,color){
    const index=['bone','boss','ghost'].includes(style)?3:
      style==='mage'?2:style==='plate'?1:/bow/.test(weapon)?0:weapon?1:0;
    return sprite('figure:'+index+style+color,116,116,g=>{
      g.save();
      if(index===2||index===3){
        // Trim the neighboring character's staff/sword from the lower row.
        g.beginPath();g.moveTo(0,0);g.lineTo(116,0);
        if(index===2){g.lineTo(116,71);g.lineTo(100,103);g.lineTo(100,116);g.lineTo(0,116)}
        else{g.lineTo(116,116);g.lineTo(0,116);g.lineTo(0,64);g.lineTo(13,29);g.lineTo(13,0)}
        g.clip();
      }
      if(style==='ghost')g.filter='hue-rotate(130deg) brightness(1.4)';
      else if(style==='boss')g.filter='saturate(1.7) contrast(1.08)';
      else if(!weapon)g.filter='hue-rotate('+((cloth.indexOf(color)+1)*33)+'deg)';
      paintRegion(g,'actors',index,0,0,116,116);
      g.restore();
    });
  }
  const facing=new Map();
  // Equipment art comes from the same transparent suit cutouts used in the
  // wardrobe. Cache by source bitmap, never by player, so swaps are immediate.
  const dressedFigures=new WeakMap();
  function litSuit(source){
    let art=dressedFigures.get(source);
    if(art)return art;
    const height=116,width=Math.max(1,Math.round(source.width*height/source.height));
    art=document.createElement('canvas');
    art.width=width+16;art.height=height+16;
    const g=art.getContext('2d');
    g.imageSmoothingQuality='high';
    // Warm skylight above the shoulders, cool occlusion near the boots.
    g.drawImage(source,8,8,width,height);
    g.globalCompositeOperation='source-atop';
    const light=g.createLinearGradient(0,8,0,124);
    light.addColorStop(0,'#ffeab928');
    light.addColorStop(.45,'#fff6d900');
    light.addColorStop(.78,'#18274208');
    light.addColorStop(1,'#0d19392e');
    rect(g,light,0,0,art.width,art.height);
    g.globalCompositeOperation='destination-over';
    g.shadowColor='#111426c0';g.shadowBlur=4;g.shadowOffsetY=2;
    g.drawImage(source,8,8,width,height);
    dressedFigures.set(source,art);
    return art;
  }
  function carriedWeapon(weapon){
    // A slung weapon shows just above the back shoulder. Keep the player's
    // face, armor details, ground marker and neighboring units unobstructed.
    const kind=Object.hasOwn(WEAPON_TYPE_LABELS,weapon)?weapon:'sword';
    return sprite('carried:'+kind,72,96,g=>{
      g.scale(2,2);g.translate(17,14);g.rotate(-.53);g.lineJoin='round';g.lineCap='round';
      const steel=shading(g,-6,0,12,'#354962','#a9bac9','#fff8d9','#6287a7','#273549');
      const gold=shading(g,-6,0,12,...bronze);
      line(g,'#201e2a',4,0,1,0,31);line(g,'#a46739',2,0,1,0,31);
      if(kind==='bow'||kind==='crossbow'){
        g.beginPath();g.moveTo(-2,-9);g.quadraticCurveTo(-17,9,1,27);
        g.lineWidth=4;g.strokeStyle='#322029';g.stroke();
        g.lineWidth=2.3;g.strokeStyle='#c18c4d';g.stroke();
        line(g,'#ffedc9',.8,-2,-9,1,27);
        if(kind==='crossbow')line(g,'#d59e53',2,-10,1,7,1);
        poly(g,steel,-3,-6,0,-11,3,-6,0,-7);
      }else if(kind==='staff'||kind==='wand'){
        oval(g,gold,0,-1,5.5,6);poly(g,'#1866ab',-4,-3,0,-11,4,-3,0,2);
        poly(g,'#8af6ff',-3,-3,0,-10,0,1);line(g,'#ffd881',2,-2,6,2,6);
      }else if(kind==='hammer'||kind==='mace'||kind==='axe'||kind==='scythe'){
        if(kind==='hammer')rect(g,steel,-8,-5,16,9);
        else if(kind==='mace')oval(g,steel,0,0,6,7);
        else poly(g,steel,4,-6,-8,-7,-12,kind==='axe'?5:12,-6,0,4,-1);
        rect(g,gold,-2,-6,4,11);
      }else{
        const tip=kind==='dagger'?-3:-11;
        poly(g,'#232737',-3,10,-3,tip+5,0,tip,3,tip+5,3,10);
        poly(g,steel,-2,10,-2,tip+5,0,tip+1,2,tip+5,2,10);
        line(g,'#f7fdff',.8,-1,8,-1,tip+5);
        if(kind!=='spear')rect(g,gold,-6,8,12,3);
      }
    });
  }
  function pawn(key,d,color,weapon,style,scale=1,monster=-1,suit=null){
    const p=project(d.x,d.y),t=now();
    if(!onscreen(p,130))return;
    let last=facing.get(key);
    if(!last){
      if(facing.size>=220)facing.delete(facing.keys().next().value);
      last={v:d.x-d.y,sy:d.x+d.y,at:0,dir:1};facing.set(key,last);
    }
    const v=d.x-d.y,sy=d.x+d.y;
    if(Math.abs(v-last.v)+Math.abs(sy-last.sy)>.01){
      if(v!==last.v)last.dir=v>last.v?1:-1;
      last.at=t;last.v=v;last.sy=sy;
    }
    const step=t-last.at<210?1+(Math.floor(t/115)%2):0;
    if(suit?.width&&suit?.height){
      const figure=litSuit(suit);
      const moving=step&&!reduceMotion.matches;
      const rise=moving?-2.5*Math.abs(Math.sin(t/95)):0;
      const idle=reduceMotion.matches?0:.36*Math.sin(t/650+d.x);
      ctx.save();ctx.translate(p.x,p.y);ctx.scale(cam.zoom*last.dir,cam.zoom);
      oval(ctx,'#1516323a',1,1,19,6);oval(ctx,'#0d132552',0,1,13,4);
      ctx.translate(0,rise);ctx.rotate(moving ? .04 : 0);
      ctx.imageSmoothingEnabled=true;
      if(weapon)ctx.drawImage(carriedWeapon(weapon),-35,-53,36,48);
      const h=(key===uid||d.uid?62:54*scale)+idle,w=(figure.width-16)*h/116,edge=4*h/58;
      ctx.drawImage(figure,-w/2-edge,-h-edge,w+2*edge,h+2*edge);
      ctx.restore();return;
    }
    const creature=monster>=0&&!!art.monsters;
    const painted=creature||!!art.actors&&!['blob','beast'].includes(style);
    const img=creature?sprite('monster'+monster,128,128,g=>paintRegion(g,'monsters',monster,0,0,128,128)):
      painted?paintedCharacter(style,weapon,color):actorImage(color,weapon,step,style);
    const s=cam.zoom*scale;
    oval(ctx,'#06122676',p.x,p.y,17*s,6*s);
    ctx.save();ctx.translate(p.x,p.y-(reduceMotion.matches?0:step?step:Math.sin(t/410+d.x)*(style==='ghost'?5:1))*s);
    ctx.scale(s*last.dir,s);ctx.imageSmoothingEnabled=true;
    if(painted)ctx.drawImage(img,-32,-61,64,64);
    else ctx.drawImage(img,-31,-57,62,60);
    ctx.restore();
  }
  drawPlayerSprite=function(p,isLocal){
    if(isLocal)aliveDrawFootsteps();
    drawAdvancedPathAura(p,isLocal);
    const armor=(isLocal?getItem(localPlayer.equipment?.armor)?.baseId:p.armorBaseId)||'leather_suit';
    const weapon=(isLocal?weaponStats().weaponType:p.weaponType)||p.weaponType||'bow';
    const suit=typeof gridArmorSprite==='function'?gridArmorSprite(armor):null;
    const style=/plate|chain|iron|steel|fortress/.test(armor)?'plate':/robe|mystic|magic|mage|silk/.test(armor)?'mage':'scout';
    const c=style==='plate'?'#6d8ba0':style==='mage'?'#8371cd':isLocal?'#228975':cloth[hashString(String(p.uid))%cloth.length];
    pawn(p.uid,p,c,weapon,style,1.08,-1,suit);
  };
  drawSprite=function(name,x,y,size=52,emoji,filter,lift){
    if(name==='loot_bag'||emoji==='💎'){
      const p=project(x,y),s=size/54*cam.zoom;
      glow(project(x,y,19),name?'#ffc85c':'#67eaf3',46);
      ctx.save();ctx.translate(p.x,p.y);ctx.scale(s,s);oval(ctx,'#0c182b64',0,0,22,8);
      if(name){
        rect(ctx,slate,-19,-29,38,29);rect(ctx,'#944731',-17,-27,34,24);
        for(const dx of [-14,10])rect(ctx,honey,dx,-27,4,25);
        rect(ctx,slate,-19,-19,38,4);rect(ctx,honey,-4,-20,8,9);rect(ctx,slate,-1,-17,2,4);
      }else{
        poly(ctx,'#58c9dc',-13,-26,0,-49,13,-26,0,-5);
        poly(ctx,'#cdf4ff',-13,-26,0,-49,0,-5);
      }
      ctx.restore();return;
    }
    const base=graphicKey(name||'')||'';
    const style=/boss/.test(base)?'boss':/spider|serpent|hound|beast/.test(base)?'beast':
      /slime|mimic/.test(base)?'blob':/skeleton|archer/.test(base)?'bone':/brute|golem/.test(base)?'plate':
      /wraith|shade/.test(base)?'ghost':'mage';
    const weapon=/archer/.test(base)?'bow':style==='plate'?'hammer':style==='mage'?'staff':'sword';
    const color=!name?'#9272e7':style==='blob'?'#73b756':style==='boss'?'#ae3852':style==='beast'?'#705581':style==='ghost'?'#6355bc':
      /ice|frost|storm|tide/.test(name)?'#407ba3':'#a34353';
    const kind=String(name)+' '+(currentActor?.type||'');
    const monster=/spider|brood|beetle|serpent/.test(kind)?1:
      /golem|crystal|prism|colossus|construct|titan/.test(kind)?3:
      /fire|magma|infernal|ember|ashen|demon|brute|behemoth/.test(kind)?0:
      /goblin|scrap|bombardier/.test(kind)?2:style==='beast'?1:-1;
    if(style==='blob'&&art.actors){
      const p=project(x,y),s=cam.zoom*size/60;
      ctx.save();ctx.translate(p.x,p.y);ctx.scale(s,s);
      const green=ctx.createRadialGradient(-6,-25,2,0,-16,24);
      green.addColorStop(0,'#eeffba');green.addColorStop(.46,'#89db35');green.addColorStop(1,'#28592e');
      oval(ctx,'#05201d99',0,0,24,6);oval(ctx,green,0,-15,22,16);
      for(const dx of [-8,8]){
        oval(ctx,'#072625',dx,-15,3,4);oval(ctx,'#f9fff2',dx-1,-17,1,1);
      }
      oval(ctx,'#efffbecc',-11,-25,4,2);ctx.restore();return;
    }
    pawn('mob:'+(currentActor?.id||name),{x,y},color,weapon,style,size/62,monster);
  };
  const oldActor=drawActor;
  let currentActor;
  drawActor=function(a){
    const d=a.data;
    if(a.kind==='scenery')return scenery(d);
    if(a.kind==='enemy'||a.kind==='summon'){
      currentActor=d;
      try{return oldActor(a)}finally{currentActor=null}
    }
    if(a.kind!=='npc')return oldActor(a);
    const p=project(d.x,d.y);
    if(!onscreen(p,120)||!isVisibleTile(d.x,d.y))return;
    const id=hashString(String(d.id)),ambient=d._aliveAmbient;
    if(d._aliveKind==='wildlife'){
      ctx.save();ctx.translate(p.x,p.y);ctx.scale(cam.zoom,cam.zoom);
      oval(ctx,'#10233950',0,1,9,4);
      const y=-7+2*Math.sin(now()/240+id);
      const feather=shading(ctx,-7,0,13,'#2e3742','#99918c','#f7e2c1');
      poly(ctx,slate,-12,y-1,-3,y+2,-1,y+5,-11,y+2);
      oval(ctx,feather,0,y+2,7,4);oval(ctx,slate,4,y-2,4,4);
      oval(ctx,honey,6,y-3,1,1);poly(ctx,'#f4dc8a',7,y-2,11,y,7,y+1);
      oval(ctx,'#606679',-3,y+1,5,2);line(ctx,'#bdb6aa',1,-7,y,-1,y+1);
      ctx.restore();return;
    }
    const board=['arena_leaderboard','bounty'].includes(d.role);
    if(board){
      ctx.save();ctx.translate(p.x,p.y);ctx.scale(cam.zoom,cam.zoom);
      for(const x of [-18,14])rect(ctx,shading(ctx,x,0,5,...bronze),x,-45,5,45);
      rect(ctx,'#392c32',-24,-46,48,32);rect(ctx,shading(ctx,-24,0,48,'#814c30','#bd814d','#6d3927'),-22,-44,44,28);
      for(const x of [-18,-4,9]){
        rect(ctx,shading(ctx,x,0,10,...limestone),x,-39,10,15);
        for(let i=0;i<3;i++)rect(ctx,'#73372dbb',x+2,-35+i*3,6,1);
      }
      poly(ctx,shading(ctx,-29,0,58,'#352431','#7d573e','#422931'),-29,-45,0,-55,29,-45);
      line(ctx,'#f8ce7a',1,-29,-44,0,-54,29,-44);ctx.restore();
    }else{
      const mage=/arcane|arcanist|enchanter|alchemist/.test(d.role+d.id);
      const guard=/captain|arena_master|blacksmith/.test(d.id+d.role);
      const outfits=['vendor','smith','spirit_suit','sand_suit','windwalker_robe','leather_suit'];
      const merchant=gridArmorSprite(/forge|smith|weapon|armor/i.test(d.role+d.id)?'smith':guard?'legionmaster_raiment':mage?'mystic_suit':outfits[id%outfits.length]);
      pawn(d.id,d,cloth[id%cloth.length],mage?'staff':guard?'hammer':'',mage?'mage':guard?'plate':'scout',ambient ? .68 : .93,-1,merchant);
    }
    if(ambient){
      if(d._aliveTalkUntil>now())plaque(p.x,p.y-47*cam.zoom,'···','#ffe6ba',true);
      return;
    }
    drawDiamond(d.x,d.y,'#ffe9ae14','#f3dd90aa');
    if(!d.homeId||distance(localPlayer,d)<=3)plaque(p.x,p.y-63*cam.zoom,d.name,'#fff0c9',true);
  };


  // Gateways and notices are also visible at reduced zoom.
  drawDoor=function(d){
    if(!map.isTown&&!isVisibleTile(d.x,d.y)&&!discovered.has(keyXY(d.x,d.y)))return;
    const p=project(d.x,d.y),color=dungeonDoorIsGold(d)?'#ffd677':
      doorLocked(d)?'#db646a':d.type==='blue'?'#76c6ff':tint[d.id]||map.accent||'#f3a68c';
    if(!onscreen(p,150))return;
    glow(project(d.x,d.y,37),color,62);
    ctx.save();ctx.translate(p.x,p.y);ctx.scale(cam.zoom,cam.zoom);
    oval(ctx,'#1216248c',0,-1,30,8);
    rect(ctx,'#171e33',-25,-47,50,45);
    oval(ctx,'#141a2a',0,-47,26,25);
    for(const side of [-1,1]){
      for(let i=0;i<4;i++){
        rect(ctx,'#303749',side*25-6,-12*i-13,12,12);
        rect(ctx,'#69667b',side*25-6,-12*i-12,10,10);
      }
      rect(ctx,color,side*18,-48,2,43);
    }
    ctx.beginPath();ctx.arc(0,-46,25,Math.PI,Math.PI*2);ctx.strokeStyle='#6b6973';ctx.lineWidth=11;ctx.stroke();
    ctx.beginPath();ctx.arc(1,-46,18,Math.PI,Math.PI*2);ctx.strokeStyle=color;ctx.lineWidth=2;ctx.stroke();
    poly(ctx,color,-7,-70,0,-81,7,-70,0,-61);
    for(let i=0;i<7;i++)rect(ctx,color,Math.sin(i*24+now()/700)*12,-6-(i*19+now()/65)%46,2,3);
    ctx.restore();
  };
  drawDoorLabel=function(d){
    if(!map.isTown&&!isVisibleTile(d.x,d.y)&&!discovered.has(keyXY(d.x,d.y)))return;
    const p=project(d.x,d.y,94);
    if(!onscreen(p,150))return;
    const title=(doorLocked(d)?'Sealed  ·  ':'')+d.name+(d.recommendedLevel&&distance(localPlayer,d)<4?'  ·  Lv '+d.recommendedLevel:'');
    plaque(p.x,p.y,title,dungeonDoorIsGold(d)?honey:'#ffdbbe',true);
  };

  // Town map wayfinding uses the same navigation as a tap in the world.
  const originalMap=drawDungeonMap,originalDiscovery=updateMapDiscovery;
  const heading=mapModal.querySelector('h2'),legend=mapModal.querySelector('.mapLegend');
  const defaultLegend=legend.innerHTML,defaultHeading=heading.textContent;
  let wasVillage=false,mapPins=[],lastDraw=0,lastRoom;
  function refreshTownChrome(){
    if(wasVillage===!!map?.isTown)return;
    wasVillage=!!map?.isTown;
    heading.textContent=wasVillage?'Havenfall  /  Village guide':defaultHeading;
    legend.innerHTML=wasVillage?'<span>Select a building or gate to walk there</span><span>◆ You</span>':defaultLegend;
    mapCanvas.style.cursor=wasVillage?'pointer':'';
  }
  updateMapDiscovery=function(force=false){
    if(!map?.isTown){
      if(map?.isArena&&(force||now()-lastDraw>500)){
        drawDungeonMap(minimapCanvas);lastDraw=now();
      }
      return originalDiscovery(force);
    }
    if(!force&&now()-lastDraw<450)return;
    lastDraw=now();drawDungeonMap(minimapCanvas,false);
    if(mapModal.classList.contains('open'))drawDungeonMap(mapCanvas,true);
  };
  drawDungeonMap=function(c,large=false){
    refreshTownChrome();
    if(!map?.isTown||!c)return originalMap(c,large);
    const g=c.getContext('2d'),w=c.width,h=c.height,s=Math.min(w/map.w,h/map.h),ox=(w-map.w*s)/2,oy=(h-map.h*s)/2;
    if(large){mapPins=[];lastRoom=map.roomId}
    g.save();rect(g,'#14242f',0,0,w,h);
    const mapColors={water:'#388f9f',grass:'#315548',bridge:'#b49572',path:'#718172',plaza:'#898673',gold:'#ad955d'};
    const backdrop=sprite('townMap'+w,w,h,paint=>{
      for(let y=1;y<map.h-1;y++)for(let x=1;x<map.w-1;x++)
        rect(paint,mapColors[map.ground[y][x]],ox+x*s,oy+y*s,Math.ceil(s),Math.ceil(s));
    });
    g.drawImage(backdrop,0,0);
    const pin=(data,x,y,name,color,width=0)=>{
      if(!large){
        rect(g,color,x-3,y-3,6,6);return;
      }
      g.textAlign='center';g.textBaseline='middle';g.font='bold 16px system-ui';
      const half=Math.max(width/2,Math.ceil(g.measureText(name).width/2)+9);
      x=clamp(x,half+6,w-half-6);
      g.fillStyle='#0e1c28ed';g.strokeStyle=color;g.lineWidth=1.5;
      g.beginPath();g.roundRect(x-half,y-17,half*2,34,6);g.fill();g.stroke();
      g.fillStyle='#fff0d8';g.fillText(name,x,y);
      mapPins.push({data,x,y,half});
    };
    for(const hut of map.huts){
      const x=ox+hut.x*s,y=oy+hut.y*s;
      rect(g,roofs[hut.id]||'#807879',x,y,hut.w*s,hut.h*s);
      const n=map.npcs.find(n=>n.homeId===hut.id);
      if(n)pin(n,x+s*2.5,y+s*(hut.id==='spellbroker'?1:2),codex[hut.id]||hut.name,'#f7d695');
    }
    for(const n of map.npcs)if(!n.homeId&&!n._aliveAmbient)pin(n,ox+(n.x+.5)*s,oy+(n.y+1.1)*s,n.role==='arena_master'?'Arena':n.role==='bounty'?'Bounties':'Ranks','#a2dbff');
    for(const d of map.doors)pin(d,ox+(d.x+.5)*s,oy+(d.y+.5)*s,d.name,tint[d.id]||'#d5a9ec');
    const x=ox+(localPlayer.x+.5)*s,y=oy+(localPlayer.y+.5)*s,r=large?11:6;
    oval(g,slate,x,y,r+2,r+2);poly(g,'#76ffde',x-r,y,x,y-r,x+r,y,x,y+r);
    g.restore();
  };
  mapCanvas.addEventListener('click',e=>{
    if(!map?.isTown||lastRoom!==map.roomId)return;
    const b=mapCanvas.getBoundingClientRect(),x=(e.clientX-b.left)*mapCanvas.width/b.width,y=(e.clientY-b.top)*mapCanvas.height/b.height;
    const d=mapPins.find(p=>Math.abs(p.x-x)<p.half&&Math.abs(p.y-y)<19)?.data;
    if(!d)return;
    closeGameModal(mapModal);cancelTargeting();setMoveTarget(d.x,d.y);
    if(movementPath.length)toast('Walking to '+d.name,1200);
  });

  // Approach a shop from the street. Opening the menu still requires the
  // service NPC to be in range at the end of the player's actual path.
  let destination=null,stroll=null;
  const travel=setMoveTarget,step=updateMovement,render=renderEntity;
  setMoveTarget=function(x,y){
    destination=null;
    if(!map?.isTown||targetingSkillId||!localPlayer?.hp)return travel(x,y);
    const home=map.huts.find(h=>x>=h.x&&x<h.x+h.w&&y>=h.y&&y<h.y+h.h);
    const npc=map.npcs.find(n=>!n._aliveAmbient&&(home?n.homeId===home.id:n.x===x&&n.y===y));
    if(!npc)return travel(x,y);
    const range=Number(npc.interactRange)||2;
    if(distance(localPlayer,npc)<=range){movementPath=[];return openNpc(npc)}
    cancelAutoApproach(true);
    const options=[];
    for(let dx=-1;dx<=1;dx++)for(let dy=-1;dy<=1;dy++){
      const tx=npc.x+dx,ty=npc.y+dy;
      if((dx||dy)&&walkable(tx,ty))options.push({x:tx,y:ty});
    }
    options.sort((a,b)=>distance(localPlayer,a)-distance(localPlayer,b));
    for(const o of options){
      const route=findPath(localPlayer.x,localPlayer.y,o.x,o.y);
      if(!route.length)continue;
      movementPath=route;destination={npc,range,route,stage:map};return;
    }
    toast('The street is crowded. Try another approach.',1200);
  };
  updateMovement=function(t){
    if(!map?.isTown||!localPlayer){stroll=null;destination=null;return step(t)}
    const {x,y}=localPlayer,result=step(t);
    if(x!==localPlayer.x||y!==localPlayer.y){
      stroll={x,y,toX:localPlayer.x,toY:localPlayer.y,at:t,
        time:Math.max(1,localPlayer.moveReadyAt-t),stage:map};
    }
    if(destination){
      const {stage,route,npc,range}=destination;
      if(stage!==map||route!==movementPath||localPlayer.hp<=0)destination=null;
      else if(!movementPath.length){
        destination=null;
        if(distance(npc,localPlayer)<=range&&!document.body.classList.contains('modal-open'))openNpc(npc);
      }
    }
    return result;
  };
  renderEntity=function(data,t=now()){
    if(!stroll||stroll.stage!==map||!map?.isTown||data?.uid!==uid||reduceMotion.matches)return render(data,t);
    const f=clamp((t-stroll.at)/stroll.time,0,1);
    if(f>=1)return render(data,t);
    return {...data,x:stroll.x+(stroll.toX-stroll.x)*f,y:stroll.y+(stroll.toY-stroll.y)*f};
  };

  const effects=drawEffects,impact=impactEffect;
  const reduceMotion=window.matchMedia('(prefers-reduced-motion: reduce)');
  impactEffect=function(x,y,school,...rest){
    impact(x,y,school,...rest);
    const hit=impactEffects.at(-1);
    if(hit)hit.school=school;
  };
  drawEffects=function(t){
    if(map.isTown&&movementPath.length){
      for(const tile of movementPath){
        const p=project(tile.x,tile.y);
        oval(ctx,'#17313cb8',p.x,p.y,5*cam.zoom,3*cam.zoom);
        oval(ctx,'#fff0b4',p.x,p.y,3*cam.zoom,1.6*cam.zoom);
      }
    }
    // Limit decorative load in crowded fights. Do not cull damage indicators or telegraphs.
    if(!reduceMotion.matches){
      const count=onlinePlayers.length>20?5:14;
      ctx.save();
      for(let i=Math.max(0,impactEffects.length-count);i<impactEffects.length;i++){
        const h=impactEffects[i],f=(t-h.born)/h.life;
        if(f<0||f>1||!isVisibleTile(h.x,h.y))continue;
        const p=project(h.x,h.y,17);
        ctx.globalAlpha=1-f;
        glow(p,h.color,25+28*f);
        for(let j=0;j<6;j++){
          const angle=j*Math.PI/3,dx=Math.cos(angle)*f*37,dy=Math.sin(angle)*f*19;
          const x=p.x+dx*cam.zoom,y=p.y+dy*cam.zoom;
          if(h.school==='frost')poly(ctx,h.color,x-3,y,x,y-18*(1-f),x+3,y);
          else if(h.school==='fire')rect(ctx,h.color,x,y-f*33,3,6*(1-f));
          else if(h.school==='shock')line(ctx,h.color,2,p.x,p.y,x-dx*.45,y-9,x,y);
          else rect(ctx,h.color,x,y,3,3);
        }
      }
      ctx.restore();
    }
    effects(t);
  };
})();
