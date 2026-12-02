import {miniature, mix, random, shade} from './board-paint.mjs';
import {signature} from './signature3d.mjs';

// Miniatures use local dimensions in board units. Regional silhouettes
// intentionally differ at thumbnail scale as well as at full resolution.
function stoneSteps(m, x, y, z, w, d, step, count, color) {
  for (let i=0;i<count;i++) m.box(x,y,z+i*step,w-i*2,d-i*2,step,color,shade(color,.15));
}
function flag(m,x,y,z,color) {
  m.round(x,y,z,.50,.45,10,'#8c633b',5);
  const a=[x,y,z+10], b=[x+6,y+.7,z+9.1], c=[x+5.8,y+.6,z+5.5], d=[x,y,z+6.6];
  m.face([a,b,c,d],color,.18); m.face([d,c,b,a],color,.18);
}
// Slender, slightly irregular boards laid over the visible roof planes catch
// the raking light and keep thatch and fired clay distinct at play scale.
function roofRibs(m,x,y,z,w,d,h,color,gap=2.3) {
  for(let xx=-w/2+.65;xx<w/2-.12;xx+=gap) for(const side of [-1,1]) {
    const e=z+.12, ridge=z+h+.12;
    const piece=[[x+xx,y+side*d/2,e],[x+xx+.28,y+side*d/2,e],[x+xx+.28,y,ridge],[x+xx,y,ridge]];
    m.face(piece,color,.07);m.face([...piece].reverse(),color,.07);
  }
}
function temple(m, nation, hue) {
  const stone = /carth/i.test(nation) ? '#e4bf82' : '#f3e2bd';
  stoneSteps(m,0,0,0,31,20,1.3,3,stone);
  m.box(0,0,3.9,17,8,9,shade(stone,-.08));
  for(let i=0;i<6;i++) for(const side of [-1,1]) {
    const x=-12+i*4.8, y=side*6.6;
    m.round(x,y,4,1.23,.95,8.8,stone,7);
    m.box(x,y,12.8,2.7,2.7,1.1,shade(stone,.2));
  }
  m.box(0,0,13.9,28.4,17,2.0,stone);
  m.roof(0,0,15.9,29.4,18.0,4.6,'#b45334');
  roofRibs(m,0,0,15.9,29.4,18,4.6,'#dd9a65',2.1);
  m.box(0,0,20.1,28,1.0,.7,'#e8ae70');
  flag(m,-17,-5,0,hue);
  m.shadow(20,13,1,2);
}
function town(m, theme, nation, hue, grand) {
  if (theme==='revolution') {
    if (nation === 'Oneida Nation') {
      for(const [x,y,l] of [[-3,-3,16],[1,4,14]]) {
        m.box(x,y,0,l,5,3.2,'#946d52');
        m.stepped(x,y,3.2,l,5.4,1.5,l,4.8,'#a27c59');
        m.stepped(x,y,4.7,l,4.8,1.3,l,.8,'#aa845c');
        m.box(x+l/2,y,0,.35,1.9,2.6,'#534433');
      }
    } else {
      for(const [x,y,w,wall] of [[-5,-3,10,'#ba8267'],[5,3,8,'#e0cfaa']]) {
        m.box(x,y,0,w,6,5.5,wall);
        m.roof(x,y,5.5,w+1.2,7.5,3.5,'#60706d');
        m.box(x+w*.25,y-1,5.5,1.5,1.6,4.5,'#a26750');
        m.box(x+2,y+3.1,2,1.4,.4,1.7,'#dbe4ce');
        m.box(x-2,y+3.1,0,1.7,.4,3.1,'#5c4a37');
      }
    }
    m.shadow(14,9);
  } else if (theme==='mediterranean' || theme==='aegean') {
    if (grand && !/persia/i.test(nation)) { temple(m,nation,hue); return; }
    const punic = /carth|persia/i.test(nation);
    for (const [x,y,s] of [[-6,-2,1],[5,2,.86],[-2,6,.62]]) {
      m.box(x,y,0,s*11,s*8,s*7,'#e5c7a1');
      if(punic) {
        m.box(x,y,s*7,s*11.6,s*8.6,s*1.2,'#e8d2b0');
        m.box(x+2*s,y,s*8,s*4,s*4,s*2.2,'#d5ad79');
      } else m.roof(x,y,s*7,12*s,9*s,4*s,'#b4593b');
      if(!punic)roofRibs(m,x,y,s*7,12*s,9*s,4*s,'#dc9768',2.1);
      m.box(x,y+4.02*s,0,2*s,.3,4*s,'#614632');
    }
    m.shadow(15,10);
  } else if (theme==='north-sea') {
    const saxon = /wessex|mercia|saxon/i.test(nation);
    const w=grand?29:20, d=grand?13:10;
    m.box(0,0,.5,w,d,6.4,saxon?'#d4ba8d':'#ac8051');
    for(let x=-w/2+1.0;x<w/2;x+=4) m.box(x,d/2,0,.9,1.3,7,'#5e4a35');
    m.roof(0,0,6.9,w+4,d+4,grand?10:7,saxon?'#bfa05c':'#876746');
    roofRibs(m,0,0,6.9,w+4,d+4,grand?10:7,saxon?'#8e763f':'#b69360',1.75);
    m.box(0,0,grand?16:13,w+5,1.5,1.4,'#654b30');
    m.box(-2,d/2+.1,0,3,.5,4.8,'#493e30');
    if(grand) {
      for(const side of [-1,1]) {
        m.round(side*(w/2+1),0,15,1,.4,4.5,'#9b7345',5);
        m.round(side*(w/2+2),0,18,1.3,.2,2,'#d2a75c',5);
      }
      if(saxon) {
        m.box(-8,-2,7,5,5,11,'#d2bc92');
        m.roof(-8,-2,18,6,6,4,'#786749');
      }
      flag(m,w/2+3,4,0,hue);
    }
    m.shadow(w*.68,d);
  } else if (theme==='silk-road') {
    if (/xiongnu|steppe|nomad/i.test(nation)) {
      for(const [x,y,s] of (grand?[[-8,0,.9],[6,2,1],[-1,-8,.63]]:[[-5,0,1],[6,2,.7]])) {
        m.round(x,y,.5,6.1*s,5.5*s,4.5*s,'#e6d3ac',10);
        m.round(x,y,5*s,6*s,1.3*s,4.6*s,'#d9c498',10);
        m.round(x,y,9.6*s,1.4*s,1.2*s,.6*s,'#70513a',8);
        m.round(x,y,3.5*s,6.0*s,6*s,.7*s,'#a36745',10);
        m.box(x,y+5.3*s,0,2.8*s,1.2*s,3.6*s,'#75543a');
      }
      m.shadow(16,10); return;
    }
    const brick='#b98a5d',wood='#985a3b',roof='#526e69';
    m.stepped(0,0,0,19,15,7,16,12,brick);
    m.box(0,0,7,15,12,1.3,'#e0bd85');
    for(const x of [-6,6]) for(const y of [-4.5,4.5]) m.box(x,y,8.3,1.8,1.8,6.4,wood);
    m.box(0,0,8.3,8,6,5.2,'#ceb483');
    m.stepped(0,0,14.6,23,17,2.1,17,12,roof);
    m.stepped(0,0,16.7,17,12,3.8,10,3,roof,shade(roof,.25));
    m.box(0,0,20.5,12,1.8,1.1,'#ccb080');
    for(const x of [-10,10])for(const y of [-7.4,7.4])m.round(x,y,14.4,.73,.38,2.5,'#a48c61',5);
    if(grand) {
      m.box(-13,2,0,9,3.3,6.5,brick); m.box(12,2,0,8,3.3,6.5,brick);
      for(let x=-16;x<=15;x+=4) if(Math.abs(x)>7) m.box(x,2,6.5,1.8,3.3,1.6,brick);
      flag(m,8,6,7,hue);
    }
    m.shadow(17,12);
  } else if (theme==='andes') {
    const coast=/chim[uú]/i.test(nation);
    const stone=coast?'#dcb47f':'#aaa285';
    if(grand) {
      for(let level=0;level<4;level++) {
        const w=32-level*5, d=23-level*3.6;
        m.stepped(0,0,level*2.7,w,d,2.5,w-.7,d-.5,stone,coast?'#e4c899':'#a5ad69');
      }
    }
    const base=grand?10.6:0;
    for(const [x,y,s] of [[-4,-1,1],[4.6,1.5,.82]]) {
      m.stepped(x,y,base,8*s,7*s,5.5*s,7.4*s,6.6*s,stone);
      if(!coast) m.roof(x,y,base+5.5*s,9*s,8*s,4.7*s,'#a98746');
      else m.box(x,y,base+5.5*s,8.2*s,7.3*s,1*s,'#e5c995');
      m.box(x,y+3.4*s,base,2*s,.5,3.4*s,'#685c46');
    }
    if(grand) flag(m,-13,0,3,hue);
    m.shadow(grand?21:12,grand?13:8);
  } else {
    const stone='#cdbea0', red='#b2563f';
    if(grand) {
      for(let i=0;i<5;i++) {
        const w=28-i*3.8,d=21-i*2.7;
        m.stepped(0,0,i*2.7,w,d,2.4,w-1.3,d-1.0,stone,shade(stone,.17));
      }
      for(const x of [-3.1,3.1]) {
        m.box(x,-.2,13.3,4.8,5.4,4.4,stone);
        m.stepped(x,-.2,17.7,6.1,6.9,1.7,5.1,5.5,red);
        m.box(x,2.55,13.4,1.7,.5,3.0,'#685541');
      }
      for(let i=0;i<10;i++) m.box(0,12-i*.83,0,4.7,1.1,1.2+i*1.1,stone);
      m.shadow(20,13);
    } else {
      for(const [x,y,s] of [[-4,-2,1],[4,2,.88]]) {
        m.box(x,y,0,8*s,6*s,5*s,'#d5bd91');
        m.stepped(x,y,5*s,10*s,8*s,4.5*s,3*s,1.6*s,'#bb985e');
      }
      m.shadow(11,8);
    }
  }
}
function tree(m, theme, palette, rand) {
  const trunk='#634a31', n=rand(), h=10+rand()*9;
  m.round(0,0,.15,1.1,.73,h*.62,trunk,6);
  if (theme==='north-sea' || (theme==='andes' && n<.18)) {
    for(let j=0;j<4;j++) {
      const r=(h*.32)*(1-j*.18);
      m.round(0,0,h*(.13+j*.17),r,.13,h*(.50-j*.05),shade(palette,j*.075),7,1,j*.51);
    }
  } else if ((theme==='mediterranean' || theme==='aegean') && n<.45) {
    m.round(0,0,h*.2,1.2,2.7,h*.21,palette,7);
    m.round(0,0,h*.41,2.7,1.8,h*.52,shade(palette,.04),7);
    m.round(0,0,h*.93,1.8,.12,h*.34,shade(palette,.08),7);
  } else if (theme==='silk-road' && n<.32) {
    m.round(0,0,h*.19,2.1,3.0,h*.39,palette,6);
    m.round(0,0,h*.58,3,.35,h*.49,shade(palette,.1),6);
  } else if (theme==='mexico' && n<.27) {
    for(let i=0;i<7;i++) {
      const a=i*Math.PI*2/7, dx=Math.cos(a),dy=Math.sin(a);
      const o=[0,0,h*.92], left=[dx*3-dy*1.65,dy*3+dx*1.65,h*1.04], tip=[dx*7,dy*7,h*.73], right=[dx*3+dy*1.65,dy*3-dx*1.65,h*1.04];
      m.face([o,right,tip,left],shade(palette,i*.012)); m.face([left,tip,right,o],palette);
    }
  } else {
    for(const [dx,dy,sz] of [[-3,1,.85],[3.6,1.8,.79],[0,-2.5,1]]) {
      const r=(4.3+rand()*1.8)*sz, z=h*.35+(sz===1?2.0:0);
      const c=mix(palette,'#c6c25c',rand()*.25);
      m.round(dx,dy,z,r*.57,r,r*.79,c,7,.87,.4);
      m.round(dx,dy,z+r*.79,r,r*.21,r*.76,shade(c,.08),7,.87,.4);
    }
  }
  m.shadow(h*.36,h*.22,2,2);
}
function rock(m,tone,r,rand,snow=false,low=false) {
  const sides=8, twist=rand()*.8, h=r*(low?.24+rand()*.34:.82+rand()*.65);
  const peak=[r*(rand()-.48)*.88,r*(rand()-.5)*.61,h];
  const rim=[],upper=[],summit=[];
  for(let i=0;i<sides;i++) {
    const a=i*Math.PI*2/sides+twist, distance=r*(.76+.3*rand());
    const x=Math.cos(a)*distance,y=Math.sin(a)*distance*.74;
    rim.push([x,y,-.5]);
    upper.push([x*.56+peak[0]*.4,y*.56+peak[1]*.4,h*(.38+rand()*.22)]);
    summit.push([x*.17+peak[0]*.84,y*.17+peak[1]*.84,h*(.78+rand()*.21)]);
  }
  for(let i=0;i<sides;i++){
    const j=(i+1)%sides, stone=shade(tone,rand()*.31-.16);
    m.face([rim[i],rim[j],upper[j]],stone);
    m.face([rim[i],upper[j],upper[i]],shade(stone,.04));
    m.face([upper[i],upper[j],summit[j]],snow?'#cdd9d0':shade(stone,.08));
    m.face([upper[i],summit[j],summit[i]],snow?'#e7e8d4':shade(stone,.17));
    m.face([summit[i],summit[j],peak],snow?'#f2f0da':shade(stone,.19));
  }
  m.shadow(r*.9,r*.68);
}

export function makeScenery(map,heightAt,theme,land) {
  const result=[];
  const anchors=new Set((map.starts?.[4] || []).map(s=>s.capital));
  const foliage={aegean:'#69824a',revolution:'#487346','mediterranean':'#48643b','north-sea':'#295b46','silk-road':'#77833f',andes:'#427440',mexico:'#2d793f'}[theme];
  function item(x,y,s,r,create,base=heightAt(x,y)) {
    const m=miniature(x,y,base,s,r);
    create(m); result.push(m);
  }
  for(const r of map.territories) {
    const rand=random(map.id+'/'+r.id+'/props'), p=r.polygon;
    function place(corner,fraction=.62) {
      const v=p[corner%p.length];
      return [r.x+(v[0]-r.x)*fraction,r.y+(v[1]-r.y)*fraction];
    }
    const nation=r.nation||r.area||'', hue=r.nationColor||'#b97542';
    const hero=anchors.has(r.id);
    if(hero || ['town','port'].includes(r.terrain)) {
      const [x,y]=place((r.column+r.row)%3===0?0:2,.51);
      const angle=rand()<.5?-.48-rand()*.19:.26+rand()*.31;
      item(x,y,hero?1.18:.96,angle,m=>{
        if(hero && signature(m,theme,nation,hue))return;
        town(m,theme,nation,hue,r.terrain==='town'&&rand()<.24);
      });
      if(hero) {
        const [x2,y2]=place(7,.75); item(x2,y2,.83,-.61,m=>town(m,theme,nation,hue,false));
      }
    }
    let count=r.terrain==='forest'?21:r.terrain==='marsh'?8:['desert','ridge'].includes(r.terrain)?2:6;
    if(theme==='andes'&&r.terrain==='terrace') count=4;
    const first=3+Math.floor(rand()*4),second=(first+2+Math.floor(rand()*3))%8;
    for(let i=0;i<count;i++) {
      const c=i%4<2?first:i%4===2?second:(first+1)%8, [x,y]=place(c,.43+rand()*.37);
      if((hero||r.terrain==='town')&&c<3) continue;
      const s=(.64+rand()*.66)*(r.terrain==='forest'?1.29:1.02);
      item(x+(rand()-.5)*16,y+(rand()-.5)*11,s,rand()*2,m=>tree(m,theme,shade(foliage,rand()*.19-.08),rand));
    }
    if(r.terrain==='ridge'||(r.terrain==='desert'&&rand()<.35)) {
      for(let i=0;i<4;i++) {
        const [x,y]=place((i+7)%8,.54+rand()*.12);
        const size=i===0 ? 18+rand()*10 : 8+rand()*11;
        item(x+(rand()-.5)*6,y+(rand()-.5)*5,1,rand()*2,m=>rock(m,theme==='andes'?'#808780':'#9c947d',size,rand,theme==='andes'&&i<2));
      }
    }
  }
  // A broken stone skirt and occasional wooden landing connect the terrain
  // tiles to their water or desert base. They are scenic, never new routes.
  for(const t of land) {
    const {r}=t,rand=random(map.id+r.id+'/coast');
    let docked=false;
    for(const e of t.runs.filter(e=>e.coast)){
      const a=e.world[0],b=e.world.at(-1),dx=b[0]-a[0],dy=b[1]-a[1],length=Math.hypot(dx,dy)||1,nx=dy/length,ny=-dx/length;
      const middle=e.world[Math.floor(e.world.length/2)],x=middle[0],y=middle[1];
      const nearRim=(wx,wy)=>wx<36||wx>963||wy<31||wy>619;
      if(nearRim(x,y))continue;
      if(!docked&&theme!=='silk-road'&&r.terrain==='port'&&rand()>.44){
        const angle=Math.atan2(ny,nx),z=2.8;
        item(x,y,1,angle,m=>{
          m.box(3,0,z,11.5,3.7,1,'#ad8556');
          for(let i=-1;i<9;i+=1.6)m.box(i,0,z+1,.24,3.7,.24,'#d1ad76');
          for(const i of [1,7.4])for(const j of [-1.6,1.6])m.round(i,j,0,.44,.38,z+2.3,'#795a3b',5);
        },0);docked=true;
      } else if(rand()<.58) {
        const n=2+Math.floor(rand()*4);
        for(let i=0;i<n;i++){
          const f=rand()*.86+.08,off=1.5+rand()*8,wx=a[0]+dx*f+nx*off,wy=a[1]+dy*f+ny*off;
          if(nearRim(wx,wy))continue;
          item(wx,wy,1,rand()*2,m=>rock(m,theme==='mediterranean'?'#b3a481':'#8e9788',2+rand()**2*6,rand,false,true),.33);
        }
      }
    }
  }
  for(const b of map.barriers||[]) {
    if(!b.points?.length || !['wall','ridge'].includes(b.kind)) continue;
    const rand=random(map.id+b.from+b.to), pp=b.points;
    for(let k=1;k<pp.length;k++){
      const [ax,ay]=pp[k-1],[bx,by]=pp[k], len=Math.hypot(bx-ax,by-ay), n=Math.max(1,Math.round(len/14));
      for(let i=0;i<n;i++) {
        const f=(i+.5)/n, x=ax+(bx-ax)*f,y=ay+(by-ay)*f;
        if(b.kind==='ridge') {
          const bend=(rand()-.5)*7,px=x-(by-ay)/len*bend,py=y+(bx-ax)/len*bend;
          item(px,py,1,rand()*2,m=>rock(m,theme==='andes'?'#7f8a7f':'#9b9179',6+rand()*10,rand,theme==='andes'&&rand()<.25));
        }
        else item(x,y,1,Math.atan2(by-ay,bx-ax),m=>{
          const color=theme==='north-sea'?'#97774c':'#b19b78';
          m.box(0,0,0,len/n+1,3.6,4.5,color);
          for(let l=-.34;l<=.35;l+=.34) m.box(l*len/n,0,4.5,1.7,3.6,1.25,color);
          if(i===0) m.box(0,0,0,4,5,7,shade(color,.13));
          m.shadow(len/n*.6,3,0,1.5);
        });
      }
    }
  }
  return result.sort((a,b)=>a.sortKey-b.sortKey);
}

export function vessel(x,y,theme,scale,rotation=0) {
  const m=miniature(x,y,1,scale,rotation);
  const hull='#865638', rim='#cf9a5f';
  const outline=[[-12,0],[-7,-3.3],[5,-3.6],[11,0],[5,3.6],[-7,3.3]];
  const lower=outline.map(([a,b])=>[a*.85,b*.63,.2]);
  const upper=outline.map(([a,b])=>[a,b,2.9+Math.pow(Math.abs(a)/13,4)*2.6]);
  for(let i=0;i<6;i++) {
    const j=(i+1)%6;m.face([lower[i],lower[j],upper[j],upper[i]],hull);
  }
  m.face(upper,rim);
  for(let i=-5;i<=6;i+=2.3) m.box(i,0,3.1,.55,5,.4,'#825b3a');
  m.round(0,0,3.1,.6,.4,11.5,'#6c523e',6);
  if(['north-sea','mediterranean','aegean','revolution'].includes(theme)) {
    const colors=theme==='north-sea'?['#bb5748','#e2c99d']:['#eee2be','#e5d5a9'];
    for(let i=0;i<6;i++) {
      const left=-5.5+i*1.8,right=left+1.8;
      const curve=t=>(1-Math.pow(t/6,2))*1.55;
      const points=[[left,curve(left),13.8],[right,curve(right),13.8],[right+.65,curve(right)+.7,6.1],[left+.65,curve(left)+.7,6.1]];
      m.face(points,colors[i%2],.05);m.face([...points].reverse(),colors[i%2],.05);
    }
  }
  return m;
}
