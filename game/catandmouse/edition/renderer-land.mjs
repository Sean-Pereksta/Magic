import * as T from './three.module.js';

const TAU = Math.PI * 2;
const hash = (x,z) => {
  let n = Math.imul(x, 1597334677) ^ Math.imul(z, 3812015801);
  n = Math.imul(n ^ n >>> 16, 2246822519);
  return ((n ^ n >>> 13) >>> 0) / 4294967296;
};
const palettes = {
  'grand-mill': ['#bd8957','#785238','#4c3229','#b47b47','#d69343','#5d835c'],
  pantry:       ['#c5af90','#887363','#654637','#a0644a','#bf4232','#93995a'],
  manor:        ['#a57450','#705045','#483037','#946442','#9b3854','#446e70'],
  underground:  ['#739794','#4f7471','#304959','#54858a','#13e7cf','#66ac9b'],
  winter:       ['#bbcdda','#80a2b1','#4b5065','#967365','#34749c','#63988c'],
};
const light = new T.Color();
const tint = (color, k) => light.set(color).multiplyScalar(k);

// Grain, bevels and mortar are authored once per swatch, then shared by instances.
function swatch(kind) {
  const canvas = document.createElement('canvas');
  canvas.width = canvas.height = 128;
  const ctx = canvas.getContext('2d');
  const wood = kind === 'wood', stone = kind === 'stone';
  ctx.fillStyle = wood || stone ? '#7c7674' : '#eee';
  ctx.fillRect(0,0,128,128);
  if (wood || stone) {
    const h = wood ? 32 : 64, w = wood ? 128 : 64;
    for (let y=0; y<128; y+=h) for (let x=stone && y ? -32 : 0; x<128; x+=w) {
      ctx.fillStyle = hash(x,y) > .5 ? '#e1e0df' : '#eceae8';
      ctx.fillRect(x+1,y+1,w-2,h-2);
      ctx.fillStyle = '#ffffffad';
      ctx.fillRect(x+2,y+1,w-4,2);
      ctx.fillStyle = '#21150430';
      ctx.fillRect(x+2,y+h-3,w-4,2);
      if (wood) {
        for (let i=0;i<10;i++) {
          const v = y+4+21*hash(y,i);
          ctx.beginPath(); ctx.moveTo(0,v);
          ctx.bezierCurveTo(35,v+5*hash(i,y),74,v-5*hash(i+4,y),128,v);
          ctx.strokeStyle = i%2 ? '#68433026' : '#ffffff66';
          ctx.stroke();
        }
        for (const u of [6,121]) {
          ctx.beginPath(); ctx.arc(u,y+8,1.6,0,TAU); ctx.fillStyle='#4a3d38ab'; ctx.fill();
        }
      }
    }
  } else if (kind === 'carpet') {
    for(let r=60;r>8;r-=7) {
      ctx.strokeStyle = r%2 ? '#35222b55' : '#fff1c855';
      ctx.beginPath(); ctx.moveTo(64-r,64); ctx.lineTo(64,64-r);
      ctx.lineTo(64+r,64); ctx.lineTo(64,64+r); ctx.closePath(); ctx.stroke();
    }
  }
  for(let i=0;i<1350;i++) {
    ctx.fillStyle=i%2 ? '#ffffff40' : '#5139341a';
    ctx.fillRect(hash(i,8)*128,hash(i,7)*128,kind==='water' ? 12 : 1+hash(i,9),1);
  }
  const texture = new T.CanvasTexture(canvas);
  texture.colorSpace = T.SRGBColorSpace;
  texture.anisotropy = 2;
  return texture;
}

// Sparse view-local batches keep a 224-tile map from multiplying mesh count.
export class Props {
  constructor(scene) {
    this.scene=scene;
    this.groups=new Map();
    this.pose = new T.Object3D();
    this.geometries = {
      box:new T.BoxGeometry(), drum:new T.CylinderGeometry(.5,.5,1,12),
      head:new T.IcosahedronGeometry(.5,1), cone:new T.ConeGeometry(.5,1,7),
      ring:new T.TorusGeometry(.5,.05,5,36), floor:new T.PlaneGeometry().rotateX(-Math.PI/2),
    };
    this.solid=new T.MeshLambertMaterial({flatShading:true});
    this.glow=new T.MeshBasicMaterial();
    this.surfaces=new Map();
    this.factor=1;
    this.lamps=[];
    this.wheels=[];
  }

  begin() {
    for(const group of this.groups.values()) group.used=0;
    this.lamps.length=this.wheels.length=0;
    this.factor=1;
  }
  item(kind,x,y,z,w,h,d,color,rx=0,ry=0,rz=0) {
    let group=this.groups.get(kind);
    if (!group) {
      const shape=this.geometries[kind] || (kind==='light' ? this.geometries.box : this.geometries.floor);
      let material=kind==='light' ? this.glow : this.solid;
      if (shape === this.geometries.floor) {
        material=new T.MeshLambertMaterial({map:swatch(kind)});
        this.surfaces.set(kind,material);
      }
      group={shape,material,used:0};
      this.groups.set(kind,group);
    }
    let mesh = group.mesh;
    if (!mesh || group.used===mesh.instanceMatrix.count) {
      mesh=new T.InstancedMesh(group.shape,group.material,group.used ? group.used*2 : 128);
      mesh.frustumCulled=false;
      mesh.receiveShadow=true;
      mesh.castShadow=kind==='box' || kind==='cone';
      mesh.instanceMatrix.setUsage(T.DynamicDrawUsage);
      if (group.mesh) {
        mesh.instanceMatrix.array.set(group.mesh.instanceMatrix.array);
        mesh.setColorAt(0,light);
        mesh.instanceColor.array.set(group.mesh.instanceColor.array);
        this.scene.remove(group.mesh);
        group.mesh.dispose();
      }
      group.mesh=mesh;
      this.scene.add(mesh);
    }
    const pose=this.pose;
    pose.position.set(x,y,z);
    pose.rotation.set(rx,ry,rz);
    pose.scale.set(w,h,d);
    pose.updateMatrix();
    mesh.setMatrixAt(group.used,pose.matrix);
    mesh.setColorAt(group.used++,tint(color,this.factor));
  }
  box(...args) { this.item('box',...args); }
  end() {
    for(const {mesh,used} of this.groups.values()) {
      mesh.count=used;
      if (!used) continue;
      mesh.instanceMatrix.needsUpdate=true;
      mesh.instanceColor.needsUpdate=true;
    }
  }
  dispose() {
    for(const group of this.groups.values()) {
      this.scene.remove(group.mesh);
      group.mesh.dispose();
    }
    this.solid.dispose(); this.glow.dispose();
    for(const g of Object.values(this.geometries)) g.dispose();
    for(const m of this.surfaces.values()) { m.map.dispose(); m.dispose(); }
  }

  lantern(x,y,z,s=1,color='#ffbf54') {
    this.box(x,y+.28*s,z,.25*s,.045*s,.25*s,'#352a23');
    this.box(x,y,z,.22*s,.05*s,.22*s,'#382f29');
    this.item('light',x,y+.14*s,z,.16*s,.23*s,.16*s,color);
    this.item('cone',x,y+.36*s,z,.32*s,.15*s,.32*s,'#6b4633');
    for(const a of [-.085,.085]) for(const b of [-.085,.085])
      this.box(x+a*s,y+.14*s,z+b*s,.018*s,.24*s,.018*s,'#503423');
    this.lamps.push({x,z,y:y+.14*s,color});
  }
  barrel(x,y,z,s=1) {
    this.item('drum',x,y+.44*s,z,.78*s,.87*s,.78*s,'#945127');
    for (const h of [.1,.68,.87])
      this.item('drum',x,y+h*s,z,.81*s,.07*s,.81*s,'#57443c');
    this.item('drum',x,y+.905*s,z,.68*s,.025*s,.68*s,'#d69451');
  }
  crate(x,y,z,s) {
    const pine='#d3954c', dark='#65402b';
    this.box(x,y+.46*s,z,.95*s,.91*s,.95*s,'#995b32');
    for(const j of [-1,1]) {
      this.box(x,y+(.44+j*.398)*s,z,1.01*s,.09*s,1.01*s,pine);
      for(const k of [-1,1])this.box(x+.45*j*s,y+.45*s,z+.45*k*s,.115*s,.91*s,.115*s,pine);
      this.box(x+.48*j*s,y+.46*s,z,.082*s,.092*s,1.11*s,pine,.72);
      this.box(x,y+.46*s,z+.48*j*s,1.11*s,.092*s,.082*s,pine,0,0,.72);
      this.box(x+.28*j*s,y+.913*s,z,.042*s,.021*s,.99*s,dark);
    }
    this.box(x,y+.926*s,z,1.18*s,.052*s,.132*s,pine,0,.72);
  }
  sack(x,y,z,s,side) {
    const fabric=side?'#cfa269':'#dfbf84';
    this.item('head',x,y+.345*s,z,.78*s,.88*s,.68*s,fabric,0,.33,side?.22:-.15);
    this.item('head',x,y+.15*s,z,.84*s,.38*s,.73*s,fabric);
    this.item('drum',x,y+.707*s,z,.32*s,.086*s,.25*s,'#74422a');
    this.item('cone',x,y+.805*s,z,.51*s,.2*s,.51*s,fabric,Math.PI);
    this.item('drum',x,y+.907*s,z,.37*s,.042*s,.37*s,'#e4a538');
    for(let n=0;n<5;n++) this.item('head',x+.12*s*Math.cos(n*1.25),y+.947*s,z+.11*s*Math.sin(n*1.25),.084*s,.085*s,.114*s,'#ffda73');
  }
  wheel(x,y,z,s,a,side=false) {
    const shape=(kind,u,v,d,w,h,depth,color,rx,ry,rz)=>{
      if(side) this.item(kind,x+d,y+v,z-u,w,h,depth,color,rx,Math.PI/2,rz);
      else this.item(kind,x+u,y+v,z+d,w,h,depth,color,rx,ry,rz);
    };
    for(const offset of [-.18,.18])
      shape('ring',0,0,offset*s,1.95*s,1.95*s,1.3*s,'#ba7040');
    for(let i=0;i<12;i++) {
      const rot=a+i*TAU/12;
      if(i<6) shape('box',0,0,0,s*1.96,.08*s,.16*s,'#945427',0,0,rot);
      shape('box',Math.cos(rot)*s,Math.sin(rot)*s,0,.22*s,.09*s,.52*s,'#e6aa5a',0,0,rot+.2);
      shape('drum',Math.cos(rot)*s*.96,Math.sin(rot)*s*.96,.27*s,.08*s,.07*s,.08*s,'#f8c774',Math.PI/2);
    }
    shape('drum',0,0,0,.4*s,.75*s,.4*s,'#4d3934',Math.PI/2);
    shape('drum',0,0,.4*s,.24*s,.08*s,.24*s,'#d0995c',Math.PI/2);
  }
  pennant(x,y,z,s,color) {
    this.box(x,y+.65*s,z,.045*s,1.3*s,.045*s,'#775331');
    this.item('head',x,y+1.32*s,z,.12*s,.12*s,.12*s,'#f4c373');
    this.box(x+.23*s,y+1.2*s,z,.58*s,.035*s,.05*s,'#e2b678');
    this.box(x+.25*s,y+.85*s,z,.4*s,.7*s,.03*s,color);
    this.box(x+.25*s,y+.5*s,z,.278*s,.278*s,.03*s,color,0,0,Math.PI/4);
    this.box(x+.25*s,y+.86*s,z+.022*s,.18*s,.18*s,.02*s,'#ffce7f',0,0,Math.PI/4);
  }
}

// The cutaway only lowers the visual shell. Pathing and line of sight never use it.
export function terrain(batch,board,bounds,low) {
  const {map,state,camera}=board;
  const {size,tiles,theme}=map;
  const [floor,shade,wall,trim,flag,green]=palettes[theme] || palettes['grand-mill'];
  const snow=theme==='winter', cave=theme==='underground', kitchen=theme==='pantry';
  const simple=board.tileX<18, mill=theme==='grand-mill';
  const cell=(x,z)=>tiles[z]?.[x];
  const open=(x,z)=>cell(x,z) && !['#','~'].includes(cell(x,z));
  batch.begin();
  for(let z=bounds.top;z<=bounds.bottom;z++) for(let x=bounds.left;x<=bounds.right;x++) {
    const i=z*size+x, visible=state.visible?.[i] ?? true;
    if (!visible && !state.explored?.[i]) continue;
    const tile=tiles[z][x], seed=hash(x,z);
    batch.factor=(visible ? 1 : .19) * (.91+.15*seed);
    if (tile==='#') {
      const north=open(x,z-1), south=open(x,z+1), west=open(x-1,z), east=open(x+1,z);
      const edge=north||south||west||east;
      const isolated=(north+south+west+east)>=3;
      const near=(x-camera.x)**2+(z-camera.y)**2<7;
      const cut=near || (north && board.cos>0) || (south && board.cos<0) ||
        (west && board.sin>0) || (east && board.sin<0);
      const height=isolated ? .18 : cut ? .31 : edge ? 1.35 : .91;
      batch.box(x,height/2-.03,z,1,height+.06,1,wall);
      batch.box(x,height,z,.985,.11,.985,snow ? '#d5ebf1' : edge ? trim : shade);
      if(!edge || !visible) continue;
      const gear=mill&&!cut&&(south||east)&&((x+z)%8===1);
      if(gear && !simple)batch.wheels.push({x:x+(south?0:.41),y:height+.06,z:z+(south?.41:0),side:!south});
      if(isolated || (cut && (x+z)%3!==0)) {
        const s=isolated?.84:.62;
        if(cave) {
          batch.item('head',x,height+.23,z,.92,.54,.79,green);
          for(let k=-1;k<=1;k++)
            batch.item('cone',x+k*.2,height+.56,z,.24,.53+.18*k,.27,flag,0,0,-.38*k);
        } else if (seed<.33) {
          batch.crate(x,height+.066,z,s*.93);
          if(isolated)batch.lantern(x+.16,height+.12+s*.85,z+.16,1.04);
        } else if(seed<.64) {
          batch.barrel(x-.12,height+.06,z-.12,s*.89);
          if(!low)batch.sack(x+.23,height+.068,z+.19,s*.67,false);
        } else {
          batch.sack(x-.12,height+.066,z-.11,s,true);
          batch.sack(x+.21,height+.066,z+.21,s*.61,false);
        }
        continue;
      }
      if(simple) continue;
      if ((x+z)%3===0 || gear) {
        batch.box(x,height*.5,z,.87,height+.2,.87,wall);
        batch.box(x,height+.13,z,.97,.12,.97,trim);
        for(const sign of [-1,1]) {
          batch.box(x+sign*.395,height/2,z,.105,height+.26,1.02,'#a76b3f');
          batch.box(x,height/2,z+sign*.395,1.02,height+.26,.105,'#a76b3f');
          batch.box(x,height*.5+height*.34*sign,z,1.05,.135,1.05,'#503d36');
        }
      } else {
        for (const fraction of [.3,.68])
          batch.box(x,height*fraction,z,1.003,.055,1.003,trim);
      }
      for(let j=0;j<2;j++)
        batch.item('head',x-.32+.64*j,height+.061,z+.25,.073,.05,.073,'#e1a765');
      if(gear) continue;
      if ((x+z)%5===0 || (cut && seed<.35)) {
        const a=south?0:east?.49:west?-.49:0, b=south?.49:east||west?0:-.49;
        const y=height+.7;
        batch.box(x,y-.25,z,.11,1.18,.11,'#714022');
        batch.box(x+a*.54,y+.28,z+b*.54,Math.abs(a)*1.35+.13,.12,Math.abs(b)*1.35+.13,'#b9804d');
        batch.box(x+a,y+.1,z+b,.045,.32,.045,'#3a2722');
        batch.lantern(x+a,y-.43,z+b,1.38,cave?'#5cfff3':'#ffb55b');
      } else if((x+z)%8===2) batch.pennant(x-.18,height+.12,z,.92,flag);
      else if (theme==='manor' && south) {
        for(let n=0;n<6;n++) {
          const h=.38+.18*hash(x+n,z);
          batch.box(x-.39+n*.15,.4+h*.5,z+.505,.126,h,.11,[flag,green,'#886041'][n%3]);
          batch.box(x-.39+n*.15,.5,z+.57,.125,.034,.02,'#dfb25f');
        }
        batch.box(x,.36,z+.43,.99,.09,.33,trim);
      } else if (snow && seed<.47) {
        for(let j=0;j<3;j++) {
          const w=.91-.18*j;
          batch.item('cone',x,height+.4+j*.28,z,w,.83,w,'#366256');
          batch.item('cone',x,height+.5+j*.28,z,w*.85,.73,w*.85,'#e6f5ff');
        }
      } else if (cave && seed<.55) {
        for(let j=0;j<4;j++){
          const u=hash(x+j,z), v=hash(x,z+j);
          batch.item('drum',x+u*.6-.3,height+.21,z+v*.6-.3,.06,.33,.06,'#b9d5b2');
          batch.item('head',x+u*.6-.3,height+.35,z+v*.6-.3,.25,.18,.25,flag);
        }
      } else if(kitchen && seed<.55) batch.barrel(x,height+.08,z,.83);
      else if(mill) {
        const top=height+((x+z)%3===0?.19:.066);
        if(seed<.22) batch.sack(x,top,z,.83,true);
        else if(seed<.38) batch.crate(x,top,z,.81);
        else if(seed<.55) batch.barrel(x,top,z,.77);
        else if(!cut) {
          const side=south||north;
          const d=south||east?.517:-.517;
          batch.box(x+(side?0:d),height/2,z+(side?d:0),side?1.41:.08,.125,side?.08:1.41,'#aa6738',side?0:.91,0,side?.91:0);
        }
      }
      continue;
    }
    const surface=map.surface(x,z);
    const deck=map.deck(x,z);
    if(deck){
      const {height:h,dx,dy}=deck;
      const ax=-Math.atan(dy),az=Math.atan(dx);
      batch.box(x,h/2-.125,z,.998,h+.025,.998,'#523322');
      batch.item('box',x,h-.055,z,Math.hypot(1,dx),.1,Math.hypot(1,dy),'#725033',ax,0,az);
      batch.item('wood',x,h,z,Math.hypot(1,dx),1,Math.hypot(1,dy),snow?'#c9d2db':'#ca9862',ax,0,az);
      if(visible&&!simple)for(const side of [-1,1]){
        const xx=x+(dy?side*.44:0),zz=z+(dy?0:side*.44);
        batch.item('head',xx,h+.011,zz,.07,.042,.07,'#523b2a');
      }
      continue;
    }
    const water=tile==='~'||surface==='water';
    const carpet=surface==='carpet', flour=surface==='flour';
    const material=water ? 'water' : carpet ? 'carpet' : (snow || surface==='snow') ? 'snow' :
      (kitchen||cave||tile===':') ? 'stone' : 'wood';
    const color=water ? (tile==='~' ? '#175460' : '#3d9e9e') : carpet ? flag : flour ? '#c89e68' : tile===':' ? shade : floor;
    if(mill){
      batch.factor*=.82+.16*Math.sin((x+z)*.72)+.062*Math.sin((3*x-z)*1.16);
      if(flour) batch.factor*=.95+seed*.18;
    }
    if(!water && (cell(x-1,z)==='#'||cell(x,z-1)==='#')) batch.factor*=.77;
    batch.item(material,x,0,z,1.002,1,1.002,color);
    if(!visible || simple) continue;
    const room=map.roomAt(x,z);
    if(room && mill && !water) {
      const u=x-room.cx,v=z-room.cy;
      if(Math.abs(u)===3||Math.abs(v)===3){
        const side=(Math.abs(u)===3);
        batch.box(x,.011,z,side?.12:1,.011,side?1:.12,'#845532');
        batch.box(x,.021,z,side?.035:1,.009,side?1:.035,'#d89e57');
        if((x+z)%2===0) batch.item('drum',x,.03,z,.125,.027,.125,'#774c31');
      }
      if(!u&&!v){
        for(const r of [2.05,2.22]) batch.item('ring',x,.012,z,r,r,.26,'#865731',Math.PI/2);
        for(let a=0;a<6;a++)batch.box(x,.015,z,1.96,.012,.047,'#885e37',0,a*Math.PI/6);
        batch.item('drum',x,.02,z,.49,.023,.49,'#67462a');
        batch.item('drum',x,.033,z,.28,.018,.28,'#d2a662');
      }
      const edgeX=cell(x-1,z)==='#' ? -.4 : cell(x+1,z)==='#' ? .4 : 0;
      const edgeZ=cell(x,z-1)==='#' ? -.4 : cell(x,z+1)==='#' ? .4 : 0;
      if(edgeX||edgeZ) {
        if(!low && seed<.32) batch.sack(x+edgeX*.87,.016,z+edgeZ*.87,.44,true);
        for(let j=0;j<(low?3:9);j++) {
          const a=hash(x+j+7,z),b=hash(x,z+j+6);
          batch.box(x+edgeX*.73+a*.56-.28,.031,z+edgeZ*.73+b*.56-.28,.05+.12*b,.026,.037,'#f7bf6c',0,a*4);
        }
      }
    }
    if(water) {
      if(seed>.62) batch.box(x,.009,z+seed-.68,.13+seed*.24,.012,.026,'#b2e4da');
    } else if (seed<.11 || flour) {
      for(let j=0;j<3;j++) {
        const u=hash(x+j,z+9), v=hash(x,z+j);
        batch.box(x+u*.85-.4,.014,z+v*.84-.4,.055+.1*v,.017,.025,flour?'#fff1d0':snow?'#fbffff':'#ce9c58',0,u*4);
      }
    }
    if(!water && seed>.69 && (cell(x+1,z)==='#'||cell(x,z+1)==='#')) {
      const dx=cell(x+1,z)==='#' ? .38 : 0, dz=dx ? 0 : .38;
      for(let j=0;j<4;j++)
        batch.item('cone',x+dx+.04*j-.08,.09,z+dz,.055,.12+hash(x+j,z)*.23,.04,green,0,0,.6-.36*j);
    }
  }
  batch.end();
}
