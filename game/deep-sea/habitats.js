/* Seeded bathymetry and benthic life for Deep Sea. Y is elevation, in game units. */
(() => {
  'use strict';
  const TAU = 2 * Math.PI;
  const clamp = (x, lo, hi) => Math.max(lo, Math.min(hi, x));
  const mix = (a, b, t) => a + (b - a) * t;
  const smooth = (a, b, x) => {
    const t = clamp((x - a) / (b - a), 0, 1);
    return t * t * (3 - 2 * t);
  };
  const rgb = hex => [hex >> 16, hex >> 8 & 255, hex & 255].map(c => c / 255);
  const zones = {};
  function zone(id, name, water, ground, light) {
    zones[id] = Object.freeze({id, name, water:rgb(water), ground:rgb(ground), light:rgb(light)});
  }
  zone('reef', 'Coral Gardens', 0x157f90, 0xc7af83, 0xc8ffeb);
  zone('kelp', 'Giant Kelp Forest', 0x225f55, 0x677f52, 0xd7ee99);
  zone('wreck', 'Sable Wrecks', 0x285667, 0x888272, 0xb4e4e8);
  zone('cathedral', 'Glass Sponge Cathedral', 0x233c68, 0x706e90, 0xbccdfb);
  zone('vents', 'Black Smoker Field', 0x273d49, 0x514a4b, 0xe7aea0);
  zone('trench', 'Lantern Trench', 0x121d40, 0x414665, 0x7baee7);
  const zoneIds = Object.freeze(Object.keys(zones));
  zone('brine', 'Brine Hollows', 0x133841, 0x727c70, 0x96e3cd);
  zone('ossuary', 'Leviathan Ossuary', 0x30233b, 0x796563, 0xd1a5cc);
  zone('rift', 'Basalt Rift', 0x152535, 0x484e5e, 0x8ebfe6);
  const frontierIds = Object.freeze(['brine','ossuary','rift']);
  const CORE_RADIUS=2350, TIER_WIDTH=750, FIRST_RING=2880;
  Object.freeze(zones);

  function hash(n) {
    n = Math.imul(n ^ n >>> 16, 0x7feb352d);
    n = Math.imul(n ^ n >>> 15, 0x846ca68b);
    return (n ^ n >>> 16) >>> 0;
  }
  function randomStream(seed) {
    let n = seed >>> 0;
    return () => { n = (n + 0x9e3779b9) >>> 0; return hash(n) / 4294967296; };
  }
  let cachedMap;
  function mapFor(seed) {
    seed >>>= 0;
    if (cachedMap && cachedMap.seed === seed) return cachedMap;
    const random = randomStream(seed), angle = random()*TAU;
    const deepAngle = angle + 1.25 + random()*.8;
    cachedMap = {
      seed, phase:random()*TAU, phase2:random()*TAU,
      ax:Math.cos(angle), az:Math.sin(angle), bx:Math.cos(deepAngle), bz:Math.sin(deepAngle),
      reefEnd:150 + random()*42, shelfEnd:490 + random()*110, slopeEnd:1310 + random()*150,
      landmarks:Object.create(null), offshoreMarkers:new Map()
    };
    return cachedMap;
  }
  function basinRadius(x, z, m) {
    const r = Math.sqrt(x*x + z*z);
    return r + Math.min(r/360, 1) * (Math.sin(x*.0067 + z*.002 + m.phase)*43
      + Math.cos(z*.0053 - x*.0012 + m.phase2)*32);
  }
  function cellValue(x,z,seed){
    return hash(seed ^ Math.imul(x,73856093) ^ Math.imul(z,19349663))/4294967296;
  }
  function noise(x,z,seed){
    const ix=Math.floor(x),iz=Math.floor(z),tx=smooth(0,1,x-ix),tz=smooth(0,1,z-iz);
    return mix(mix(cellValue(ix,iz,seed),cellValue(ix+1,iz,seed),tx),
      mix(cellValue(ix,iz+1,seed),cellValue(ix+1,iz+1,seed),tx),tz);
  }
  function offshoreField(x,z,m){
    const warp=noise(x/970,z/970,m.seed);
    const bearing=Math.atan2(x,z),radius=Math.hypot(x,z);
    // Folded strata drift across navigation contours. A continuing swim encounters
    // alternating salt deposits, exposed fossil beds and volcanic crust at any bearing.
    const band=(radius-FIRST_RING)/TIER_WIDTH + m.phase + .79*Math.sin(bearing*3+m.phase)
      + .46*Math.cos(bearing*5+m.phase2) + .30*(warp-.5);
    const start=Math.floor(band), phase=((start%3)+3)%3, blend=smooth(.25,.75,band-start);
    const layers=[-.83,0,.83], substrate=mix(layers[phase],layers[(phase+1)%3],blend);
    return substrate+.17*Math.sin(x*.0021+z*.0031+warp*3.2+m.phase)
      + .14*Math.cos(z*.0036-x*.0017-warp*2.5+m.phase2) + (warp-.5)*.17;
  }
  function offshoreBiome(field){
    return field < -.26 ? zones.brine : field > .24 ? zones.rift : zones.ossuary;
  }
  function biomeAt(x, z, seed) {
    const m = mapFor(seed);
    if(x*x+z*z>CORE_RADIUS*CORE_RADIUS)return offshoreBiome(offshoreField(x,z,m));
    const r = basinRadius(x,z,m);
    if (r < m.reefEnd) return zones.reef;
    if (r < m.shelfEnd) return x*m.ax + z*m.az + Math.sin(z*.009+m.phase)*58 > 0 ? zones.kelp : zones.wreck;
    if (r < m.slopeEnd) return x*m.bx + z*m.bz + Math.sin(x*.005+m.phase2)*110 > 0 ? zones.cathedral : zones.vents;
    return zones.trench;
  }
  function coreFloor(x, z, m) {
    const r = basinRadius(x,z,m);
    const t = clamp(r/2320, 0, 1.15);
    const shelf = smooth(m.shelfEnd-120, m.shelfEnd+105, r);
    const wall = smooth(m.slopeEnd-105, m.slopeEnd+140, r);
    const ridge = Math.sin(x*.017 + m.phase)*Math.cos(z*.014 + m.phase2);
    const strata = Math.sin((x*m.bx+z*m.bz)*.020 + Math.sin(z*.005+m.phase2)*2.8);
    const canyon = smooth(.24,1,strata)*smooth(280,940,r)*(52 + wall*70);
    const ripple = Math.sin(x*.042+z*.019+m.phase2)*1.9 + Math.cos(z*.05+m.phase)*1.3;
    // Kelp grows on finger reefs; wrecks collect in sandy channels across the shelf.
    // Deeper down, folded sponge ridges give way to volcanic terraces and a cleft.
    const innerSide = smooth(-95,95,x*m.ax+z*m.az+Math.sin(z*.009+m.phase)*58);
    const outerSide = smooth(-150,150,x*m.bx+z*m.bz+Math.sin(x*.005+m.phase2)*110);
    const kelpShelf = mix(-6*strata, 11*strata*strata, innerSide)*smooth(80,260,r)*(1-shelf);
    const deepRelief = mix(17*Math.sin(r*.037+m.phase2), 33*strata*strata,outerSide)*shelf*(1-wall);
    const cleft = (x*m.ax+z*m.az)*.013 + 1.65*Math.sin(r*.0035 + m.phase);
    const trenchWall = wall*(50-115/(1+cleft*cleft));
    return clamp(-43 - t*t*(1720-405*t) - 56*shelf - 135*wall - canyon
      + ridge*(4 + 23*shelf + 28*wall) + ripple + kelpShelf + deepRelief + trenchWall, -1562, -27);
  }
  // Each contour carries a chain of physical feeding grounds. Polar spacing keeps successive
  // navigation targets close even at very large radii; index lookup stays constant time.
  function ringRadius(tier){return FIRST_RING+(tier-1)*TIER_WIDTH;}
  function ringCount(tier){return Math.round(TAU*ringRadius(tier)/310);}
  function ringRotation(tier,m){return hash(m.seed ^ Math.imul(tier,197693))/4294967296*TAU;}
  function siteIndex(tier,bearing,m){
    return Math.round((bearing-ringRotation(tier,m))/TAU*ringCount(tier));
  }
  function markerAt(tier,index,m){
    const count=ringCount(tier);
    index=((index%count)+count)%count;
    const key=tier+'/'+index;
    let mark=m.offshoreMarkers.get(key);
    if(mark)return mark;
    const seed=hash(m.seed ^ Math.imul(tier,104729) ^ Math.imul(index,69031));
    const random=randomStream(seed), radius=ringRadius(tier)+(random()-.5)*64;
    const bearing=ringRotation(tier,m)+(index+(random()-.5)*.23)*TAU/count;
    const x=Math.sin(bearing)*radius,z=Math.cos(bearing)*radius;
    const biomeId=offshoreBiome(offshoreField(x,z,m)).id;
    const name=({
      brine:['Salt Mirror','Pearl Basin','Brine Cauldron'],
      ossuary:['Sovereign Jaw','Titan Rib Vault','Leviathan Feeding Ground'],
      rift:['Seep Cathedral','Black Basalt Crown','Glass Fault']
    })[biomeId][Math.floor(random()*3)];
    mark={x,z,tier,bearing,seed,biomeId,name,radius:39+random()*13};
    if(m.offshoreMarkers.size>=120)m.offshoreMarkers.delete(m.offshoreMarkers.keys().next().value);
    m.offshoreMarkers.set(key,mark);
    return mark;
  }
  function offshoreFloor(x,z,radius,m){
    const field=offshoreField(x,z,m), weathering=noise(x/295,z/295,m.seed ^ 13757);
    const bed=-1535-(radius-CORE_RADIUS)*.37 + 80*(weathering-.5);
    const folds=Math.sin((x*m.bx+z*m.bz)*.019 + 2.8*Math.sin(z*.0045+m.phase2) + weathering*2);
    const basin=smooth(-.12,-.98,field)*57;
    const ridges=smooth(.02,.90,field)*(38*folds*folds-54*smooth(.50,.98,folds));
    return bed-basin+ridges+15*Math.cos(x*.0104-z*.0032+m.phase)*Math.sin(z*.012+m.phase2);
  }
  function floorHeight(x,z,seed) {
    const m=mapFor(seed), radius=Math.sqrt(x*x+z*z);
    if(radius<=CORE_RADIUS)return coreFloor(x,z,m);
    let bed=offshoreFloor(x,z,radius,m);
    const tier=Math.max(1,1+Math.round((radius-FIRST_RING)/TIER_WIDTH));
    if(Math.abs(radius-ringRadius(tier))<152){
      const marker=markerAt(tier,siteIndex(tier,Math.atan2(x,z),m),m);
      const dx=(x-marker.x)/marker.radius, dz=(z-marker.z)/marker.radius;
      const dist=Math.sqrt(dx*dx+dz*dz);
      if(dist<1.9){
        const base=offshoreFloor(marker.x,marker.z,Math.hypot(marker.x,marker.z),m);
        // The salinity surface is level. Its basin and mineral lip also exist in collision terrain.
        const shelf=marker.biomeId==='brine'?base-6*(1-smooth(.57,1,dist)):base;
        bed=mix(shelf,bed,smooth(.86,1.9,dist));
      }
    }
    if(radius<CORE_RADIUS+180)return mix(coreFloor(x,z,m),bed,smooth(CORE_RADIUS,CORE_RADIUS+180,radius));
    return bed;
  }
  function frontier(x,z,seed) {
    const r=Math.hypot(x,z), tier=Math.max(0,Math.ceil((r-CORE_RADIUS)/TIER_WIDTH));
    const sectorX=Math.floor(x/740),sectorZ=Math.floor(z/740), biome=biomeAt(x,z,seed);
    const prefix=['Opal','Umber','Argent','Pale','Cobalt','Gloaming','Obsidian','Violet'];
    const district=Math.floor(cellValue(sectorX,sectorZ,seed)*prefix.length);
    return {tier,sectorX,sectorZ,biomeId:biome.id,name:tier?prefix[district]+' '+biome.name:biome.name};
  }
  function offshoreSite(tier,seed,bearing) {
    const m=mapFor(seed);
    tier=Number.isFinite(tier)?Math.max(1,Math.floor(tier)):1;
    if(!Number.isFinite(bearing))bearing=Math.atan2(m.ax,m.az);
    const site=markerAt(tier,siteIndex(tier,bearing,m),m);
    return {x:site.x,y:floorHeight(site.x,site.z,seed),z:site.z,name:site.name,
      biomeId:site.biomeId,tier,bearing:site.bearing};
  }
  function landmark(id, seed) {
    const m = mapFor(seed);
    if (!zoneIds.includes(id)) return null;
    if (m.landmarks[id]) return m.landmarks[id];
    const a = {
      reef:[m.ax, m.az, 67], kelp:[m.ax,m.az,322], wreck:[-m.ax,-m.az,347],
      cathedral:[m.bx,m.bz,840], vents:[-m.bx,-m.bz,890], trench:[-m.az,m.ax,1730]
    }[id];
    const x = a[0]*a[2], z = a[1]*a[2];
    return m.landmarks[id] = Object.freeze({x,y:floorHeight(x,z,seed),z});
  }
  function markerSeed(id,seed) {return hash(seed ^ Math.imul(zoneIds.indexOf(id)+1,13499));}
  function landmarkCollider(id,seed) {
    if(id!=='wreck' && id!=='vents')return null;
    const site=landmark(id,seed), isHull=id==='wreck', baseSeed=markerSeed(id,seed);
    const radius=isHull?43:8;
    return {
      id:'landmark-'+id, kind:isHull?'wreck':'coralSpire', landmark:true, wreck:isHull, solid:true,
      pos:{x:site.x,y:site.y-1,z:site.z}, radius, collisionRadius:isHull?radius*.70:radius*.82,
      hullRadius:isHull?radius*.35:radius*.82, height:isHull?16:56, slowTurn:isHull?.73:.91,
      yaw:randomStream(baseSeed)()*TAU, phase:0, seed:baseSeed/4294967296*1000
    };
  }

  // Batched indexed geometry. A path's radii and displacement weights vary by ring.
  // UV seams duplicate only one column so bark, coral and mineral texture tiles wrap.
  class Batch {
    constructor(material) {
      Object.assign(this, {material, positions:[], colors:[], normals:[], uvs:[], weights:[], indices:[]});
    }
    v(p, color, u, v, w=0, shade=1) {
      const i = this.positions.length/3;
      this.positions.push(p[0],p[1],p[2]);
      this.colors.push(Math.min(color[0]*shade,1),Math.min(color[1]*shade,1),Math.min(color[2]*shade,1));
      this.uvs.push(u,v); this.weights.push(w); this.normals.push(0,0,0);
      return i;
    }
    tri(a,b,c) { this.indices.push(a,b,c); }
    quad(a,b,c,d) { this.tri(a,b,c); this.tri(a,c,d); }
    finish() {
      const {indices:f, positions:p, normals:n} = this;
      for (let i=0;i<f.length;i+=3) {
        const a=f[i]*3,b=f[i+1]*3,c=f[i+2]*3;
        const x=p[b]-p[a], y=p[b+1]-p[a+1], z=p[b+2]-p[a+2];
        const u=p[c]-p[a], v=p[c+1]-p[a+1], w=p[c+2]-p[a+2];
        const nx=y*w-z*v, ny=z*u-x*w, nz=x*v-y*u;
        n[a]+=nx; n[a+1]+=ny; n[a+2]+=nz;
        n[b]+=nx; n[b+1]+=ny; n[b+2]+=nz;
        n[c]+=nx; n[c+1]+=ny; n[c+2]+=nz;
      }
      for (let i=0;i<n.length;i+=3) {
        const d=Math.hypot(n[i],n[i+1],n[i+2]);
        if (d<1e-8) {n[i+1]=1;continue;}
        n[i]/=d; n[i+1]/=d; n[i+2]/=d;
      }
      return this;
    }
  }
  class Garden {
    constructor() { this.groups=new Map(); }
    use(id) {
      if (!this.groups.has(id)) this.groups.set(id,new Batch(id));
      return this.groups.get(id);
    }
    finish() { return Array.from(this.groups.values(), mesh=>mesh.finish()); }
  }
  const cross = (a,b) => [a[1]*b[2]-a[2]*b[1], a[2]*b[0]-a[0]*b[2], a[0]*b[1]-a[1]*b[0]];
  const unit = a => {const d=Math.hypot(...a)||1;return a.map(x=>x/d);};
  const off = (p,x,y,z) => [p[0]+x,p[1]+y,p[2]+z];
  function tube(mesh, points, radii, color, sides=6, weights=null, twist=0) {
    const base=mesh.positions.length/3;
    // Keeping one frame for the entire path also stabilizes spiralling rigging and branching stems.
    const t=unit(points.at(-1).map((v,i)=>v-points[0][i]));
    const axis=unit(cross(t,Math.abs(t[2])>.90 ? [0,1,0] : [0,0,1]));
    let length=0;
    for(let i=0;i<points.length;i++) {
      const p=points[i], prev=points[Math.max(0,i-1)], next=points[Math.min(points.length-1,i+1)];
      const dir=unit(next.map((v,j)=>v-prev[j])), side=unit(cross(axis,dir)), face=unit(cross(dir,side));
      if (i) length+=Math.hypot(...p.map((v,j)=>v-prev[j]));
      for(let k=0;k<=sides;k++) {
        const angle=k*TAU/sides+twist, x=Math.cos(angle)*radii[i], z=Math.sin(angle)*radii[i];
        mesh.v(p.map((v,j)=>v+x*face[j]+z*side[j]), color,k/sides,length/9,weights?weights[i]:0,.95+.05*Math.cos(angle*3+.6));
        if (i && k) {
          const hi=base+i*(sides+1)+k;
          mesh.quad(hi-sides-2,hi-1,hi,hi-sides-1);
        }
      }
    }
  }
  function rib(mesh,a,b,r0,r1,col,sides=5) {tube(mesh,[a,b],[r0,r1],col,sides);}
  function profile(mesh, p, rings, color, sides, random, rough=.1) {
    const base=mesh.positions.length/3, phase=random()*TAU;
    const irregular=Array.from({length:sides},()=>1+(random()-.5)*rough);
    for (let i=0;i<rings.length;i++) {
      const [height,rx,rz,dx=0,dz=0,tint=1] = rings[i];
      for(let k=0;k<=sides;k++){
        const a=k/sides*TAU+phase, scale=irregular[k%sides];
        mesh.v(off(p,dx+Math.cos(a)*rx*scale,height,dz+Math.sin(a)*rz*scale),
          color,k/sides,height*.085,0,tint*(1+.04*Math.sin(a*3)));
        if(i && k){const hi=base+i*(sides+1)+k;mesh.quad(hi-sides-2,hi-1,hi,hi-sides-1);}
      }
    }
  }
  const stone = rgb(0x6c7581), kelpBrown=rgb(0x758340), kelpGold=rgb(0x9ab445);
  const orange=rgb(0xff854e), red=rgb(0xfb5986), ivory=rgb(0xffe0a1);
  const green=rgb(0x6cb68b), lavender=rgb(0xb9a1db);
  const glass=rgb(0xb7b6e3), glowBlue=rgb(0x72e5f5), glowViolet=rgb(0xbb9cfa);
  const basalt=rgb(0x53535f), sulfur=rgb(0xdec269), oxide=rgb(0xa3684f);
  function boulder(g,p,s,random,color=stone) {
    const w=s*(.72+random()*.45);
    profile(g.use('rock'),p,[[0,s*.83,w*.89],[s*.34,s,w],[s*.66,s*.74,w*.78,s*.14],
      [s*.87,s*.38,w*.45,s*.10],[s*.93,0,0,s*.09]],color,7,random,.30);
  }
  function coralFan(g,p,s,random,detail,color=red) {
    const m=g.use('coral'), a=random()*TAU, dx=Math.cos(a), dz=Math.sin(a);
    const n=detail?7:5, phase=random()*TAU;
    // Gorgonian branches spread in a gently cupped fan; lateral twigs fuse into a lacework.
    const at=(t,l)=>{
      const w=t*s*(.59+.06*Math.sin(t*3+phase))*l;
      const cup=s*l*(.14*t*t+.065*Math.sin(2.9*t+phase));
      const y=s*(.13+l*(.84-.35*t*t+.025*Math.sin(4*t+phase)));
      return off(p,dx*w-dz*cup,y,dz*w+dx*cup);
    };
    tube(m,[p,off(p,0,s*.065,0),at(0,0)],[s*.075,s*.055,s*.043],color,7);
    for(let j=0;j<n;j++) {
      const t=j/(n-1)*2-1;
      const low=at(t,.24), mid=at(t,.53), high=at(t,.81), tip=at(t,1);
      tube(m,[at(0,0),low,mid,high,tip],[.043,.033,.023,.014,.005].map(r=>r*s),color,5);
      if(j===n-1) continue;
      const next=t+2/(n-1);
      for(let k=1;k<=(detail?3:2);k++) {
        const l=.27+k*.16;
        const start=at(t,l), fork=at(mix(t,next,.54),l+.12), end=at(next,l+.16);
        tube(m,[start,fork,end],[s*.012,s*.010,s*.007],color,4);
        const polyp=at(mix(t,next,.60),l+.26);
        tube(m,[fork,polyp],[s*.013,s*.002],j%3?color:ivory,4);
      }
      const tine=at(mix(t,next,.4),1.04+.02*random());
      tube(m,[high,at(mix(t,next,.22),.93),tine],[.012*s,.010*s,.002*s],j%2?orange:color,4);
    }
  }
  function cup(g,p,h,r,random,cathedral=false,detail=true) {
    const m=g.use('coral'), col=cathedral?glass:lavender, dx=(random()-.5)*r*.60;
    const sides=cathedral?10:8;
    profile(m,p,[[0,r*.42,r*.45],[h*.26,r*.54,r*.58,dx*.2],[h*.78,r*.93,r*.86,dx*.8],
      [h,r,r*.92,dx,0,1.09],[h*.96,r*.76,r*.68,dx,0,.72],[h*.72,r*.58,r*.54,dx*.8,0,.45],[h*.64,0,0,dx*.7,0,.35]],
      col,sides,random,.12);
    if (!cathedral) return;
    // The diagonal ribs cross the flared walls like a Venus' flower basket skeleton.
    const ribs=detail?6:3, steps=detail?4:3;
    for(let k=0;k<ribs;k++) {
      for(const sign of [-1,1]) {
        const path=[];
        for(let i=0;i<=steps;i++) {
          const t=i/steps,a=k*TAU/ribs+sign*t*1.35,rad=r*(.46+.56*t);
          path.push(off(p,dx*t+Math.cos(a)*rad,h*t,Math.sin(a)*rad*.93));
        }
        tube(m,path,path.map(()=>Math.max(.19,r*.035)),ivory,3);
      }
    }
  }
  function tableCoral(g,p,s,random) {
    const mesh=g.use('coral'), col=random()>.45?orange:green;
    profile(mesh,p,[[0,s*.09,s*.10],[s*.29,s*.13,s*.11],[s*.38,s*.48,s*.37],
      [s*.44,s*.53,s*.41],[s*.49,s*.41,s*.32],[s*.50,0,0]],col,9,random,.20);
    if (s>7) {
      const top=off(p,-s*.16,s*.43,s*.06);
      profile(mesh,top,[[0,s*.06,s*.05],[s*.20,s*.31,s*.25],[s*.24,s*.33,s*.26],
        [s*.28,s*.23,s*.19],[s*.28,0,0]],ivory,8,random,.19);
    }
    for(let i=0;i<4;i++){
      const a=random()*TAU, r=s*(.18+random()*.16);
      const q=off(p,Math.cos(a)*r,s*.46,Math.sin(a)*r*.78);
      rib(mesh,q,off(q,0,s*.065,0),s*.026,s*.010,ivory,4);
    }
  }
  function clam(g,p,s,random) {
    const m=g.use('coral'), a=random()*TAU, dx=Math.cos(a),dz=Math.sin(a);
    const mantle=rgb(0x608ccc), violet=rgb(0x916dcc), shell=rgb(0xd7ba9f);
    const at=(x,y,z)=>off(p,dx*x+dz*z,y,dx*z-dz*x);
    let previous;
    for(let i=0;i<=20;i++) {
      const t=i/20, edge=Math.max(.02,Math.sin(t*Math.PI)**.65),flute=.5+.5*Math.cos(t*10*Math.PI);
      const z=(t-.5)*s*1.40, reach=s*(.32+.080*flute)*edge, lip=s*(.25+.12*flute)*edge;
      const row=[];
      for(const k of [-3,-2,-1,0,1,2,3]) {
        const side=Math.sign(k), band=Math.abs(k);
        const x=side*reach*[0, .57, 1, .20][band], y=[lip*.92,lip*1.02,lip,.06*s][band];
        const color=band===3?shell:band===2?ivory:band===1?violet:mantle;
        row.push(m.v(at(x,y,z),color,(k+3)/6,t,0,.84+flute*.21));
      }
      if(previous) for(let k=0;k<6;k++)m.quad(previous[k],row[k],row[k+1],previous[k+1]);
      previous=row;
    }
  }
  function blade(mesh,p,angle,h,width,bend,color,phase,weight=1) {
    const dx=Math.cos(angle), dz=Math.sin(angle), base=mesh.positions.length/3;
    // Folded ribbon with an illuminated midrib. A cambered surface catches light from either side.
    for(let i=0;i<=5;i++) {
      const t=i/5, leap=Math.sin(t*Math.PI*.91);
      const wave=Math.sin(t*7+phase)*t*h*.07;
      const cx=p[0]+dx*bend*t*t-dz*wave, cz=p[2]+dz*bend*t*t+dx*wave, y=p[1]+h*t;
      const half=width*(.04+leap);
      for(let k=-1;k<=1;k++) {
        const spine=k===0?width*.24:0;
        mesh.v([cx+dz*half*k+dx*spine,y,cz-dx*half*k+dz*spine],color,(k+1)*.5,t,
          t*t*weight,k===0?1.16:.89+.05*Math.sin(phase+t*4));
      }
      if(i) {const j=base+i*3;mesh.quad(j-3,j,j+1,j-2);mesh.quad(j-2,j+1,j+2,j-1);}
    }
  }
  function kelp(g,p,h,random,detail) {
    const m=g.use('kelp'), a=random()*TAU, dx=Math.cos(a), dz=Math.sin(a), phase=random()*TAU;
    const drift=t=>h*(.083*Math.sin(phase+4*t)*t+.12*t*t);
    const points=Array.from({length:6},(_,i)=>off(p,dx*drift(i/5),h*i/5,dz*drift(i/5)));
    tube(m,points,[.023,.018,.014,.012,.009,.003].map(v=>v*h),kelpBrown,5,[0,.08,.2,.4,.7,1]);
    const n=detail?8:5;
    for(let i=0;i<n;i++) {
      const t=.12+i/(n+1)*.78, q=off(p,dx*drift(t),h*t,dz*drift(t)), angle=a+i*2.47;
      blade(m,q,angle,h*(.13+.10*random()),h*(.032+.016*random()),h*(.12+.13*random()),
        i%3===0?kelpGold:green,phase+i,.45+t*.5);
    }
    blade(m,points[4],a+.5,h*.20,h*.031,h*.07,kelpGold,phase);
  }
  function chimney(g,p,h,random,detail) {
    const rock=g.use('rock'), r=h*(.13+.04*random()), dx=r*(random()-.5);
    profile(rock,p,[[0,r*1.52,r*1.4],[h*.19,r*.96,r],[h*.44,r*.84,r*.72,dx*.4],
      [h*.47,r*.99,r*.82,dx*.4],[h*.74,r*.67,r*.70,dx],[h*.91,r*.77,r*.68,dx],[h,r*.66,r*.61,dx],
      [h*.99,r*.37,r*.35,dx,0,.47],[h*.80,r*.20,r*.24,dx,0,.22],[h*.78,0,0,dx,0,.21]],basalt,8,random,.25);
    profile(rock,off(p,dx,h*.89,0),[[0,r*.76,r*.72],[h*.035,r*.74,r*.70]],sulfur,8,random,.16);
    if(detail) {
      for(let i=0;i<3;i++){
        const a=i*2.4+random(), at=off(p,Math.cos(a)*r*.50,h*.2,Math.sin(a)*r*.50);
        const mid=off(at,Math.cos(a)*r*.8,h*.13,Math.sin(a)*r*.8);
        const tip=off(mid,Math.cos(a)*r*.25,h*(.17+random()*.18),Math.sin(a)*r*.25);
        tube(rock,[at,mid,tip],[r*.42,r*.28,r*.19],oxide,5);
      }
    }
  }
  function worms(g,p,s,random) {
    const m=g.use('coral');
    for(let j=0;j<5;j++) {
      const root=off(p,(random()-.5)*s,0,(random()-.5)*s);
      const h=s*(.33+random()*.76), mid=off(root,.15*h,h*.7,0), tip=off(mid,.12*h,h*.27,.08*h);
      tube(m,[root,mid,tip],[.45,.35,.27],ivory,4);
      rib(m,tip,off(tip,.12*h,.18*h,0),.58,.08,red,5);
    }
  }
  function seaPen(g,p,h,random,detail) {
    const m=g.use('kelp'), lights=g.use('glow'), a=random()*TAU, dx=Math.cos(a),dz=Math.sin(a);
    rib(m,p,off(p,dx*h*.12,h,dz*h*.12),h*.031,h*.011,lavender,5);
    const n=detail?7:4;
    for(let i=1;i<=n;i++) {
      const t=.18+i/(n+1)*.79;
      const root=off(p,dx*h*t*.12,h*t,dz*h*t*.12);
      for(const sign of [-1,1]){
        const w=h*(.10+.14*Math.sin(t*Math.PI))*sign;
        const tip=off(root,dz*w,h*.12,-dx*w);
        tube(m,[root,off(root,dz*w*.68,h*.04,-dx*w*.68),tip],[h*.026,h*.017,h*.009],lavender,4,[t*.3,t*.45,t*.5]);
        rib(lights,tip,off(tip,dz*h*.025*sign,h*.038,-dx*h*.025*sign),h*.024,h*.010,i%2?glowBlue:glowViolet,4);
      }
    }
  }
  // Hull timbers are modeled from the keel up. Missing planks expose the U-shaped ribs.
  function wreck(g,p,r,h,yaw,random,detail) {
    const m=g.use('rock'), ca=Math.cos(yaw),sa=Math.sin(yaw);
    const point=(x,y,z)=>off(p,x*ca+z*sa,y,z*ca-x*sa);
    const n=detail?9:6, rings=[];
    const board=rgb(0x775b50), worn=rgb(0xa58c70), iron=rgb(0x52636a);
    for(let i=0;i<=n;i++) {
      const t=i/n,z=(t*2-1)*r*1.04,w=r*(.035+.37*Math.pow(Math.sin(t*Math.PI),.72));
      const sheer=h*(.51+.18*Math.pow(t*2-1,2));
      const pts=[point(-w,sheer,z),point(-w*.86,h*.26,z),point(-w*.22,h*.04,z),point(w*.22,h*.04,z),
        point(w*.87,h*.25,z),point(w,sheer,z)];
      rings.push(pts);
      tube(m,pts,pts.map(()=>Math.max(.35,r*.020)),worn,4);
      if(!i) continue;
      for(let j=0;j<5;j++){
        if((j===4 && (i===3||i===4))||(j===0 && i===n-1))continue;
        const q=[rings[i-1][j],pts[j],pts[j+1],rings[i-1][j+1]];
        const ix=q.map((p,k)=>m.v(p,(i+j)%3===0?board:oxide,k===1||k===2?1:0,k<2?0:1));
        m.quad(...ix);
      }
      if(i%2 && i!==n) rib(m,pts[0],pts[5],r*.016,r*.016,iron,5);
    }
    const base=point(0,h*.07,-r*.13), top=point(r*.12,h,-r*.27);
    rib(m,base,top,r*.043,r*.018,worn,6);
    const yard=point(r*.09,h*.79,-r*.23);
    rib(m,off(yard,-ca*r*.27,-h*.02,sa*r*.27),off(yard,ca*r*.27,h*.02,-sa*r*.27),r*.015,r*.019,worn);
    if(detail) {
      rib(m,top,rings[1][0],r*.006,r*.007,iron,3);
      rib(m,top,rings[n-2][5],r*.007,r*.006,iron,3);
    }
  }
  function whaleFall(g,p,s,random) {
    const m=g.use('rock'), bone=rgb(0xc2b5a2), a=random()*TAU, ca=Math.cos(a),sa=Math.sin(a);
    const v=(x,y,z)=>off(p,ca*x+sa*z,y,ca*z-sa*x);
    for(let i=0;i<10;i++){
      const t=i/9, z=(t-.5)*s, w=s*(.09+.07*Math.sin(Math.PI*t));
      rib(m,v(0,.8,z),v(0,1,z+s*.078),s*.032,s*.026,bone,6);
      if(i<8) for(const sign of [-1,1]){
        tube(m,[v(0,1,z),v(sign*w*.7,w*.28,z),v(sign*w,w,z+s*.025),v(sign*w*.64,w*1.38,z+s*.065)],
          [s*.019,s*.017,s*.015,s*.007],bone,5);
      }
    }
  }
  const salt=rgb(0xb9d2c1), violetBone=rgb(0xbaa1a7), obsidian=rgb(0x444459);
  function saltRosette(g,p,h,random) {
    const m=g.use('rock');
    for(let i=0;i<5;i++){
      const a=i*TAU/5+random()*.65, length=h*(.37+.64*random());
      const q=off(p,Math.cos(a)*h*.15,0,Math.sin(a)*h*.15);
      profile(m,q,[[0,h*.10,h*.11],[length*.71,h*.12,h*.13,Math.cos(a)*h*.22,Math.sin(a)*h*.22],
        [length,0,0,Math.cos(a)*h*.28,Math.sin(a)*h*.28,.92]],salt,5,random,.14);
    }
  }
  function brinePool(g,p,r,random){
    const m=g.use('metal'), brine=rgb(0x398d88), deep=rgb(0x225d72), milk=rgb(0x93c8a8);
    const center=m.v(off(p,0,5.5,0),deep,.5,.5), count=32, rows=[];
    for(let j=0;j<3;j++){
      const row=[];
      for(let i=0;i<count;i++){
        const a=i/count*TAU,w=[.48,.77,.91][j]*r*(1+.035*Math.cos(4*a+.75)+.023*Math.sin(7*a));
        row.push(m.v(off(p,Math.cos(a)*w,5.55+.08*j,Math.sin(a)*w),[brine,brine,milk][j],Math.cos(a)*.5+.5,Math.sin(a)*.5+.5));
      }
      for(let i=0;i<count;i++){
        const k=(i+1)%count;
        if(j)m.quad(rows[j-1][i],rows[j-1][k],row[k],row[i]);else m.tri(center,row[k],row[i]);
      }
      rows.push(row);
    }
    for(let i=0;i<9;i++){
      const a=i*TAU/9+random()*.21;
      saltRosette(g,off(p,Math.cos(a)*r,4.9,Math.sin(a)*r),r*(.12+random()*.16),random);
    }
  }
  function jawDen(g,p,s,random,detail){
    const m=g.use('rock'), angle=random()*TAU,ca=Math.cos(angle),sa=Math.sin(angle);
    const v=(x,y,z)=>off(p,x*ca+z*sa,y,z*ca-x*sa);
    const n=detail?9:6, tooth=rgb(0xe0cdad);
    for(const sign of [-1,1]){
      const jaw=[], profileR=[];
      for(let i=0;i<=n;i++){
        const t=i/n,w=s*(.07+.48*Math.sin(t*Math.PI*.87)), y=s*(.06+.15*t*t);
        const bone=v(sign*w,y,(t-.47)*s*1.3);
        jaw.push(bone);profileR.push(s*(.028+.058*Math.sin(t*Math.PI*.77)));
        if(i>0){
          const height=s*(.07+.18*t+.07*Math.sin(i*2.2));
          const tip=v(sign*(w-height*.29),y+height,(t-.47)*s*1.3-s*.06);
          tube(m,[bone,off(bone,0,height*.49,0),tip],[s*.052,s*.033,s*.003],tooth,6);
        }
      }
      tube(m,jaw,profileR,violetBone,8);
    }
    whaleFall(g,v(0,0,s*.63),s*.93,random);
  }
  function basaltCrown(g,p,h,random,featured){
    const m=g.use('rock'), rings=featured?10:4;
    const d=featured?h*.54:h*.18, phase=random()*TAU;
    for(let i=0;i<rings;i++){
      const t=i/rings, a=t*TAU+phase, colH=h*(.31+.71*random()), r=h*(featured?.10:.14);
      const q=off(p,Math.cos(a)*d,0,Math.sin(a)*d);
      profile(m,q,[[0,r*1.15,r],[colH*.16,r*1.1,r*.96],[colH*.76,r*.92,r*.88,r*.14,0,.91],
        [colH*.82,r*.97,r*.91,r*.16,0,1.18],[colH,r*.77,r*.83,r*.23],[colH+.2,0,0,r*.23]],
        i%3===1?stone:obsidian,6,random,.09);
      if(featured && !(i%2)) {
        const q2=off(q,r*.6,0,-r*.5);
        seaPen(g,q2,colH*1.14,random,false);
      }
    }
  }

  function detailAt(g,id,p,size,random,detail,featured=false) {
    const roll=random();
    switch(id) {
      case 'reef':
        if(featured || roll<.42) coralFan(g,p,size,random,detail,roll>.24?red:orange);
        else if(roll<.70) tableCoral(g,p,size,random);
        else if(roll<.82) clam(g,p,size*.68,random);
        else for(let i=0;i<3;i++)cup(g,off(p,(random()-.5)*size*.42,0,(random()-.5)*size*.42),size*(.32+random()*.42),size*.10,random);
        break;
      case 'kelp':
        kelp(g,p,size,random,detail);
        if (featured) for(let i=0;i<3;i++){
          const a=i*2.4;kelp(g,off(p,Math.cos(a)*6,0,Math.sin(a)*6),size*(.48+random()*.36),random,detail);
        }
        break;
      case 'wreck':
        if(roll<.38) {
          const m=g.use('rock'), a=random()*TAU, d=[Math.cos(a),0,Math.sin(a)];
          for(let i=0;i<4;i++){const q=off(p,-d[2]*i*1.6,0,d[0]*i*1.6);
            rib(m,q,off(q,d[0]*size*(.65+random()*.3),1.6+random()*2,d[2]*size),1.1,.7,oxide,4);}
        } else if(roll<.65) cup(g,p,size*.6,size*.15,random);
        else boulder(g,p,size*.43,random);
        break;
      case 'cathedral':
        cup(g,p,size,size*.17,random,true,detail);
        if (featured) for(let i=0;i<3;i++) {
          const a=i*2.3;cup(g,off(p,Math.cos(a)*size*.28,0,Math.sin(a)*size*.28),size*(.4+random()*.24),size*.095,random,true);
        }
        break;
      case 'vents':
        if(featured || roll<.45) chimney(g,p,size,random,detail);
        else if(roll<.78) worms(g,p,size*.74,random);
        else boulder(g,p,size*.53,random,basalt);
        break;
      case 'trench':
        if(featured) whaleFall(g,p,size*1.35,random);
        else if(roll<.70)seaPen(g,p,size*.77,random,detail);
        else boulder(g,p,size*.54,random,basalt);
        break;
      case 'brine':
        if(roll<.56)saltRosette(g,p,size*.72,random);
        else if(roll<.84)worms(g,p,size*.67,random);
        else boulder(g,p,size*.43,random,salt);
        break;
      case 'ossuary':
        if(roll<.18)jawDen(g,p,size*1.18,random,false);
        else if(roll<.53)whaleFall(g,p,size*1.32,random);
        else seaPen(g,p,size*.77,random,detail);
        break;
      case 'rift':
        if(roll<.73)basaltCrown(g,p,size,random,false);
        else if(roll<.90)seaPen(g,p,size*.70,random,detail);
        else boulder(g,p,size*.53,random,obsidian);
        break;
    }
  }
  function chunk({cx,cz,span=160,seed=0,floorHeight:floor,quality=1}) {
    const random=randomStream(hash(seed ^ Math.imul(cx,73856093) ^ Math.imul(cz,19349663)));
    const ground=floor || ((x,z)=>floorHeight(x,z,seed));
    const g=new Garden(), ox=cx*span, oz=cz*span, detail=quality>0;
    const count=quality>1?17:quality>0?13:9;
    // All levels sample the same sites in the same order; reduced detail omits the last sites.
    const sites=Array.from({length:7},()=>[ox+random()*span,oz+random()*span]);
    for(let i=0;i<count;i++) {
      const rng=randomStream((random()*4294967296)>>>0),site=sites[i%sites.length];
      const x=clamp(site[0]+(rng()-.5)*span*.28,ox+1,ox+span-1);
      const z=clamp(site[1]+(rng()-.5)*span*.28,oz+1,oz+span-1);
      const y=ground(x,z), id=biomeAt(x,z,seed).id, p=[x,y-.5,z];
      const h={reef:12,kelp:43,wreck:13,cathedral:26,vents:29,trench:19,brine:16,ossuary:22,rift:29}[id];
      if(i%5===4) boulder(g,p,h*(.21+.20*rng()),rng,id==='reef'?rgb(0x95a58e):stone);
      else detailAt(g,id,p,Math.min(h*(.45+rng()*.9),Math.max(4,-y-6)),rng,detail && i<6);
    }
    // A sightline of coral flanks the opening school at every seed.
    for(const [x,z,h] of [[-15,25,12],[14,34,10],[-22,48,16],[22,57,18]]) {
      if(Math.floor(x/span)!==cx || Math.floor(z/span)!==cz)continue;
      const reefRandom=randomStream(hash(seed^z));
      detailAt(g,'reef',[x,ground(x,z)-.5,z],h,reefRandom,true,true);
      const side=x>0?1:-1, bx=x+side*4,bz=z+2;
      boulder(g,[bx,ground(bx,bz)-.6,bz],h*.26,reefRandom,rgb(0x9f9384));
      if(z%2)clam(g,[x,ground(x,z-3)-.25,z-3],h*.40,reefRandom);
      else tableCoral(g,[bx,ground(bx,bz)+h*.17,bz],h*.52,reefRandom);
    }
    for(const id of zoneIds){
      const p=landmark(id,seed);
      if(Math.floor(p.x/span)!==cx || Math.floor(p.z/span)!==cz)continue;
      const h={reef:27,kelp:62,wreck:45,cathedral:75,vents:56,trench:68}[id];
      const markerRandom=randomStream(markerSeed(id,seed)), anchor=[p.x,p.y-1,p.z];
      if(id==='wreck'){
        const hull=landmarkCollider('wreck',seed);
        wreck(g,anchor,hull.radius,24,hull.yaw,markerRandom,true);
      } else detailAt(g,id,anchor,Math.min(h,-p.y-6),markerRandom,true,true);
    }
    const mx=ox+span*.5,mz=oz+span*.5,midRadius=Math.hypot(mx,mz),reach=span*.71+35;
    const first=Math.max(1,Math.ceil((midRadius-reach-FIRST_RING)/TIER_WIDTH)+1);
    const last=Math.floor((midRadius+reach-FIRST_RING)/TIER_WIDTH)+1, m=mapFor(seed);
    for(let tier=first;tier<=last;tier++){
      const index=siteIndex(tier,Math.atan2(mx,mz),m), width=Math.ceil(reach/290)+1;
      for(let i=index-width;i<=index+width;i++){
        const site=markerAt(tier,i,m);
        if(Math.floor(site.x/span)!==cx||Math.floor(site.z/span)!==cz)continue;
        const p=[site.x,ground(site.x,site.z),site.z], random=randomStream(site.seed);
        if(site.biomeId==='brine')brinePool(g,p,site.radius,random);
        else if(site.biomeId==='ossuary')jawDen(g,p,site.radius*1.68,random,true);
        else basaltCrown(g,p,site.radius*1.23,random,true);
      }
    }
    return g.finish();
  }
  function obstacle(o, seed=0, quality=1) {
    const random=randomStream(hash(seed ^ Math.trunc((o.seed || 0)*65536)));
    const g=new Garden(), p=[0,0,0], r=o.radius, h=o.height, detail=quality>0;
    const id=biomeAt(o.pos.x,o.pos.z,seed).id;
    if (o.kind==='wreck') wreck(g,p,r,h,o.yaw || 0,random,detail);
    else if (o.kind==='kelpTower') kelp(g,p,h,random,detail);
    else if (o.kind==='coralSpire') {
      if(id==='vents') chimney(g,p,h,random,detail);
      else if(id==='rift')basaltCrown(g,p,h,random,false);
      else if(id==='ossuary')seaPen(g,p,h,random,detail);
      else if(id==='brine')saltRosette(g,p,h,random);
      else if(id==='cathedral') cup(g,p,h,r*.8,random,true,detail);
      else if(id==='trench') seaPen(g,p,h,random,detail);
      else coralFan(g,p,h,random,detail,random()>.5?red:orange);
    } else {
      const color=o.kind==='algaeMass'?rgb(0x526f58):id==='vents'?basalt:stone;
      profile(g.use('rock'),p,[[0,r*.54,r*.65],[h*.18,r*.82,r*.77],[h*.42,r,r*.92],
        [h*.62,r*.81,r*.91,r*.06],[h*.81,r*.65,r*.66,r*.13],[h,r*.26,r*.28,r*.16],[h,0,0,r*.16]],
        color,detail?10:7,random,.26);
      if(o.kind==='algaeMass'){
        for(let i=0;i<(detail?5:3);i++){
          const a=i*2.4;
          blade(g.use('kelp'),[Math.cos(a)*r*.6,h*.65,Math.sin(a)*r*.6],a,h*.30,r*.11,r*.33,green,a);
        }
      } else if(o.kind==='arch') {
        const a=o.yaw||0, dx=Math.cos(a),dz=Math.sin(a);
        const end=off(p,dx*r*1.50,0,dz*r*1.50);
        tube(g.use('rock'),[off(p,0,h*.71,0),off(p,dx*r*.83,h*.76,dz*r*.83),
          off(p,dx*r*1.44,h*.52,dz*r*1.44),end],[r*.24,r*.18,r*.16,r*.26],color,6);
      }
    }
    return g.finish();
  }
  globalThis.DeepSeaHabitats=Object.freeze({zones,zoneIds,frontierIds,biomeAt,floorHeight,frontier,offshoreSite,
    landmark,landmarkCollider,chunk,obstacle});
})();
