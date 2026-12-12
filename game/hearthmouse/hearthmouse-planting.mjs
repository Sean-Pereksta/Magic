// Folded leaves, tall hollyhocks, daisies and flagstones are scenery, not
// individual game objects. Each garden has one indexed, vertex-painted mesh.
export function plantHouse(I,place,plan,layout) {
  const sample=new I.BoxGeometry();
  const Geometry=Object.getPrototypeOf(I.BoxGeometry.prototype).constructor;
  const Attribute=sample.attributes.position.constructor;
  sample.dispose();
  const material=new I.MeshStandardMaterial({vertexColors:true,roughness:.9,side:2});
  const color=material.color.clone();
  const paints=new Map();
  let state=5981+layout;
  const rand=()=>((state=(Math.imul(state,1664525)+1013904223)>>>0)/4294967296);
  const tau=2*Math.PI;
  for(const room of ["upper","backyard"]) {
    const pos=[],colors=[],ix=[];
    function point(x,y,z,c,t=1){
      if(!paints.has(c))paints.set(c,color.setHex(c).toArray());
      const rgb=paints.get(c);
      colors.push(rgb[0]*t,rgb[1]*t,rgb[2]*t);
      pos.push(x,y,z);return pos.length/3-1;
    }
    function leaf(x,y,z,a,len,rise,w,c){
      const u=Math.cos(a),v=Math.sin(a);
      const n=point(x,y,z,c,.45);
      point(x+u*len*.51-v*w,y+rise*.7,z+v*len*.51+u*w,c);
      point(x+u*len*.45,y+rise*.7+w*.62,z+v*len*.45,c,1.27);
      point(x+u*len*.51+v*w,y+rise*.7,z+v*len*.51-u*w,c,.83);
      point(x+u*len,y+rise,z+v*len,c,1.08);
      ix.push(n,n+1,n+2,n+2,n+1,n+4,n,n+2,n+3,n+3,n+2,n+4);
    }
    function disk(x,y,z,r,d,c,steps=9){
      const n=point(x,y,z,c,1.22);
      for(let i=0;i<steps;i++){
        const a=tau*i/steps,b=.85+.14*rand();
        point(x+Math.sin(a)*r*b,y-.003,z+Math.cos(a)*d*b,c,.85+rand()*.18);
        ix.push(n,n+1+i,n+1+(i+1)%steps);
      }
    }
    function blooming(x,y,z,h,c){
      // A slender tapered stem and alternating pairs of folded leaves.
      for(let j=0;j<2;j++){
        const n=point(x-.011*j,y,z-.011*(1-j),0x355e36,.7);
        point(x+.011*j,y,z+.011*(1-j),0x557d33);
        point(x+.005*j,y+h,z+.005*(1-j),0xa5c660);
        point(x-.005*j,y+h,z-.005*(1-j),0x6c9533);
        ix.push(n,n+1,n+2,n,n+2,n+3);
      }
      for(let i=0;i<8;i++){
        const size=h*(.34-.024*i);
        leaf(x,y+h*.09*i,z,2.39*i+h,size,size*(.42+rand()*.6),size*.28,i%2?0x85ad53:0x469764);
      }
      const r=Math.min(.22,h*.25);
      for(let i=0;i<9;i++)leaf(x,y+h,z,i*tau/9,r,.049+r*Math.sin(i*tau/9)*.86,r*.32,c);
      disk(x,y+h+.017,z,r*.38,r*.38,0xffb635);
    }
    const petals=[0xffb043,0xfb7164,0xfdedc2,0xcf89f6,0xff9aa8];
    if(room==="upper"){
      for(let j=0;j<11;j++){
        const z=-5.3+j*1.04;
        blooming(10.04,3.52,z,.69+rand()*.72,petals[(layout+j)%5]);
        for(let k=0;k<8;k++)leaf(10.04,3.54,z,k*2.4,.29,.22+rand()*.27,.07,k%2?0x60984c:0x99bb51);
      }
      for(let j=0;j<4;j++){
        const x=8.9-j*1.92;
        for(let i=0;i<3;i++)blooming(x+.36*(i-1),3.83,-5.63,.7+rand()*.87,petals[(j+i)%5]);
      }
      // Spilling vines along roof ribs. Leave a clear view of gold climbs.
      for(let k=0;k<12;k++)for(let j=0;j<13;j++){
        const x=1+(k%4)*2.94+.13*Math.sin(j*.68),z=-4+Math.floor(k/4)*4;
        leaf(x,5.7-j*.043,z,j*2.4,.24,-.11,.084,j%2?0x4c8854:0xa0b85b);
      }
    } else {
      // A branching stone path runs from the house to the first bed and
      // winds on to the dormer. The flagstones sit below mouse foot height.
      const trail=[[-8.55,6.82],[-8.55,7.67],[plan.beds[0],8.16],[-4.3,7.98],[-2.8,9.79],[-1.53,10.19]];
      for(let i=1;i<trail.length;i++){
        const [x,z]=trail[i-1],dx=trail[i][0]-x,dz=trail[i][1]-z;
        const count=Math.ceil(Math.hypot(dx,dz)/.46);
        for(let j=0;j<count;j++){
          const px=x+dx*j/count,pz=z+dz*j/count;
          disk(px,.006+j%2*.001,pz,.28,.23,0xc1aa84);
          disk(px+.17,.004,pz+.21,.073,.08,0xc5ba91,6);
        }
      }
      for(let i=0;i<48;i++) {
        const x=i<24?-10+i*.408:i<36?-10.14:-.42;
        const z=i<24?13.45:7.05+(i%12)*.52;
        if (x > -1 && Math.abs(z-10.62) < .72) continue;
        blooming(x,0,z,.48+rand()*.98,petals[(i+layout)%5]);
      }
      for(let i=0;i<168;i++){
        const x=-10.18+rand()*9.78,z=6.62+rand()*6.92;
        if(z<8.35||Math.abs(z-10.3)<.46||Math.abs(x+1.55)<.57)continue;
        for(let j=0;j<4;j++)leaf(x,0,z,j*2.4,.07,.064+rand()*.127,.023,j%2?0x88ab49:0x679243);
      }
      for(let j=0;j<2;j++){
        const x=plan.beds[j],z=9.05+j*2.62;
        for(const sign of [-1,1])for(let i=0;i<3;i++){
          blooming(x+sign*(.48+i*.22),.68,z+.23,.32+.42*rand(),petals[(i+j*2)%5]);
        }
      }
    }
    const g=new Geometry();
    g.setAttribute("position",new Attribute(new Float32Array(pos),3));
    g.setAttribute("color",new Attribute(new Float32Array(colors),3));
    g.setIndex(ix);g.computeVertexNormals();g.computeBoundingSphere();
    const mesh=new I.Mesh(g,material);
    mesh.name=room+"-wildflowers";place(room,mesh,0,0,0,false);
  }
}
