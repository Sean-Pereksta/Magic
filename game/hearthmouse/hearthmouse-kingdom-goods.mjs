// Turn profiles around the vertical axis. Each collectible has one vertex-
// coloured geometry; all sites of a kind share it within a night.
export function supplyModel(I,id) {
  const sample=new I.BoxGeometry(1,1,1);
  const Geometry=Object.getPrototypeOf(sample.constructor.prototype).constructor;
  const Attribute=sample.attributes.position.constructor;
  const geo=new Geometry(), mat=new I.MeshStandardMaterial({vertexColors:true,roughness:.52,emissive:0x341907,emissiveIntensity:.38});
  sample.dispose();
  const positions=[],colors=[];
  const cream=0xffe9ba,brass=0xffbe4a,oak=0xc67c37,red=0xea5847,green=0x85c75b,blue=0x63cee0,steel=0xc3d0dc;
  function shape(color,x,y,z,profile,scale=1,tilt=0,sides=10) {
    const c=mat.color.clone().setHex(color),sn=Math.sin(tilt),cs=Math.cos(tilt);
    const vertex=(i,j)=>{
      const [h,r]=profile[i],a=j*Math.PI*2/sides,u=r*Math.cos(a);
      positions.push(.001*(x+cs*u-sn*h),.001*(y+sn*u+cs*h),.001*(z+scale*r*Math.sin(a)));
      colors.push(c.r,c.g,c.b);
    };
    for(let i=1;i<profile.length;i++)for(let j=0;j<sides;j++){
      vertex(i-1,j);vertex(i,j);vertex(i,j+1);
      vertex(i-1,j);vertex(i,j+1);vertex(i-1,j+1);
    }
  }
  const rod=(c,x,y,r,h,a=0,z=0,scale=1,n=10)=>shape(c,x,y,z,[[0,0],[0,r],[h,r],[h,0]],scale,a,n);
  const oval=(c,x,y,r,h,a=0,z=0,scale=1)=>shape(c,x,y,z,[[0,0],[.17*h,.7*r],[.48*h,r],[.83*h,.7*r],[h,0]],scale,a);
  if(["thread","wire","silk","fiber","wool"].includes(id)){
    rod(oak,0,0,23,6);rod(oak,0,52,23,6);
    const c={thread:red,wire:steel,silk:0xb3e7ff,fiber:0xe8bc5e,wool:cream}[id];
    for(let i=0;i<8;i++)rod(c,0,5+i*6,18+i%2,5.7,i%2?.13:-.13);
    rod(c,6,4,2,36,-1.42);
  }else if(id==="needle"||id==="key"){
    // Sweep a metal rim around a true opening. Both the eye and the bow
    // remain see-through from either side, including on the title stage.
    function ring(color,x,y,rx,ry,radius,tilt=0){
      const c=mat.color.clone().setHex(color),sn=Math.sin(tilt),cs=Math.cos(tilt);
      const vertex=(i,j)=>{
        const angle=i*Math.PI/12, profile=j*Math.PI/3;
        const u=Math.cos(angle),v=Math.sin(angle),dr=radius*Math.cos(profile);
        const norm=Math.hypot(u/rx,v/ry);
        const dx=u*(rx+dr/(rx*norm)),dy=v*(ry+dr/(ry*norm));
        positions.push(.001*(x+cs*dx-sn*dy),.001*(y+sn*dx+cs*dy),.001*radius*Math.sin(profile));
        colors.push(c.r,c.g,c.b);
      };
      for(let i=0;i<24;i++)for(let j=0;j<6;j++){
        vertex(i,j);vertex(i+1,j);vertex(i+1,j+1);
        vertex(i,j);vertex(i+1,j+1);vertex(i,j+1);
      }
    }
    mat.roughness=.27;mat.metalness=.32;
    if(id==="needle"){
      shape(0xe4efff,-53,.45,0,[[0,0],[17,1.7],[68,1.9],[73,2.4],[74,0]],1,-Math.PI/2+.088);
      ring(steel,33,8.05,13.2,4.8,1.55,.088);
    }else{
      ring(brass,31,19,14.5,14.5,4.25);
      shape(brass,-50,19,0,[[0,0],[1,3.8],[50,3.8],[52,6],[56,6],[58,4],[68,4],[68,0]],1,-Math.PI/2);
      for(const [x,y] of [[-41,0],[-27,6]]) rod(brass,x,y,4.8,19-y,0,0,.69,4);
      for(const x of [0,8]) rod(cream,x,19,6.15,1.4,-Math.PI/2);
    }
  }else if(id==="hook"||id==="clip"){
    rod(steel,-46,5,4,74,-1.42);
    rod(steel,27,16,4,16);
    rod(steel,27,32,4,id==="clip"?65:22,1.72);
    if(id==="clip"){rod(steel,-37,7,4,16);rod(steel,-37,15,2.8,45,-1.44);}
  }else if(id==="acorn"){
    oval(oak,0,0,24,58);oval(0x794430,0,33,27,24);rod(oak,0,50,3,14,-.45);
  }else if(id==="mushroom"){
    for(const x of [-15,17]){rod(cream,x,0,7,31+x*.4); oval(red,x,19+x*.4,22,23);oval(cream,x+4,39+x*.4,5,4);}
  }else if(["leaf","herb","feather"].includes(id)){
    rod(cream,-28,1,1.5,85,-.76);
    for(let i=0;i<5;i++)for(const d of [1,-1])oval(id==="feather"?cream:i%2?green:0x52a36c,-24+i*10,6+i*10,6,28,d*.82-.7,0,1.6);
  }else if(["wood","twig"].includes(id)){
    for(let j=-1;j<=1;j++)rod(j?oak:0x975538,-49,9,id==="wood"?12:5,98,-1.5,j*12,1,6);
    rod(cream,0,10,21,8,-1.58,0,1.2);
  }else if(["seed","dew","resin"].includes(id)){
    for(let j=-1;j<=1;j++)oval(id==="dew"?blue:id==="seed"?cream:brass,j*17,0,13,j?22:40,.3*j,j?7:-6);
  }else{
    const c={blueprint:0x3886bf,metal:steel,cardboard:oak,wax:brass,fabric:0xc4525d}[id]??cream;
    for(let i=0;i<3;i++)rod(c,0,i*9,44,9,0,0,.75,4);
    rod(cream,-4,13,17,8,0,0,2.1,4);
    if(id==="blueprint")rod(cream,-36,29,8,72,-1.57);
  }
  geo.setAttribute("position",new Attribute(new Float32Array(positions),3));
  geo.setAttribute("color",new Attribute(new Float32Array(colors),3));
  geo.computeVertexNormals();geo.computeBoundingSphere();
  return new I.Mesh(geo,mat);
}

export function addWorkrooms(e,I,parent){
  const k=e.kingdom,center=e.world.nestCenter;
  // A tiered shelf against the back wall leaves the nest exit clear.
  const colony=new I.Group();parent.add(colony);
  colony.position.copy(center);
  const timber=new I.BoxGeometry(1,1,1),mats=new Map();
  function block(x,y,z,w,h,d,color){
    if(!mats.has(color))mats.set(color,new I.MeshStandardMaterial({color,emissive:color===0xffd35c?0x904416:0}));
    const part=new I.Mesh(timber,mats.get(color));part.position.set(x,y,z);part.scale.set(w,h,d);colony.add(part);
  }
  const props={nursery:"wool",clinic:"herb",hall:"thread",garden:"seed",cistern:"dew",maps:"blueprint",depot:"key",sawmill:"wood",oak:"acorn"};
  for(let r=0;r<Math.max(k.level-1,Math.ceil(k.rooms.length/3));r++){
    const y=.025+.105*r;
    block(-.51,y,0,.10,.012,.88,0x99582c);
    for(const z of [-.42,.42])block(-.51,y+.055,z,.06,.11,.018,0x734537);
    block(-.47,y+.066,-.417,.024,.033,.026,0xffd35c);
    for(let col=0;col<3;col++){
      const key=k.rooms[r*3+col];
      if(!key)continue;
      const model=supplyModel(I,props[key]);model.position.set(-.49,y+.01,(col-1)*.24);model.rotation.y=1.57;
      colony.add(model);
      block(-.49,y+.014,(col-1)*.24,.09,.02,.17,col%2?0x528879:0x983d3c);
    }
  }
  if(!colony.children.length)timber.dispose();
  return colony;
}
