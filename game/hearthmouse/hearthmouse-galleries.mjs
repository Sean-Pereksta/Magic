import { plantHouse } from "./hearthmouse-planting.mjs";

// A bridge can be run in either direction. The narrow return spurs start
// flush with the highest bookshelf and carry a mouse, but not a cat landing.
const DECK=3.08, HIGH=DECK+1.72, GOLD=0xffd382, brass=0xd59a51, oak=0x74432d;
export function addGalleryRoutes({I,plan,layout,prop,add,bounds,climb,prize,box,finish,place}){
  const sky="upper", yard="backyard";
  function crossing(name,room,x,z,w,d,top) {
    const mesh=box(room,x,top-.037,z,w,.074,d,0xc39252,true);
    finish(mesh,"oak");
    const ledge=add(bounds(name,x,z,w,d,top-.074,top,"wood",Math.min(w,d)>=.48));
    ledge.grippable=true;
    const across=w>d;
    for(const side of [-1,1]){
      const a=across?x:x+side*(w/2-.018), b=across?z+side*(d/2-.018):z;
      box(room,a,top-.033,b,across?w:.044,.08,across?.044:d,brass);
    }
    return ledge;
  }

  // Salvaged folding rules turn two isolated climbs into shortcuts. Their
  // raised undersides leave the existing ground patrol and escape lanes free.
  const [seam,baking]=[[-2.62,3.53],[-3.16,3.92],[-3.93,3.32],[-2.89,3.71],[-3.48,3.45]][layout]??[-2.62,3.53];
  for(const [name,room,x,z0,z1,y] of [
    ["Tailor’s rule","living",seam,.225,3.17,.502],
    ["Pastry board","kitchen",baking,-1.295,.16,.885],
  ]){
    const z=(z0+z1)/2;
    const ruler=crossing(name,room,x,z,.315,z1-z0,y);
    for(let i=0;i<Math.floor((z1-z0)*20);i++){
      const mark=i%5===0?.11:.056;
      box(room,x-.12+mark/2,y+.002,z0+.025+i*.05,mark,.005,.008,oak);
    }
    prize(room,ruler);
  }

  // The two balconies leave the door runners and both stair wells open.
  // Each house puts its return ladders and cross-braces on different bays.
  const [loftZ,glassZ]=[[3.90,4.89],[4.04,4.30],[3.73,4.66],[3.95,5.21],[3.93,4.55]][layout]??[3.90,4.89];
  for(const [left,right,z,room,kind,label] of [[-8.42,-2.28,loftZ,"attic","cord","Clock gallery"],
      [2.22,9.25,glassZ,"greenhouse","ivy","Orchid walk"]]){
    const west=left<0, width=right-left,x=(left+right)/2;
    const walk=crossing(label,sky,x,z,width,.61,HIGH);
    const stepX=west?left+.52:right-.52;
    const top=DECK+.80;
    const end=prop(sky,west?plan.hero:"greenhouse",stepX,z+.77,.87,.93,DECK,top);
    climb(sky,end,west?"east":"west",DECK,west?"fabric":"ivy",label);
    climb(sky,walk,"south",top,kind,label,stepX);
    climb(sky,walk,"south",DECK,"ladder",label,west?right-.22:left+.22);
    prize(room,walk,x,z);
    for (const px of [left+.07,x,right-.07]){
      for(const side of [-1,1])box(sky,px,5.25,z+side*.282,.036,.94,.036,oak);
      box(sky,px,HIGH-.11,z,.086,.08,.69,oak);
      box(sky,px,HIGH-.22,z,.096,.13,.105,brass);
      box(sky,px,HIGH-.34,z,.138,.15,.138,GOLD);
    }
  }
  // Returns are narrow on purpose. The wide staircase at the far end
  // and the gallery's main landing can still be reached by the cat.
  for(const [index,rib] of plan.ribs.entries()){
    const x=rib+Math.sign(rib)*.43, from=(index%2?1:-2.35)+1.68, to=(rib<0?loftZ:glassZ)-.305;
    crossing("Rafter return",sky,x,(from+to)/2,.33,to-from,HIGH);
    // Book spines, a brass gallery rail and leather headbands.
    const side=-Math.sign(rib),z=index%2?1:-2.35;
    for(const h of [4.41,5.29]){
      for(let i=0;i<20;i++){
        const offset=(i-9.5)*.206, height=(h>5?.21:.54)+.113*Math.sin(4*i+index);
        const tone=[0x617e60,0x396674,0xa34930,0x823f45,0x986738][(i*3+layout)%5];
        box(sky,rib+side*.115,h+height/2,z+offset,.077,height,.173,tone);
        box(sky,rib+side*.159,h+.055,z+offset,.017,.021,.174,brass);
      }
    }
    for(let i=0;i<5;i++){
      const px=rib-side*.084;
      box(sky,px,4.36,z+(i-2),.046,2.54,.072,oak);
    }
  }

  // The outer edge of the potting bench doubles as a low return route.
  // Flats above the beds permit passage underneath even for a large cat.
  const a=plan.beds[0], b=plan.beds[1];
  const traverse=crossing("Garden trellis",yard,(a+b)/2,10.35,Math.abs(b-a)+.52,.52,.68);
  for(const [x,start,end] of [[a,9.56,10.09],[b,10.61,11.14]]){
    crossing("Vine span",yard,x,(start+end)/2,.34,end-start,.68);
    for(const i of [-1,1])box(yard,x+i*.15,.60,(start+end)/2,.023,.072,end-start,0x658841);
  }
  climb(yard,traverse,a<b?"west":"east",0,"ivy","Garden trellis");
  prize(yard,traverse);
  for(let i=0;i<10;i++){
    const x=-9.85+i*1.04;
    const height=2.56+.038*(i-4.5)**2;
    const wire=box(yard,x,height,12.47,.99+.006*(i-4.5)**2,.024,.024,oak);
    wire.rotation.z=Math.atan(.076*(i-4.5));
    box(yard,x,height-.15,12.47,.03,.30,.03,oak);
    box(yard,x,height-.33,12.47,.15,.20,.15,GOLD).rotation.y=.34;
    for(const dir of [-1,1])box(yard,x,height-.33+dir*.113,12.47,.21,.032,.21,0x734d39).rotation.y=.34;
  }
  // New arches frame transitions at mouse height. All fretwork sits
  // against the existing walls, clear of the door opening and lintel.
  const arch=(room,x,z,r,y,rotated=false)=>{
    function rail(u,v,w,h,color,angle=0){
      const n=box(room,x+(rotated?0:u),v,z+(rotated?u:0),rotated?.265:w,h,rotated?w:.265,color);
      if(rotated)n.rotation.x=-angle;else n.rotation.z=angle;
    }
    for(const s of [-1,1]){
      rail(s*(r+.044),y/2,.092,y,oak);
      for(const yy of [.12,y-.04])rail(s*(r+.052),yy,.139,.077,brass);
    }
    for(let i=-5;i<=5;i++){
      const a=i*Math.PI/11;
      rail((r+.049)*Math.sin(a),y+(r+.049)*Math.cos(a),r*.36,.099,i%2?0xb77d3e:brass,-a);
    }
    rail(0,y+r+.044,.12,.19,GOLD);
  };
  arch("living",0,0,.736,1.89,true);
  for(const z of plan.doors)arch(sky,0,z,.65,3.94,true);
  arch(yard,-8.55,6.54,.68,1.59);
  // The mouse starts in a little upholstered, lantern-strung hideaway.
  finish(box("living",-6.53,.004,3.75,1.25,.008,1.19,0x7a3b31),"rug");
  for(const s of [-1,1]){
    box("living",-6.06,.152,3.75+s*.59,.072,.31,.054,brass);
    box("living",-6.06,.096,3.75+s*.59,.084,.019,.076,oak);
  }
  for(let i=-5;i<=5;i++){
    const h=.207+i*i*.0018;
    box("living",-6.05,h,3.75+i*.105,.023,.021,.105,oak).rotation.x=-i*.034;
    box("living",-6.05,h-.022,3.75+i*.105,.033,.031,.033,i%3?GOLD:0xffbc42).rotation.x=.7;
  }
  // Shallow painted glass, brass frames and a sky beyond the cold room.
  for(const edge of [-1,1]){
    const z=edge*6.27;
    finish(box(sky,5.26,4.46,z,10.14,2.35,.029,0x283e4c),"horizon");
    for(let i=0;i<=10;i++)box(sky,.23+i,4.46,z-edge*.042,.072,2.43,.066,0x40635a);
    for(const y of [3.29,4.49,5.58])box(sky,5.26,y,z-edge*.052,10.18,.07,.095,0x416451);
  }
  // Chair rails either side of the clock window and the dormer entrance.
  for(const [start,end,z] of [[-10.35,-7.74,-6.245],[-2.66,-.09,-6.245],[-10.35,-2.24,6.245],[-.86,-.09,6.245]]){
    for(const y of [3.26,4.04,5.44]){
      box(sky,(start+end)/2,y,z,end-start,.07,.08,0x995530);
    }
  }
  // Turn the upper room into a timber-framed loft with pitched trusses.
  for(const z of [-5,-2,1,4]){
    for(const sign of [-1,1]){
      box(sky,-5.24+sign*4.2,5.23,z,2.13,.145,.13,0xa86238).rotation.z=-sign*.49;
      box(sky,-5.24+sign*5,4.42,z,.12,2.66,.18,oak);
    }
  }
  plantHouse(I,place,plan,layout);
}
