// Local-space capital miniatures. Exaggerated roofs, stairs and courtyards keep
// the faction silhouettes legible at the normal play camera.
const wood = '#664535';
const dark = '#554736';
const stone = '#e9dbc0';
const straw = '#b89b60';
const blue = '#507d86';
const gold = '#d9aa54';

function banner(m, x, y, z, hue) {
  m.round(x,y,z,.52,.4,9,wood,6);
  const cloth = [[x,y,z+9],[x+5.5,y+.5,z+8.8],[x+4.5,y+1,z+6.9],[x+6,y+.5,z+4.8],[x,y,z+5.3]];
  m.face(cloth,hue); m.face([...cloth].reverse(),hue);
}
function steps(m,x,y,width,height,run,color,base=0,count=7) {
  for (let i=0;i<count;i++) m.box(x,y-i*run/count,base,width,run/count+.12,height*(i+1)/count,color);
}
function doorway(m,x,y,z,w,h) { m.box(x,y,z,w,.35,h,dark); }
function hall(m,x,y,z,w,d,h,wall,roof,peak) {
  m.box(x,y,z,w,d,h,wall);
  m.roof(x,y,z+h,w+2,d+2,peak,roof);
  doorway(m,x,y+d/2+.06,z,w*.19,h*.72);
}
function rail(m,x,y,z,w,side='#c89f73') {
  m.box(x,y,z,w,1.25,2.3,side);
  for(let i=-w/2;i<=w/2;i+=4) m.box(x+i,y,z,1.05,1.55,3.4,side);
}
function wingWall(m,x,y,w,d,height,color) {
  m.box(x,y-d/2,0,w,1.6,height,color);
  for(const side of [-1,1]) {
    m.box(x+side*w/2,y,0,1.6,d,height,color);
    m.box(x+side*w*.34,y+d/2,0,w*.33,1.6,height,color);
  }
}
function pillars(m,x,y,z,w,d,height,surface) {
  for(const xs of [-1,1]) for(const ys of [-1,1]) m.round(x+xs*w/2,y+ys*d/2,z,.95,.76,height,surface,7);
}
function crenelTower(m,x,y,w,d,h,wall) {
  m.stepped(x,y,0,w+1,d+1,h,w,d,wall);
  m.box(x,y,h-.5,w+1.4,d+1.4,1.4,wall);
  for(const i of [-1,0,1])for(const side of [-1,1])m.box(x+i*w*.38,y+side*d*.41,h+.8,1.7,1.6,2,wall);
  doorway(m,x,y+d/2+.05,h*.45,.8,2.3);
}
function terrace(m,x,y,w,d,rise,tiers,stone,top) {
  let z=0;
  for(let i=0;i<tiers;i++) {
    m.stepped(x,y,z,w,d,rise,w-1.3,d-1.1,stone,top);
    w-=4; d-=3; z+=rise;
  }
  return z;
}
function shrine(m,x,y,z,w,d,h,trim) {
  m.box(x,y,z,w,d,h,'#e1cfaa');
  doorway(m,x,y+d/2+.1,z,w*.35,h*.83);
  m.box(x,y,z+h,w+1.7,d+1.5,1.4,trim);
  m.stepped(x,y,z+h+1.4,w+.9,d+.8,2.8,w*.79,d*.66,trim);
}
function tent(m,x,y,r,z=0,wall='#e2cfaa',belt='#976644') {
  m.round(x,y,z,r,r*.94,r*.55,wall,12);
  m.round(x,y,z+r*.36,r*.98,r*.97,.76,belt,12);
  m.round(x,y,z+r*.55,r*1.03,r*.2,r*.57,wall,12);
  m.round(x,y,z+r*1.10,r*.26,r*.2,.7,wood,8);
  doorway(m,x,y+r*.94,z,r*.45,r*.55);
}
function hut(m,x,y,z,r,h,wall,roof) {
  m.round(x,y,z,r,r,h,wall,12);
  m.round(x,y,z+h,r+1.2,.55,h+1,roof,10);
  doorway(m,x,y+r*.96,z,r*.44,h*.72);
}

function forum(m,hue) {
  const top=terrace(m,0,-1,32,22,1.3,3,'#d3ad88',stone);
  m.box(0,-2,top,19,9,10,'#eadbc2');
  for(const y of [-7,6]) for(let i=0;i<6;i++) {
    const x=-12+i*4.8;
    m.box(x,y,top,3.1,3.1,.9,stone);
    m.round(x,y,top+.9,1.12,.86,9.4,stone,8);
    m.box(x,y,top+10.3,2.8,2.8,.85,stone);
  }
  m.box(0,-.5,top+11.15,29,17,1.7,'#e9d5b5');
  m.roof(0,-.5,top+12.85,30.8,18.3,5.2,'#ae543e');
  m.box(0,-.5,top+18.05,31.5,1.0,.65,gold);
  steps(m,0,12.9,10,top,5.4,stone);
  banner(m,-15,3,1,hue);
}
function cothon(m,hue) {
  m.round(0,0,0,19.1,18.6,1.3,'#bea780',24,.72);
  m.round(0,0,1.3,16.4,16.5,.25,'#488a91',24,.73);
  m.round(0,-1,1.5,5.9,5.8,1.6,'#d6ba8f',14,.78);
  m.round(0,-1,3,3.4,2.9,7.2,'#dcbd8d',8,.81);
  m.round(0,-1,10.2,4.3,1.2,3.2,'#a75945',8,.82);
  for(let i=0;i<18;i++) {
    const angle=(i+2)*Math.PI/11;
    const x=Math.sin(angle)*15.7,y=Math.cos(angle)*11.2;
    m.box(x,y,1.5,3.7,3.6,2.6,'#d4b68d');
    m.roof(x,y,4.1,4.1,4.1,1.7,i%2?'#a65f45':'#ba7752');
  }
  m.box(5,3,1.7,12,1.3,.65,'#ac8962'); banner(m,0,-1,13,hue);
}
function syracuse(m,hue) {
  wingWall(m,0,-1,32,16,6.7,'#d5bc94');
  for(const [x,y,h] of [[-15,7,11],[15,7,13],[13,-8,15]]) crenelTower(m,x,y,6.2,6,h,'#dfcaa2');
  hall(m,-4,-3,0,16,7.5,6.8,stone,'#bc6850',4.3);
  rail(m,0,6.9,6.7,7.8,stone);banner(m,13,-8,15,hue);
}
function numidia(m,hue) {
  m.round(-3,-1,0,12,10,4.0,'#b59a6f',12,.84);
  m.round(-3,-1,4,9.8,8.5,10.0,'#cdb88f',12,.84);
  m.round(-3,-1,14,8.8,1.3,8.8,'#d1b98c',12,.84);
  for(const x of [-10,-6,-2,2,6]) m.box(x,5.5,5,.9,1.1,6.3,'#a48863');
  hut(m,11,4,0,4.3,3.8,'#caa879',straw);
  banner(m,-15,5,1,hue);
}

function wessex(m,hue) {
  hall(m,1,0,0,23,11,8,'#d6bc92','#8b7858',7);
  m.box(-8,-1,0,8,9,17.5,'#d0b596');
  m.roof(-8,-1,17.5,9.6,10.6,4.6,'#7e6f58');
  m.box(-8,-1,21.5,.9,1,4,'#c9aa6c');
  m.box(-8,-1,23.7,3.4,1,1,'#c9aa6c');
  for(const x of [-4,1,6,10]) doorway(m,x,5.6,4,.85,2.8);
  hall(m,10,5,0,7,6,4.1,'#bea479','#9c8557',3.4);banner(m,16,1,0,hue);
}
function longhouse(m,hue) {
  hall(m,-1,-1,0,31,13,6.5,'#ad8155','#896344',9.2);
  m.box(-1,-1,15.5,34.6,1.2,1.2,'#674b35');
  for(const s of [-1,1]) {
    const x=-1+s*16.6;
    m.box(x,-1,15.3,1.35,1.5,4.2,wood);
    m.box(x+s*.7,-1,18.6,2.7,1.6,1.35,gold);
  }
  for(let i=0;i<8;i++){
    const x=-14+i*3.6;
    m.box(x,5.7,0,1.05,1.25,7.4,wood);
    m.box(x+.85,5.9,3.6,1.75,.6,1.8,i%2?hue:'#c59a65');
  }
  rail(m,1,10,0,17,wood);banner(m,16,5,0,hue);
}
function mercia(m,hue) {
  m.stepped(0,0,0,36,23,3,30,18,'#8c805a','#9ba474');
  hall(m,-5,-1,3,19,10,6.2,'#cfb285',straw,6.4);
  hall(m,10,-3,3,8,7,5.7,'#c4a477','#a68c5b',5.0);
  for(const y of [-8,7]) for(let x=-14;x<=14;x+=2) {
    if(y>0 && Math.abs(x)<3) continue;
    m.round(x,y,3,.75,.72,4.1,wood,5);m.round(x,y,7.1,.74,.05,1.4,wood,5);
  }
  banner(m,-12,3,4,hue);
}
function gwynedd(m,hue) {
  m.round(0,0,0,18,15.5,4.3,'#8a886d',14,.69);
  m.round(0,0,4.3,15.5,14.9,1.6,'#898a69',14,.69);
  hut(m,-5,-2,5.9,6,5.1,'#afa58b','#a78e60');
  hut(m,6,2,5.9,4.1,4.1,'#b6aa91','#9d855a');
  for(let i=1;i<13;i++){
    const t=i*Math.PI/7;
    m.round(Math.sin(t)*14,Math.cos(t)*9,5.9,1.45,1.1,2.4,'#a7a085',7);
  }
  banner(m,9,-5,5.9,hue);
}

function han(m,hue) {
  const adobe='#be9269', tile='#547774';
  for(const x of [-10.8,10.8]) {
    m.stepped(x,0,0,10,12,8.3,8,10,adobe);
    pillars(m,x,0,8.3,6.5,6.5,5.5,'#996244');
    m.box(x,0,13.8,10,10,1.1,'#a16c48');
    m.stepped(x,0,14.9,15,14,3.7,8.3,6.2,tile);
    m.roof(x,0,18.6,8.7,6.5,2.7,tile);
  }
  m.box(0,0,6.6,15,6,2.4,adobe);
  m.stepped(0,0,9,17,8.8,2.5,13.3,5.1,tile);
  for(const x of [-17.5,17.5])m.box(x,0,0,4.2,3,6.3,adobe);
  banner(m,10.8,-1,20,hue);
}
function steppeCourt(m,hue) {
  tent(m,-2,-3,9.8,0,'#ead9b4','#aa5e49');
  tent(m,-12,6,4.2); tent(m,10,4,5.0);
  m.box(7,8,0,7,1,1,'#b78d62');
  for(const x of [-14,13])banner(m,x,-4,2,hue);
}
function loulan(m,hue) {
  wingWall(m,0,-.5,30,17,5,'#bd9267');
  crenelTower(m,-11,-5,6.5,7.4,17.2,'#ccab7a');
  for(const [x,y,h] of [[1,-3,8.3],[8,-5,6.2],[8,3,4.1]]){
    m.stepped(x,y,0,7.4,7,h,6.3,6,'#d2b285');
    m.box(x,y,h,7.3,7,1.0,'#c39f70');doorway(m,x,y+3.2,0,1.8,3.4);
  }
  banner(m,-11,-5,17,hue);
}
function wusun(m,hue) {
  tent(m,-6,-2,6.7,0,'#ccb28b','#785349');
  tent(m,7,2,4.8,0,'#e6d0a4',blue);
  for(const [x,y,s] of [[-12,5,1],[-2,7,.75],[13,-3,.7]]) {
    m.box(x,y,0,6*s,3*s,3.1*s,'#8a6144');
    m.roof(x,y,3.1*s,8*s,5.3*s,4.4*s,'#b5a078');
    for(const k of [-1,1])m.round(x+k*2.4*s,y+1.85*s,0,1.35*s,1.35*s,1.8*s,wood,7,.6);
  }
  banner(m,-9,-3,7.3,hue);
}

function inca(m,hue) {
  const top=terrace(m,0,-1,37,23,2.3,4,'#978c74','#adb17b');
  for(const [x,y,w] of [[-6,-2,9],[6,-2,7]]) {
    m.stepped(x,y,top,w,6.6,5.1,w-1.0,5.8,'#b9af91');
    doorway(m,x,y+3.05,top,2,3.3);
    m.roof(x,y,top+5.1,w+1.8,7.8,4.6,'#ad914d');
  }
  steps(m,-11,12,4.2,top,9.1,'#c0b095',0,8);
  banner(m,11,-1,top,hue);
}
function chimu(m,hue) {
  const mud='#c4a47d', relief='#e1c69a';
  m.box(0,0,0,36,23,1.5,mud,relief);
  wingWall(m,0,0,34,20,8.1,mud);
  m.stepped(-5,-4,1.5,17,9.5,5.3,15.6,8.3,mud);
  m.box(-5,-4,6.8,15.8,8.5,.7,relief);
  hall(m,7,-5,1.5,6,5,4.3,mud,'#ac8c5d',2.8);
  for(const side of [-1,1]) {
    for(let i=0;i<4;i++) {
      const x=side*(6+i*2.5);
      m.box(x,10.9,3.4,1.6,.45,1.55,relief);
      m.box(x+1.05,10.94,4.8,1.5,.45,.9,relief);
    }
  }
  banner(m,-11,-5,7.5,hue);
}
function chachapoya(m,hue) {
  m.round(0,0,0,18,17,7.0,'#979782',14,.69);
  m.round(0,0,7,17,16.7,1.35,'#a7a88b',14,.69);
  hut(m,-7,-1,8.35,5,4.6,'#c4b99b','#ae8b51');
  hut(m,4,-3,8.35,4.4,4.5,'#b9ab8e','#9d8152');
  hut(m,5,5,8.35,3.4,3.9,'#c2b798','#b69c65');
  steps(m,-1,13,3.4,8.2,5.5,'#b8b097');
  banner(m,-9,4,8.35,hue);
}
function chincha(m,hue) {
  const mud='#c59b70';
  const top=terrace(m,-4,-1,27,19,2.6,3,mud,'#d6b082');
  m.stepped(-5,-3,top,13,7,5,11.4,5.8,'#cfa879');
  m.box(-5,-3,top+5,12,6.3,.9,'#e4c798');
  steps(m,-4,10,6.1,top,8,mud);
  for(const [x,y] of [[12,0],[13,6]]) {
    m.box(x,y,0,6.4,4.2,3.6,'#b8906e');
    m.roof(x,y,3.6,7.4,5.1,2,'#c6a577');
  }
  banner(m,-10,-3,top+4,hue);
}

function twinTemple(m,hue) {
  const top=terrace(m,0,-2,31,21,3.05,4,'#b7a98f','#d5c5a5');
  shrine(m,-4,-3,top,5.8,6.6,5.1,'#ac503f');
  shrine(m,4,-3,top,5.8,6.6,5.1,'#4c7e8c');
  for(const x of [-3.05,3.05])steps(m,x,11.7,4.4,top,10,'#e2d8bd',0,10);
  for(const x of [-6.2,0,6.2])m.stepped(x,5,0,1.4,9.6,6.2,1.3,2.4,'#d2bfa0');
  banner(m,-13,4,2,hue);
}
function tlaxcala(m,hue) {
  const top=terrace(m,-5,-3,22,17,3.0,3,'#c69c84','#e2bea4');
  shrine(m,-5,-4,top,8,6,5.2,'#ad4c38');
  steps(m,-5,8,5.5,top,8.4,'#d4b098',0,8);
  for(const [x,y] of [[10,-3],[10,4]]) {
    m.box(x,y,0,9,4.8,3.8,'#e4c7a5');
    m.box(x,y,3.8,10,5.7,.95,'#ac5b46');
    doorway(m,x,y+2.5,0,2.1,2.8);
  }
  banner(m,10,-2,5,hue);
}
function texcoco(m,hue) {
  const top=terrace(m,-3,-.7,30,19,2.1,3,'#9b9d83','#a6ac72');
  shrine(m,-4,-3,top,8,5.8,4.8,'#8f7774');
  for(const x of [8.6,13.5]){
    m.round(x,3,0,4.1,4,2.6,'#c0ae8d',12,.72);
    m.round(x,3,2.65,3.25,3.25,.45,blue,12,.72);
  }
  for(const [x,y] of [[-13,-5],[-11,5],[7,-6]]) {
    m.box(x,y,2,1,1,4.6,wood);
    m.round(x,y,5.7,2.7,1.2,4.5,'#6b8857',8);
  }
  steps(m,-3,10,5.2,top,7.8,'#c7bc9d');
  banner(m,-8,-3,top+2,hue);
}
function tlacopan(m,hue) {
  m.box(0,0,0,34,21,1.45,'#b89d7c','#d2b491');
  for(let i=0;i<3;i++) {
    const x=-10;
    m.stepped(x,-4,i*2.5,15-i*2.4,12-i*2.6,2.5,14-i*2.4,11-i*2.6,'#c1a58a');
  }
  shrine(m,-10,-4,7.5,6.7,4.8,4.4,'#978262');
  for(const [x,y,w,dye] of [[2,-3,7,'#a67949'],[11,-3,7,'#bd7654'],[7,5,9,'#a1a67b']]) {
    pillars(m,x,y,1.45,w-1.2,3.5,3.8,wood);
    m.roof(x,y,5.25,w+1.6,5.8,2.0,dye);
    m.box(x,y,1.45,w-1,2.6,1.5,'#a98861');
  }
  steps(m,-10,5,4.3,7.5,6.3,'#d7bd9b');
  banner(m,14,4,1.45,hue);
}


// A district's skyline represents a place and period. The Acropolis here is
// the old sanctuary of Athena, before the later Periclean building program.
function civicShrine(m,hue) {
  const top=terrace(m,0,0,32,19,1.2,2,'#c7b597','#e7ddc4');
  hall(m,0,-1,top,15,7,8.6,'#ded0b0','#936346',3);
  for (const face of [-1,1]) for (let i=0;i<6;i++) {
    m.round(-11.8+i*4.72,face*6.2,top,1.06,.83,8.6,stone,9);
    m.box(-11.8+i*4.72,face*6.2,top+8.5,2.35,2.35,.65,stone);
  }
  m.box(0,0,top+9,27.4,15.8,1.3,'#ccac82');
  m.roof(0,0,top+10.3,28.5,17,4,'#aa5943');
  steps(m,0,10.1,9,top,3.1,'#ddceac',0,3);
  banner(m,-15,4,0,hue);
}
function eurotas(m,hue) {
  wingWall(m,0,0,30,18,2.6,'#aa9372');
  hall(m,-7,-4,0,12,7,5.2,'#c6aa82','#8c5139',3.6);
  for(const x of [3,7.5,12]) {
    m.round(x,-5,0,1,.8,6.1,'#ccb99a',8);
    m.round(x,-1,0,1,.8,6.1,'#ccb99a',8);
  }
  m.roof(7.5,-3,6.2,14,7.2,2.7,'#af6b44');
  m.box(-1,4,0,12,1,1.2,stone);
  banner(m,12,5,0,hue);
}
function satrapalHall(m,hue) {
  const z=terrace(m,0,-2,32,19,1.4,2,'#ba936d','#d3b384');
  m.box(0,-3,z,19,9,7.8,'#ddc299');
  for (let x=-10;x<=10;x+=4) {
    m.round(x,3.8,z,1.1,.85,7.4,'#e3ceb0',9);
    m.box(x,3.8,z+7.3,2.7,1.9,1.1,'#446e83');
  }
  m.box(0,-.5,z+8.1,26,14,1.9,'#427085');
  m.box(0,-.6,z+10,26.8,14.6,.8,'#d8ab61');
  for(const x of [-13,13]) crenelTower(m,x,-5,4.3,4.8,8,'#b99770');
  steps(m,0,9,8,z,4.4,'#d4b792',0,4); banner(m,-13,4,0,hue);
}
function ionianPort(m,hue) {
  for(const y of [-2,4]) m.box(-10,y,0,13,3,1.8,'#a88c69');
  for(const x of [-15,-10,-5]) m.round(x,6,0,.6,.5,3.2,wood,6);
  hall(m,6,-4,0,18,8,6.8,'#e5cfac','#a45d43',3);
  for(let x=-1;x<14;x+=3.5) m.round(x,2.3,0,.72,.58,6.2,stone,8);
  m.box(6,2.1,6.2,18,3.5,1,'#d7bb95'); banner(m,12,6,0,hue);
}
function brickHall(m,hue) {
  const brick='#a4614e',trim='#e8ddc1',slate='#5d686a';
  hall(m,0,0,0,28,12,8.8,brick,slate,3.8);
  for(let x=-11;x<=11;x+=4.4) for(const z of [1.8,5.6]) m.box(x,6.1,z,1.45,.36,2,'#c5d2c8');
  m.box(1,-1,7.7,6.6,6.6,7.8,brick);
  m.box(1,-1,15.5,7.3,7.3,.9,trim);
  pillars(m,1,-1,16.4,4.8,4.8,3.7,trim);
  m.stepped(1,-1,20.1,6.7,6.7,3.7,1.1,1.1,slate);
  banner(m,-15,4,0,hue);
}
function garrisonWharf(m,hue) {
  const brick='#a06b57',roof='#666c70';
  for(const [x,y] of [[-7,-3],[7,1]]) hall(m,x,y,0,11,8,6.4,brick,roof,3.9);
  for(const x of [-10,-6,-2,4,8,12]) m.box(x,6.0,0,2.3,1.6,1.7,'#a77f53');
  m.box(0,9,0,31,3.5,1.3,'#a98b65');
  for(const x of [-13,0,13]) m.round(x,10.2,0,.65,.6,3.1,wood,5);
  banner(m,13,-4,0,hue);
}
function frenchCamp(m,hue) {
  for(const [x,y,s] of [[-9,2,1],[1,4,1],[9,1,.86],[-3,-5,1.25],[7,-6,.87]]) {
    m.roof(x,y,0,8*s,7*s,4.8*s,'#e6ddc1');
    m.box(x-4.0*s,y,0,.25,2.2*s,2.6*s,'#9b896a');
  }
  m.box(-13,-4,0,3,2.6,2.4,'#9a7451');banner(m,13,5,0,hue);
}
function barkLodge(m,x,y,length,width,height) {
  m.box(x,y,0,length,width,height,'#946a4d');
  // Faceted barrel roof with narrow bark strips over the arched frame.
  for(let i=0;i<6;i++) {
    const v=t=>[Math.cos(t*Math.PI/6)*width*.53, height+Math.sin(t*Math.PI/6)*width*.45];
    const [y0,z0]=v(i),[y1,z1]=v(i+1);
    const face=[[x-length/2,y+y0,z0],[x+length/2,y+y0,z0],[x+length/2,y+y1,z1],[x-length/2,y+y1,z1]];
    const bark=i%2?'#ab815a':'#94704d';m.face(face,bark);m.face([...face].reverse(),bark);
  }
  for(let dx=-length*.42;dx<=length*.44;dx+=3.4) m.box(x+dx,y+width*.5,0,.4,.45,height,'#765941');
  m.box(x+length/2,y,0,.4,2.3,3.1,'#4d4433');
}
function oneidaVillage(m) {
  barkLodge(m,-2,-4,25,6.4,3.6); barkLodge(m,-4,5,20,6,3.3);
  m.round(11,4,0,2.1,2.1,.6,'#886f4d',8); m.round(11,4,.6,1.1,.3,1.5,'#c79958',6);
  for(let i=0;i<6;i++) m.round(8+i,8,0,.32,.24,2.5+(i%2)*.7,wood,5);
}

const capitals = {
  aegean:{Athens:civicShrine, 'Achaemenid Persia':satrapalHall, Sparta:eurotas, 'Ionian Greeks':ionianPort},
  revolution:{'Continental Army':brickHall,'Great Britain':garrisonWharf,France:frenchCamp,'Oneida Nation':oneidaVillage},
  mediterranean: {'Roman Republic':forum, Carthage:cothon, Syracuse:syracuse, Massylii:numidia},
  'north-sea': {Wessex:wessex, 'Danish host':longhouse, Mercia:mercia, Gwynedd:gwynedd},
  'silk-road': {'Han Empire':han, Xiongnu:steppeCourt, Loulan:loulan, Wusun:wusun},
  andes: {'Inca Empire':inca, 'Chimú':chimu, Chachapoya:chachapoya, Chincha:chincha},
  mexico: {Tenochtitlan:twinTemple, Tlaxcala:tlaxcala, Texcoco:texcoco, Tlacopan:tlacopan},
};

export function signature(m, theme, nation, hue) {
  const build=capitals[theme]?.[nation];
  if(!build) return false;
  m.shadow(18,12);
  build(m,hue);
  return true;
}
