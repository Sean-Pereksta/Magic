import { seededRandom } from '../common.js';
import { polygon, line, oval, band, glow, star, TAU } from './paint.js';

// Distant destinations share the same base line. Relief, architecture and light
// are painted once into a transparent plate. Wind, falls and wheels are separate.
export const PALETTES = {
  // sky, horizon, deep shadow, midtone, sunlit edge, atmosphere, near artwork opacity
  countryside:['#3286ad','#ffe4ac','#3c6057','#8f9c61','#ffe49a','#ffa641',.52],
  sea:        ['#317ab3','#fff1c5','#174665','#488da7','#fff2ca','#8cdeed',.09],
  desert:     ['#698bb6','#ffe09d','#733f48','#c5714c','#ffcf82','#f39648',.49],
  jordan:     ['#398796','#d8ffcc','#124850','#459a70','#def6a5','#7bd6b7',.2],
  city:       ['#4686bc','#ffdda1','#6a4850','#c28463','#ffe6aa','#ec9247',.52],
  catacombs:  ['#090f24','#436078','#091527','#304559','#ffbe63','#36b4ce',.16],
  mountains:  ['#36729e','#ffe6d2','#354360','#778ba6','#f6f9ff','#b4deff',.56],
  cedar:      ['#17494d','#ffe6ab','#0b3437','#3d735a','#c2d978','#e5d768',.21],
  ruins:      ['#5a968a','#fff1b9','#344e4b','#7c9472','#f5e4af','#cce475',.44],
  garden:     ['#181236','#8c80b5','#171b3c','#455175','#eef7ff','#bc92ff',.12],
  storm:      ['#1d2545','#83a9c5','#1c2743','#445b77','#cdeaff','#7aadff',.56],
  gates:      ['#508cca','#fff4ca','#79679a','#d0a16d','#fff9e9','#ffce60',.19],
};
function temple(c,p,x,y,w,h,n,broken=false) {
  const [,,dark,mid,lit]=p;
  c.save();c.translate(x,y);c.scale(w/140,h/120);
  const stone=band(c,-58,0,60,0,mid,lit,mid);
  for(let j=0;j<4;j++){
    c.fillStyle=j%2?mid:dark;
    c.fillRect(-70+j*3,-4*(j+1),140-j*6,4);
  }
  c.fillStyle=dark;c.fillRect(-52,-91,104,75);
  for(let i=0;i<n;i++){
    const x=-52+104*i/(n-1),h=broken&&i%3===1?24:68;
    c.fillStyle=mid;c.fillRect(x-6,-16-h,12,h);
    c.fillStyle=lit;c.fillRect(x-5,-16-h,4,h);
    c.fillStyle=stone;c.fillRect(x-8,-22,16,6);c.fillRect(x-8,-19-h,16,7);
  }
  polygon(c,stone,-68,-90,0,-120,68,-90);
  polygon(c,dark,-48,-94,0,-114,48,-94);
  polygon(c,mid,-33,-94,0,-107,33,-94);
  c.fillStyle=stone;c.fillRect(-66,-90,132,6);
  c.fillStyle=dark;c.fillRect(-62,-84,124,3);
  line(c,lit,2,-69,-90,0,-121,69,-90);
  c.restore();
}
function tower(c,p,x,y,w,h,spire=false) {
  const [,,dark,mid,lit]=p;
  c.save();c.translate(x,y);c.scale(w/42,h/112);
  polygon(c,band(c,-24,0,24,0,mid,lit,mid,dark),-24,0,-17,-92,16,-92,24,0);
  polygon(c,dark,7,-91,16,-91,24,0,14,0);
  for(const i of [-95,-80,-35,-6]){
    c.fillStyle=dark;c.fillRect(-21,i,42,5);c.fillStyle=lit;c.fillRect(-21,i,34,2);
  }
  for(let i=-12;i<15;i+=10){
    c.fillStyle=dark;c.fillRect(i,-90,5,10);oval(c,dark,i+2.5,-90,2.5);
  }
  for(let i=0;i<3;i++){c.fillStyle=dark;c.fillRect(-5,-69+i*23,3,8);}
  if(spire){
    polygon(c,mid,-24,-96,0,-136,24,-96);
    polygon(c,dark,0,-136,24,-96,8,-96);
    line(c,lit,2,-24,-96,0,-136,8,-96);
  }else{
    for(let i=-20;i<=16;i+=12){c.fillStyle=mid;c.fillRect(i,-103,7,9);c.fillStyle=lit;c.fillRect(i,-103,7,2);}
  }
  c.restore();
}
export function grove(c,p,x,y,r,rng,conifer=false) {
  const [,,dark,mid,lit]=p;
  c.save();c.translate(x,y);c.scale(r/36,r/36);
  polygon(c,dark,-8,0,-3,-26,-17,-50,-2,-39,2,-67,5,-34,23,-46,6,-23,7,0);
  for(let i=0;i<16;i++){
    const t=i/15,rx=conifer?40-30*t:17+20*Math.sin(t*Math.PI);
    const cy=conifer?-23-t*72:-31-t*35, cx=Math.sin(i*2.4)*rx*.55;
    if(conifer){
      const cone=i%3===0?mid:dark;
      polygon(c,cone,-rx,cy+5,0,cy-23,rx,cy+6,4,cy);
      for(const side of [-1,1])for(let k=1;k<6;k++){
        const x=side*rx*k/6,y=cy-12+16*k/6+3*rng();
        oval(c,k%2?cone:mid,x,y,rx*.29,3+rng()*3,side*.28);
        if(side<0)oval(c,lit+'57',x-2,y-3,rx*.16,1.4,-.36);
      }
    }else{
      oval(c,t<.4?dark:mid,cx,cy,15+rng()*12,12+rng()*6);
      for(let j=0;j<8;j++){
        const u=cx+(rng()-.5)*38,v=cy+(rng()-.5)*23;
        oval(c,j%3?mid:dark+'80',u,v,rng()*6+2,3,rng()-.5);
        if(i>6)oval(c,lit+'6a',u-2,v-9,rng()*3+1,1.8,-.3);
      }
    }
  }
  c.restore();
}
export function village(c,p,x,y,scale,rng,n=10) {
  const [,,dark,mid,lit]=p;
  c.save();c.translate(x,y);c.scale(scale,scale);
  for(let i=0;i<n;i++){
    const x=(rng()-.5)*165,w=18+rng()*36,h=20+rng()*40+(1-i/n)*37;
    if(i%4===1)oval(c,mid,x+w/2,-h,w*.4,w*.34);
    c.fillStyle=mid;c.fillRect(x,-h,w,h);
    c.fillStyle=dark;c.fillRect(x+w*.62,-h,w*.38,h);
    c.fillStyle=lit;c.fillRect(x,-h,w*.62,3);
    c.fillStyle=dark;c.fillRect(x+4,-h+8,4,7);
    if(w>30)c.fillRect(x+13,-h+8,4,7);
    c.fillStyle=lit;c.fillRect(x+w*.74,-h+11,2,5);
  }
  c.restore();
}
export function paintLandmark(c,id) {
  const p=PALETTES[id], [,,dark,mid,lit,air]=p, rng=seededRandom(387);
  c.save();c.translate(260,315);
  if(id==='gates'){
    glow(c,0,-146,198,'#fffecdff');
    for(let i=0;i<3;i++){
      c.lineWidth=i===1?3:1;c.strokeStyle=lit;c.beginPath();c.arc(0,-126,120+i*14,0,TAU);c.stroke();
    }
    for(let i=0;i<36;i++)star(c,148*Math.sin(i*TAU/36),148*Math.cos(i*TAU/36)-126,i%3?3:7,lit);
    for(const side of [-1,1]){
      for(let j=2;j>=0;j--)tower(c,p,side*(75+j*45),-21+j*10,54-j*7,175-j*30,true);
      for(let i=0;i<14;i++){
        c.fillStyle=i%2?mid:lit;c.fillRect(-50-i*4,-13+i*3,100+i*8,3);
      }
    }
    c.strokeStyle=mid;c.lineWidth=16;c.beginPath();c.moveTo(-53,-10);c.lineTo(-53,-117);c.arc(0,-117,53,Math.PI,TAU);c.lineTo(53,-10);c.stroke();
    c.lineWidth=10;c.strokeStyle=lit;c.stroke();
    glow(c,0,-74,95,'#ffffffff');star(c,0,-75,35,'#ffffff');
  }else if(id==='cedar'){
    for(let i=0;i<22;i++)grove(c,p,(rng()-.5)*410,26,18+rng()*28,rng,true);
    polygon(c,dark,-100,13,-20,-28,-14,-78,-75,-153,-13,-118,-11,-204,9,-145,73,-206,21,-97,25,-24,110,24);
    for(let i=0;i<32;i++){
      const y=-67-i*5.3,x=Math.sin(i*2.51)*(142-i*3.2);
      line(c,dark,7,0,y+23,x,y);
      grove(c,p,x,y+20,23+rng()*17,rng);
    }
  }else{
    // Irregular foot of the rock merges into the landscape instead of a straight crop.
    const high=id==='mountains'||id==='storm', elevation=high?134:42;
    polygon(c,band(c,0,-elevation,0,48,mid,dark),-255,40,-148,-14,-67,-elevation,72,-elevation+2,144,-26,255,42);
    for(let i=0;i<120;i++){
      const x=(rng()-.5)*364, y=-elevation*(1-Math.abs(x)/186)+rng()*(elevation+10);
      polygon(c,i%3?dark+'58':lit+'40',x,y,x+12,y-4,x+19,y+14,x-7,y+26);
    }
    if(id==='sea'){
      village(c,p,-77,-17,.58,rng);
      tower(c,p,20,-28,62,164,true);
      glow(c,20,-153,67,'#ffcf74e3');star(c,20,-153,23,lit);
      tower(c,p,75,-17,34,58);
    }else if(id==='countryside'){
      for(let i=0;i<32;i++)grove(c,p,(rng()-.5)*380,-3-rng()*33,9+rng()*14,rng);
      village(c,p,-27,-36,1.06,rng,18);
      tower(c,p,15,-61,42,105);
      temple(c,p,85,-29,90,84,5);
      for(let i=0;i<4;i++)grove(c,p,60-i*30,-6,18+rng()*14,rng);
    }else if(id==='desert'){
      for(const [x,y,w] of [[-91,-147,60],[112,-194,66],[-25,-227,84],[56,-135,31]]){
        polygon(c,mid,x-w,0,x-w*.36,y+34,x-w*.32,y,x+w*.38,y-2,x+w*.34,y+13,x+w,0);
        polygon(c,dark,x+w*.11,y,x+w*.38,y-2,x+w*.34,y+13,x+w,0,x-12,0);
        for(let j=0;j<17;j++)line(c,j%2?dark+'67':lit+'73',rng()*5,x-w*.36,y+j*6,x+w*.12,y+j*6-5);
      }
      temple(c,p,-17,-15,114,90,4,true);
    }else if(id==='jordan'){
      for(let i=0;i<16;i++)grove(c,p,(rng()-.5)*298,-20-rng()*38,32+rng()*40,rng);
      village(c,p,-34,-33,.92,rng);
      for(let i=0;i<5;i++){
        tower(c,p,(i-2)*72,-10,46,92);
        if(i===4)continue;
        const x=(i-2)*72+21;
        c.fillStyle=band(c,x,0,x+31,0,air,lit,'#5ea6ab');c.fillRect(x,-77,31,96);
      }
    }else if(id==='mountains'){
      polygon(c,lit,-154,-36,-54,-146,55,-142,119,-57,46,-84,48,-49,-29,-115,-88,-64,-64,-97);
      temple(c,p,-5,-133,127,95,6);
      tower(c,p,77,-106,30,67,true);
      for(let i=0;i<20;i++)grove(c,p,(rng()-.5)*320,6-rng()*45,8+rng()*13,rng,true);
    }else if(id==='storm'){
      for(const x of [-86,90])tower(c,p,x,-60,49,103,true);
      tower(c,p,0,-110,64,137,true);
      glow(c,0,-274,40,'#54caff');star(c,0,-274,14,lit);
      for(const side of [-1,1])line(c,lit,1,0,-274,side*28,-211,side*24,-196,side*88,-184);
    }else if(id==='garden'||id==='city'){
      village(c,p,-65,-35,1.25,rng,19);
      temple(c,p,18,-80,142,114,6);
      village(c,p,53,-17,1.15,rng);
      for(const x of [-139,-80,75,142])tower(c,p,x,-12,46,95+Math.cos(x)*32);
      if(id==='garden')for(let i=0;i<17;i++)grove(c,p,(rng()-.5)*327,12,17+rng()*32,rng);
    }else{
      for(let i=0;i<4;i++)temple(c,p,(i%2?1:-1)*(80+i*27),0,94,68+i*9,4,true);
      temple(c,p,0,-28,220,185,8,id==='ruins');
      glow(c,0,-80,94,air+'bc');star(c,0,-80,17,lit);
      if(id==='catacombs')for(const x of [-91,91]){
        tower(c,p,x,-24,37,79);
        glow(c,x,-105,44,'#ff833ae8');oval(c,lit,x,-105,4,9);
      }
    }
  }
  // Broad, translucent brush marks catch stone edges without runtime filters.
  c.globalCompositeOperation='source-atop';
  for(let i=0;i<790;i++){
    const x=(rng()-.5)*440,y=rng()*320-292;
    oval(c,i%3?lit+'26':dark+'2b',x,y,rng()*5+1,rng()*2+.2,-.32+rng()*.3);
  }
  c.globalCompositeOperation='destination-out';
  c.fillStyle=band(c,0,-16,0,45,'#00000000','#000000ff');c.fillRect(-260,-16,520,62);
  c.restore();
}
