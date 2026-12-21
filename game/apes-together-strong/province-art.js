/* Art shared between the field, the strategic map and the portrait medallions.
   All rectangles are in atlas pixels. Mips are created on demand, once per
   size class, so a distant grove costs just one small blit per tree. */
(() => {
'use strict';
const cells={
 circle:['village-court',7,32,369,304], woodrack:['village-court',378,56,383,282],
 market:['village-court',0,379,377,352], bower:['village-court',379,359,383,384],
 fir:['treeline',2,0,282,435], cedar:['treeline',288,0,605,411],
 birch:['treeline',0,437,347,460], cypress:['treeline',350,433,548,455],
 laurel:['honors',11,47,186,121], regent:['honors',210,11,209,184],
 circlet:['honors',424,70,197,96], mantle:['honors',4,229,205,174],
 badge:['honors',218,210,190,196], pauldron:['honors',421,210,204,205],
 plumes:['honors',7,426,198,174], ribbon:['honors',209,442,208,156], jade:['honors',418,432,209,162],
 cookhouse:['courtyards',2,10,617,608], orchard:['courtyards',624,18,624,557],
 garden:['courtyards',6,656,604,569], shrine:['courtyards',632,636,614,608],
 townhouse:['highcanopy',55,0,547,615], ironHall:['highcanopy',612,0,640,612],
 solarPalace:['highcanopy',5,622,650,632], belfry:['highcanopy',750,613,391,641],
 emplacement:['sentries',39,115,371,344], relay:['sentries',475,5,337,479],
 post:['sentries',873,20,369,456], sandbags:['sentries',15,508,399,287],
 stores:['sentries',434,501,393,308], barrier:['sentries',853,511,379,294],
 diesel:['sentries',13,828,400,394], kitchen:['sentries',418,835,417,382],
 booth:['sentries',842,812,403,393],
 deco:['promenade',9,7,407,407], shop:['promenade',420,45,410,353],
 transit:['promenade',832,47,419,350], medical:['promenade',16,446,396,411],
 glass:['promenade',443,402,367,457], brick:['promenade',865,416,357,447],
 planter:['promenade',57,861,324,381], boulevard:['promenade',509,863,231,378],
 taxi:['promenade',889,949,307,236],
 stilt:['canopy-homes',32,25,410,438], communal:['canopy-homes',500,46,522,417],
 treehall:['canopy-homes',0,475,510,543], workshop:['canopy-homes',531,530,477,456],
 granary:['canopy-services',31,9,460,492], smithy:['canopy-services',530,14,483,479],
 training:['canopy-services',21,515,471,506], clinic:['canopy-services',534,511,470,503],
 firehouse:['port',2,4,405,396], pumps:['port',422,78,383,319], cargoCrane:['port',814,39,440,366],
 grain:['port',0,421,410,395], transformer:['port',415,470,398,342], mill:['port',816,417,438,397],
 repair:['port',0,892,417,334], containers:['port',425,888,385,322], cafe:['port',825,838,429,398],
 spire:['skyline',62,2,405,525], suites:['skyline',560,0,420,532],
 freight:['skyline',8,608,510,387], townhall:['skyline',527,541,494,441],
 guardhouse:['outpost',47,0,445,509], tent:['outpost',513,0,511,509],
 cage:['outpost',18,534,476,481], checkpoint:['outpost',517,542,507,456],
 cement:['bulwark',1,1,430,430], logs:['bulwark',433,1,430,430],
 blastDoor:['bulwark',1,433,430,430], armorPlate:['bulwark',433,433,430,430],
 grove:['groves',0,0,432,420], coconuts:['groves',434,0,442,414],
 flowering:['groves',0,422,431,454], bamboo:['groves',432,419,444,457],
 gatehouse:['garrison',0,8,511,490], command:['garrison',516,0,508,500],
 garage:['garrison',0,530,500,472], depot:['garrison',507,563,517,418],
 canopy:['forest',0,0,516,516], fig:['forest',516,0,508,516],
 thicket:['forest',15,534,487,451], crag:['forest',512,591,512,355],
 terrace:['district',95,5,325,500], awning:['district',605,30,325,475],
 barracks:['district',58,527,403,492], watch:['district',647,526,245,497],
 capital:['landmarks',0,0,580,571], village:['landmarks',580,0,580,571],
 city:['landmarks',0,571,582,589], fort:['landmarks',582,571,578,589],
 ridge:['ridges',0,0,598,516], falls:['ridges',598,0,538,516],
 banyan:['ridges',0,516,617,607], palm:['ridges',617,516,519,607],
 current:['river',1,1,509,509], shoal:['river',514,1,509,509],
 // Only the low moss belongs in the ground tile. Upright ferns use the
 // spring layer so they can bend beneath a moving troop.
 grass:['river',104,532,244,449], earth:['river',514,514,509,509]
};
['powder','talus','prairie','fen','clover','leaves','asphalt','sand','pavers'].forEach((name,i)=>{
 cells[name]=['climates',i%3*320+4,Math.floor(i/3)*320+4,312,312];
});
['pine','glacierRock','snowberry','cane','citrus','ginger','rushes','slate','poppy'].forEach((name,i)=>{
 cells[name]=['alpine',i%3*360+2,Math.floor(i/3)*360,356,356];
});
const species=['gorilla','chimpanzee','orangutan','gibbon','mandrill','capuchin'];
species.forEach((key,i)=>cells[key]=['portraits',i%3*256,Math.floor(i/3)*256,256,256]);
const source=id=>window.ATSVisualAssets?.get?.('province-'+id);
const cache=new Map();
function surface(w,h){
 const tile=document.createElement('canvas');tile.width=w;tile.height=h;return tile;
}
function sprite(name,width){
 const cell=cells[name];if(!cell)return null;
 const [id,x,y,w,h]=cell,level=width<=48?64:width<=116?144:width<=230?256:w;
 const key=name+'-'+level;
 if(cache.has(key))return cache.get(key);
 const sheet=source(id);if(!sheet)return null;
 const size=Math.min(w,level),tile=surface(size,Math.round(size*h/w)),c=tile.getContext('2d');
 c.imageSmoothingQuality='high';c.drawImage(sheet,x,y,w,h,0,0,tile.width,tile.height);
 cache.set(key,tile);return tile;
}
function draw(c,name,x,y,w,h=w,anchor=.85){
 const im=sprite(name,w);if(!im)return false;
 c.drawImage(im,x-w/2,y-anchor*h,w,h);return true;
}
// Overlap both axes of the woodland without turning any crowns upside down.
// Apply the fades on an isolated canvas so an edge can only reveal foliage.
function woodland(img){
 const width=1250,height=832,dx=135,dy=110;
 const cv=surface(width-dx,height-dy),c=cv.getContext('2d');
 const strip=surface(width,height),brush=strip.getContext('2d');
 brush.imageSmoothingQuality='high';brush.drawImage(img,0,0,width,height);
 const fade=brush.createLinearGradient(0,0,dx,0);
 fade.addColorStop(0,'#0000');fade.addColorStop(1,'#000');
 brush.globalCompositeOperation='destination-in';
 brush.fillStyle=fade;brush.fillRect(0,0,width,height);
 const row=surface(cv.width,height),r=row.getContext('2d');
 r.drawImage(strip,-cv.width,0);r.drawImage(strip,0,0);
 const vertical=r.createLinearGradient(0,0,0,dy);
 vertical.addColorStop(0,'#0000');vertical.addColorStop(1,'#000');
 r.globalCompositeOperation='destination-in';r.fillStyle=vertical;r.fillRect(0,0,cv.width,height);
 c.drawImage(row,0,-cv.height);c.drawImage(row,0,0);
 return cv;
}
// Water and grass samples are directionless. Mirror their edges to tile.
function tile(name){
 const key='tile-'+name;if(cache.has(key))return cache.get(key);
 const jungle=name==='jungle',img=jungle?source('jungle'):sprite(name,512);
 if(!img)return null;
 if(jungle){const upright=woodland(img);cache.set(key,upright);return upright}
 const w=384,h=320;
 const cv=surface(w*2,h*2),c=cv.getContext('2d');
 c.imageSmoothingQuality='high';
 for(const i of [1,-1])for(const j of [1,-1]){
  c.setTransform(i,0,0,j,i>0?0:2*w,j>0?0:2*h);
  c.drawImage(img,0,0,w,h);
 }
 cache.set(key,cv);return cv;
}
function texture(c,name,x,y,width,height,span,alpha=1,aspect=1){
 const im=tile(name);if(!im)return false;
 const w=span*(name==='jungle'?1:2),h=w*im.height/im.width*aspect;
 c.save();c.globalAlpha*=alpha;
 for(let u=x%w-w;u<width;u+=w)for(let v=y%h-h;v<height;v+=h)c.drawImage(im,u,v,w+.58,h+.58);
 c.restore();return true;
}
function portrait(c,animal,x,y,r,selected=false){
 const key=species.includes(animal)?animal:'gorilla';
 const image=sprite(key,r*2);if(!image)return false;
 c.save();c.translate(x,y);c.beginPath();c.arc(0,0,r,0,2*Math.PI);
 const gold=c.createLinearGradient(0,-r,0,r);
 for(const [t,col] of [[0,'#fff1bc'],[.22,'#f5be58'],[.6,'#914f1a'],[.89,'#fdd781'],[1,'#8c4915']])gold.addColorStop(t,col);
 c.lineWidth=r*.09+4;c.strokeStyle='#2a1709';c.stroke();
 c.lineWidth=r*.065+2;c.strokeStyle=selected?'#ffe897':gold;c.stroke();
 c.clip();c.drawImage(image,-r,-r,r*2,r*2);c.restore();return true;
}
// Same family of stilt dwellings, service huts and curved roofs in the
// founding settlement, its capital districts and the succession of halls.
const homes={hut:'stilt',lodge:'communal',longhouse:'communal',canopyHut:'treehall',
 warLodge:'treehall',governmentHall:'ironHall',workShelter:'workshop',workshop:'smithy',
 storage:'granary',food:'market',wood:'woodrack',lumber:'woodrack',training:'training',nursery:'clinic',lookout:'belfry',
 cooking:'cookhouse',orchard:'orchard',garden:'garden',rallyGrove:'shrine',gathering:'bower',communal:'circle'};
// A few small translucent stamps do all of the soft lighting, including the
// grounding shadow. They never allocate a gradient per building per frame.
function wash(c,tint,x,y,w,h,amount=1){
 const id='wash'+tint;
 let stamp=cache.get(id);
 if(!stamp){
  stamp=surface(96,96);
  const brush=stamp.getContext('2d'),g=brush.createRadialGradient(48,48,0,48,48,48);
  g.addColorStop(0,tint+'ff');g.addColorStop(.32,tint+'bb');
  g.addColorStop(.72,tint+'38');g.addColorStop(1,tint+'00');
  brush.fillStyle=g;brush.fillRect(0,0,96,96);cache.set(id,stamp);
 }
 const saved=c.globalAlpha;
 c.globalAlpha=saved*amount;c.drawImage(stamp,x-w,y-h,2*w,2*h);c.globalAlpha=saved;
}
// Light is painted at the original openings, so it stays registered when
// the same architecture is used in a larger district or a smaller village.
const lamps={
 circle:[.494,.65],market:[.78,.44],bower:[.304,.46,.748,.46],
 stilt:[.35,.54,.64,.49],communal:[.4,.51,.51,.52,.64,.49],
 treehall:[.36,.54,.62,.54],workshop:[.57,.44],townhouse:[.47,.68,.54,.4],
 ironHall:[.49,.72,.51,.51],solarPalace:[.5,.72,.31,.69,.68,.69],
 belfry:[.25,.38,.75,.38],granary:[.28,.53],smithy:[.37,.67],
 clinic:[.11,.44,.9,.44],training:[.92,.46],cookhouse:[.52,.65,.76,.62],
 shrine:[.22,.69,.69,.69]
};
function life(r,c,key,w,h,variant){
 if(!r||r.detailLevel>=2||r.busyScene||r.reducedMotion||r.camera?.zoom<.69)return;
 const t=r.time||0,phase=(variant%101)*.68,fire=t*8.8+phase;
 const breath=.5+.33*Math.sin(fire)+.17*Math.cos(fire*1.71);
 const anchors=lamps[key];
 const hot=key==='circle'||key==='smithy'||key==='shrine'||key==='cookhouse';
 if(anchors){
  for(let i=0;i<anchors.length;i+=2){
   const x=w*anchors[i],y=h*anchors[i+1];
   const flicker=hot?breath:.5+.35*Math.sin(fire+i*.8)+.15*Math.cos(t*5.4+i);
   const rad=w*(hot?.125:.068)*(1+flicker*.32);
   wash(c,'#ff942d',x,y,rad,rad*1.18,(hot?.36:.17)+flicker*.25);
   if(hot)wash(c,'#fff1a5',x,y,rad*.36,rad*(.41+flicker*.22),.36+.53*flicker);
  }
 }
 if(key==='circle'){
  for(let i=0;i<4;i++){
   const u=(t*.93+phase+i*.25)%1;
   const x=w*(.51+Math.sin(9*u+i)*.035+.11*u),y=h*(.64-.64*u);
   wash(c,'#ffbf47',x,y,1.45,1.97,.98*(1-u));
  }
 }else if(key==='smithy'){
  for(let i=0;i<6;i++){
   const age=(t*.5+phase+i/6)%1;
   const x=w*(.33+.185*age+.022*Math.sin(age*7+t*2));
   const y=h*(.056-age*.49),k=w*(.048+age*.104);
   wash(c,'#f6e5c6',x,y,k,k*1.26,.42*(1-age));
  }
 }else if(key==='solarPalace'){
  wash(c,'#ffbc4d',w*.5,h*.135,w*.17,w*.13,.28+.13*Math.sin(t*1.73));
  wash(c,'#fff8c9',w*.5,h*.135,w*.065,w*.055,.42+.14*Math.cos(t*1.57));
 }else if(key==='garden'||key==='orchard'){
  // Pollinators pause at a flower between arcs. Keep both wings separate
  // so a slow visitor still reads as an insect against the yellow produce.
  const orchard=key==='orchard';
  for(let i=0;i<2;i++){
   const a=t*(1.14+i*.25)+phase+i*3.94;
   const x=w*(.51+.33*Math.sin(a)+.08*Math.cos(2.34*a));
   const y=h*((orchard?.23:.43)+.18*Math.sin(a*2.04)+.025*Math.cos(a*9));
   const spread=.42+.37*Math.sin(t*26+i);
   c.save();c.translate(x,y);c.rotate(.31*Math.sin(a*3));
   c.fillStyle='#523215';c.fillRect(-.52,-1,.98,2.85);
   c.fillStyle=i?'#ffeaa7':'#e6f4f3';
   for(const side of [-1,1]){
    c.beginPath();c.ellipse(side*1.96*spread,-.63,1.85*spread,2.2,side*.64,0,Math.PI*2);c.fill();
   }
   c.restore();
  }
 }
}
function homeSprite(kind,level=0,variant=0){
 let key=homes[kind];
 if(kind==='centre')key=['communal','treehall','ironHall','solarPalace'][level];
 if(kind==='hut'&&level>0)key=level>=2&&variant%3!==0?'townhouse':variant%2?'communal':'stilt';
 if(kind==='canopyHut'&&level>=2)key='townhouse';
 if(kind==='workShelter'&&level>=1)key='smithy';
 return key;
}
function home(c,kind,x,y,w,h=w,level=0,variant=0,r){
 const key=homeSprite(kind,level,variant);
 const frame=cells[key];if(!frame)return false;
 const ratio=frame[4]/frame[3],tall=key==='belfry'||key==='townhouse';
 const width=Math.min(w,h*(tall?1.24:1.075)/ratio),height=width*ratio;
 const im=sprite(key,width*1.77);if(!im)return false;
 c.save();c.translate(x,y);
 // A diffuse shadow spreads outward from the line of the timber footings.
 wash(c,'#191809',0,0,width*.605,width*.217,.75);
 const base=key==='garden'||key==='orchard'||key==='circle'||key==='woodrack'?.735:key==='belfry'?.92:key==='solarPalace'?.9:.848;
 c.translate(-width/2,-height*base);c.drawImage(im,0,0,width,height);
 life(r,c,key,width,height,variant);
 c.restore();return true;
}
function actor(g,f){
 if(f?.party&&f.captain)return f.captain;
 const ids=g.fieldArmies?.forces.find(entry=>entry.id===f?.id)?.memberIds||[];
 for(const id of ids){const a=g.apesById.get(id);if(a?.hp>0)return a}
 return g.king;
}
window.ATSProvinceArt={draw,sprite,source,texture,portrait,actor,home,homeSprite};
})();
