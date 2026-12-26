import { buildingLevel } from './economy.mjs';
import { shadow, paintFrame } from './painted.mjs';
import { charge, dyed, livery } from './armorial.mjs';

// These are cut sections of buildings. Each belongs behind a particular
// facade, never on the wall face or on an approach road. A superior building
// takes over its family plot. Unrelated construction cannot move a neighbour.
const sections={
  market:[15,110,348,261],envoyOffice:[389,62,358,312],chancery:[812,8,185,366],
  workshop:[1068,67,363,304],intelligenceOffice:[67,390,147,312],
  storehouse:[276,425,417,273],merchantGuild:[699,389,360,311],
  barracks:[1069,447,363,255],range:[10,821,318,239],stable:[339,789,394,271],
  siegeWorks:[756,746,333,312],armory:[1098,715,344,345]
};
const guilds={
  greatGranary:[16,87,391,313],royalArsenal:[425,28,405,372],
  greatStable:[846,20,396,380],siegeFoundry:[11,438,399,375],
  wall:[421,592,418,184],harbor:[966,424,158,388],
  shipyard:[27,844,379,379],boathouse:[415,848,406,375],fair:[843,910,403,313]
};
const upgrade={stable:'greatStable',storehouse:'greatGranary',barracks:'royalArsenal',armory:'siegeFoundry'};

// Positions are measured on the original illustrations. A line describes
// the sill of the parapet which occludes this building's lowest stonework.
const terrace={
  width:637,height:531,
  walls:[
    [[105,188],[154,179],[181,214],[218,224],[257,231],[312,240],[353,236],[365,229],[395,204],[442,203],[468,219],[508,223],[531,211],[565,191]],
    [[113,228],[142,250],[193,269],[261,282],[301,290],[363,284]],
    [[60,289],[102,316],[168,339],[205,351],[246,366],[292,369],[311,353],[372,353],[409,372],[465,363],[518,338],[546,326]],
    [[246,376],[290,382],[308,371],[367,371],[384,375],[411,377]],
    [[153,163],[177,156],[178,138],[197,124],[215,131],[230,116],[259,128],[258,148],[275,141],[286,140],[307,150],[333,138],[377,143],[386,185],[413,172],[421,168],[437,159],[457,163],[472,172],[473,158],[493,140],[516,150],[535,146]]
  ],
  // family, centre, width, height, foreground wall, optional reflection
  plots:[
    ['intelligenceOffice',201,31,82,4],['chancery',282,41,109,4],
    ['envoyOffice',421,69,83,4],['siegeWorks',490,64,69,4],
    ['storehouse',196,82,68,0],['merchantGuild',323,73,79,0],
    ['workshop',463,70,68,0],['armory',516,51,72,0],
    ['range',196,78,45,1,true],['market',285,97,64,1,true],
    ['stable',149,92,65,2,true],['barracks',460,104,80,2],
    ['wall',336,79,23,3]
  ]
};

const dockTown={
  width:1000,height:331,
  walls:[
    [[50,227],[110,196],[240,157],[375,137],[518,126],[715,141],[867,180],[948,222]],
    [[115,136],[325,96],[479,105],[706,91],[827,109]],
    [[870,61],[921,71],[981,59]]
  ],
  plots:[
    ['intelligenceOffice',137,30,74,1],['chancery',215,32,78,1],
    ['envoyOffice',313,87,89,1],['merchantGuild',585,83,73,1],
    ['siegeWorks',689,75,78,1],['armory',779,76,88,1],
    ['stable',152,95,66,0,true],['storehouse',241,92,67,0],
    ['market',344,87,65,0],['workshop',590,87,73,0],
    ['range',673,64,39,0],['barracks',768,118,79,0],['wall',925,87,31,2]
  ]
};

// A port keeps the same built districts when viewed from inland. These
// ledges follow each plate's own rooflines instead of rotating a city sprite.
const families=['intelligenceOffice','chancery','envoyOffice','merchantGuild','siegeWorks','armory','stable','storehouse','market','workshop','range','barracks','wall'];
function harborPlan(height,walls,slots,scale=1){
  const plots=slots.flatMap((row,r)=>row.map(x=>[x,r]));
  return {width:1000,height,walls,plots:families.map((f,i)=>{
    const [x,row]=plots[i];
    return [f,x,scale*(i===0||i===1?41:72),scale*(i===12?34:i===1||i===0?79:64),row,x<380];
  })};
}
const gulf=harborPlan(667,[
  [[94,431],[224,332],[448,264],[661,187],[904,103]],
  [[105,486],[267,421],[472,327],[654,257],[845,168]]
],[[239,367,458,691,779,868],[192,311,416,625,724,819,502]]);
const east=harborPlan(1000,[
  [[143,239],[296,204],[429,126],[531,144]],
  [[49,392],[200,331],[348,265],[462,244]],
  [[74,582],[245,537],[357,439]],
  [[76,796],[214,769],[306,656]]
],[[372,463,540],[129,229,355,452],[102,219,313],[78,157,242]],1.22);
const inlet=harborPlan(750,[
  [[56,157],[178,133],[305,204]],
  [[61,328],[252,354],[419,427],[607,502],[788,595]],
  [[104,469],[284,497],[402,572],[568,668],[823,704]]
],[[114,196,258],[131,267,352,477,561,689],[329,492,624,783]],1.18);
const north=harborPlan(500,[
  [[81,233],[164,205],[343,246],[665,247],[829,201],[927,258]],
  [[98,305],[227,324],[321,335],[672,350],[810,322],[911,283]]
],[[104,198,271,718,796,876],[159,242,314,715,802,872,561]]);
const layouts={terrace,dockTown,gulf,east,inlet,north};
function at(line,x){
  const i=line.findIndex(p=>p[0]>=x);
  if(i<=0)return line[i===0?0:line.length-1][1];
  const [u,v]=line[i-1],[end,y]=line[i];return v+(y-v)*(x-u)/(end-u);
}
export function project(t,family){
  if(t.knownCapital||t.building!=='city'||t.fog&&t.fog!=='visible')return null;
  const elevated=upgrade[family],id=elevated&&buildingLevel(t,elevated)?elevated:family;
  const level=buildingLevel(t,id);
  if(!level&&family!=='wall'&&t.project?.type===family){
    const p=t.project,stage=Math.min(2,Math.max(0,Math.floor(3*(1-p.remaining/Math.max(1,p.total)))));
    return {family,id,name:'works'+stage,level:0,rise:1};
  }
  if(!level||family==='wall'&&!(t.walls>0))return null;
  const name=id==='market'&&level>1?'fair':id;
  return {family,id,name,level,rise:(1+.062*(level-1))*(family!==id?1.13:1)};
}
export function districts(t,layout){
  const result=[],{plots,walls}=layouts[layout];
  for(const [family,x,width,height,row,reverse] of plots){
    const spec=project(t,family);
    if(!spec)continue;
    const ledge=walls[row],y=at(ledge,x);
    result.push({...spec,x,y,ledge,reverse,width,height:height*spec.rise});
  }
  return result;
}
const roofing=new WeakMap();
function localRoof(source,bounds,sheet){
  // Glazed pine and slate roofs are local materials. Keep the limestone,
  // dark beams, market awnings and the owner's banners in their own colours.
  if(sheet!=='groves'&&sheet!=='alpine'&&sheet!=='oasis')return null;
  let variants=roofing.get(source);
  if(!variants)roofing.set(source,variants=new Map());
  const key=sheet+'/'+bounds.join();
  if(variants.has(key))return variants.get(key);
  const [x,y,w,h]=bounds,cell=document.createElement('canvas');
  cell.width=w;cell.height=h;
  const b=cell.getContext('2d',{willReadFrequently:true});
  b.drawImage(source,x,y,w,h,0,0,w,h);
  const data=b.getImageData(0,0,w,h),a=data.data;
  for(let i=0;i<a.length;i+=4){
    const r=a[i],g=a[i+1],blue=a[i+2];
    if(a[i+3]<4||blue>g)continue;
    if(sheet==='oasis'){
      a[i+1]=Math.min(255,g*.965);a[i+2]=Math.min(255,blue*.766);continue;
    }
    if(r-g<41||g-blue<11||r<75||r-g<1.12*(g-blue)||blue>109)continue;
    const mix=Math.min(1,(r-g-41)/29,(g-blue-11)/14);
    const tint=sheet==='groves'?[.49,.89,.44]:[.45,.59,.78];
    const v=.52*r+.25*g+.23*blue;
    for(let j=0;j<3;j++)a[i+j]+=(tint[j]*v-a[i+j])*mix;
  }
  b.putImageData(data,0,0);
  if(variants.size>=16)variants.delete(variants.keys().next().value);
  variants.set(key,cell);return cell;
}
export function extension(c,art,name,house,x,y,w,h,sheet){
  if(name.startsWith('works')){
    if(!art.scaffolds)return;
    const u=art.scaffolds.width/3;
    c.drawImage(art.scaffolds,u*Number(name.at(-1)),0,u,u,x-w*.51,y-h,w*1.02,h);
    return;
  }
  const source=guilds[name]?art.guilds:art.districts;
  const bounds=guilds[name]||sections[name];
  if(!source||!bounds)return;
  const local=localRoof(source,bounds,sheet);
  if(name==='barracks'||name==='royalArsenal'){
    const unit=dyed(local||source,local?[0,0,bounds[2],bounds[3]]:bounds,livery(house),name+(art.charges?'/arms':''),b=>{
      if(name==='barracks'){
        for(const [u,v] of [[176,168],[293,133]])charge(b,art,house,u,v,21);
      }
    });
    c.drawImage(unit,x-w*.5,y-h,w,h);
  }else if(local)c.drawImage(local,x-w*.5,y-h,w,h);
  else c.drawImage(source,...bounds,x-w*.5,y-h,w,h);
}

export function drawDistricts(c,art,t,house,x,y,size,layout){
  if(!art?.districts||!art.guilds||size<48)return;
  const plan=layouts[layout],parts=districts(t,layout);
  if(!parts.length)return;
  c.save();c.translate(x-size/2,y);c.scale(size/plan.width,size/plan.width);
  c.translate(0,-plan.height);c.imageSmoothingQuality='high';
  for(const part of parts){
    const {x,y,width:w,height:h,reverse,ledge,name}=part;
    // Only this roof and its exposed facade are in front of the buildings
    // behind it. The parapet and its approach stairs remain in front.
    c.save();c.beginPath();c.moveTo(0,-plan.height);
    c.lineTo(plan.width,-plan.height);c.lineTo(plan.width,ledge.at(-1)[1]);
    for(let i=ledge.length-1;i>=0;i--)c.lineTo(...ledge[i]);
    c.lineTo(0,ledge[0][1]);c.closePath();c.clip();
    c.translate(x,y);if(reverse)c.scale(-1,1);
    const slope=(at(ledge,x+w*.39)-at(ledge,x-w*.39))/(w*.78);
    const depth=Math.max(h*.19,Math.abs(slope)*w*.42);
    shadow(c,w*.084,-h*.18,w*.691,h*.298,'#402813d1');
    extension(c,art,name,house,0,depth,w,h);
    c.restore();
    if(layout==='terrace'&&art.limestone&&name!=='wall'){
      for(const side of [-1,1]){
        const px=x+side*w*.421,py=at(ledge,px);
        paintFrame(c,art,'scrub',px,py-1,Math.min(19,w*.353));
      }
    }
  }
  c.restore();
}
