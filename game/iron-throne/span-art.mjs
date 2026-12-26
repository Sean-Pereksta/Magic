import { shadow } from './painted.mjs';

// Endpoints mark the two road contacts inside each painting, in source pixels.
// The bridge follows their bearing. Pillars stay plumb on the oblique plates.
const spans={
  trestle:{sheet:'cartways',box:[13,92,1229,268],a:[59,232],b:[1191,231],size:1.96,feet:[[494,349],[754,349]]},
  timber:{sheet:'cartways',box:[10,520,709,672],a:[98,1113],b:[649,580],size:1.84,feet:[[368,1033],[498,911]]},
  timberEnd:{sheet:'cartways',box:[695,480,530,762],a:[961,1195],b:[960,522],size:1.72},
  vaults:{sheet:'causeways',box:[48,85,1244,711],a:[126,703],b:[1223,119],size:2.27,feet:[[657,653],[933,499]]},
  rise:{sheet:'ford',box:[16,17,989,1502],a:[82,1428],b:[911,103],size:2.29,feet:[[522,1157],[732,797]]},
  stoneEnd:{sheet:'causeways',box:[1343,82,332,725],a:[1509,788],b:[1511,89],size:1.82}
};
const prints=new WeakMap();
const sizes=new WeakMap();
function reduce(plate,visibleWidth){
  if(visibleWidth>=plate.width*.51||plate.width<64)return plate;
  if(!sizes.has(plate)){
    const half=document.createElement('canvas');
    half.width=Math.ceil(plate.width*.5);half.height=Math.ceil(plate.height*.5);
    const ctx=half.getContext('2d');
    ctx.imageSmoothingQuality='high';ctx.drawImage(plate,0,0,half.width,half.height);
    sizes.set(plate,half);
  }
  return reduce(sizes.get(plate),visibleWidth);
}
function impression(source,spec){
  let versions=prints.get(source);
  if(!versions)prints.set(source,versions=new Map());
  if(versions.has(spec))return versions.get(spec);
  const [x,y,w,h]=spec.box,[ax,ay]=spec.a,[bx,by]=spec.b;
  const cell=document.createElement('canvas');
  cell.width=w;cell.height=h;
  const brush=cell.getContext('2d');
  brush.drawImage(source,x,y,w,h,0,0,w,h);
  // The earth at the two ends of the painting dissolves into the actual
  // lane. Only the isolated plate is masked, never the land behind it.
  brush.globalCompositeOperation='destination-in';
  const ramp=brush.createLinearGradient(ax-x,ay-y,bx-x,by-y);
  const edge=spec===spans.stoneEnd?.085:.099;
  for(const [t,a] of [[0,0],[edge,1],[1-edge,1],[1,0]])ramp.addColorStop(t,'rgba(0,0,0,'+a+')');
  brush.fillStyle=ramp;brush.fillRect(0,0,w,h);
  if(spec===spans.timber||spec===spans.timberEnd){
    // The two transparent corners of this sheet share a crop rectangle.
    brush.globalCompositeOperation='destination-out';
    brush.fillStyle='#000';
    if(spec===spans.timber)brush.fillRect(536,427,177,248);
    else brush.fillRect(0,0,106,455);
  }
  versions.set(spec,cell);
  return cell;
}

export function spanView(span,pitch){
  const {stone,length,angle}=span;
  const sine=Math.abs(Math.sin(angle)),cosine=Math.abs(Math.cos(angle));
  const end=cosine<.336,flat=sine<.41;
  if(stone&&flat)return null; // The wide three-arch East Bridge has its own plate.
  const spec=stone?end?spans.stoneEnd:sine>.758?spans.rise:spans.vaults:end?spans.timberEnd:flat?spans.trestle:spans.timber;
  const reach=span.fitted?length:Math.min(stone?49:39,length*spec.size);
  const dx=cosine*reach,dy=sine*reach*pitch;
  const [ax,ay]=spec.a,[bx,by]=spec.b;
  const a=bx-ax,b=ay-by;
  const sign=Math.cos(angle)*Math.sin(angle)>0?-1:1;
  const scale=Math.hypot(dx,dy)/Math.hypot(a,b);
  let xx=scale,yx=0,xy=0,yy=scale;
  if(end){
    xx=scale*(stone?.91:.76);xy=(xx*a-dx)/b;yy=dy/b;
  }else{
    xx=dx/a;yy=scale*(flat?1.2:1);
    yx=(yy*b-dy)/a;
  }
  return {spec,xx:sign*xx,yx:yx/pitch,xy:sign*xy,yy:yy/pitch,
    cx:(ax+bx)/2-spec.box[0],cy:(ay+by)/2-spec.box[1]};
}

export function paintSpan(c,span,pitch,art){
  let plan=spanView(span,pitch);
  if(!plan||!art[plan.spec.sheet])return false;
  const fitted=span.landing?.(Math.min(span.stone?49:39,span.length*plan.spec.size));
  if(fitted){
    const adjusted=spanView(fitted,pitch);
    if(adjusted&&art[adjusted.spec.sheet]){plan=adjusted;span=fitted;}
  }
  const {spec,xx,yx,xy,yy,cx,cy}=plan;
  c.save();c.translate(span.x,span.y);
  const dx=Math.cos(span.angle),dy=Math.sin(span.angle);
  for(let i=-3;i<=3;i++)shadow(c,dx*i*2.6+.35,dy*i*2.6+1.45,5.32,4.65,'#0d222580');
  // The uprights enter the stream at different depths on a diagonal.
  for(const [u,v] of spec.feet||[]){
    const a=u-spec.box[0]-cx,b=v-spec.box[1]-cy,x=xx*a+xy*b,y=yx*a+yy*b;
    const r=span.stone?1.62:1.14;
    shadow(c,x+.28,y,r*1.85,r*.86,'#031c1bee');
    c.beginPath();c.ellipse(x,y,r,r*.32,0,.13,Math.PI-.21);
    c.strokeStyle='#abe3d8af';c.lineWidth=.175;c.stroke();
  }
  c.transform(xx,yx,xy,yy,0,0);
  const plate=impression(art[spec.sheet],spec),matrix=c.getTransform();
  const pixels=plate.width*Math.hypot(matrix.a,matrix.b);
  c.drawImage(reduce(plate,pixels),-cx,-cy,plate.width,plate.height);
  c.restore();
  return true;
}
