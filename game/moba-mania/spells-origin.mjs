// First five heroes. Every flourish lives on the cast clock, never the battle
// RNG. The three-dimensional stage already draws projectiles and gameplay
// warnings, so ranged casts animate their source and keep the line of fire clear.
const {sin,cos,PI}=Math, TAU=2*PI;
const unit=x=>Math.min(1,Math.max(0,x));
const grow=x=>1-(1-unit(x))**3;
const pulse=x=>sin(PI*unit(x));
const envelope=(p,end=1)=>Math.min(1,.24+9*p,Math.max(0,(end-p)*3.6));
const amount=(f,full,low,reduced)=>f.reduce?reduced:f.low?low:full;
const gold='#ffce64', ivory='#fff6cf', blue='#47acff', ice='#c2fbff', indigo='#6555e5';
const ember='#ff4c22',darkRed='#922735',lime='#b5ff74',jade='#32d58d';
const pink='#ff649d',pearl='#ffe1f7',violet='#c78aff',purple='#7c3edf';

function rim(f,x,y,z,r,color,yaw=0,pitch=0,shape='ring'){
  if(r>.1)f.mesh(shape,color,x,y,z,2*r,1,2*r,yaw,pitch,0,'glow');
}
function twinkle(f,x,y,z,size,color=ivory){
  if(size>.1)f.mesh('star',color,x,y,z,size,size,size,0,-.88,f.p*PI,'glow');
}
// Local +forward / +side coordinates for an ability fired in any direction.
function plume(f,shape,c,forward,h,side,w,height,d,tilt,finish='glow'){
  const a=f.angle;
  f.mesh(shape,c,f.x+forward*cos(a)-side*sin(a),h,f.z+forward*sin(a)+side*cos(a),
    w,height,d,-a,tilt,0,finish);
}
function jag(f,x,y,z,X,Y,Z,w,color,n,phase){
  let px=x,py=y,pz=z;
  for(let j=1;j<=n;j++){
    const t=j/n,bend=sin(t*PI)*14;
    const q=x+(X-x)*t+cos(j*4.7+phase)*bend;
    const h=y+(Y-y)*t,v=z+(Z-z)*t+sin(j*3.3+phase)*bend;
    f.line(color,px,py,pz,q,h,v,w);
    px=q;py=h;pz=v;
  }
}

export const spells={
  'blue-storm'(f){
    const {tx:x,tz:z,r,p,age}=f;
    const q=unit((age-.55)/.35),power=envelope(p);
    // A split halo condenses before the first actual lightning impact.
    const count=amount(f,6,4,2);
    for(let i=0;i<count;i++){
      const a=TAU*i/count+age*2.8,d=r*(.85-.4*unit(age/.55)+q*.35);
      const u=x+d*cos(a),v=z+d*sin(a),h=58+9*sin(2*a);
      f.mesh('crystal',i%2?ice:blue,u,h,v,8*power,24*power,8*power,-a,.41,0,'glow');
      if(!f.reduce)f.mesh('sphere','#4f62b3',u,h+13,v,31*power,13*power,20*power,-a);
    }
    if(age<.55){
      rim(f,x,62,z,r*(.85-.4*age/.55),blue);
      twinkle(f,x,73,z,13+age*32,ice);
      return;
    }
    const n=amount(f,5,3,1);
    for(let i=0;i<n;i++){
      const a=i*TAU/n,d=i?r*.65:0;
      jag(f,x,105,z,x+d*cos(a),3,z+d*sin(a),power*(i?3:6),i%2?blue:ice,
          amount(f,6,4,3),Math.floor(q*6)+i*5);
    }
    rim(f,x,4,z,r*grow(q)*power,ice);
  },

  forcefield(f){
    const {tx:x,tz:z,p,r}=f,n=amount(f,8,6,4),s=envelope(p);
    const d=r*grow(p*4),height=4+40*pulse(p);
    for(let i=0;i<n;i++){
      const a=TAU*i/n,b=TAU*(i+1)/n;
      const px=x+d*cos(a),pz=z+d*sin(a);
      f.line(ice,px,height,pz,x+d*cos(b),height,z+d*sin(b),2.4*s);
      f.mesh('crystal',blue,px,height,pz,11*s,23*s,11*s,-a,p,0,'solid');
      if(!f.reduce)f.line(blue,px,2,pz,px,height,pz,3*s);
      if(!f.reduce&&!f.low)twinkle(f,px,height+7,pz,12*s,ice);
    }
    rim(f,x,4,z,d*s,blue);
    rim(f,x,height,z,d*.62*s,ice,p*3,0,'arc');
  },

  'spirit-warriors'(f){
    const {p,tx:x,tz:z}=f;
    const n=f.unit?.talents?.[8]==='arc-legion'?5:3;
    for(let i=0;i<n;i++){
      const a=i*TAU/n,px=x+35*cos(a),pz=z+35*sin(a);
      const s=envelope(p),y=4+54*grow(p*1.4);
      rim(f,px,4,pz,24*s,blue);
      f.mesh('crystal',ice,px,y,pz,6*s,38*s,6*s,-a,0,0,'glow');
      if(!f.reduce){
        f.line(blue,px-9*s,y-11,pz,px+9*s,y-11,pz,4*s);
        twinkle(f,px,y+16,pz,15*s);
      }
      if(!f.low&&!f.reduce){
        rim(f,px,y*.61,pz,16*s,indigo,a+5*p,.32,'arc');
        rim(f,px,y*.4,pz,13*s,ice,a-5*p,-.32,'arc');
      }
    }
  },

  'rift-step'(f){
    const {p,x,z,tx,tz,r,angle:a}=f,s=envelope(p);
    const flare=grow(p*2.9);
    // Two opposing rifts, with arcing fragments moving into the exit.
    rim(f,x,25,z,37*(1-p),indigo,PI/2-a,PI/2);
    rim(f,tx,26,tz,39*s,ice,PI/2-a,PI/2);
    rim(f,tx,4,tz,r*flare*s,blue);
    for(const side of [-1,1]){
      const w=side*37*pulse(p);
      f.line(indigo,x-w*sin(a),27,z+w*cos(a),tx+w*sin(a),23,tz-w*cos(a),3*s);
    }
    const n=amount(f,15,8,4);
    for(let i=0;i<n;i++){
      const b=i*TAU/n,d=flare*r*(i%2 ? .67 : .96);
      f.mesh('crystal',i%2?blue:ice,tx+d*cos(b),8+44*pulse(p*(1+i%2*.5)),tz+d*sin(b),
        8*s,34*s,8*s,-b,0,-.87,'glow');
      if(!f.reduce){
        const u=unit((p*1.3-i/n*.34));
        twinkle(f,x+(tx-x)*u,20+34*pulse(u),z+(tz-z)*u,11*pulse(u),ice);
      }
    }
  },

  'dragon-flight'(f){
    const {p,angle:a}=f,s=envelope(p,.82),n=amount(f,7,4,2);
    // A pair of flame wings fanning away as the dragon leaves the caster.
    for(const sign of [-1,1]){
      for(let j=0;j<n;j++){
        const u=j/(n-1),w=sign*(17+u*58)*grow(p*6),h=19+u*34+sin(u*PI)*13;
        plume(f,'crystal',j%2?ember:'#ff972d',22-u*38,h,w,12*s,(26-u*9)*s,20*s,sign*.75,'solid');
        if(!f.reduce)plume(f,'cone',gold,24-u*38,h+3,w,6*s,22*s,11*s,sign*.75);
        if(!f.low&&!f.reduce)plume(f,'sphere',ivory,24-u*47,55+40*p+u*7,w,5*s,8*s,5*s,0);
      }
    }
    rim(f,f.x+27*cos(a),25,f.z+27*sin(a),31*s,gold,PI/2-a,PI/2);
  },

  'flame-ring'(f){
    const {x,z,p,r}=f,s=envelope(p),d=r*grow(p*2.7),n=amount(f,16,10,8);
    rim(f,x,4,z,d*s,ember);
    rim(f,x,6,z,d*.86*s,gold);
    for(let i=0;i<n;i++){
      const a=i*TAU/n+p*.85,h=(27+17*sin(i*1.3+8*p))*s;
      const u=x+d*cos(a),v=z+d*sin(a);
      f.mesh('cone',i%2?ember:'#ff8e21',u,3+h/2,v,15*s,h,25*s,-a,-.38,-.32,'solid');
      if(!f.reduce)f.mesh('crystal',gold,u,8+h*.44,v,12*s,h*.98,12*s,-a,-.46,-.12,'glow');
      if(!f.reduce&&!f.low)twinkle(f,u,8+h+17*p,v,8*s);
    }
  },

  'dragon-shield'(f){
    const {p,unit:h}=f,x=h?.x??f.x,z=h?.y??f.z,s=envelope(p),n=amount(f,10,7,4);
    for(let i=0;i<n;i++){
      const a=i*TAU/n+p*2.35,d=31+7*sin(PI*p);
      const u=x+cos(a)*d,v=z+sin(a)*d,y=21+6*cos(a*2);
      f.mesh('crystal',darkRed,u,y,v,10*s,34*s,22*s,-a,0,-.28);
      f.mesh('crystal',gold,u+cos(a)*4,y+5,v+sin(a)*4,6*s,26*s,14*s,-a,0,-.28,'glow');
      if(!f.reduce)twinkle(f,u,y+15,v,10*s);
    }
    rim(f,x,4,z,34*s,ember);
    rim(f,x,41,z,29*s,gold);
  },

  'sky-cleave'(f){
    const {x,z,tx,tz,p,age,r,angle:a}=f,s=envelope(p);
    // Aerial streak stops above the delayed .35s impact. Fissures radiate
    // out from the landing point only once the stun has resolved.
    const q=unit(age/.35),h=84*pulse(q),u=x+(tx-x)*q,v=z+(tz-z)*q;
    if(age<.35){
      for(const side of [-1,1]){
        const w=side*14;
        f.line(gold,x-w*sin(a),25,z+w*cos(a),u,h+26,v,4);
      }
      f.mesh('crystal',ember,u,h+25,v,18,63,18,-a,0,.74,'solid');
      f.mesh('crystal',ivory,u,h+25,v,10,73,10,-a,0,.74,'glow');
      rim(f,tx,5,tz,r*(1-q),ember);
      return;
    }
    const impact=unit((age-.35)/.55),n=amount(f,10,6,4),d=r*grow(impact*2);
    rim(f,tx,4,tz,d*s,gold);
    for(let i=0;i<n;i++){
      const b=i*TAU/n+a,ex=tx+cos(b)*d,ez=tz+sin(b)*d;
      const mx=tx+cos(b+.24)*d*.5,mz=tz+sin(b+.24)*d*.5;
      f.line(ember,tx,4,tz,mx,4,mz,7*s);
      f.line(gold,mx,4,mz,ex,4,ez,4*s);
      if(!f.reduce)f.mesh('crystal','#743433',ex,6+33*pulse(impact),ez,12*s,33*s,13*s,-b,0,-impact*4);
      if(!f.reduce&&!f.low)twinkle(f,ex,15+44*pulse(impact),ez,13*s,gold);
    }
  },

  'healing-tree'(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p),h=61*grow(p*3)*s;
    const n=amount(f,7,5,3),finish=f.action.occupied?'canopy':'lit';
    f.mesh('cone','#84552f',x,2+h*.5,z,15*s,h,15*s,0,0,0,finish);
    rim(f,x,4,z,r*grow(p*2)*s,jade);
    for(let i=0;i<n;i++){
      const a=i*TAU/n,d=s*(24+i%2*11);
      const u=x+d*cos(a),v=z+d*sin(a),y=h*(.69+.17*(i%3));
      f.line('#926239',x,h*.41,z,u,y,v,5*s,finish);
      f.mesh('sphere',i%2?'#52b446':'#99df49',u,y,v,31*s,19*s,27*s,-a,.32,0,finish);
      if(!f.reduce){
        f.mesh('leaf',lime,u,y+11*s,v,10*s,19*s,20*s,-a,.46,-.87,'glow');
        twinkle(f,x+r*.66*cos(a+p),4+68*p,z+r*.66*sin(a+p),10*s,ivory);
      }
      if(!f.reduce&&!f.low){
        const bx=x+r*.85*cos(a-p),bz=z+r*.85*sin(a-p),by=5+38*p;
        f.mesh('box',jade,bx,by,bz,5*s,18*s,4*s,0,0,0,'glow');
        f.mesh('box',jade,bx,by,bz,18*s,5*s,4*s,0,0,0,'glow');
      }
    }
  },

  treants(f){
    const {tx:x,tz:z,p}=f,s=envelope(p),n=amount(f,6,3,2);
    // Two clumps of roots curl around the two guardian arrival sites.
    for(const sign of [-1,1]){
      const cx=x+35*sign;
      rim(f,cx,4,z,31*s,lime);
      for(let i=0;i<n;i++){
        const a=i*TAU/n,w=24*s;
        const u=cx+w*cos(a),v=z+w*sin(a);
        const ex=cx+w*cos(a+sign*.85),ez=z+w*sin(a+sign*.85);
        const h=(30+12*sin(a+sign))*s;
        f.line('#6f451d',u,3,v,ex,h,ez,7*s,'lit');
        f.mesh('leaf',i%2?lime:'#58cd4f',ex,h,ez,10*s,23*s,13*s,-a,.37,-.73,'solid');
        if(!f.reduce)f.line(jade,u,4,v,ex,h+7,ez,2*s);
        if(!f.reduce&&!f.low)twinkle(f,ex,h+13,ez,9*s);
      }
    }
  },

  bear(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p),d=r*grow(p*4)*s;
    rim(f,x,5,z,d,gold);
    // A four-toed footprint stamped into the ground with split ochre slabs.
    f.mesh('disk','#ffac49',x,5,z+d*.23,d*.78,1,d*.56,0,0,0,'glow');
    for(let i=0;i<4;i++){
      const a=-2.63+i*.7,u=x+d*cos(a)*.61,v=z+d*sin(a)*.61;
      f.mesh('disk',gold,u,5,v,16*s,1,23*s,.35*i-.52,0,0,'glow');
      f.mesh('cone','#fff6c3',u,7,v-14*s,7*s,16*s,8*s,0,-1.16,0,'glow');
    }
    if(f.reduce)return;
    const n=amount(f,13,7,0);
    for(let i=0;i<n;i++){
      const a=i*TAU/n,u=x+cos(a)*d,v=z+sin(a)*d;
      f.mesh('crystal','#986647',u,4+pulse(p)*(18+i%3*8),v,13*s,23*s,12*s,-a,0,-p*4);
      rim(f,u,4,v,7*s,'#f4c567');
    }
  },

  wolves(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p);
    const n=f.unit?.talents?.[10]==='druid-alpha'?5:3;
    // Crescent moon overhead, with one arc and a star for every summoned wolf.
    rim(f,x,64,z,24*s,ice,-PI,.72,'arc');
    for(let i=0;i<n;i++){
      const a=i*TAU/n,b=a+p*1.7,d=r*grow(p*4);
      const u=x+cos(b)*d,v=z+sin(b)*d;
      rim(f,x,6+i,z,d*s,i%2?blue:jade,-b,.21,'arc');
      if(!f.reduce){
        twinkle(f,u,25+21*pulse(p),v,17*s);
        f.line(ice,x+cos(a)*35,9,z+sin(a)*35,u,25,v,2.2*s);
      }
      if(!f.reduce&&!f.low){
        for(let j=-1;j<=1;j++){
          const t=a+j*.17;
          f.mesh('crystal',ice,x+cos(t)*d*.67,13,z+sin(t)*d*.67,5*s,28*s,5*s,-t,0,-1.22,'glow');
        }
      }
    }
  },

  'rose-light'(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p),n=amount(f,10,7,6);
    const d=r*grow(p*2.5);
    rim(f,x,4,z,d*s,pearl);
    for(let i=0;i<n;i++){
      const a=i*TAU/n+p*.59,u=x+d*.53*cos(a),v=z+d*.53*sin(a);
      // The petals swing up and out around an open centre.
      f.mesh('leaf',i%2?pink:'#ffb0bf',u,8+16*p,v,20*s,d*.46*s,14*s,-a,0,-1.32+p*.9,'glow');
      if(!f.reduce){
        twinkle(f,x+d*.88*cos(a),10+38*p,z+d*.88*sin(a),15*s,ivory);
        f.mesh('crystal',pearl,u,10+16*p,v,6*s,24*s,11*s,-a,0,-.96,'solid');
      }
      if(!f.reduce&&!f.low)rim(f,u,7,v,19*s,pink,-a,.46,'arc');
    }
    twinkle(f,x,18,z,24*s,ivory);
  },

  inspire(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p),n=amount(f,7,5,3);
    rim(f,x,7,z,r*grow(p*3)*s,pink);
    // Two wing fans, with a wake of trailing feathers.
    for(const sign of [-1,1]){
      for(let i=0;i<n;i++){
        const u=i/(n-1),d=r*(.12+u*.61)*grow(6*p);
        const h=12+d*.34+sin(u*PI)*13+10*sin(p*TAU);
        f.mesh('leaf',i%2?pearl:pink,x+d*sign,h,z+9*u,
          19*s,(46-u*20)*s,16*s,0,.42,-sign*(.31+u*.53),'solid');
        if(!f.reduce)f.mesh('crystal',gold,x+d*sign,h+5,z+9*u,
          6*s,34*s,10*s,0,.47,-sign*(.31+u*.53),'glow');
        if(!f.low&&!f.reduce)twinkle(f,x+sign*d,h-15,z+d*.44,9*s);
      }
    }
    rim(f,x,61,z,26*s,gold);
  },

  sanctuary(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p),n=amount(f,8,5,4),h=78*grow(p*3)*s;
    const d=r*.89*grow(p*3);
    rim(f,x,3,z,d*s,violet);
    rim(f,x,h,z,d*.39*s,gold);
    // A rose-glass canopy outlined with pointed arches; centre stays clear.
    for(let i=0;i<n;i++){
      const a=i*TAU/n+p*.35,c=cos(a),b=sin(a);
      const u=x+d*c,v=z+d*b,ex=x+d*.81*c,ez=z+d*.81*b;
      f.line(pink,u,4,v,ex,h*.69,ez,4*s);
      f.line(pearl,ex,h*.69,ez,x+d*.39*c,h,z+d*.39*b,2.6*s);
      if(!f.reduce){
        f.mesh('crystal',violet,u,18,v,12*s,39*s,12*s,-a,0,.27,'solid');
        twinkle(f,ex,h*.69,ez,14*s,gold);
      }
    }
  },

  'seraph-lance'(f){
    const {x,z,p,angle:a}=f,s=envelope(p,.78),n=amount(f,10,6,4);
    const u=x+cos(a)*39,v=z+sin(a)*39;
    rim(f,u,29,v,34*s,gold,PI/2-a,PI/2);
    rim(f,u,29,v,29*s,pink,PI/2-a,PI/2);
    for(let i=0;i<n;i++){
      const b=i*TAU/n+p*2,d=36*s;
      plume(f,'crystal',i%2?pink:ivory,39,29+cos(b)*d,sin(b)*d,7*s,22*s,7*s,b);
      if(!f.reduce)plume(f,'star',pearl,23+p*38,29+cos(b)*d*.81,sin(b)*d*.81,9*s,9*s,9*s,b);
    }
    twinkle(f,u,29,v,27*s);
  },

  'venom-arrow'(f){
    const {p,x,z,angle:a}=f,s=envelope(p,.81),n=amount(f,10,5,4);
    // Twin coils of corrosive droplets twist around the release point.
    for(const sign of [-1,1]){
      for(let i=0;i<n;i++){
        const t=i/n,b=t*TAU+p*4.7,w=(10+t*9)*sign;
        const size=(4+t*5)*s;
        plume(f,'sphere',i%2?lime:'#409140',21+t*38,26+w*sin(b),w*cos(b),size,size,size,0,'solid');
        if(!f.reduce)plume(f,'sphere',ivory,22+t*38,27+w*sin(b),w*cos(b),size*.42,size*.42,size*.42,0);
      }
    }
    rim(f,x+40*cos(a),26,z+40*sin(a),21*s,lime,PI/2-a,PI/2);
  },

  'fan-arrows'(f){
    const {p,angle}=f,s=envelope(p,.74),n=f.unit?.talents?.[8]==='ranger-volley'?7:5;
    const d=35+47*grow(p*2.8);
    // Match the simulation's 0.155 radian spacing without drawing a second arrow.
    for(let i=0;i<n;i++){
      const a=angle+(i-(n-1)/2)*.155,c=cos(a),b=sin(a);
      const u=f.x+c*d,v=f.z+b*d;
      f.line(i%2?violet:ice,f.x+c*23,25,f.z+b*23,u,18,v,3*s);
      if(!f.reduce){
        twinkle(f,u,18,v,8*s,pearl);
        f.mesh('crystal',purple,u,17,v,6*s,18*s,7*s,-a,0,-1.45,'solid');
      }
    }
    rim(f,f.x,9,f.z,42*s,violet,-angle,0,'arc');
  },

  'stun-bomb'(f){
    const {age,x,z,tx,tz,r,p}=f;
    if(age<.55){
      // Visible lob peaks halfway through the warning. The projectile is a
      // presentation of the timed zone, so it always lands at .55 seconds.
      const q=age/.55,h=22*(1-q)+10+275*q*(1-q);
      const u=x+(tx-x)*q,v=z+(tz-z)*q;
      f.mesh('sphere','#3b235c',u,h,v,23,23,23);
      rim(f,u,h,v,13,violet,0,q*TAU);
      f.line(gold,u,h+10,v,u+6,h+18,v+3,3,'lit');
      twinkle(f,u+6,h+18,v+3,11+4*sin(q*19),ivory);
      const n=amount(f,8,5,3);
      for(let i=1;i<=n;i++){
        const t=unit(q-.026*i),d=(1-i/(n+1))*7;
        f.mesh('sphere',i%2?gold:violet,x+(tx-x)*t,22*(1-t)+10+275*t*(1-t),z+(tz-z)*t,d,d,d,0,0,0,'glow');
      }
      return;
    }
    const n=amount(f,12,7,4),s=envelope(p),q=unit((age-.55)/.35);
    const d=r*grow(q*1.4);
    rim(f,tx,6,tz,d*s,violet);
    rim(f,tx,4,tz,d*.77*s,gold);
    for(let i=0;i<n;i++){
      const a=i*TAU/n+q*.36,px=tx+d*cos(a),pz=tz+d*sin(a),h=19+28*pulse(q);
      f.line(purple,tx,5,tz,px,7,pz,6*s);
      twinkle(f,px,h,pz,21*s,i%2?ivory:violet);
      if(!f.reduce)f.mesh('crystal',violet,px,h*.5,pz,11*s,34*s,11*s,-a,0,-.56,'glow');
    }
  },

  'long-shot'(f){
    const {x,z,p,angle:a}=f,s=envelope(p,.82);
    // The sight contracts around the firing axis; a set of narrow vanes
    // kicks backwards with the recoil.
    const n=amount(f,4,3,2);
    for(let i=0;i<n;i++){
      const u=i/n,d=27+33*u+23*p;
      rim(f,x+d*cos(a),27,z+d*sin(a),(31-u*17)*s,i%2?pearl:purple,PI/2-a,PI/2);
    }
    for(const side of [-1,1]){
      for(let i=0;i<n;i++){
        const h=32-i*3,d=side*(16+i*7);
        plume(f,'leaf',i%2?violet:purple,22-i*8-34*p,h,d,33*s,7*s,13*s,-side*.6,'solid');
        if(!f.reduce)plume(f,'crystal',pearl,22-i*8-34*p,h+5,d,30*s,4*s,8*s,-side*.6);
      }
    }
    twinkle(f,x+42*cos(a),27,z+42*sin(a),24*s,ice);
  }
};
