// Shared visual vocabulary for Cadence, Mirelle, Knell, Zephyr and Prism.
// Animation follows the combat clock. No particles or timers survive a replay.
const {PI, sin, cos, max, min, sqrt} = Math;
const tau=2*PI, clamp=n=>min(1,max(0,n));
const ease=p=>1-(1-p)**3;
const pulse=(p,attack=.14,release=.38)=>max(0,min(1,p/attack,(1-p)/release));
const tints=['#5af4ff','#e895ff','#ffbf5f','#91ffd8','#a1adff','#ff87b2'];
const brass='#bf641e',sun='#ffc343',silk='#fff4bc',aqua='#56ffe1',ivory='#e6fffb',pink='#ff72ac';

function halo(f,color,x,z,r,y=5,finish='glow') {
  if(r>1)f.mesh('ring',color,x,y,z,2*r,.4,2*r,0,0,0,finish);
}
function note(f,color,x,y,z,s) {
  // An eighth note tipped toward the camera. Keep the stem in silhouette.
  f.mesh('sphere',color,x-4*s,y,z,13*s,9*s,8*s,0,0,.4,'solid');
  f.line(color,x+s,y,z,x+s,y+23*s,z-6*s,2.7*s,'solid');
  f.mesh('leaf',color,x+6*s,y+19*s,z-5*s,13*s,8*s,5*s,0,0,-.7,'solid');
  if(!f.low&&!f.reduce)f.mesh('sphere',color,x-4*s,y,z,18*s,14*s,14*s,0,0,0,'glow');
}
function bloom(f,x,y,z,span,phase,petals,color,opening) {
  // Petals rise as a closed bud, then progressively flatten into a rosette.
  const rise=cos(opening*1.5),reach=sin(opening*1.5);
  for(let i=0;i<petals;i++){
    const a=phase+i*tau/petals;
    f.mesh('leaf',i%2?color:'#ffb6c5',x+cos(a)*span*.44*reach,y+span*.37*rise,
      z+sin(a)*span*.44*reach,span*.43,span,span*.24,PI/2-a,opening*1.5,0,'lit');
  }
  f.mesh('sphere',sun,x,y+span*.17,z,span*.46,span*.37,span*.46,0,0,0,'solid');
}
function bell(f,x,y,z,s,swing){
  const skew=sin(swing)*s;
  f.mesh('sphere',brass,x,y+12*s,z,25*s,21*s,25*s);
  f.mesh('rod',sun,x,y+23*s,z,6*s,9*s,6*s);
  f.mesh('cone','#ec933d',x+4*skew,y+9*s,z,35*s,37*s,35*s,0,0,swing);
  f.mesh('rod',sun,x+6*skew,y-8*s,z,39*s,5*s,39*s,0,0,swing,'solid');
  f.mesh('sphere',silk,x+16*skew,y-12*s,z,10*s,11*s,10*s,0,0,0,'glow');
}
function plume(f,x,y,z,a,s,color){
  // The central shaft and offset vanes make a feather at tactical zoom.
  const vx=cos(a)*s,vz=sin(a)*s;
  f.line(ivory,x-vx*16,y-5*s,z-vz*16,x+vx*20,y+6*s,z+vz*20,1.6*s);
  for(const side of [-1,1]){
    f.mesh('leaf',side>0?color:ivory,x+vx*3-vz*4*side,y+s,z+vz*3+vx*4*side,
      7*s,30*s,4*s,PI/2-a-.24*side,1.25,0,'solid');
  }
}
function path(f,u,lateral=0){
  return [f.x+(f.tx-f.x)*u-sin(f.angle)*lateral,f.z+(f.tz-f.z)*u+cos(f.angle)*lateral];
}
function diamond(f,x,y,z,r,color,rotation){
  f.mesh('crystal',color,x,y,z,r,r*2.2,r,rotation,.2,0,'lit');
  f.mesh('crystal',color,x,y,z,r*1.27,r*2.5,r*1.27,rotation,.2,0,'glow');
}

const animated={
  'piercing-note'(f){
    const {x,z,p,angle:a}=f,t=clamp(f.age/.5),s=pulse(t);
    if(!s)return;
    for(let i=0;i<3;i++){
      const d=25+32*t-i*8,xx=x+cos(a)*d,zz=z+sin(a)*d;
      f.mesh('ring',i===0?pink:silk,xx,25,zz,(35+i*9)*s,1,(35+i*9)*s,PI/2-a,PI/2,0,'glow');
    }
    // Counter-rotating pairs leave the center clear for the live projectile.
    for(const side of [-1,1]){
      const off=side*(18+33*t),d=22+21*t;
      note(f,side>0?pink:silk,x+cos(a)*d-sin(a)*off,32+18*sin(PI*p),z+sin(a)*d+cos(a)*off,.93*s);
    }
  },
  'sheltering-chime'(f){
    const {tx:x,tz:z,p,r}=f,s=pulse(p),n=f.low?4:8,rad=r*ease(clamp(1.7*p));
    halo(f,silk,x,z,rad);
    halo(f,'#fcac60',x,z,rad*.82,6+12*s);
    for(let i=0;i<n;i++){
      const a=tau*i/n+p*.82,xx=x+rad*cos(a),zz=z+rad*sin(a);
      const height=32+16*sin(a*3+p*6);
      f.mesh('rod',i%2?pink:silk,xx,6+s*height/2,zz,4*s,height*s,4*s,0,0,0,'glow');
      note(f,i%2?ivory:sun,xx,8+s*height,zz,.74*s);
    }
  },
  'skipbeat'(f){
    const {p}=f,n=f.low?5:9;
    for(let i=0;i<n;i++){
      const q=i/(n-1),s=pulse(clamp((p-q*.25)/.66)),[x,z]=path(f,q,12*sin(q*2*PI));
      if(s)note(f,i%2?pink:'#b599ff',x,9+25*sin(q*PI)+p*15,z,s*.84);
    }
    const stop=clamp(p*1.38);
    if(stop<1)halo(f,'#eea8ff',f.tx,f.tz,15+32*stop,5+stop*24);
  },
  'grand-finale'(f){
    const {p,r,tx:x,tz:z}=f,mode=f.unit?.resonance?.finaleNote??0;
    const color=[pink,'#ffe683','#c67cff'][mode],n=f.low?4:8;
    const hit=clamp((f.age-.65)/.25),s=pulse(p,.18,.14);
    // A circular music staff rises behind the heads, then bursts on the beat.
    for(let i=0;i<3;i++)halo(f,i===1?silk:color,x,z,r*(.79+.065*i),5+s*(8+i*9));
    for(let i=0;i<n;i++){
      const a=i*tau/n+p*1.2,d=r*(.67+hit*.26),xx=x+cos(a)*d,zz=z+sin(a)*d;
      const height=24+14*sin(3*a+p*9)+hit*44;
      note(f,i%2?color:silk,xx,height,zz,s*(1.05+hit*.42));
      if(!f.low)f.mesh('crystal',color,xx,height*.5,zz,6*s,height*s,6*s,a,0,0,'glow');
    }
    if(mode===0&&hit)halo(f,pink,x,z,r*sqrt(hit),9);
    if(mode===1)bell(f,x,27+40*s,z,1.45*s,.3*sin(p*8));
    if(mode===2)f.mesh('star',color,x,7,z,120*s,120*s,1,p*2,-PI/2,0,'glow');
  },

  'spore-dart'(f){
    const {x,z,angle:a}=f,t=clamp(f.age/.56),s=pulse(t);
    if(!s)return;
    const n=f.low?6:11;
    for(let i=0;i<n;i++){
      const q=i/(n-1),heading=a+(q-.5)*1.35,d=23+ease(t)*(29+18*cos(i*4));
      const xx=x+d*cos(heading),zz=z+d*sin(heading),y=19+(8+15*q)*sin(PI*t);
      const w=s*(4+2*cos(i));
      f.mesh('sphere','#8bb931',xx,y,zz,2*w,2*w,2*w);
      f.mesh('sphere','#d4ff52',xx-w*.2,y+w*.6,zz+w*.2,w,w,w,0,0,0,'glow');
    }
  },
  'bramble-bed'(f){
    const {tx:x,tz:z,p,r}=f,n=f.low?7:13;
    for(let i=0;i<n;i++){
      const a=i*tau/n,d=r*(.65+.25*sin(i*5)),height=(23+17*sin(i*2))*ease(clamp(2*p-i/n));
      const h=height*pulse(p,.09,.22);
      if(h<.1)continue;
      const xx=x+d*cos(a),zz=z+d*sin(a),yaw=PI/2-a;
      f.mesh('cone','#236549',xx,h/2+3,zz,11,h,11,yaw,.26);
      f.mesh('leaf','#b4e540',xx,9+h*.46,zz,10,h*.75,7,yaw,-.91);
      f.mesh('crystal','#f396ae',xx+h*.13*cos(a),5+h,zz+h*.13*sin(a),6,10,6,yaw,.31,0,'solid');
      if(!f.low)f.mesh('leaf','#59b844',xx,5+h*.37,zz,8,h*.78,5,yaw,.96);
    }
  },
  'marsh-remedy'(f){
    const {tx:x,tz:z,p,r}=f,n=f.low?4:8,s=pulse(p);
    bloom(f,x,4,z,36*s,p,6,'#9df07d',ease(p));
    halo(f,'#9cff92',x,z,r*ease(p));
    for(let i=0;i<n;i++){
      const a=tau*i/n+p*.45,d=r*(.37+.4*ease(p)),xx=x+cos(a)*d,zz=z+sin(a)*d;
      const y=p*(40+30*sin(i*3))+9;
      f.mesh('box',ivory,xx,y,zz,17*s,5*s,4*s,0,0,0,'solid');
      f.mesh('box','#8afeab',xx,y,zz,5*s,19*s,4*s,0,0,0,'glow');
    }
  },
  'bloom-tide'(f){
    const {tx:x,tz:z,r,p}=f,hit=clamp((f.age-.65)/.25),s=pulse(p,.42,.11);
    const n=f.low?4:8;
    bloom(f,x,4,z,(28+47*hit)*s,p*.55,8,'#a7da47',.26+ease(hit)*.72);
    for(let i=0;i<n;i++){
      const a=tau*i/n+hit*.28,d=r*(.53+.38*hit),xx=x+d*cos(a),zz=z+d*sin(a);
      if(!f.low)bloom(f,xx,5,zz,s*(10+13*hit),a,3,'#cf68bd',.45+hit*.52);
      f.mesh('sphere','#d8ff55',xx,8+hit*64,zz,12*s,15*s,12*s,0,0,0,'glow');
    }
  },

  'bronze-peal'(f){
    const {x,z,r,angle,p}=f,n=f.low?5:9;
    // Forward wave fronts span the actual 1.35 radian cone.
    for(let j=0;j<3;j++){
      const t=clamp((p-j*.105)/.58),d=r*ease(t),s=pulse(t);
      if(!s)continue;
      for(let i=0;i<n;i++){
        const a=angle+(i/n-.5)*1.35,b=a+1.35/n;
        f.line(j===1?silk:sun,x+d*cos(a),7+12*s,z+d*sin(a),x+d*cos(b),7+12*s,z+d*sin(b),(j===0?6:3)*s);
      }
    }
  },
  'bell-guard'(f){
    const {unit:u,p,r}=f,n=f.low?4:7,s=pulse(p),d=r*.73*ease(p);
    halo(f,sun,u.x,u.y,d,7);
    for(let i=0;i<n;i++){
      const a=tau*i/n+p*.56,xx=u.x+d*cos(a),zz=u.y+d*sin(a);
      f.mesh('crystal',brass,xx,21,zz,24*s,44*s,6*s,PI/2-a);
      f.mesh('crystal',sun,xx,24,zz,15*s,29*s,9*s,PI/2-a,0,0,'glow');
      if(!f.low)bell(f,xx,49*s,zz,.47*s,.27*sin(i+p*7));
    }
  },
  'clapper-charge'(f){
    const {tx:x,tz:z,r,p}=f,s=pulse(p),n=f.low?5:10;
    for(const sign of [-1,1]){
      const [xx,zz]=path(f,.06,16*sign),[endX,endZ]=path(f,1,sign*20);
      f.line(sun,xx,15,zz,endX,15,endZ,4*(1-p));
    }
    halo(f,silk,x,z,r*ease(p));
    for(let i=0;i<n;i++){
      const a=i*tau/n,d=r*.79*ease(p),h=22+12*sin(i*3);
      f.mesh('box',i%2?brass:'#ffbe55',x+d*cos(a),7+h*sin(PI*p),z+d*sin(a),11*s,15*s,10*s,a,p*5,i);
    }
  },
  'great-silence'(f){
    const {x,z,p,r}=f,hit=clamp((f.age-.75)/.15),s=pulse(p,.24,.11);
    bell(f,x,65+51*sin(PI*p)-43*hit,z,2.05*s,sin(10*p)*.23);
    const n=f.low?6:12;
    for(let i=0;i<n;i++){
      const a=i*tau/n,d=r*(.9-.6*p+.65*hit),h=(19+15*cos(i*2))*s+hit*33;
      f.mesh('rod',i%2?sun:silk,x+d*cos(a),4+h*.5,z+d*sin(a),5*s,h,5*s,0,0,0,'glow');
    }
    if(hit>0)halo(f,'#ffdb6e',x,z,r*sqrt(hit),6);
  },

  'returning-quill'(f){
    const {p,x,z,angle:a}=f,t=clamp(p*1.3),s=pulse(t),n=f.low?2:4;
    if(!s)return;
    // Two swept fans open at the release point. The projectile and returning
    // strike use the engine's positions and warning instead of a second shot.
    for(const side of [-1,1]){
      for(let i=0;i<n;i++){
        const heading=a+side*(.45+i*.25+.6*t),d=26+32*ease(t);
        plume(f,x+d*cos(heading),22+13*sin(PI*t),z+d*sin(heading),heading,s*(.96-i*.11),aqua);
      }
    }
  },
  'wing-vault'(f){
    const {tx:x,tz:z,r,p}=f,s=pulse(p),n=f.low?3:6;
    for(const side of [-1,1]){
      // Parallel ribbons form a short vault over the traveled path.
      for(let i=0;i<n;i++){
        const a=i/n,b=(i+1)/n;
        const [xx,zz]=path(f,a,side*18),[endX,endZ]=path(f,b,side*18);
        f.line(side===1?ivory:aqua,xx,5+sin(a*PI)*46,zz,endX,5+sin(b*PI)*46,endZ,4*s*(.6+a*.4));
      }
      for(let i=0;i<(f.low?2:5);i++){
        const a=f.angle+side*(.77+i*.25),d=r*ease(p);
        plume(f,x+d*cos(a),18+20*sin(p*PI),z+d*sin(a),a+.34*side,s*(1.12-.1*i),aqua);
      }
    }
    halo(f,aqua,x,z,r*ease(p));
  },
  slipstream(f){
    const {unit:u,p}=f,s=pulse(p),n=f.low?4:7;
    for(let i=0;i<2;i++){
      for(let j=0;j<n;j++){
        const t=j/n,a=i*PI+p*7-t*2.7,d=45-10*t,y=28+14*sin(2*a);
        f.mesh('crystal',i?ivory:aqua,u.x+d*cos(a),y,u.y+d*sin(a),5*s*(1-t),5*s,31*(1-t*.55),-a,0,0,'glow');
        if(!j)plume(f,u.x+d*cos(a),y,u.y+d*sin(a),a+PI/2,s,aqua);
      }
    }
  },
  'gale-cross'(f){
    const {x,z,p,angle,r}=f,n=f.low?4:9;
    const hit=clamp((f.age-.45)/.45),s=pulse(p,.26,.32);
    for(const side of [-1,1]){
      // The blades meet on the cone axis at impact before blowing outward.
      for(let i=0;i<n;i++){
        const u=i/n,v=(i+1)/n;
        const a=angle+side*(u-.5)*1.48,b=angle+side*(v-.5)*1.48;
        const d=r*(.45+.5*(u-.5)*(1-2*hit)+.47*hit),e=d+.5*r*(1-2*hit)/n;
        const y=10+18*sin(u*PI),endY=10+18*sin(v*PI);
        f.line(side>0?ivory:aqua,x+d*cos(a),y,z+d*sin(a),x+e*cos(b),endY,z+e*sin(b),7*s);
        if(i%2===0)plume(f,x+d*cos(a),y+10,z+d*sin(a),a,s,side>0?aqua:sun);
      }
    }
  },

  'facet-bolt'(f){
    const {x,z,angle,p}=f,t=clamp(p*1.7),s=pulse(t);
    if(!s)return;
    for(let i=-1;i<=1;i++){
      const a=angle+i*.19,d=27+54*ease(t),xx=x+cos(a)*d,zz=z+sin(a)*d;
      f.mesh('ring',tints[i+1],xx,25,zz,26*s,1,26*s,PI/2-a,PI/2,0,'glow');
      for(let j=0;j<3;j++){
        const rot=t*4+j*tau/3,off=16*cos(rot);
        diamond(f,xx+sin(a)*off,25+16*sin(rot),zz-cos(a)*off,6*s,tints[i+1],rot);
      }
    }
  },
  'mirror-veil'(f){
    const {tx:x,tz:z,p}=f,s=pulse(p),n=f.low?3:6;
    halo(f,'#b9a4ff',x,z,48-22*ease(p));
    for(let i=0;i<n;i++){
      const a=i*tau/n+p*2.2,d=47-25*ease(p),xx=x+d*cos(a),zz=z+d*sin(a);
      const h=18+43*p+10*sin(i*4);
      f.mesh('box',tints[i],xx,h,zz,14*s,28*s,2,PI/2-a,-s*.38,0,'solid');
      f.line(ivory,xx,5,zz,xx,h-12*s,zz,1.6*s);
      diamond(f,xx,h+14*s,zz,5*s,tints[(i+2)%6],a);
    }
  },
  'glass-fault'(f){
    const {tx:x,tz:z,p,r}=f,s=pulse(p,.17,.15),n=f.low?4:10;
    const hit=clamp((f.age-.55)/.35);
    // Angular fault lines become a crown of refracting crystals on impact.
    for(let i=0;i<n;i++){
      const a=i*tau/n,d=r*(.54+.16*sin(i*23)+.23*hit),b=a+.2;
      const xx=x+d*cos(a),zz=z+d*sin(a),vx=x+.34*r*cos(b),vz=z+.34*r*sin(b);
      f.line(tints[i%6],x,5,z,vx,5,vz,2.2*s);
      f.line(tints[i%6],vx,5,vz,xx,5,zz,3.5*s);
      const h=9+hit*(45+16*sin(i));
      diamond(f,xx,h,zz,s*(6+16*sin(hit*PI)),tints[i%6],a+hit);
    }
    halo(f,'#be74ff',x,z,r*(.64+hit*.36));
  },
  'spectrum-cross'(f){
    const {tx:x,tz:z,p,angle,r}=f,s=pulse(p,.14,.08),n=f.low?2:5;
    const flash=clamp((f.age-.76)/.05);
    // Four peripheral prisms focus, then fire down both orthogonal axes.
    for(let arm=0;arm<4;arm++){
      const a=angle+arm*PI/2,dx=cos(a),dz=sin(a);
      const xx=x+r*dx,zz=z+r*dz;
      diamond(f,xx,18+19*sin(p*PI),zz,18*s,tints[arm],a+p*3);
      for(let i=0;i<n;i++){
        const off=(i-(n-1)*.5)*5,d=r*clamp(1-p*.82-flash);
        f.line(tints[i],xx-off*dz,14,zz+off*dx,x+dx*d-off*dz,14,z+dz*d+off*dx,s*(1.6+3.6*flash));
      }
      if(flash>0)f.line(ivory,xx,16,zz,x,16,z,9*s*flash);
    }
    diamond(f,x,24,z,(10+18*flash)*s,ivory,p*7);
  }
};

// Reduced motion uses anchored emblems, low-intensity outlines and a soft
// introduction. Targeting, danger zones and projectile motion are independent.
function quiet(f,id){
  const {x,z,tx,tz,p,r,angle:a}=f;
  const s=.65+.35*pulse(p,.3,.35),dx=cos(a),dz=sin(a);
  switch(id){
    case 'piercing-note':
      note(f,pink,x+dx*39,31,z+dz*39,s);break;
    case 'sheltering-chime':
      halo(f,silk,tx,tz,r,5,'solid');
      note(f,sun,tx,17,tz-r*.6,s);
      break;
    case 'skipbeat':
      note(f,'#ebadff',tx,25,tz,s);
      f.line(pink,x,6,z,tx,6,tz,2,'solid');
      break;
    case 'grand-finale':{
      const color=[pink,sun,'#dd93ff'][f.unit?.resonance?.finaleNote??0];
      halo(f,color,tx,tz,r*.81,5,'solid');
      for(const side of [-1,1])note(f,color,tx+r*.62*side,25,tz,s);
      break;
    }
    case 'spore-dart':
      for(let i=-1;i<2;i++)
        f.mesh('sphere','#9fdb52',x+dx*28-dz*i*12,23,z+dz*28+dx*i*12,10*s,10*s,10*s);
      break;
    case 'bramble-bed':
      for(let i=0;i<5;i++){
        const h=i*tau/5;
        f.mesh('cone','#88ac3e',tx+cos(h)*r*.7,10,tz+sin(h)*r*.7,12,22*s,12);
      }
      break;
    case 'marsh-remedy':
      f.mesh('box','#8cffac',tx,9,tz,40*s,3,10*s,0,0,0,'solid');
      f.mesh('box','#8cffac',tx,9,tz,10*s,3,40*s,0,0,0,'solid');
      break;
    case 'bloom-tide':
      bloom(f,tx,5,tz,28*s,0,7,'#bf6bba',.92);break;
    case 'bronze-peal':
    case 'gale-cross':{
      const bronze=id==='bronze-peal',width=bronze?1.35:1.5,d=r*.76;
      for(let i=0;i<7;i++){
        const start=a+(i/7-.5)*width,end=start+width/7;
        f.line(bronze?sun:aqua,x+d*cos(start),6,z+d*sin(start),x+d*cos(end),6,z+d*sin(end),4*s,'solid');
      }
      break;
    }
    case 'bell-guard':
      halo(f,sun,x,z,r*.74,5,'solid');bell(f,x,71,z,s,0);break;
    case 'clapper-charge':
      for(const side of [-1,1])
        f.line(brass,x+20*side*dz,7,z-20*side*dx,tx+20*side*dz,7,tz-20*side*dx,4*s,'solid');
      halo(f,sun,tx,tz,r*.88,6,'solid');
      break;
    case 'great-silence':
      bell(f,x,83,z,1.42*s,0);break;
    case 'returning-quill':
      plume(f,x+dx*35,28,z+dz*35,a,s,aqua);break;
    case 'wing-vault':
      plume(f,tx,27,tz,a,s,aqua);halo(f,aqua,tx,tz,r*.75,5,'solid');break;
    case 'slipstream':
      for(const side of [-1,1])plume(f,x+side*24,19,z,a,s*.76,aqua);break;
    case 'facet-bolt':
      for(let i=-1;i<=1;i++)diamond(f,x+38*dx-18*i*dz,20,z+38*dz+18*i*dx,9*s,tints[i+1],a);
      break;
    case 'mirror-veil':
      halo(f,'#b49cea',tx,tz,34,4,'solid');break;
    case 'glass-fault':
      for(let i=0;i<4;i++)
        diamond(f,tx+r*.65*cos(i*PI/2),12,tz+r*.65*sin(i*PI/2),9*s,tints[i],i);
      break;
    case 'spectrum-cross':
      f.line(tints[0],tx-dx*r,8,tz-dz*r,tx+dx*r,8,tz+dz*r,4*s,'solid');
      f.line(tints[1],tx-dz*r,8,tz+dx*r,tx+dz*r,8,tz-dx*r,4*s,'solid');
      diamond(f,tx,15,tz,12*s,ivory,0);break;
  }
}
export const spells=Object.fromEntries(Object.entries(animated).map(([id,render])=>[id,f=>{
  if(id==='great-silence'&&f.game?.effects?.some(e=>e.type==='bell-crack'&&e.team===f.unit.team&&
    e.createdAt>=f.action.startedAt&&Math.hypot(e.x-f.x,e.y-f.z)<65))return;
  if(f.reduce)quiet(f,id);
  else render(f);
}]));
