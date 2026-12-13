// Knight, Assassin, Winterwing and Scrap Horde. Colors pair a saturated body
// with a narrow luminous edge to remain readable against both river and stone.
const { sin,cos,PI }=Math,TAU=PI*2;
const clamp=x=>Math.max(0,Math.min(1,x));
const out=x=>1-(1-clamp(x))**3;
const envelope=(p,rise=.12,fall=.38)=>Math.min(1,clamp(p/rise),clamp((1-p)/fall));
const noise=i=>Math.abs(sin(i*53.138+1.83)*39298.73)%1;
const plum='#562aab',iris='#b780ff',opal='#ffedff',gold='#ffc058';
const wine='#a02539',fire='#ff671a',amber='#ffb331',hot='#fff2a3';
const azure='#267dda',ice='#68e4ff',snow='#eeffff';
const bark='#713826',lime='#b9f664',red='#e83739',copper='#ec8732';
const detail=(f,n,cheap,still)=>f.reduce?still:f.low?cheap:n;
const ring=(f,color,x,y,z,r,finish='glow')=>f.mesh('ring',color,x,y,z,r*2,1,r*2,0,0,0,finish);
function sweep(f,c,x,y,z,r,a,lean=0,finish='glow'){
  f.mesh('arc',c,x,y,z,r*2,1,r*2,-a,lean,0,finish);
}
function gem(f,c,x,y,z,w,h,a=0,lean=0,finish='lit'){
  f.mesh('crystal',c,x,y,z,w,h,w,-a,0,-lean,finish);
}
function shield(f,x,y,z,a,size){
  // An amethyst kite shield with a brass boss, facing out from the caster.
  f.mesh('box',plum,x,y,z,5*size,19*size,22*size,-a);
  f.mesh('crystal',iris,x,y-6*size,z,7*size,33*size,24*size,-a,0,0,'solid');
  const dx=cos(a)*4*size,dz=sin(a)*4*size;
  gem(f,gold,x+dx,y,z+dz,8*size,16*size,a,0,'solid');
  if(!f.reduce)gem(f,opal,x+dx*1.5,y,z+dz*1.5,5*size,9*size,a,0,'glow');
}
function flurry(f,x,z,r,n,p,c,tip,heading=0,arc=TAU){
  if(p<=0||p>=1)return;
  for(let i=0;i<n;i++){
    const a=heading+arc*((i+.5)/n-.5),q=clamp(p*1.22-.21*noise(i));
    const d=r*(.43+.54*noise(i+9))*(.5+.5*out(q)),h=sin(q*PI)*(.45+.55*noise(i+4));
    gem(f,i%2?tip:c,x+cos(a)*d,6+42*h,z+sin(a)*d,6*h,16*h,a,q*4,i%3?'lit':'glow');
  }
}
// Match the actual stop point of a thrust or a dash, even if its target
// was a blocker closer than the original cursor position.
function stroke(f){
  const e=f.game?.effects?.find(e=>e.ownerId===f.unit.id&&e.abilityId===f.action?.abilityId&&
    (e.type==='slash'||e.type==='dash')&&Math.abs(e.createdAt-f.action?.startedAt)<.05);
  return [e?.x2??f.tx,e?.y2??f.tz];
}
function feather(f,x,y,z,a,side,h){
  const s=sin(a),c=cos(a),length=h*1.25;
  f.mesh('crystal',azure,x,y,z,h*.26,length,h*.15,-a,0,-side*.92);
  f.mesh('crystal',ice,x,y+2,z,h*.16,length*.92,h*.15,-a,0,-side*.92,'solid');
  f.line(snow,x-c*side*h*.42,y-h*.32,z-s*side*h*.42,x+c*side*h*.52,y+h*.4,z+s*side*h*.52,h*.046);
}
function breach(f,x,z,r,p,heading,span,primary,secondary,stone){
  // Faults radiate outward first, then lift a lip of colored rock.
  const n=detail(f,9,5,2),radius=r*(f.reduce?.8:out(p*2.5)),height=sin(PI*p);
  for(let i=0;i<n;i++){
    const a=heading+span*((i+.5)/n-.5),dx=cos(a),dz=sin(a);
    const bx=x+dx*radius*.56-dz*8,bz=z+dz*radius*.56+dx*8;
    const px=x+dx*radius*.9,pz=z+dz*radius*.9,w=(1-p)*4;
    f.line(primary,x+dx*radius*.16,5,z+dz*radius*.16,bx,6,bz,w);
    f.line(secondary,bx,6,bz,px,5,pz,w*.8);
    const h=height*(28+47*noise(i+5));
    f.mesh('crystal',stone,px,5+h*.16,pz,h*.39,h,h*.5,-a,0,-.48);
    gem(f,i%2?primary:secondary,px+dx*h*.14,5+h*.36,pz+dz*h*.14,h*.2,h*.6,a,.49,'solid');
    if(!f.low&&!f.reduce)gem(f,stone,px-dz*15,6+height*54,pz+dx*15,9*height,14*height,a,p*6);
  }
}

export const spells={
  'shield-bash'(f){
    const {x,z,angle:a,r,p}=f,q=out(p*3),w=envelope(p,.08,.65);
    const d=r*(.24+.72*q);
    sweep(f,plum,x,15,z,d,a,0,'solid');
    sweep(f,opal,x,19,z,d*.95,a);
    const n=detail(f,7,5,1);
    for(let i=0;i<n;i++){
      const k=(i+.5)/n-.5,b=a+k*1.8;
      shield(f,x+cos(b)*d,10+19*w,z+sin(b)*d,b,w*(1.3-Math.abs(k)));
      if(!f.low&&!f.reduce)f.line(iris,x+cos(b)*d*.55,12,z+sin(b)*d*.55,x+cos(b)*d,23,z+sin(b)*d,4*w);
    }
    if(!f.low)flurry(f,x,z,d,detail(f,13,0,2),clamp((p-.12)*1.25),gold,opal,a,1.7);
  },
  'amethyst-guard'(f){
    const {unit:u,p}=f,x=u.x,z=u.y,s=envelope(p,.18,.36);
    ring(f,iris,x,5,z,45*s);
    ring(f,gold,x,8,z,37*s);
    const n=detail(f,7,5,2);
    for(let i=0;i<n;i++){
      const a=i*TAU/n+(f.reduce?0:p*1.4),d=40+13*(1-s);
      shield(f,x+cos(a)*d,12+s*17,z+sin(a)*d,a,s*.87);
      if(!f.low&&!f.reduce)gem(f,iris,x+cos(a)*d,52+sin(p*6+i)*5,z+sin(a)*d,7*s,14*s,a,0,'glow');
    }
  },
  'rampart-rush'(f){
    const {x,z,angle:a,p}=f,[X,Z]=stroke(f),s=envelope(p),dx=cos(a),dz=sin(a);
    const n=detail(f,7,4,1);
    for(const side of [-1,1]){
      f.line(gold,x-dz*23*side,8,z+dx*23*side,X-dz*23*side,8,Z+dx*23*side,4*s);
      for(let i=0;i<n;i++){
        const q=(i+.5)/n,d=side*(31+12*p),h=(16+q*26)*s;
        const px=x+(X-x)*q-dz*d,pz=z+(Z-z)*q+dx*d;
        f.mesh('box',plum,px,5+h*.4,pz,14*s,h,10*s,-a,0,.25);
        gem(f,iris,px,h+3,pz,10*s,21*s,a,-.4,'solid');
        if(!f.reduce&&!f.low)gem(f,opal,px,h+14,pz,5*s,9*s,a,-.4,'glow');
      }
    }
    sweep(f,iris,X,12,Z,42*s,a);
    shield(f,X+dx*30,16+10*s,Z+dz*30,a,1.25*s);
  },
  'royal-quake'(f){
    const {x,z,angle:a,age}=f;
    const warning=f.game?.scheduledImpacts?.find(i=>i.ownerId===f.unit.id&&i.kind==='royal-quake');
    const impact=f.game?.effects?.find(e=>e.abilityId==='royal-quake'&&e.type==='quake'&&e.ownerId===f.unit.id);
    const r=warning?.r??impact?.r??f.r,span=warning?.shape==='cone'||r>f.r*1.5?PI*.55:TAU;
    if(age<.45){
      const t=age/.45,n=detail(f,10,7,4);
      for(let i=0;i<n;i++){
        const b=a+span*((i+.5)/n-.5),d=r*(.74+.18*t);
        gem(f,iris,x+cos(b)*d,8+t*16,z+sin(b)*d,9,18+t*12,b,-.32,'solid');
        gem(f,gold,x+cos(b)*d,22+t*18,z+sin(b)*d,6,9,b,0,'glow');
      }
    }else{
      const q=clamp((age-.45)/.45);
      breach(f,x,z,r,q,a,span,iris,gold,plum);
      if(span===TAU)ring(f,opal,x,6,z,r*out(q*1.4));
      else sweep(f,opal,x,6,z,r*out(q*1.4),a);
    }
  },
  'heartseeker'(f){
    const {x,z,angle:a}=f,[X,Z]=stroke(f),p=clamp(f.age/.3),s=envelope(p,.05,.65);
    if(p===1)return;
    const dx=cos(a),dz=sin(a);
    f.line(wine,x,19,z,X,19,Z,11*s,'solid');
    f.line(hot,x,23,z,X,23,Z,4*s);
    gem(f,amber,X,23,Z,17*s,52*s,a,PI/2,'solid');
    for(const side of [-1,1]){
      const b=a+side*2.2;
      f.line(amber,X,25,Z,X+cos(b)*27*s,25,Z+sin(b)*27*s,5*s);
      if(!f.reduce)for(let i=0;i<3;i++){
        const q=.2+i*.22,ox=(1-q)*19*side*s;
        gem(f,fire,x+(X-x)*q-dz*ox,16,Z+(z-Z)*(1-q)+dx*ox,6*s,19*s,a-side*.25,PI/2);
      }
    }
    flurry(f,X,Z,65,detail(f,10,7,3),p,fire,hot,a,2.1);
  },
  'cinder-dash'(f){
    const {x,z,p,angle:a}=f,[X,Z]=stroke(f),s=envelope(p,.08,.54),n=detail(f,15,7,3);
    for(let i=0;i<n;i++){
      const q=(i+.5)/n,side=i%2?1:-1,d=side*(11+sin(q*PI)*15);
      const px=x+(X-x)*q-sin(a)*d,pz=z+(Z-z)*q+cos(a)*d;
      const h=s*(.55+q*.6)*(18+noise(i)*33);
      f.mesh('cone',i%3?fire:wine,px,4+h*.3,pz,h*.44,h,h*.38,-a,0,.72,'solid');
      gem(f,hot,px,4+h*.21,pz,h*.23,h*.68,a,-.72,'glow');
      if(!f.low&&!f.reduce)gem(f,amber,px,8+p*60,pz,5*s,11*s,a,.37,'glow');
    }
    sweep(f,amber,X,13,Z,41*s,a);
  },
  'execution-cut'(f){
    const [X,Z]=stroke(f),a=f.angle,p=clamp(f.age/.4),s=envelope(p,.08,.55);
    if(p===1)return;
    for(const side of [-1,1]){
      const b=a+side*.82,d=61*s;
      const dx=cos(b)*d,dz=sin(b)*d;
      f.line(wine,X-dx,6,Z-dz,X+dx,42,Z+dz,14*s,'solid');
      f.line(amber,X-dx,9,Z-dz,X+dx,45,Z+dz,8*s,'solid');
      f.line(hot,X-dx,12,Z-dz,X+dx,48,Z+dz,3*s);
      sweep(f,fire,X,8,Z,58*s,b+side*p*2);
    }
    flurry(f,X,Z,73,detail(f,17,9,2),p,fire,amber);
  },
  'flicker-strike'(f){
    const {x,z,p,angle:a}=f,[X,Z]=stroke(f),s=envelope(p,.06,.55);
    const n=detail(f,9,4,1);
    for(let i=0;i<n;i++){
      const v=(i+.5)/n,b=a+p*3+v*TAU,d=18+18*sin(v*PI);
      const px=x+(X-x)*v-sin(a)*cos(b)*d,pz=z+(Z-z)*v+cos(a)*cos(b)*d;
      gem(f,i%2?amber:wine,px,27+sin(b)*d*.62,pz,13*s,41*s,a,PI/2,'solid');
      gem(f,hot,px,29+sin(b)*d*.62,pz,6*s,32*s,a,PI/2,'glow');
    }
    for(let i=0;i<3;i++){
      const b=a+(f.reduce?0:p*4)+i*TAU/3;
      sweep(f,i?amber:hot,X,13+i*6,Z,(60-i*11)*s,b,i*.24);
      gem(f,fire,X+cos(b)*48,25,Z+sin(b)*48,12*s,38*s,b+PI/2,PI/2,'solid');
    }
    flurry(f,X,Z,78,detail(f,15,8,0),p,fire,hot,a,2);
  },
  'glacial-sweep'(f){
    const {x,z,p,r,angle:a}=f,s=envelope(p,.15,.44);
    const n=detail(f,13,8,3);
    for(const side of [-1,1]){
      sweep(f,side>0?ice:azure,x,12+s*7,z,r*(.86+.09*side),a+side*.28,.1);
    }
    for(let i=0;i<n;i++){
      const phase=i/(n-1),b=a+PI*.85*(phase-.5);
      const height=clamp((p-.12*phase)*9)*s*(33+26*sin(phase*PI));
      const px=x+r*.8*cos(b),pz=z+r*.8*sin(b);
      gem(f,azure,px,9,pz,height*.35,height,b,.9);
      gem(f,ice,px,15,pz,height*.24,height*.84,b,.9,'solid');
      if(!f.low&&!f.reduce)gem(f,snow,px,21+p*33,pz,5*s,12*s,b+1.2,1.4,'glow');
    }
  },
  'wingburst'(f){
    const {x,z,p,angle:a}=f,[X,Z]=stroke(f),s=envelope(p,.13,.4);
    // Paired fans of pinions unfold behind the arriving angel.
    const n=detail(f,6,3,1);
    for(const side of [-1,1]){
      const b=a+side*PI/2;
      f.line(ice,x,10,z,X+cos(b)*19,17,Z+sin(b)*19,4*s);
      for(let i=0;i<n;i++){
        const q=(i+.5)/n,d=(24+q*43)*s,back=17+q*35;
        const px=X+cos(b)*d-cos(a)*back,pz=Z+sin(b)*d-sin(a)*back;
        feather(f,px,18+s*(12+q*42),pz,b+side*.32,1,(28+36*q)*s);
        if(!f.low&&!f.reduce)gem(f,snow,px-10,52+18*p,pz+q*15,5*s,13*s,a,.81,'glow');
      }
    }
    ring(f,ice,X,5,Z,39*s);
  },
  'northern-inspire'(f){
    const {tx:x,tz:z,p,r}=f,s=envelope(p,.23,.33);
    const n=detail(f,12,6,2);
    // A rising aurora with outward-facing gilded spearheads around the edge.
    ring(f,ice,x,5,z,r*s);
    ring(f,gold,x,8,z,r*.63*s);
    for(let i=0;i<n;i++){
      const b=i*TAU/n+(f.reduce?0:.46*p),d=r*.83;
      const px=x+cos(b)*d,pz=z+sin(b)*d;
      const h=(38+18*cos(3*b+p*8))*s;
      gem(f,i%2?ice:azure,px,4+h*.6,pz,9*s,1.6*h,b,.17,'glow');
      gem(f,gold,px,9+h*1.38,pz,11*s,20*s,b,.17,'solid');
      gem(f,snow,px,12+h*1.38,pz,4*s,17*s,b,.17,'glow');
      if(!f.low&&!f.reduce)sweep(f,ice,x,6+i%3*4,z,r*(.56+.1*(i%3))*s,b,.08);
    }
  },
  winterfall(f){
    const {tx:x,tz:z,r,age}=f,up=age<.5,t=up?age/.5:clamp((age-.5)/.4);
    const s=up?.45+.55*t:1-t;
    // Freeze rune with six branched arms. Falling prisms strike only
    // after the warning, then fan outward as fragments of ice.
    const n=f.reduce?3:6;
    for(let i=0;i<n;i++){
      const a=i*TAU/n,c=cos(a),d=sin(a),len=r*.84;
      const px=x+c*len,pz=z+d*len;
      f.line(ice,x,5,z,px,5,pz,4*s);
      if(!f.reduce)for(const side of [-1,1]){
        const b=a+side*.84;
        f.line(snow,x+c*len*.58,5,z+d*len*.58,x+c*len*.58+cos(b)*len*.32,5,z+d*len*.58+sin(b)*len*.32,3*s);
      }
      const y=up?24+(1-t*t)*94:5+35*sin(PI*t),h=up?41*s:60*s;
      gem(f,azure,px,y,pz,h*.47,h,a,up?0:t);
      if(!f.low||f.reduce)gem(f,snow,px,y+3,pz,h*.23,h*.86,a,up?0:t,'glow');
    }
    if(!up)flurry(f,x,z,r,detail(f,21,0,0),t,ice,snow);
  },
  'call-horde'(f){
    const {unit:u,p}=f,s=envelope(p,.18,.45);
    // Hollow, brass-banded war horn rising above Grubnak's shoulder.
    const x=u.x,z=u.y,a=f.angle,n=detail(f,8,6,3);
    for(let i=0;i<n;i++){
      const q=i/n,d=13+32*q,h=(6+20*q*q)*s;
      f.mesh('rod',i===n-1||i===1?gold:copper,x+cos(a)*d,36+s*(19+15*q*q),z+sin(a)*d,h,12*s,h,-a,0,-PI/2+q*.6);
    }
    const endX=x+cos(a)*45,endZ=z+sin(a)*45;
    gem(f,bark,endX,36+31*s,endZ,15*s,7*s,a,PI/2,'solid');
    for(let i=0;i<3;i++){
      const t=(p+i/3)%1;
      sweep(f,i?gold:lime,endX,60+s*8,endZ,13+t*39,a,.22);
    }
    if(!f.reduce)flurry(f,x,z,88,detail(f,14,8,0),p,bark,lime);
  },
  'warlord-command'(f){
    const {unit:u,p,x,z}=f,s=envelope(p,.12,.36);
    const X=u.horde?.order==='charge'?u.horde.x:f.tx,Z=u.horde?.order==='charge'?u.horde.y:f.tz;
    const dist=Math.hypot(X-x,Z-z);
    if(dist<26){
      const n=detail(f,8,6,3);
      for(let i=0;i<n;i++){
        const a=i*TAU/n,d=119-85*out(p);
        for(const side of [-1,1]){
          f.line(gold,u.x+cos(a)*d,8,u.y+sin(a)*d,
            u.x+cos(a)*d+cos(a+side*.64)*21*s,9,u.y+sin(a)*d+sin(a+side*.64)*21*s,5*s);
        }
      }
      ring(f,lime,u.x,4,u.y,31*s);
    }else{
      const a=Math.atan2(Z-z,X-x),n=detail(f,9,6,2);
      for(let i=0;i<n;i++){
        const q=(i+out(p))/n,px=x+(X-x)*q,pz=z+(Z-z)*q;
        for(const side of [-1,1]){
          f.line(i%2?gold:red,px,9,pz,px-17*cos(a+side*.56)*s,9,pz-17*sin(a+side*.56)*s,4*s,'solid');
        }
      }
      ring(f,gold,X,5,Z,56*s);
      gem(f,red,X,42+52*(1-out(p)),Z,18*s,46*s,a,0,'solid');
    }
  },
  'kings-landing'(f){
    const {tx:x,tz:z,age,r}=f;
    if(age<.32){
      const t=age/.32,n=detail(f,12,8,4);
      for(let i=0;i<n;i++){
        const b=i*TAU/n,d=r*(.55+.37*t);
        gem(f,i%2?copper:gold,x+cos(b)*d,8+14*sin(t*PI),z+sin(b)*d,9,21,b,-.54,'solid');
      }
    }else{
      const q=clamp((age-.32)/.58);
      breach(f,x,z,r,q,0,TAU,copper,gold,bark);
      ring(f,gold,x,7,z,r*out(q*1.65));
      if(!f.low&&!f.reduce)flurry(f,x,z,r,9,q,lime,bark);
    }
  },
  'great-horde'(f){
    const {x,z,p}=f,s=envelope(p,.21,.36);
    // A tusked, crowned goblin sigil above the summoning circle.
    const y=38+s*61;
    f.mesh('crystal','#387832',x,y,z,70*s,60*s,37*s);
    f.mesh('box',lime,x,y-3,z+10,40*s,27*s,18*s,0,0,0,'solid');
    for(const side of [-1,1]){
      gem(f,lime,x+37*side*s,y+6,z,17*s,43*s,0,side*1.02,'solid');
      f.mesh('box',bark,x+11*side*s,y+2,z+20,16*s,7*s,6*s,0,0,.35*side,'solid');
      gem(f,hot,x+11*side*s,y+3,z+24,5*s,8*s,0,0,'glow');
      if(!f.reduce)f.mesh('cone',snow,x+14*side*s,y-11,z+22,9*s,19*s,8*s,0,0,-.23*side);
    }
    f.mesh('box',gold,x,y+21,z+8,43*s,10*s,13*s,0,0,0,'solid');
    if(f.reduce)return;
    for(let i=-1;i<=1;i++)gem(f,gold,x+i*15*s,y+30,z+8,12*s,22*s,0,.24*i,'solid');
    gem(f,red,x,y+21,z+17,7*s,13*s,0,0,'glow');
    const n=detail(f,11,3,0);
    for(let i=0;i<n;i++){
      const b=TAU*i/n,dx=cos(b),dz=sin(b),d=116*s;
      f.mesh('cone',bark,x+dx*d,8,z+dz*d,10*s,33*s,10*s,-b,0,-.52);
      gem(f,red,x+dx*(d+6),32*s,z+dz*(d+6),8*s,22*s,b,.52,'solid');
      if(!f.low)gem(f,gold,x+dx*d,52*s,z+dz*d,6*s,15*s,b,.52,'glow');
    }
    ring(f,lime,x,5,z,93*s);ring(f,gold,x,7,z,120*s);
  }
};
