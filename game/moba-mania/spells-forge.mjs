// Rivet, Brinehook, Vela, Solstice and Ferrite. The shared renderer batches
// these pieces. All movement is a function of cast age, including the spray.
const {sin,cos,PI}=Math,TAU=PI*2;
const clamp=v=>Math.max(0,Math.min(v,1));
const emerge=v=>1-(1-clamp(v))**3;
const fade=(p,hold=.58)=>clamp((1-p)/(1-hold));
const noise=n=>Math.abs(15371.139*sin(91.55*n+1.23))%1;
const count=(f,rich,low,reduced)=>f.reduce?reduced:f.low?low:rich;
const copper='#c36b36',brass='#ffc359',hot='#fff5ac',arcBlue='#57f5ff',iron='#495c71';
const teal='#10c4be',deep='#146aa1',foam='#cbfffb',ivory='#fffade',mist='#91d6ee',plum='#8760ba';
const pushColor='#ff5357',pullColor='#36defe';
const half=PI/2;

// Angle in game space points from +x toward +z. Local z of a mesh runs
// along the spoke, leaving its local x tangent to the orbit.
function spoke(f,shape,color,x,y,z,angle,distance,w,h,d,finish='lit',pitch=0){
  f.mesh(shape,color,x+cos(angle)*distance,y,z+sin(angle)*distance,w,h,d,half-angle,pitch,0,finish);
}
function circle(f,shape,color,x,y,z,r,finish='glow',yaw=0,pitch=0){
  f.mesh(shape,color,x,y,z,2*r,1,2*r,yaw,pitch,0,finish);
}
function gear(f,x,y,z,r,a,teeth,scale){
  circle(f,'ring',copper,x,y,z,r,'lit',a);
  circle(f,'ring',brass,x,y+1,z,r*.84,'glow',a);
  for(let i=0;i<teeth;i++){
    const b=a+TAU*i/teeth;
    spoke(f,'box',i%2?brass:copper,x,y,z,b,r,r*.32,5*scale,r*.34);
  }
}
function bolt(f,color,x,y,z,X,Y,Z,segments,w,seed){
  let u=x,v=y,q=z;
  for(let i=1;i<=segments;i++){
    const t=i/segments,amp=i===segments||f.reduce?0:8;
    const l=x+(X-x)*t+(noise(seed+i)-.5)*amp;
    const m=y+(Y-y)*t+sin(i*5+seed)*amp;
    const n=z+(Z-z)*t+(noise(seed-i)-.5)*amp;
    f.line(color,u,v,q,l,m,n,w);
    u=l;v=m;q=n;
  }
}
function clock(f,x,y,z,r,time,s){
  circle(f,'ring',brass,x,y,z,r);
  if(!f.reduce)circle(f,'ring',plum,x,y-1,z,r*.89,'solid');
  const n=count(f,12,12,4);
  for(let i=0;i<n;i++){
    const major=i%(n/4)===0;
    spoke(f,'box',major?ivory:brass,x,y+1,z,TAU*i/n,r*.79,major?4*s:2*s,2,r*(major?.18:.1),'glow');
  }
  spoke(f,'box',hot,x,y+2,z,time,r*.34,3*s,2,r*.68,'glow');
  spoke(f,'box',mist,x,y+2,z,-time*.36,r*.22,4*s,2,r*.44,'solid');
  f.mesh('crystal',brass,x,y+3,z,9*s,12*s,9*s,time);
}
function reticle(f,x,y,z,r,a,s){
  circle(f,'ring',mist,x,y,z,r);
  for(let i=0;i<4;i++){
    const b=a+i*half;
    spoke(f,'box',ivory,x,y+1,z,b,r,3*s,2,r*.44,'solid');
    if(!f.reduce)spoke(f,'crystal',brass,x,y+2,z,b,r*.67,6*s,5*s,10*s,'glow');
  }
}
function flash(f,x,z,a,s){
  spoke(f,'crystal',hot,x,26,z,a,30,15*s,13*s,54*s,'glow');
  spoke(f,'crystal',ivory,x,26,z,a,22,28*s,6*s,12*s,'solid');
  if(!f.reduce){
    for(let i=-1;i<=1;i+=2){
      spoke(f,'crystal',brass,x,25,z,a+i*.4,37,5*s,5*s,24*s,'glow',i*.23);
    }
  }
}

export const spells={
  'screwshot'(f){
    // A copper helix peels off around the launch axis.
    const {x,z,angle:a,p}=f,s=fade(p,.22),n=count(f,16,10,5);
    for(let i=0;i<n;i++){
      const t=i/n,b=t*TAU*1.6+(f.reduce?0:p*5),d=19+t*55;
      const side=cos(b)*(7+t*8)*s;
      spoke(f,'box',i%3?copper:brass,x-sin(a)*side,24+sin(b)*11*s,z+cos(a)*side,a,d,6*s,5*s,6*s,'lit',b);
    }
    spoke(f,'crystal',hot,x,24,z,a,40,8*s,8*s,62*s,'glow');
  },
  'bolt-sentry'(f){
    // Bolt the posts down, then weld the new sentry into place.
    const {tx:x,tz:z,p}=f,s=fade(p),r=(22+16*(1-emerge(p*2)))*s;
    gear(f,x,5,z,r,f.reduce?0:p*2.3,count(f,10,6,4),s);
    const n=count(f,4,3,2);
    for(let i=0;i<n;i++){
      const a=i*TAU/n+PI*.25,X=x+r*cos(a),Z=z+r*sin(a),y=(46-36*emerge(p*1.6))*s;
      f.mesh('rod',iron,X,y*.5+3,Z,5*s,y,5*s);
      f.mesh('crystal',arcBlue,X,y+4,Z,9*s,10*s,9*s,a,0,0,'glow');
      if(!f.reduce)f.line(hot,X,y+3,Z,x,17*s+4,z,2*s);
    }
  },
  'shock-mine'(f){
    const {tx:x,tz:z,p}=f,s=fade(p,.83),r=(14+24*(1-emerge(p*1.2)))*s;
    circle(f,'ring',brass,x,4,z,r*1.24);
    const n=count(f,6,4,3);
    for(let i=0;i<n;i++){
      const a=i*TAU/n,X=x+cos(a)*r,Z=z+sin(a)*r;
      spoke(f,'crystal',copper,x,13*s,z,a,r,9*s,24*s,8*s,'lit',.45);
      bolt(f,arcBlue,X,15*s,Z,x,7,z,count(f,4,3,1),2.6*s,i+Math.floor(p*9));
    }
    f.mesh('sphere',hot,x,11,z,14*s,10*s,14*s,0,0,0,'glow');
  },
  overclock(f){
    const {unit:u,p}=f,x=u.x??f.x,z=u.y??f.z,s=fade(p),spin=f.reduce?0:p*4;
    gear(f,x,4,z,47*s,spin,count(f,12,6,5),s);
    if(f.reduce)return;
    for(let i=0;i<2;i++){
      const a=spin*.35+i*PI;
      gear(f,x+60*cos(a),13+sin(a)*7,z+60*sin(a),18*s,-spin*2,count(f,7,4),s);
    }
    // Link only owned sentries that actually received the boost.
    let links=0;
    for(const ally of f.game?.units||[]){
      if(!ally.alive||ally.ownerId!==u.id||ally.subtype!=='sentry'||!(ally.overclockUntil>f.game.time))continue;
      bolt(f,brass,x,25,z,ally.x,22,ally.y,count(f,7,2),3*s,Math.floor(p*9));
      if(++links>=2)break;
    }
  },

  anchorline(f){
    // The first quarter second is the wind-up. The projectile owns the throw.
    const {x,z,angle,p}=f,s=fade(p,.24),a=angle-(f.reduce?0:1.7*(1-emerge(f.age/.25)));
    const d=39*s,X=x+cos(a)*d,Z=z+sin(a)*d;
    const n=count(f,7,5,3);
    for(let i=0;i<n;i++){
      const q=i/n;
      spoke(f,'box',i%2?brass:iron,x,27-11*sin(q*PI),z,a,d*q,5*s,i%2?4*s:7*s,8*s);
    }
    f.mesh('rod',iron,X,25,Z,6*s,35*s,6*s);
    circle(f,'ring',brass,X,39,Z,7*s,'solid',half-a,half);
    for(const side of [-1,1]){
      const b=a+side*half;
      spoke(f,'box',iron,X,12,Z,b,8*s,6*s,6*s,21*s,'lit',-.31);
      spoke(f,'cone',foam,X,19,Z,b,16*s,10*s,14*s,8*s,'lit',-.23);
    }
  },
  'sea-legs'(f){
    const {unit:u,p}=f,x=u.x??f.x,z=u.y??f.z,s=fade(p,.52);
    const n=count(f,12,8,4);
    // A rising wave folds back as an iridescent crest.
    for(let i=0;i<n;i++){
      const a=i*TAU/n+(f.reduce?0:p*2.4),h=(15+14*emerge(p*3)+7*sin(3*a-p*8))*s;
      const d=35+7*sin(p*PI),w=138/n*s;
      spoke(f,'crystal',i%2?teal:deep,x,h*.5+3,z,a,d,w,h,9*s,'lit',-.22);
      spoke(f,'sphere',foam,x,h+2,z,a,d-3,w*.95,5*s,9*s,'glow');
    }
    circle(f,'ring',teal,x,3,z,42*s);
  },
  undertow(f){
    const {tx:x,tz:z,r,p}=f,s=fade(p,.66),n=count(f,12,6,3);
    // Three curved currents converge as the pool collapses at 0.6s.
    const radius=r*(1-.86*emerge((f.age-.42)/.32));
    for(let j=0;j<3;j++){
      for(let i=0;i<n;i++){
        const q=i/n,a=j*TAU/3+q*3.2-(f.reduce?0:p*4),d=radius*(1-q*.9);
        const w=(1-.6*q)*s;
        spoke(f,'crystal',i===0?foam:i%3?teal:deep,x,6+(1-q)*8*s,z,a,d,Math.min(50,radius*4/n)*w,12*w,18*w,'solid');
      }
    }
    circle(f,'ring',foam,x,4,z,radius*.97*s);
  },
  'captains-wake'(f){
    const {x,z,angle:a,age}=f,s=fade(f.p,.84),n=count(f,12,7,4);
    const length=f.scale<1?90:360;
    // The crest races along the warned lane, breaking at impact.
    const d=length*(f.reduce?.45:clamp((age-.28)/.47));
    for(let i=0;i<n;i++){
      const q=(i+.5)/n-.5,side=q*f.r*2;
      const X=x-sin(a)*side,Z=z+cos(a)*side;
      const h=(20+36*(1-2*Math.abs(q))+10*sin(i*1.3+age*5))*s;
      const w=f.r*2.6/n;
      spoke(f,'box',i%2?teal:deep,X,h*.5+3,Z,a,d,w,h,16*s,'lit',-.26);
      spoke(f,'sphere',foam,X,h+2,Z,a,d+7,w*1.25,12*s,21*s,'glow');
      if(!f.reduce)spoke(f,'crystal',mist,X,h+12*s,Z,a,d+11,w*.4,20*noise(i+1)*s,5*s,'solid',.5);
      if(!f.low&&!f.reduce)spoke(f,'crystal',teal,X,4,Z,a,d-23,w*.75,6*s,55*s,'glow');
    }
  },

  'split-shot'(f){
    const {x,z,angle:a,p}=f,s=fade(p,.18);
    // Twin ivory flares follow the actual fan, with two drifting brass flecks.
    for(const side of [-1,1]){
      const X=x-side*sin(a)*8,Z=z+side*cos(a)*8;
      flash(f,X,Z,a+side*.055,s);
      spoke(f,'rod',brass,X,26+sin(p*PI)*18,Z,a+side*1.83,24*p,5*s,10*s,5*s,'lit',p*5);
      if(!f.reduce)spoke(f,'crystal',mist,x,25,z,a+side*.055,52,3*s,4*s,54*s,'glow');
    }
  },
  sidestep(f){
    const {x,z,tx,tz,angle:a,p}=f,s=fade(p,.15),n=count(f,10,6,3);
    // Knit a double ribbon along the real displacement, including short dashes.
    const length=Math.hypot(tx-x,tz-z);
    for(const side of [-1,1]){
      let X=x,Y=13,Z=z;
      for(let i=1;i<=n;i++){
        const q=i/n,d=side*12*sin(PI*q)*cos(TAU*q),h=14+side*8*sin(TAU*q);
        const U=x+(tx-x)*q-sin(a)*d,V=z+(tz-z)*q+cos(a)*d;
        if(length>2)f.line(side>0?ivory:mist,X,Y,Z,U,h,V,(2+4*q)*s);
        X=U;Y=h;Z=V;
      }
      spoke(f,'crystal',brass,tx,15+11*p,tz,a+side*1.25,22,7*s,8*s,18*s,'glow',-.5);
    }
    circle(f,'ring',ivory,tx,4,tz,(13+16*p)*s);
  },
  'steady-aim'(f){
    const {unit:u,p,angle:a}=f,x=u.x??f.x,z=u.y??f.z,s=fade(p,.72),r=32+25*(1-emerge(p*2));
    reticle(f,x,4,z,r*s,a,s);
    const loaded=Math.max(0,Math.min(6,u.magazine?.rounds??6));
    if(!f.reduce)for(let i=0;i<6;i++){
      const b=a+PI+(i-2.5)*.23;
      spoke(f,'crystal',i<loaded?brass:iron,x,16,z,b,r+7,6*s,13*s,7*s,'solid');
    }
    spoke(f,'cone',ivory,x,8,z,a,r+12,12*s,18*s,8*s,'glow',half);
  },
  'silver-volley'(f){
    const {x,z,angle:a,age,p}=f,s=fade(p,.78);
    // Six chamber lights close in during the wind-up. The live count keeps
    // the shot flash synchronized with the channel if a frame was skipped.
    const fired=f.unit.channel?.nextShot??Math.max(0,Math.floor((age-.4)/.2)+1);
    const pulse=age<.4?0:1-((age-.4)%.2)/.2;
    circle(f,'ring',brass,x,5,z,37*s);
    for(let i=0;i<6;i++){
      const b=a+(i-2.5)*.45;
      const d=38+(1-emerge(age/.4))*18;
      spoke(f,'crystal',i<fired?iron:ivory,x,13,z,b,d,10*s,22*s,9*s,'lit',.5);
      if(!f.reduce&&i>=fired)spoke(f,'sphere',brass,x,24,z,b,d+4,7*s,7*s,7*s,'glow');
    }
    if(pulse>0)flash(f,x,z,a,s*pulse);
    if(!f.reduce)for(const side of [-1,1]){
      const X=x-side*sin(a)*16,Z=z+side*cos(a)*16;
      spoke(f,'box',mist,X,16,Z,a,51,2*s,2*s,64*s,'glow');
    }
  },

  hourhand(f){
    const {x,z,angle:a,p}=f,s=fade(p,.28);
    const X=x+cos(a)*23,Z=z+sin(a)*23;
    clock(f,X,22,Z,21*s,a-(f.reduce?0:3*(1-emerge(p*3))),s);
    spoke(f,'crystal',ivory,X,24,Z,a,33,9*s,10*s,45*s,'glow');
  },
  'time-ward'(f){
    const {unit:u,p}=f,s=fade(p,.68);
    // Follow the actual ward recipient. The nearest valid ally may differ
    // from the aim point, especially after the recipient starts moving.
    const recipient=f.game?.units?.find(v=>v.timeWard&&v.timeWard.ownerId===u.id&&Math.abs(v.timeWard.startedAt-f.action?.startedAt)<.02);
    const x=recipient?.x??f.tx,z=recipient?.y??f.tz;
    const X=x+23,Z=z-15,y=33+10*emerge(p*3);
    circle(f,'ring',brass,x,5,z,38*s);
    for(const side of [-1,1]){
      f.mesh('cone',side<0?hot:mist,X,y+side*7*s,Z,19*s,14*s,19*s,0,side<0?0:PI,0,'glow');
      f.mesh('rod',brass,X,y+side*15*s,Z,25*s,4*s,25*s);
      f.mesh('rod',brass,X+side*11*s,y,Z,3*s,29*s,3*s);
    }
    if(!f.reduce)for(let i=0;i<6;i++){
      const a=i*TAU/6-p*2.6;
      spoke(f,'star',i%2?ivory:mist,x,7+26*(i%2)+12*p,z,a,34,7*s,9*s,7*s,'glow');
    }
  },
  unwind(f){
    const {tx:x,tz:z,r,p}=f,s=fade(p,.48),n=count(f,9,5,2);
    // Backwards hands unravel into two spirals of hourglass sand.
    const angle=f.reduce?-half:-half-1.2*TAU*emerge(p*.95);
    for(let i=0;i<2;i++){
      const a=angle+i*PI;
      spoke(f,'box',i?hot:mist,x,5,z,a,r*.39,4*s,3*s,r*.78,'glow');
      for(let j=0;j<n;j++){
        const q=j/n,b=a+q*2.3,d=r*(.77-.46*q);
        spoke(f,'crystal',j%2?ivory:brass,x,6+q*p*40,z,b,d,18*s,9*s,8*s,'glow');
      }
    }
    circle(f,'ring',mist,x,4,z,r*emerge(p*2)*s);
  },
  'borrowed-seconds'(f){
    const {tx:x,tz:z,r,age,p}=f,s=fade(p,.79);
    const wind=clamp(age/.7),a=-half+(f.reduce?0:TAU*wind);
    clock(f,x,6,z,r*(.65+.35*emerge(p*3))*s,a,s);
    if(f.reduce)return;
    const n=count(f,12,4);
    for(let i=0;i<n;i++){
      const b=TAU*i/n-half,lit=i/n<=wind;
      spoke(f,'crystal',lit?hot:plum,x,8+sin(PI*wind)*6,z,b,r*.57,10*s,(lit?21:8)*s,10*s,lit?'glow':'lit');
    }
    if(!f.low&&age>.68)for(let i=0;i<12;i++){
      const b=TAU*i/12;
      spoke(f,'star',ivory,x,8+(age-.68)*240,z,b,r*.78,9*s,13*s,9*s,'glow');
    }
  },

  'rail-spike'(f){
    const {x,z,angle:a,p}=f,s=fade(p,.19);
    // Opposing poles on the rails discharge into a white-hot center seam.
    for(const side of [-1,1]){
      const X=x-sin(a)*side*12,Z=z+cos(a)*side*12;
      const tint=side<0?pushColor:pullColor;
      spoke(f,'box',iron,X,23,Z,a,35,7*s,8*s,48*s);
      spoke(f,'box',tint,X,28,Z,a,35,5*s,3*s,46*s,'glow');
      const n=count(f,4,2,1);
      for(let i=0;i<n;i++){
        const d=14+11*i;
        bolt(f,tint,X+d*cos(a),24,Z+d*sin(a),x+(d+13)*cos(a),24,z+(d+13)*sin(a),count(f,3,2,1),2*s,i+p*4);
      }
    }
    spoke(f,'crystal',ivory,x,24,z,a,48,6*s,7*s,54*s,'glow');
  },
  'scrap-barrier'(f){
    const {unit:u,p}=f,x=u.x??f.x,z=u.y??f.z,s=fade(p,.73),n=count(f,9,6,4);
    const tint=u.resonance?.polarity==='pull'?pullColor:pushColor;
    for(let i=0;i<n;i++){
      const q=emerge(p*3-.1*(i%3)),a=i*TAU/n+(f.reduce?0:.86*q);
      const d=34+24*(1-q),h=6+15*q;
      spoke(f,'box',i%2?iron:'#768ca0',x,h,z,a,d,142/n*s,30*s,7*s,'lit',.25);
      spoke(f,'box',tint,x,h+11,z,a,d+4,115/n*s,4*s,5*s,'glow');
      if(!f.reduce)spoke(f,'crystal',brass,x,h-3,z,a,d+4,6*s,10*s,5*s,'lit');
    }
    circle(f,'ring',tint,x,4,z,35*s);
  },
  'polarity-pulse'(f){
    const {x,z,r,age,p}=f,s=fade(p,.53),pull=f.unit.resonance?.polarity==='pull';
    const tint=pull?pullColor:pushColor;
    const n=count(f,12,7,4),q=f.reduce?.53:emerge((age-.16)/.43);
    const d=r*(pull?.94-.7*q:.24+.7*q);
    circle(f,'ring',tint,x,5,z,d*s);
    for(let i=0;i<n;i++){
      const a=i*TAU/n;
      const X=x+cos(a)*d,Z=z+sin(a)*d;
      for(const side of [-1,1]){
        const b=a+(pull?0:PI)+side*.63;
        spoke(f,'box',i%2?ivory:tint,X,7,Z,b,9*s,5*s,4*s,21*s,'glow');
      }
    }
  },
  'lodestone-storm'(f){
    const {tx:x,tz:z,r,age,p}=f,s=fade(p,.86),pull=f.unit.resonance?.polarity==='pull';
    const tint=pull?pullColor:pushColor;
    const n=count(f,14,7,4),q=f.reduce?.6:emerge((age-.57)/.28);
    // Counter-rotating rings of magnetic rubble suspend before the polarity
    // snap. Metal falls at impact, exposing units in the danger zone again.
    for(let i=0;i<n;i++){
      const band=i%2?1:-1;
      const a=i*TAU/n+(f.reduce?0:band*(1.4*p+p*p));
      const d=r*((pull?.88-.7*q:.27+.66*q)+.09*band);
      const h=7+(f.reduce?18:sin(PI*clamp(age/.82))*(28+noise(i)*52));
      const w=(8+noise(i+4)*12)*s;
      spoke(f,'box',band>0?iron:'#7991a2',x,h,z,a,d,w,w*.9,w*1.4,'lit',p*4+i);
      spoke(f,'crystal',tint,x,h+5,z,a,d,w*.7,w,w*.7,'glow');
      if(!f.reduce&&i%2===0)bolt(f,tint,x+cos(a)*d,h,z+sin(a)*d,x,8,z,count(f,3,2),2*s,i+Math.floor(p*8));
    }
    circle(f,'ring',tint,x,5,z,r*(pull?.86-.62*q:.35+.55*q)*s);
  }
};
