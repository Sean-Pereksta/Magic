// Trail scenery and actors are painted in-game on a low-resolution pixel canvas.
(() => {
  'use strict';
  const LOOP = 864;
  const floor = Math.floor, R = Math.round, sin = Math.sin, cos = Math.cos;
  const elements = {leaf:'#8cdf69',fire:'#ff8c47',frost:'#89e2f6',storm:'#f8d968',stone:'#efc176',spirit:'#d4a6ff'};
  // Sky, haze, light, distant ridge, mid ridge, mid shadow, upper foliage, leaf, leaf shade, trunk, grass, road sun, road, earth, accent.
  const climates = [
    ['#74b6b4','#f6d991','#fff0ad','#abc8a0','#81b098','#5d9786','#b7c969','#54925d','#235b4e','#344f43','#a5ba61','#e8bd79','#cfa46f','#544f3a','#ffd081'],
    ['#9a6875','#ffc58b','#ffe8a0','#d7957a','#b77569','#985963','#d98151','#a84e43','#633b4a','#51343b','#c0834e','#dcad77','#bc8768','#633e43','#ffd060'],
    ['#81abc3','#e5eae0','#fff3bf','#adcad1','#89adbd','#678b9e','#cbe6e4','#7eb1c0','#41677f','#3c5469','#c7dce2','#d8dfdb','#acbec7','#526178','#a5f5ff'],
    ['#7d809e','#e5bf9e','#ffe6ad','#a4a4b1','#858a9f','#656e84','#bdab79','#758780','#444f66','#3e4459','#a5aa82','#d5c4a0','#b0a594','#504b55','#ffc674'],
    ['#cc9c79','#ffe1a3','#fff4c4','#dcb487','#c19777','#a6755e','#c4ad66','#88954a','#576440','#674c3d','#c6a65c','#eccb8b','#ceab72','#735744','#f39759'],
    ['#555580','#c9a6a7','#ffe8c5','#99869b','#766f91','#605a7b','#99b5a0','#617f79','#3c515c','#424458','#a3ac81','#b7a992','#9a8c84','#474453','#a4efe1'],
    ['#507d91','#bad4c2','#f9e9b5','#91b8b4','#749d9b','#5b8085','#9bc7a1','#639d8f','#355d64','#364e59','#9aba98','#ccc8a2','#aaa98c','#4c5856','#8de2e3'],
    ['#494b78','#c6aac2','#ffedbe','#9c94af','#777b9b','#626582','#b1accb','#8c83a9','#49496d','#43425a','#b6abc5','#d5c0ae','#ae9faa','#554b60','#ffe4a9'],
    ...[
    // The outer circuit: coast, forge, hollow, dunes, monastery, fossils, reef, court, fjord, rookery, quarry, summit.
    '68b9c9 fbe6ae fff0c2 9accc4 69b5b5 4d8d93 f39783 ba6965 784e57 805b60 b8d8af f4daa1 d9bd8c 6d7967 ffc3a4',
    '6b6b77 f0aa72 ffe294 b68b7e 867176 6e5963 d09753 b07c49 604a44 493f49 bc9562 cab990 ac987f 5d5351 ffb858',
    '252540 776985 dbedc9 555470 4a4663 3c3853 c2dfaf 6bb3a5 4e5e68 493b50 9a9e88 b4a897 958b8a 514554 b7f8cd',
    'c2a5c9 ffe7c1 fff8cf ddc2b5 bc9999 a78086 e9d9e6 bdaac1 877c95 797181 e4cfc0 e7d6c3 ccb7b1 857477 b3e8e0',
    '81a9ca f5d6aa fff4c8 b3c7d4 8faab5 748b9e d2a167 a0785c 5c5d68 61515c c6b998 e5cea8 c3ad96 74685e ffcd7c',
    '9daba1 e3cfac f6e8b7 c0b697 a69c83 867e70 c1ac7e 99866a 655e55 5c5148 bba477 d4bb93 b9a17f 726254 e8d5a5',
    '244e6a 77afa6 d5f8c9 598c9d 467d8b 386771 9be2c6 57a7a7 33657b 354f66 8cb9a3 b4c8aa 98ad9a 566e71 f5bbdf',
    'a488aa f3ccb7 ffe9bb cbb0b7 a294a6 887b8e da94a6 9c767f 535d62 675366 aba18e dcc4b0 c5a797 77615f f5bfd2',
    '323d66 92a9b4 e8edc7 7c94b0 627d9a 505d80 b9dce2 7e9fb3 445b79 425269 aebeca cad7d6 a3b7c2 586777 9ae2bf',
    '8a87aa e7c7b1 ffedb9 b6a3b1 968b9c 76748a ceb480 a88d65 635968 5a4e5c baac82 d7c3a0 b6a58d 6f615f f7ca72',
    '4c426e cd9d9a ffddaf 9e839e 806a89 665870 b6a7c5 8c839a 534b63 4d4657 ad9fa5 c5b5ad a7999c 61555f ffcc85',
    'bd9b76 ffe7a2 fff7c2 d8bf8b b3aa7c 92906c d8cb68 9baa64 627852 6b6045 b9b774 ebd3a0 cbb581 76694c ffe093',
    // The far frontier: canals, caldera, orchard, savanna, ossuary, dream marsh,
    // honey cathedral, railworks, conservatory, copper flats, titan roots,
    // moon opera, bloodbloom, shattered aurora and the dawn observatory.
    '4c8e8c c4ddbd f7eac1 86b4a2 5c938a 386b69 b9d89c 729d78 2e5753 496c56 a3bf8b d2c49c aba77f 425a50 94ead0',
    '332e44 c57a61 ffe6a8 906465 61475b 3f344e b0784d 825044 302b3e 443344 b39168 b89376 85685e 3c3041 ff9b4c',
    '899fbf f8e7db fffff2 c8cddd a2aec7 7285a6 f2e6df c3b4cb 657086 6b6373 e3e3da e8ddd4 c5c2c4 716e84 b8edff',
    '777a9d e9bb87 ffeac0 b6aa89 8e947d 636d70 dbcc76 b19d4a 596051 615744 d0bd73 d8bd83 b69a6f 645750 fbd575',
    '25293c 9f8b94 e2d7b4 646777 4a4e61 343747 aab0a2 777d7c 282d3c 393444 969987 b3ad9b 8e8b81 373844 cdadea',
    '352d60 b899ce f4d3df 847aa8 67638d 494568 b9b1d0 8a8db0 454765 4d3f61 a4a6b4 bdb4bb 938eaa 43394f e1a4ee',
    'bd8d53 f9da8f fff0be d8b578 b79351 8f7046 ebc15f c2963c 6f5b34 7f5d35 ddc87a e5ca8a c7aa65 74603c ffe18a',
    '464552 bb8a79 f9cf98 8c7b7b 655c67 474554 bd9675 92765b 3c424b 493d42 b39a7b b3a18b 8c8074 454048 ffaf70',
    '86a5b3 e7eee3 fff8cf bacdd2 8baebc 567f91 d9eddf 93bbbf 416779 4b6372 c4ddcc d1dfd9 a9c3c3 536e79 c4f6ff',
    '3f7b85 b7ccbe f8e9af 7ca5a1 588b8a 3c6c73 b9cda0 819e73 365e61 5c6553 a2b899 c8c7a7 9fa88d 475d59 ffd28b',
    'a97464 f3c999 fff0b6 ca9a7d a77b65 7e5c54 c8b273 9c914d 574f3a 634736 b9a46b dfbc87 bd966e 735346 e4ca7e',
    '272a54 a58ab4 f9e2c9 797494 555c80 3a4265 c8aac6 988aa8 454565 45394f a6a1b5 c2b0b8 9b91aa 46394f e9b2fa',
    '5b6f66 d8b7a0 f5dec0 93a18c 6b8175 425d58 c5aa8c 997276 4c404f 57424c b79582 c8b098 aa8d81 58474c f48f9a',
    '253b6c 829fbb def7e7 7596b6 507a9a 3a587a b4e2d9 7cb6c1 345a79 42546d aacac5 bdccd1 97adb9 40566d 9ff5d5',
    'b99a6f ffe4a1 fff9db ddc79a b7ad87 8d886e ebd991 b9b36f 6d7853 7c6d4c d8ca8b eed6a6 cfba8d 84735a ffe6a4'
    ].map(row=>row.split(' ').map(hex=>'#'+hex))
  ];
  const colorKeys = ['sky','haze','light','far','mid','shade','leafTop','leaf','dark','wood','grass','roadHi','road','earth','accent'];
  const palettes = climates.map(row => Object.fromEntries(colorKeys.map((s,i)=>[s,row[i]])));
  function rgb(c) {
    if (typeof c !== 'string' || !/^#[a-f0-9]{6}$/i.test(c)) return [137,170,115];
    return [1,3,5].map(i=>parseInt(c.slice(i,i+2),16));
  }
  function mix(a,b,k) {
    const A=rgb(a),B=rgb(b);
    return '#'+A.map((n,i)=>R(n+(B[i]-n)*k).toString(16).padStart(2,'0')).join('');
  }
  function rng(s) { return () => {s=(Math.imul(s,1664525)+1013904223)>>>0;return s/4294967296;}; }
  function surface(w,h){const c=document.createElement('canvas');c.width=w;c.height=h;return c;}
  function rect(g,c,x,y,w,h){g.fillStyle=c;g.fillRect(R(x),R(y),Math.max(1,R(w)),Math.max(1,R(h)));}
  // Row fills keep every skyline and character silhouette aligned to the pixel grid.
  function poly(g,c,pts){
    let min=1e5,max=-1e5;
    for(let i=1;i<pts.length;i+=2){min=Math.min(min,pts[i]);max=Math.max(max,pts[i]);}
    g.fillStyle=c;
    for(let y=Math.ceil(min-.5);y<max-.5;y++){
      let hits=[];
      for(let i=0,j=pts.length-2;i<pts.length;j=i,i+=2){
        let a=pts[j+1],b=pts[i+1],v=y+.5;
        if((a<=v&&b>v)||(b<=v&&a>v))hits.push(pts[j]+(v-a)*(pts[i]-pts[j])/(b-a));
      }
      hits.sort((a,b)=>a-b);
      for(let i=0;i+1<hits.length;i+=2){const left=R(hits[i]);g.fillRect(left,y,R(hits[i+1])-left,1);}
    }
  }
  function oval(g,c,x,y,rx,ry){
    g.fillStyle=c;rx=Math.max(1,rx);ry=Math.max(1,ry);
    for(let i=-Math.floor(ry);i<=ry;i++){
      let n=R(rx*Math.sqrt(Math.max(0,1-((i)/(ry+.35))**2)));
      g.fillRect(R(x)-n,R(y)+i,n*2+1,1);
    }
  }
  function line(g,c,x,y,x2,y2,w=1){
    x=R(x);y=R(y);x2=R(x2);y2=R(y2);
    let dx=Math.abs(x2-x),sx=x<x2?1:-1,dy=-Math.abs(y2-y),sy=y<y2?1:-1,err=dx+dy;
    g.fillStyle=c;const k=w>>1;
    for(;;){
      g.fillRect(x-k,y-k,w,w);if(x===x2&&y===y2)break;
      const e=2*err;if(e>=dy){err+=dy;x+=sx;}if(e<=dx){err+=dx;y+=sy;}
    }
  }
  function frontierSky(g,h,p,r){
    const w=g.canvas.width,random=rng(r*9321),night=[24,25,27,31,33].includes(r);
    if(night)for(let i=0;i<76;i++)rect(g,i%5?p.far:p.light,random()*w,random()*h*.48,1,1);
    if(r===21){
      for(let i=0;i<9;i++){const x=i*w/8,y=h*.31+sin(i*2)*h*.07;poly(g,p.far,[x-30,y+20,x-3,y-5,x+6,y-7,x+38,y+20]);poly(g,p.accent,[x-3,y-5,x+2,y-3,x+6,y-7,x+10,y+2,x+1,y]);}
      return;
    }
    if(r===33){for(let band=0;band<3;band++)for(let x=0;x<w;x+=3){const y=h*(.12+band*.09)+sin(x*.025+band)*9;rect(g,mix(p.sky,band%2?p.leafTop:p.accent,.40),x,y,3,9+sin(x*.07)*4);}return;}
    const x=w*.69,y=h*.22,rad=r===31?18:r===34?25:night?10:15;
    oval(g,mix(p.sky,p.light,.26),x,y,rad+5,rad+5);oval(g,p.light,x,y,rad,rad);
    if(r===31){oval(g,p.sky,x+6,y-3,rad-2,rad-2);oval(g,p.accent,x-40,y+14,6,6);}
    if(r===34){orbit(g,p.accent,x,y,rad+10,.44,-.5);orbit(g,p.accent,x,y,rad+17,.76,.6);}
    if([23,29].includes(r))for(let i=0;i<5;i++){const xx=i*w/4,yy=h*.17+random()*h*.19;poly(g,mix(p.sky,p.shade,.55),[xx-38,yy,xx-20,yy-5,xx+6,yy-3,xx+20,yy+2,xx+35,yy+5,xx-35,yy+5]);}
    else for(let i=0;i<11;i++){let xx=random()*w,yy=5+random()*h*.34,len=14+random()*34;rect(g,mix(p.haze,p.light,.25),xx,yy,len,2);rect(g,p.haze,xx+4,yy-2,len*.6,2);}
  }
  // Frontier architecture is baked into the parallax layers, so the new regions
  // each have a recognizable silhouette without adding work to every frame.
  function frontierMark(g,x,y,scale,r,p,small,seed){
    g.save();g.translate(R(x),R(y));g.scale(scale,scale);
    const n=r-20,D=p.dark,M=p.leaf,H=p.leafTop,T=p.wood,A=p.accent,F=p.light,random=rng(seed||r*911);
    const B=(c,x,y,w,h)=>rect(g,c,x,y,w,h),L=(c,x,y,xx,yy,w=1)=>line(g,c,x,y,xx,yy,w),O=(c,x,y,w,h)=>oval(g,c,x,y,w,h),P=(c,...a)=>poly(g,c,a);
    const arch=(x,top,w,ht)=>{B(D,x-w/2,top,w,ht);B(M,x-w/2+2,top+2,w-4,ht-2);O(D,x,top+ht*.55,w*.31,ht*.30);B(D,x-w*.31,top+ht*.55,w*.62,ht*.45+1);L(H,x-w/2,top,x+w/2,top,2);};
    const crystal=(x,y,ht,w)=>{P(D,x-w,y,x-w,y-ht+5,x,y-ht,x+w,y-ht+5,x+w,y);P(H,x-w+1,y-1,x-w+1,y-ht+5,x,y-ht+1,x-1,y-1);P(M,x,y-ht+1,x+w-1,y-ht+6,x+w-1,y-1);L(A,x,y-ht+4,x,y-2);};
    const flower=(x,y,s)=>{L(T,x,y,x+1,y-s*2,2);for(let k=0;k<6;k++){const a=k*Math.PI/3;O(k%2?M:H,x+cos(a)*s,y-s*2+sin(a)*s,s*.65,s*.65);}O(A,x,y-s*2,s*.5,s*.5);};
    if(n===0){
      if(small){B(T,-9,-30,4,31);B(T,6,-30,4,31);B(H,-12,-32,25,4);for(let i=0;i<6;i++)L(A,-4+i*2,-28,-4+i*2,0);}
      else{for(let i=-1;i<=1;i++)arch(i*26,-43,24,44);B(H,-42,-48,84,5);B(D,-42,-40,84,2);for(let i=-6;i<=6;i++)B(A,i*6,-45,3,2);}
    }else if(n===1){
      const s=small?.5:1;P(D,-36*s,0,-14*s,-25*s,-10*s,-48*s,3*s,-53*s,13*s,-33*s,34*s,0);P(M,-34*s,-1,-13*s,-24*s,-9*s,-47*s,-2*s,-50*s,-5*s,-23*s,7*s,-1);L(A,1*s,-46*s,-2*s,-31*s,3);L(A,-2*s,-31*s,9*s,-18*s,2);L(F,0,-42*s,-1*s,-33*s);for(let i=0;i<5;i++)B(A,-11+i*7,-i%2*5-4,3,2);
    }else if(n===2){
      const s=small?.62:1;L(T,0,0,1,-40*s,6);L(T,0,-16*s,-22*s,-32*s,4);L(T,1,-24*s,24*s,-39*s,4);for(const [xx,yy] of [[-21,-32],[-9,-43],[14,-43],[26,-37]]){O(M,xx*s,yy*s,13*s,6*s);O(H,(xx-2)*s,(yy-3)*s,12*s,4*s);B(F,(xx-7)*s,(yy-5)*s,11*s,2);}L(T,-17*s,-31*s,-17*s,-14*s);B(A,-20*s,-17*s,6*s,8*s);
    }else if(n===3){
      if(!small){L(D,-2,0,0,-58,9);L(T,0,0,2,-57,5);B(M,-13,-42,29,5);B(H,-10,-43,24,2);P(A,-10,-42,-2,-54,2,-46,11,-61,5,-40,1,-45,-3,-38);for(let i=0;i<3;i++)B(H,-5,-31+i*8,11,2);}for(let i=0;i<6;i++){let dx=(i-3)*5;L(D,dx,0,dx-3,-14-random()*8,2);L(H,dx-1,-1,dx+4,-18-random()*6);}
    }else if(n===4){
      if(small){crystal(0,0,28,8);L(A,-3,-19,2,-14);L(A,2,-14,-2,-8);}else{for(let i=-2;i<=2;i++){const ht=40-Math.abs(i)*6;B(D,i*14-4,-ht,8,ht);B(M,i*14-3,-ht,2,ht);O(H,i*14,-ht,5,3);}for(let i=0;i<6;i++)L(H,-31+i*12,-6,-26+i*12,-10,2);arch(0,-51,23,51);O(D,0,-41,5,4);O(A,-1,-42,1,1);}
    }else if(n===5){
      if(!small){B(D,-24,-4,48,4);for(let i=-2;i<=2;i++){L(T,i*8,0,i*8,-38-Math.abs(i)*5,3);O(H,i*8,-37-Math.abs(i)*5,6,8);O(A,i*8-1,-40-Math.abs(i)*5,2,3);}orbit(g,A,0,-25,22,.4,.2);}
      else for(let i=0;i<6;i++){const xx=(i-3)*4;L(M,xx,0,xx+sin(i)*5,-20-random()*14,2);O(A,xx+sin(i)*5,-20-i%3*4,2,3);}
    }else if(n===6){
      const columns=small?2:4;for(let j=0;j<columns;j++)for(let k=0;k<4-j%2;k++){const xx=(j-columns/2)*13,yy=-10-k*12-j%2*6;P(D,xx-6,yy-3,xx,yy-6,xx+6,yy-3,xx+6,yy+3,xx,yy+6,xx-6,yy+3);P(H,xx-4,yy-2,xx,yy-4,xx+4,yy-2,xx+4,yy+2,xx,yy+4,xx-4,yy+2);O(T,xx,yy,2,3);}B(A,-columns*7,-3,columns*13,2);
    }else if(n===7){
      B(D,-34,-2,68,3);B(H,-34,-4,68,2);for(let i=0;i<7;i++)B(T,-30+i*10,-8,5,8);if(!small){for(const xx of [-24,24]){B(D,xx-2,-49,5,42);for(let j=0;j<4;j++)L(M,xx-2,-8-j*10,xx+3,-18-j*10);}B(M,-30,-51,62,4);L(T,-25,-48,20,-13,2);B(D,9,-25,20,12);O(H,13,-12,3,3);O(H,26,-12,3,3);B(A,14,-30,7,5);}
    }else if(n===8){
      const w=small?18:35,ht=small?28:48;P(D,-w,0,-w,-ht*.55,0,-ht,w,-ht*.55,w,0);P(M,-w+2,-2,-w+2,-ht*.55,0,-ht+3,w-2,-ht*.55,w-2,-2);for(let i=-2;i<=2;i++){L(H,i*w/3,-2,i*w/3,-ht+Math.abs(i)*ht*.14,2);}for(let i=1;i<4;i++)L(H,-w+2,-ht*i/5,w-2,-ht*i/5);B(T,-5,-16,10,17);for(let i=0;i<4;i++)flower((i-2)*w*.36,-3,3);
    }else if(n===9){
      if(small){crystal(0,0,28,7);orbit(g,A,0,-18,10,.3,0);}else{L(D,0,0,0,-58,7);L(M,-1,-1,-1,-56,3);for(let i=0;i<3;i++){const yy=-18-i*14;L(T,-23,yy,23,yy,3);L(A,-20,yy-3,20,yy-3);B(H,-23,yy-8,3,8);B(H,20,yy-8,3,8);}P(A,-6,-58,1,-69,1,-62,7,-67,0,-54,0,-60);}
    }else if(n===10){
      const s=small?.6:1;for(let i=0;i<5;i++){const yy=-i*7*s,w=(35-i*4)*s;P(D,-w,0,-w+5,-20*s-i*5,0,-38*s-i*5,w,-20*s-i*4,w,0);L(H,-w+2,yy-2,w-2,yy-2);}for(let i=0;i<3;i++){const xx=(-20+i*20)*s;L(T,xx,0,xx+6*s,-28*s,6*s);L(M,xx,0,xx+6*s,-27*s,2*s);}
    }else if(n===11){
      if(!small){B(T,-36,-3,72,4);B(D,-32,-47,7,44);B(D,25,-47,7,44);B(H,-36,-50,72,4);P(M,-30,-45,-4,-45,-14,-36,-26,-15,-30,-16);P(M,30,-45,4,-45,14,-36,26,-15,30,-16);L(A,-28,-40,-20,-26);L(A,28,-40,20,-26);O(H,0,-39,9,8);O(D,4,-42,7,7);L(A,0,-32,0,-9);}
      else{L(T,0,0,0,-27,2);for(let i=-1;i<=1;i+=2){P(H,0,-23,i*14,-30,i*18,-18,i*9,-13,0,-20);L(A,i*2,-21,i*13,-21);}O(D,0,-20,2,7);}
    }else if(n===12){
      if(!small){L(T,-22,0,-18,-49,8);L(T,22,0,19,-47,8);L(M,-20,-44,20,-43,5);for(let i=0;i<5;i++){const xx=(i-2)*9;L(M,xx,-43,xx-4,-11-i%2*9,2);flower(xx-4,-10-i%2*9,4);}}else for(let i=-1;i<=1;i++){flower(i*10,-i%2*9,6);}
    }else if(n===13){
      for(let i=0;i<(small?2:5);i++){const xx=(i-(small?.5:2))*11,yy=-3-Math.abs(sin(i*2))*18;P(D,xx-10,yy,xx-6,yy+7,xx+2,yy+14,xx+8,yy);B(H,xx-10,yy-3,19,3);crystal(xx,yy,14+random()*15,4);L(A,xx-7,yy-2,xx+7,yy-2);}
    }else{
      if(!small){for(let i=0;i<3;i++)B(T,-28+i*4,-i*4-4,56-i*8,4);B(D,-14,-39,28,28);B(M,-12,-38,10,26);O(D,0,-43,22,5);O(H,0,-45,21,5);B(T,-1,-61,3,16);orbit(g,A,0,-60,22,.48,-.5,2);orbit(g,H,0,-60,16,.92,.7);L(A,-28,-15,28,-15,2);O(F,0,-61,3,3);}else{B(T,-3,-32,6,33);orbit(g,A,0,-32,14,.45,.4,2);orbit(g,H,0,-32,10,.9,-.7);O(F,0,-32,3,3);}
    }
    g.restore();
  }
  function outerSky(g,h,p,r) {
    if(r>=20){frontierSky(g,h,p,r);return;}
    const w=g.canvas.width,random=rng(489+r),sx=R(w*.69),sy=R(h*.21);
    if(r===10||r===14){
      if(r===10){
        // Basalt ceiling cut by luminous cracks.
        for(let x=-8;x<w;x+=7){const len=8+random()*13+(x%3===0?random()*20:0);poly(g,p.shade,[x-6,0,x+11,0,x+5,len,x+3,len+4,x,len*.7]);}
      }else{
        g.save();g.globalAlpha=.12;
        for(let i=0;i<9;i++){const x=i*w/8;poly(g,p.light,[x-5,0,x+3,0,x+27,h*.69,x+7,h*.69]);}g.restore();
        for(let i=0;i<32;i++){let x=random()*w,y=random()*11;line(g,p.far,x,y,x+9+random()*18,y);}
      }
      for(let i=0;i<62;i++){const x=random()*w,y=10+random()*h*.54;if(i%6===0&&r===14)orbit(g,p.far,x,y,2,1,0);else rect(g,i%4?p.far:p.accent,x,y,1,i%5?1:2);}
      return;
    }
    const night=r===16||r===18;
    if(night){
      for(let i=0;i<75;i++)rect(g,i%4?p.far:p.light,random()*w,random()*h*.49,1,1);
      if(r===16){
        // Two long curtain-like bands rather than the usual mountain sky.
        for(let i=0;i<w;i+=2)for(let b=0;b<2;b++){
          const y=h*(.14+b*.1)+sin(i*.018+b*2)*9+sin(i*.044)*2,depth=8+7*sin(i*.032+b);
          rect(g,mix(p.sky,b?p.leafTop:p.accent,.29),i,y-depth,2,depth+1);rect(g,mix(p.sky,p.accent,.58),i,y,2,2);
        }
      }else for(let i=0;i<5;i++){const x=w*(.12+i*.21),y=h*(.08+random()*.24);line(g,p.far,x-13,y-6,x,y);rect(g,p.light,x,y,2,2);}
    }
    if(r!==9){
      const radius=r===19?27:night?9:16;
      oval(g,mix(p.light,p.haze,.45),sx,sy,radius+3,radius+3);oval(g,p.light,sx,sy,radius,radius);
      if(r===18)oval(g,mix(p.sky,p.haze,.2),sx+4,sy-3,radius-1,radius-1);
    }
    if(!night)for(let i=0;i<12;i++){
      const x=random()*w,y=6+random()*h*.32,n=11+random()*30;
      if(r===12){oval(g,p.haze,x,y,n,3);oval(g,p.light,x-3,y-2,n*.6,3);}
      else{rect(g,mix(p.haze,p.light,.27),x,y,n,1);rect(g,p.haze,x+n*.25,y-2,n*.45,2);}
    }
  }
  // All landmark pixels are stamped onto scrolling scenery only when the biome or viewport changes.
  function waymark(g,x,y,scale,r,p,small,seed){
    if(r>=20){frontierMark(g,x,y,scale,r,p,small,seed);return;}
    const random=rng(seed),D=p.dark,M=p.leaf,H=p.leafTop,A=p.accent,T=p.wood,F=p.light;
    g.save();g.translate(R(x),R(y));g.scale(scale,scale);
    const B=(c,x,y,w,h)=>rect(g,c,x,y,w,h),P=(c,...pts)=>poly(g,c,pts),O=(c,x,y,a,b)=>oval(g,c,x,y,a,b);
    const L=(c,x,y,xx,yy,n=1)=>line(g,c,x,y,xx,yy,n);
    const gear=(x,y,rad)=>{O(D,x,y,rad,rad);O(M,x,y,rad-2,rad-2);for(let i=0;i<8;i++){const a=i*Math.PI/4;L(D,x+cos(a)*rad,y+sin(a)*rad,x+cos(a)*(rad+3),y+sin(a)*(rad+3),3);}O(D,x,y,rad*.65,rad*.65);for(let i=0;i<4;i++){const a=i*Math.PI/2+.4;L(H,x,y,x+cos(a)*(rad-2),y+sin(a)*(rad-2),2);}O(T,x,y,2,2);};
    const branch=(x,y,xx,yy,n)=>{L(D,x+1,y,xx+1,yy,n+1);L(M,x,y,xx,yy,n);};
    if(r===8){
      if(!small){ // Weathered coral gate with an open channel.
        P(D,-41,0,-36,-12,-35,-22,-28,-31,-18,-36,5,-38,20,-34,33,-24,37,-7,42,0,20,0,17,-17,11,-23,-2,-25,-12,-22,-18,-15,-19,-6,-23,0);
        P(M,-39,-1,-34,-19,-30,-27,-19,-34,4,-36,19,-32,29,-25,21,-25,16,-27,4,-29,-9,-28,-20,-24,-27,-13,-29,-3);
        for(let i=0;i<27;i++){const x=random()*39-19;B(i%3?H:A,x,-31-Math.cos(x/19)*3+random()*3,2,1);}
      }else{
        for(let i=0;i<5;i++){const dx=(i-2)*6,tip=-13-random()*16;branch(0,0,dx,-7,3);branch(dx,-7,dx+2,tip,3);L(A,dx+1,tip+7,dx+5,tip+4,2);B(H,dx+1,tip,2,2);}
      }
    }else if(r===9){
      if(!small){
        for(let i=0;i<3;i++){let sx=-19+i*17,ht=31+i%2*21;
          for(let j=0;j<4;j++)O(p.shade,sx+j*4,-ht-3-j*5,4+j*2,3+j);
          B(T,sx-3,-ht,8,ht);B(M,sx-2,-ht,2,ht);B(D,sx-4,-ht,10,3);
        }
        P(D,-32,0,-32,-22,-20,-28,-20,-23,-8,-30,-8,-23,5,-29,5,-23,29,-23,29,0);B(M,-27,-18,25,18);B(D,-21,-11,13,12);B(A,-19,-9,9,8);for(let j=0;j<3;j++)B(D,-19+j*3,-10,1,9);
        gear(16,-15,8);
      }else{gear(2,-11,10);B(T,-13,-2,28,3);}
    }else if(r===10){
      const n=small?12:28;
      P(T,-n*.25,0,-n*.08,-n*.8,-n*.21,-n*1.42,n*.17,-n*1.48,n*.2,-n*.8,n*.12,-n*.2,n*.4,0);
      P(M,-n*.12,0,0,-n*.76,-n*.12,-n*1.42,n*.08,-n*1.42,n*.1,-n*.8,n*.03,0);
      O(H,0,-n*1.33,n,n*.18);for(let j=0;j<7;j++)L(M,0,-n*1.46,(j-3)*n*.29,-n*1.33);
      P(M,-n,-n*1.42,-n*.79,-n*1.7,-n*.3,-n*2.01,0,-n*2.08,n*.3,-n*2,n*.73,-n*1.72,n,-n*1.4,n*.55,-n*1.46,0,-n*1.45);
      for(let j=0;j<7;j++){let xx=(j-3)*n*.21;O(j%2?A:H,xx,-n*(1.58+.2*(1-Math.abs(xx)/n)),small?1:2,1);}
      if(!small)for(let j=-2;j<3;j++){let xx=j*9,dy=5+random()*8;L(H,xx,-n*1.29,xx,-n*1.29+dy);O(A,xx,-n*1.29+dy,1,2);}
    }else if(r===11){
      if(!small){
        P(D,-37,0,-2,-49,33,0);P(H,-36,-1,-2,-49,2,-1);P(M,-2,-49,32,-1,2,-1);
        for(let j=1;j<6;j++){const yy=-49+j*8;L(p.haze,-2-j*5.6,yy,-2+j*.65,yy);L(D,-2+j*.65,yy,-2+j*5.6,yy);}
        L(F,-34,-2,-2,-48);L(A,-2,-48,2,-1);
      }else for(const [x,ht] of [[-6,15],[0,25],[6,10]]){P(D,x-4,0,x-4,-ht+5,x,-ht,x+3,-ht+3,x+3,0);P(A,x-3,-1,x-3,-ht+4,x,-ht+1,x,-1);B(H,x+1,-ht+5,1,ht-6);}
    }else if(r===12){
      if(!small){
        P(p.shade,-36,-2,-26,8,-18,9,-9,20,0,7,13,12,22,3,31,0);B(H,-34,-5,67,4);
        for(let level=0;level<3;level++){
          const yy=-5-level*15,w=25-level*5;B(T,-w*.6,yy-12,w*1.2,13);B(M,-w*.4,yy-10,w*.8,8);B(D,-2,yy-10,4,9);
          P(D,-w-3,yy-12,-w,yy-16,-w*.8,yy-15,-4,yy-21,4,yy-21,w*.8,yy-15,w,yy-16,w+3,yy-12);L(H,-w+1,yy-13,w-1,yy-13);
        }B(A,-1,-63,2,8);O(F,0,-63,2,2);
      }else{B(T,-10,-21,3,22);B(T,8,-21,3,22);B(H,-12,-23,25,3);L(T,0,-20,0,-15);P(M,-6,-6,-4,-8,-3,-15,2,-16,4,-13,4,-8,7,-6);B(A,-6,-6,13,2);B(D,-1,-4,2,2);}
    }else if(r===13){
      if(!small){ // Massive rib cage and vertebrae above the worn trail.
        for(let j=0;j<7;j++){let xx=-29+j*9,ht=13+11*sin((j+1)*.39);
          O(T,xx,-3,5,3);L(D,xx,-3,xx-4,-ht*.5,5);L(M,xx-4,-ht*.5,xx-3,-ht+3,4);L(H,xx-3,-ht+3,xx+2,-ht,3);L(A,xx+2,-ht,xx+5,-ht+1);}
        P(H,24,-5,25,-13,32,-14,38,-10,42,-8,41,-4,31,-3);B(D,30,-11,3,3);B(T,37,-7,4,1);
      }else{P(D,-9,0,-7,-7,-8,-23,-5,-29,3,-30,7,-27,6,-8,11,0);P(M,-7,0,-5,-12,-6,-25,0,-27,1,-3);O(H,-1,-28,6,3);O(M,-1,-28,4,2);B(A,-2,-29,3,1);L(T,5,-16,8,-20,3);}
    }else if(r===14){
      if(!small){
        const yy=-29;for(let j=0;j<7;j++){let xx=(j-3)*4;for(let k=0;k<4;k++)L(j%3?M:H,xx+sin(j+k)*2,yy+k*6,xx+sin(j+k+1)*2,yy+(k+1)*6,j%3===0?2:1);}
        O(D,0,yy,17,3);P(M,-18,yy,-16,yy-8,-10,yy-13,-4,yy-16,5,yy-16,13,yy-12,18,yy-5,18,yy);O(H,-3,yy-11,8,3);L(A,-16,yy-1,16,yy-1);for(let j=-12;j<15;j+=6)B(A,j,yy+1,3,2);
      }else for(let j=-2;j<=2;j++){let xx=j*4,ht=14+random()*22;for(let k=0;k<4;k++){const yy=-ht*k/4;L(D,xx+sin(k+j)*3,yy,xx+sin(k+j+1)*3,yy-ht/4,2);P(M,xx,yy-3,xx-4+(j%2)*2,yy-8,xx+1,yy-5);}O(H,xx+sin(4+j)*3,-ht,2,2);}
    }else if(r===15){
      if(!small){
        B(D,-29,-2,59,3);for(let i=-2;i<=2;i++){let xx=i*10;B(T,xx-1,-26,3,24);B(H,xx-2,-26,5,2);}
        P(D,-29,-26,-23,-37,-10,-44,0,-47,11,-43,22,-37,29,-26);
        for(let i=0;i<5;i++){let xx=-25+i*10;P(i%2?A:H,xx,-28,xx+5,-35-(2-Math.abs(i-2))*4,xx+9,-28);}
        B(M,-29,-26,59,3);B(F,-1,-50,2,4);for(let i=-2;i<=2;i++)P(H,i*10-3,-7,i*10,-11,i*10+3,-7,i*10,-3);
      }else{B(T,-4,-12,8,13);O(D,0,-16,12,12);O(p.grass,-2,-18,9,8);for(let j=0;j<8;j++){const xx=(random()-.5)*16,yy=-16+(random()-.5)*16;O(M,xx,yy,2,2);B(A,xx-1,yy-1,2,1);}}
    }else if(r===16){
      if(!small){
        P(D,-34,-13,-28,-8,-21,-6,18,-6,29,-11,34,-18,32,-9,24,-2,16,0,-16,0,-27,-4);L(H,-24,-5,23,-5);B(T,0,-46,2,39);L(M,0,-44,-24,-8);L(M,1,-43,22,-8);
        P(H,-14,-41,15,-41,19,-33,15,-18,-11,-18,-8,-31);for(let j=0;j<3;j++)P(M,-12+j*8,-40,-8+j*8,-40,-5+j*8,-31,-9+j*8,-19,-12+j*8,-19,-9+j*8,-31);
        for(let i=-3;i<4;i++)O(i%2?M:A,i*6,-6,2,2);
      }else{P(D,-12,0,-9,-6,-3,-8,3,-18,6,-17,9,-8,13,-3);P(H,-11,-1,-8,-5,-2,-7,3,-16,3,-8,-4,-3);L(A,4,-15,6,-8);}
    }else if(r===17){
      if(!small){
        B(T,-12,-49,25,49);B(M,-10,-47,10,46);P(D,-19,-48,-11,-55,-5,-67,4,-67,13,-54,20,-48);B(H,-18,-49,36,2);B(A,-1,-73,2,7);
        O(D,0,-38,9,9);O(H,0,-38,7,7);L(T,0,-38,-2,-43,2);L(T,0,-38,4,-39);B(D,-5,-24,11,21);L(H,0,-23,3,-10);O(A,3,-9,3,3);for(let i=0;i<3;i++)L(H,-18+i*7,-27,-13+i*7,-27,2);
      }else{B(T,-1,-26,3,27);B(M,-10,-27,22,3);O(D,-1,-26,10,3);for(let i=-3;i<=3;i++)L(H,i*2,-26,i*2+3,-29);gear(0,-12,5);}
    }else if(r===18){
      const stone=(x,y,n)=>{P(D,x-n,y-2,x-n*.72,y-n*.7,x,y-n,x+n*.8,y-n*.6,x+n,y+3,x+n*.25,y+n*.6,x-n*.65,y+n*.35);P(M,x-n*.86,y-2,x-n*.63,y-n*.62,x,y-n*.84,x+n*.64,y-n*.5,x+n*.1,y-1,x-n*.2,y+n*.34);L(A,x-n*.63,y-n*.57,x-n*.2,y-n*.23,2);L(H,x-n*.2,y-n*.23,x+n*.3,y-n*.39);};
      if(!small){
        B(T,-17,-40,4,40);B(T,-4,-40,4,40);for(let j=0;j<3;j++){L(M,-16,-j*12-1,-3,-j*12-11,2);L(M,-4,-j*12-1,-16,-j*12-11);}
        L(D,-23,-41,22,-50,5);L(H,-20,-43,21,-51);L(T,20,-49,20,-37);stone(20,-26,12);
      }else{O(D,0,-1,12,2);stone(0,-8,8);B(A,-1,-15,2,1);}
    }else{
      if(!small){
        for(let j=0;j<3;j++){let w=56-j*12;B(D,-w/2,-j*4-3,w,4);B(H,-w/2,-j*4-3,w,1);}
        P(T,-16,-9,-6,-16,-7,-35,-19,-47,-33,-49,-34,-53,-17,-51,-3,-42,0,-65,5,-69,4,-50,17,-58,29,-61,23,-55,11,-48,5,-37,6,-17,17,-10);
        L(A,-7,-11,1,-22);L(H,1,-22,1,-35,2);
        for(const [xx,yy,ww] of [[-28,-53,17],[-18,-61,18],[0,-68,21],[17,-65,16],[29,-60,14],[4,-76,14]]){O(D,xx,yy+2,ww,5);O(M,xx,yy,ww,6);O(H,xx-2,yy-3,ww*.78,3);B(A,xx-4,yy-5,5,1);}
      }else{B(T,-2,-20,4,21);for(let j=0;j<6;j++){let q=j*Math.PI/3;O(H,cos(q)*5,-22+sin(q)*5,3,3);}O(A,0,-22,3,3);}
    }
    g.restore();
  }
  function outpost(g,x,y,r,p,rnd){
    if(r>=20){frontierMark(g,x,y,.72,r,p,true,Math.round(x*23+y));return;}
    g.save();g.translate(R(x),R(y));
    const D=p.dark,M=p.leaf,H=p.leafTop,T=p.wood,A=p.accent;
    const B=(c,x,y,w,h)=>rect(g,c,x,y,w,h),P=(c,...a)=>poly(g,c,a),O=(c,x,y,w,h)=>oval(g,c,x,y,w,h),L=(c,x,y,xx,yy,s=1)=>line(g,c,x,y,xx,yy,s);
    if(r===8){
      P(T,-23,0,-29,-15,-16,-9,12,-10,27,-16,20,-5,12,0);L(H,-18,-7,18,-8);L(D,-2,-8,9,-42,2);L(T,7,-36,-18,-28,2);
      P(p.grass,-13,-28,6,-34,3,-20,-1,-23,-7,-18,-7,-22);L(D,9,-40,24,-14);
      for(let i=-2;i<3;i++)B(A,8*i,-3,3,2);
    }else if(r===9){
      O(T,-5,-23,14,5);B(T,-19,-23,29,19);O(M,-5,-25,14,5);B(M,-16,-22,5,17);B(H,-19,-14,29,2);
      L(D,7,-7,21,-7,4);L(D,21,-7,21,-30,4);L(H,21,-30,29,-30,4);B(A,26,-33,5,6);B(T,-16,-4,4,5);B(T,5,-4,4,5);
    }else if(r===10){
      for(let j=-2;j<3;j++){const xx=j*7,yy=-9-rnd()*18;L(T,xx,0,xx+3,yy,3);
        for(let i=0;i<3;i++){const h=yy*(.35+i*.27);O(i%2?M:D,xx+(i%2?4:0),h,5,2);B(A,xx+(i%2?2:-4),h-1,5,1);}}
    }else if(r===11){
      O(D,0,-1,28,4);O(p.shade,0,-2,25,3);O(A,-2,-2,19,1);
      for(let i=0;i<4;i++){let xx=-23+i*5,hh=10+i%3*7;P(M,xx-3,-2,xx-3,-hh+3,xx,-hh,xx+3,-hh+4,xx+3,-2);L(H,xx,-hh+2,xx,-3);}
    }else if(r===12){
      for(const dx of [-28,29]){P(D,dx-10,-10,dx+11,-10,dx+8,-3,dx+2,4,dx-2,1,dx-5,3);B(H,dx-9,-12,19,3);B(T,dx,-30,2,18);}
      for(let j=0;j<=12;j++){const xx=-28+j*4.75,rr=j/12,yy=sin(rr*Math.PI)*5;
        B(T,xx,-14+yy,4,3);L(M,xx,-24+yy,xx+4.75,-24+sin((j+1)/12*Math.PI)*5);if(j%2===0)L(D,xx,-23+yy,xx,-14+yy);}
    }else if(r===13){
      P(T,-29,0,-27,-8,19,-23,25,-20,28,-12,-18,1);P(M,-27,-6,19,-21,23,-19,-22,-3);O(D,-23,-3,6,6);O(H,-24,-4,5,4);O(M,-24,-4,3,3);B(A,-25,-5,2,2);
      L(H,-4,-14,-9,-23,3);L(T,-7,-20,-5,-28,2);L(D,11,-19,14,-29,3);
    }else if(r===14){
      for(let j=0;j<12;j++){const xx=(rnd()-.5)*44,yy=-9-rnd()*25;
        L(D,xx,0,xx+3,yy*.55,3);L(M,xx+3,yy*.55,xx,yy,3);O(j%2?H:A,xx,yy,3,2);B(D,xx-1,yy,3,1);}
    }else if(r===15){
      for(const xx of [-20,20]){B(D,xx-3,-29,7,30);B(H,xx-2,-28,2,27);O(M,xx,-32,5,5);B(A,xx-2,-34,3,2);}
      for(let i=-3;i<=3;i++){let xx=i*5,yy=-21-4*Math.abs(i)/3;B(D,xx,yy,2,-yy);P(H,xx-2,yy+1,xx+1,yy-4,xx+3,yy+1);}
      L(M,-17,-15,17,-15,2);L(M,-17,-7,17,-7);
    }else if(r===16){
      for(let j=0;j<5;j++){let xx=-18+j*9,yy=-8-rnd()*22,dx=j%2?8:-4;P(D,xx-9,0,xx+dx-4,yy+3,xx+dx,yy,xx+8,-3);P(H,xx-8,-1,xx+dx-3,yy+4,xx+dx,yy+2,xx+1,-1);}
      L(p.far,-24,0,24,0,2);
    }else if(r===17){
      B(T,-2,-43,5,43);L(M,-15,-4,1,-33,2);B(H,-15,-32,32,2);L(T,-17,-30,2,-17,2);
      for(const xx of [-11,10]){O(D,xx,-33,7,2);P(M,xx-5,-34,xx-2,-38,xx+1,-37,xx+3,-40,xx+5,-38,xx+2,-35);B(A,xx+3,-38,3,1);}
      L(D,0,-45,0,-54);P(H,-10,-49,-4,-53,-3,-50,9,-50,12,-54,12,-45,9,-48,-3,-48,-4,-45);
    }else if(r===18){
      for(let j=0;j<3;j++){const xx=-25+j*17;P(T,xx-3,-11,xx+12,-11,xx+10,-3,xx,-3);P(M,xx-3,-11,xx+1,-16,xx+5,-14,xx+8,-19,xx+13,-11);B(A,xx+6,-15,4,2);O(D,xx+1,-2,2,2);O(D,xx+9,-2,2,2);}B(H,-30,0,70,1);
    }else{
      for(let j=0;j<3;j++){let w=44-j*9;B(D,-w/2,-j*3-2,w,3);B(H,-w/2,-j*3-2,w,1);}
      B(T,-13,-31,4,23);B(T,10,-31,4,23);P(M,-20,-30,-14,-34,-8,-33,0,-38,8,-33,14,-34,20,-30);
      B(A,-17,-31,35,2);for(let i=-1;i<=1;i++)P(i?H:A,i*7-2,-29,i*7+2,-29,i*7+2,-19,i*7,-16,i*7-2,-19);
    }
    g.restore();
  }
  function outerScenery(mi,ne,h,p,region,horizon,ridgeAt,rnd){
    const coast=[8,14,16,20,25,29].includes(region),cloud=region===12||region===33;
    // Shifting landforms at two different scales give each major landmark space to breathe.
    const mist={...p,wood:p.shade,dark:mix(p.mid,p.shade,.63),leaf:mix(p.mid,p.shade,.2),leafTop:mix(p.far,p.mid,.46),light:p.far,accent:mix(p.far,p.mid,.3)};
    for(let j=0;j<9;j++){
      let x=23+j*99+rnd()*19,y=ridgeAt(x)+3;
      waymark(mi,x,y,.42+rnd()*.19,region,mist,j%3===0,531+j*13+region);
    }
    if(coast||cloud){
      rect(ne,cloud?p.haze:mix(p.mid,p.leaf,.46),0,horizon-11,LOOP,16);
      for(let i=0;i<125;i++){let x=rnd()*LOOP,y=horizon-10+rnd()*13;rect(ne,i%4?p.far:p.light,x,y,2+rnd()*10,1);}
    }
    for(let j=0;j<6;j++){
      const x=51+j*142+rnd()*16,base=horizon+4+(j%2)*2;
      if(j%2===0)waymark(ne,x,base,.91+rnd()*.21,region,p,false,731+j*23+region);
      else outpost(ne,x,base,region,p,rnd);
      waymark(ne,x+57,base+2,.65+rnd()*.24,region,p,true,331+j*7);
      if(j%2===0)waymark(ne,x-31,base+3,.5,region,p,true,j*3+109);
    }
  }
  function outerRoad(g,h,p,r,top,bottom,random){
    for(let j=0;j<22;j++){
      const x=j*41+random()*7,y=j%2?top+1:bottom-1,d=mix(p.road,p.earth,.22);
      if(r>=20){
        if([20,25,29].includes(r)){oval(g,p.roadHi,x,y,9,2);oval(g,p.mid,x,y,7,1);rect(g,p.accent,x-3,y,3,1);}
        else if([21,24,27].includes(r)){line(g,p.earth,x-7,y,x,y-3,2);line(g,p.earth,x,y-3,x+7,y+1,2);line(g,p.accent,x-5,y,x,y-2);}
        else if([22,28,33].includes(r)){poly(g,p.roadHi,[x-6,y,x,y-3,x+6,y,x,y+2]);line(g,p.light,x-4,y,x,y-2);}
        else if(r===26){for(let q=0;q<3;q++){const yy=y+q%2;line(g,p.earth,x+q*3,yy-2,x+q*3+3,yy-2);}}
        else if(r===30){line(g,p.wood,x-6,y,x+3,y-4,2);line(g,p.leafTop,x-6,y-1,x+3,y-5);}
        else if(r===32){poly(g,p.leaf,[x-4,y,x,y-3,x+4,y,x,y+2]);rect(g,p.accent,x-1,y-1,2,1);}
        else{rect(g,p.earth,x-3,y-1,7,2);rect(g,p.accent,x,y-1,2,1);}
      }else if(r===8||r===14){oval(g,p.road,x,y,9,2);oval(g,p.mid,x,y,7,1);rect(g,p.light,x-4,y,4,1);}
      else if(r===9||r===17){rect(g,d,x-3,y-1,9,3);rect(g,p.roadHi,x-1,y,1,1);rect(g,p.wood,x+3,y,1,1);}
      else if(r===10||r===19){line(g,d,x-5,y,x,y-3);line(g,d,x,y-3,x+6,y+1);rect(g,p.accent,x-1,y-3,2,1);}
      else if(r===11||r===16){line(g,p.roadHi,x-6,y,x-3,y-3);line(g,d,x-3,y-3,x+1,y-1);line(g,p.roadHi,x+1,y-1,x+4,y-2);}
      else if(r===13){for(let i=0;i<5;i++)rect(g,i%2?p.roadHi:d,x+i*2,y-i%2,2,1);}
      else if(r===18){oval(g,d,x,y,7,2);rect(g,p.accent,x-3,y,3,1);}
      else{poly(g,d,[x-3,y,x,y-2,x+3,y,x,y+2]);rect(g,p.roadHi,x,y-1,1,1);}
    }
  }
  function layers(g,h,p,index){
    const W=g.canvas.width;
    for(let y=0;y<h;y+=3)rect(g,mix(p.sky,p.haze,Math.min(1,y/(h*.71))),0,y,W,3);
    if(index>=8){outerSky(g,h,p,index);return;}
    const sunY=R(h*(index===5||index===7?.21:.295)),sx=R(W*.689),rad=index===5?15:20;
    oval(g,mix(p.light,p.haze,.47),sx,sunY,rad+4,rad+4);
    oval(g,p.light,sx,sunY,rad,rad);
    if(index===5)oval(g,mix(p.sky,p.haze,.19),sx+6,sunY-4,rad-2,rad-2);
    const rnd=rng(1222+index);
    if(index===5||index===7){
      for(let i=0;i<72;i++){let x=rnd()*W,y=rnd()*h*.5;rect(g,p.light,x,y,1,rnd()>.88?3:1);}
      if(index===7){for(const [x,y] of [[66,26],[74,16],[83,22],[93,12]])oval(g,p.light,x,y,1,1);line(g,p.far,67,25,74,17);line(g,p.far,75,17,82,21);line(g,p.far,84,21,92,13);}
    }
    // Narrow, stepped ribbons of cloud.
    for(let i=0;i<16;i++){
      const x=rnd()*W,y=12+rnd()*h*.42,len=12+rnd()*56,c=mix(p.haze,p.light,.2+rnd()*.25);
      rect(g,c,x,y,len,1);rect(g,c,x+len*.20,y-2,len*.61,2);rect(g,c,x+len*.37,y-4,len*.27,2);
    }
  }
  function ridge(g,p,h,rnd,far,type){
    const base=h*(far?.58:.68),amp=h*(far?.19:.21),step=far?11:8,pts=[],heights=[];
    let noise=0,phase=rnd()*3.14;
    for(let x=0;x<=LOOP+step;x+=step){
      let t=Math.min(1,x/LOOP)*Math.PI*2;
      let lift=.66+.33*sin(t*3+phase)+.23*sin(t*5+1)+.11*sin(t*12);
      noise+=((rnd()-.5)*5-noise)*.52;
      let y=R(base-lift*amp+noise);if(type===0||type===4)y=R(y/3)*3;
      heights.push(y);pts.push(x,y);
    }
    heights[heights.length-1]=heights[0];pts[pts.length-1]=pts[1];
    const c=far?p.far:p.mid;
    poly(g,c,[0,h,...pts,LOOP+step,h]);
    // Facets follow local ridgelines and fracture the silhouette into rock spurs.
    const shaded=far?mix(p.far,p.mid,.33):p.shade;
    for(let i=2;i<heights.length-3;i++){
      if(heights[i]<=heights[i-1]&&heights[i]<heights[i+1]){
        let x=i*step,y=heights[i],depth=11+rnd()*30;
        poly(g,shaded,[x,y,x+step,heights[i+1],x+step*2,heights[i+2],x+step+3,y+depth*.64,x-9,y+depth+7,x-2,y+9]);
        if(type===2){poly(g,far?mix(p.far,p.light,.47):p.leafTop,[x,y,x+step,heights[i+1],x+step+5,heights[i+1]+4,x+3,y+3,x-3,y+7,x-2,y+3,x-9,heights[i-1]+3]);}
      }
    }
    return x => heights[Math.min(heights.length-1,Math.max(0,R(x/step)))];
  }
  function monument(g,x,y,s,kind,a,b,hi){
    g.save();g.translate(R(x),R(y));g.scale(s,s);
    const P=(c,pts)=>poly(g,c,pts),B=(c,x,y,w,h)=>rect(g,c,x,y,w,h);
    if(kind===0||kind===5){ // Abandoned stepped shrines.
      for(let i=0;i<4;i++){let w=46-i*9;B(a,-w/2,-i*5-5,w,7);B(hi,-w/2,-i*5-5,w,1);B(b,w/2-7,-i*5-4,7,5);}
      B(a,-7,-30,14,11);B(b,-2,-27,5,7);B(a,-10,-31,20,3);B(hi,-10,-32,20,1);P(a,[-8,-32,0,-38,8,-32]);
    }else if(kind===2||kind===7){ // Crystals.
      [[-13,16,6],[0,34,9],[11,24,7]].forEach(([xx,ht,w])=>{
        P(a,[xx-w,0,xx-w,-ht+6,xx,-ht,xx+w,-ht+7,xx+w,0]);P(hi,[xx-w,-ht+6,xx,-ht,xx-1,-2,xx-w,0]);P(b,[xx,-ht,xx+w,-ht+7,xx+w,0,xx+3,-2]);
      });
    }else if(kind===4){
      P(a,[-28,0,-18,-20,-12,-20,-8,-36,3,-38,10,-21,14,-21,25,0]);P(b,[0,-37,6,-31,10,-21,14,-21,25,0,8,0]);B(hi,-8,-36,11,2);
    }else{ // Pillared ruins and collapsed aqueducts.
      for(let i=0;i<3;i++){const xx=i*12-17;B(a,xx,-22,6,22);B(b,xx+4,-19,2,19);B(hi,xx-1,-22,8,2);}
      B(a,-19,-27,33,5);B(hi,-19,-28,27,1);B(b,6,-27,9,3);P(a,[-20,-28,-16,-31,-6,-31,3,-28]);
    }
    g.restore();
  }
  function boulder(g,x,y,k,p){
    let w=12*k,h=8*k;
    poly(g,p.wood,[x-w,y,x-w+2,y-h*.65,x-w*.38,y-h,x+w*.4,y-h+1,x+w,y-3,x+w,y]);
    poly(g,p.shade,[x-w+2,y-h*.65,x-w*.38,y-h,x+w*.4,y-h+1,x+2,y-h*.52,x-w*.3,y-h*.45,x-w*.7,y-2]);
    rect(g,p.leafTop,x-w*.38,y-h+1,w*.52,1);
  }
  function frond(g,x,y,s,dir,tone,glint){
    const a=Math.abs(s),sign=dir<0?-1:1;
    let prev=[x,y];
    for(let i=1;i<=9;i++){
      let t=i/9,xx=x+sign*a*t,yy=y-a*.31*Math.sin(Math.PI*t)+a*.14*t;
      line(g,tone,...prev,xx,yy,i<5?2:1);prev=[xx,yy];
      if(i>=2&&i<9){
        let l=(1-t*.66)*a*.35;
        poly(g,tone,[xx-sign*2,yy,xx+sign*5,yy-1,xx+sign*(l*.66),yy+l,xx+sign*(l*.27),yy+l*.63]);
        if(i<6)line(g,glint,xx+sign*1,yy,xx+sign*(l*.36),yy+l*.48);
      }
    }
  }
  function palm(g,x,y,size,p,rnd){
    let hh=27*size,w=5*size,bend=(rnd()-.5)*15*size,tx=x+bend,ty=y-hh;
    poly(g,p.wood,[x-w,y,x-w/2+bend*.3,y-hh*.48,tx-2,ty,tx+3,ty,x+w/2+bend*.3,y-hh*.48,x+w,y]);
    for(let i=0;i<4;i++)line(g,p.leaf,x+bend*i/5-1,y-hh*i/5,x+bend*i/5+2,y-hh*i/5-1);
    for(const d of [-1,1]){frond(g,tx,ty,23*size,d,p.dark,p.leaf);frond(g,tx,ty-2,15*size,d,p.leaf,p.leafTop);}
    poly(g,p.leafTop,[tx-1,ty+1,tx-4,ty-9*size,tx,ty-6*size,tx+2,ty,tx+7*size,ty-10*size,tx+5,ty]);
  }
  function pine(g,x,y,k,p){
    rect(g,p.wood,x-2*k,y-25*k,4*k,25*k);
    for(let i=0;i<3;i++){
      let w=(13-i*3)*k,base=y-(4+i*7)*k,top=base-(15-i*2)*k;
      poly(g,p.dark,[x-w,base,x-2,top,x+1,top-2,x+w,base-1,x+4,base-2,x+2,base,x-5,base-1]);
      poly(g,p.leaf,[x-w,base,x-2,top,x+1,top-2,x+2,top+3,x-1,top+4,x-3,top+7,x-4,top+7,x-7,base-3]);
      poly(g,p.leafTop,[x-6*k,top+7*k,x+1,top-2,x+6*k,top+7*k,x+2,top+4,x,top+6,x-2,top+5]);
    }
  }
  function crown(g,x,y,k,p,rnd,willow){
    const hi=p.leafTop,mid=p.leaf,sh=p.dark;
    poly(g,p.wood,[x-5*k,y,x-3*k,y-19*k,x-13*k,y-29*k,x-10*k,y-30*k,x-1*k,y-23*k,x+2*k,y-35*k,x+5*k,y-34*k,x+4*k,y-24*k,x+13*k,y-31*k,x+15*k,y-30*k,x+4*k,y-17*k,x+5*k,y]);
    [[-12,-28,11,6],[13,-31,12,6],[-2,-37,14,8],[-14,-34,8,5],[6,-37,10,7]].forEach(([a,b,w,h])=>{
      let xx=x+a*k,yy=y+b*k;oval(g,sh,xx,yy+2*k,w*k,h*k);oval(g,mid,xx,yy,w*k,h*k);
      oval(g,hi,xx-3*k,yy-3*k,w*k*.64,h*k*.47);
      for(let i=0;i<7;i++)rect(g,rnd()<.65?mid:hi,xx+(rnd()-.5)*w*k*1.4,yy+(rnd()-.5)*h*k*1.3,1+rnd()*3*k,k);
      if(willow)for(let i=0;i<7;i++){let dx=(rnd()-.5)*w*k*1.6;rect(g,rnd()>.55?mid:sh,xx+dx,yy+2*k,1+rnd()*2*k,5+rnd()*13*k);}
    });
  }
  function grass(g,x,y,s,a,b){
    poly(g,a,[x-8*s,y,x-12*s,y-9*s,x-5*s,y-5*s,x-6*s,y-12*s,x-1*s,y-5*s,x+2*s,y-15*s,x+3*s,y-5*s,x+9*s,y-11*s,x+6*s,y-2*s,x+13*s,y-5*s,x+10*s,y]);
    line(g,b,x-2*s,y-1,x-5*s,y-8*s);line(g,b,x+3*s,y-2*s,x+7*s,y-8*s);
  }
  function ancientTree(g,x,base,p,willow,rnd){
    // A forked trunk, broken bark, and deep leaf layers frame the near forest.
    const lean=x%2===0?1:-1, dark=p.wood, back=mix(p.dark,p.wood,.25), bark=mix(p.wood,p.leafTop,.21);
    const P=(c,pts)=>poly(g,c,pts.flatMap(([xx,yy])=>[x+xx*lean,base+yy]));
    P(dark,[[-13,0],[-6,-4],[-4,-22],[-6,-39],[-6,-60],[-2,-79],[-10,-91],[-19,-102],[-27,-105],[-30,-110],[-18,-107],[-6,-98],[0,-91],[4,-97],[2,-111],[4,-125],[10,-139],[6,-115],[10,-97],[18,-109],[28,-113],[35,-127],[34,-115],[29,-107],[19,-101],[10,-88],[6,-72],[4,-52],[6,-28],[9,-10],[17,-1],[10,-2],[5,-4],[3,-1]]);
    P(bark,[[-9,-1],[-5,-8],[-2,-24],[-4,-49],[-3,-63],[0,-76],[1,-73],[-1,-56],[0,-34],[2,-20],[0,-9]]);
    for(let j=0;j<6;j++){let yy=base-11-j*8;line(g,p.dark,x-3*lean,yy,x+2*lean,yy-3,1);}
    for(let i=0;i<40;i++){
      let off=(rnd()-.5)*102, yy=-108-(1-Math.abs(off)/60)*20-rnd()*13,w=7+rnd()*14,h=3+rnd()*7;
      let xx=x+off*lean,cy=base+yy;
      oval(g,back,xx,cy+3,w,h);oval(g,p.dark,xx,cy,w,h);
      if(rnd()>.22)oval(g,p.leaf,xx-2,cy-2,w*.69,h*.5);
      if(rnd()>.50){rect(g,p.leafTop,xx-3,cy-h*.64,3+rnd()*4,1);rect(g,p.leafTop,xx+2,cy-h*.53,2,1);}
      if((i%6===0||willow)&&rnd()>.34){
        const len=5+rnd()*(willow?33:17);
        line(g,p.dark,xx,cy+2,xx-2,cy+len,2);rect(g,p.leaf,xx-3,cy+len*.71,3,2);
      }
    }
    if(!willow){frond(g,x,base-5,19,-lean,p.dark,p.leaf);frond(g,x+4,base-3,15,lean,p.leaf,p.leafTop);}
  }
  function groundPlants(g,x,y,s,p,region,rnd){
    if(region>=20){if(rnd()>.6)frontierMark(g,x,y,s*.44,region,p,true,Math.round(x*17+y));else grass(g,x,y,s,p.leaf,p.leafTop);return;}
    if(region===2||region===7){monument(g,x,y,s*.5,2,p.leaf,p.dark,p.leafTop);return;}
    if(region===4){rect(g,p.dark,x-s*2,y-s*16,4*s,16*s);rect(g,p.leaf,x-2*s,y-17*s,2*s,15*s);line(g,p.dark,x-2*s,y-8*s,x-7*s,y-10*s,2);rect(g,p.dark,x-8*s,y-13*s,2*s,4*s);return;}
    grass(g,x,y,s,p.dark,p.leaf);if(rnd()>.57){for(let i=0;i<3;i++){let xx=x+(rnd()-.5)*13*s,yy=y-(3+rnd()*7)*s;rect(g,p.accent,xx,yy,2*s,s);}}
  }
  let cache=null,previousScene=null;
  // A distant silhouette anchored to each vista. Paint once, in scene coordinates,
  // so the horizon reads through gaps in the faster scrolling tree line.
  const landmarks=[
    'falls','orchard','spire','needles','bridge','willow','stacks','astrolabe',
    'reef','wheel','caps','pyramid','temple','ribs','jellies','rose','sail',
    'clock','meteor','tree','canal','volcano','lanterns','totem','skull',
    'portal','hive','gantry','dome','conductor','roots','moth','bloom','isles','orrery'
  ];
  function vista(g,w,h,p,index){
    const name=landmarks[index],random=rng(1007+index),light=p.light;
    const ink=mix(p.shade,p.mid,.36),stone=mix(p.mid,p.far,.33),rim=mix(p.light,p.far,.56);
    const glow=mix(p.light,p.accent,.5),leaf=mix(p.leafTop,p.far,.26);
    const box=(c,x,y,a,b)=>rect(g,c,x,y,a,b),path=(c,...pts)=>poly(g,c,pts);
    const ray=(c,x,y,xx,yy,n)=>line(g,c,x,y,xx,yy,n),disc=(c,x,y,rx,ry=rx)=>oval(g,c,x,y,rx,ry);
    const gem=(c,x,y,r)=>path(c,x-r,y,x,y-r*1.65,x+r,y,x,y+r*1.65);
    const circle=(x,y,r,c=ink)=>orbit(g,c,x,y,r,1,0,2);
    function cloud(x,y,breadth,tone){
      for(let j=0;j<18;j++){
        const a=x+(random()-.5)*breadth,b=y+random()*7,r=3+random()*6;
        disc(tone,a,b,r,r*.68);disc(leaf,a+1,b-3,r*.8,r*.38);
        box(rim,a+1,b-5,r*.45,1);
        if(j%3===0)ray(tone,a,b,a,b+7+random()*10);
      }
    }
    function tower(x,y,width){
      box(ink,x-width,y,width*2,92-y);box(stone,x,y,width,92-y);
      box(rim,x+width-1,y,1,92-y);box(ink,x-width-2,y,width*2+4,3);
      box(rim,x-width-1,y,width*2+2,1);
      for(let k=y+6;k<84;k+=8)box(glow,x-2,k,2,4);
    }
    g.save();g.translate(R(w*.31),R(h*.215));
    const scale=h/216;g.scale(scale,scale);
    switch(name){
      case 'falls':case 'orchard':case 'willow':case 'tree':case 'lanterns':case 'roots':{
        const water=name==='falls',night=name==='willow',gold=name==='tree';
        path(ink,-53,92,-45,69,-23,64,-12,53,-17,31,-38,18,-13,23,-3,37,8,16,40,8,13,28,7,43,13,60,41,70,51,94);
        path(stone,-19,68,-6,50,-7,34,0,44,11,26,3,54,16,64);
        for(const side of [-1,1]){
          ray(ink,side*6,47,side*40,31,5);ray(ink,side*40,31,side*46,16,3);
          ray(rim,side*11,42,side*38,30);
          cloud(side*42,16,37,stone);cloud(side*25,5,38,ink);
          if(name==='roots')for(let j=0;j<4;j++)ray(ink,side*5,42+j*6,side*87,67-j*10,4);
          if(night||name==='orchard'||name==='lanterns')for(let j=0;j<9;j++){
            const x=side*(14+j*4),y=24+random()*30;
            ray(ink,x,17,x,y);disc(ink,x,y,3,4);disc(night?'#8ffff0':'#ff9d54',x,y,2,3);box(light,x,y-1,1,2);
          }
        }
        cloud(0,-2,45,gold?glow:ink);
        if(water){
          for(const side of [-1,1]){
            tower(23*side,47,5);path(ink,side*23-6,47,side*23,36,side*23+6,47);
            for(let j=0;j<3;j++){
              const x=side*(7+j*9),y=61+j*5;
              box('#90d9cb',x,y,6,95-y);box('#ddfff0',x+1,y,2,93-y);disc(rim,x+2,y,5,1);
            }
          }
          box(ink,-19,54,38,4);box(rim,-19,54,38,1);
        }
        circle(0,43,7,glow);gem(light,0,43,3);
        break;
      }
      case 'spire':case 'needles':case 'pyramid':case 'volcano':case 'isles':{
        for(let j=-2;j<=2;j++){
          const x=j*24,y=14+Math.abs(j)*21;
          if(name==='isles'){path(ink,x-15,y,x+15,y,x+3,y+24);disc(light,x,y,16,3);gem(glow,x,y-10,4);continue;}
          const a=name==='pyramid'?53:name==='volcano'?43:16;
          path(ink,x-a,94,x,y,x+a,94);path(stone,x,y,x+a,94,x-5,94);
          path(rim,x-a*.32,y+(94-y)*.32,x,y,x+a*.37,y+(94-y)*.37,x+3,y+13,x,y+22);
          if(name==='needles')ray(glow,x,y,x+20,y+(j<0?-16:19),2);
        }
        if(name==='volcano'){disc('#ff7741',0,23,10,4);for(const s of [-1,1]){ray('#ff9842',0,24,17*s,61,4);ray(glow,17*s,61,12*s,77,2);}}
        break;
      }
      case 'temple':case 'stacks':case 'canal':case 'bridge':case 'gantry':case 'totem':case 'conductor':{
        for(let j=-2;j<=2;j++){
          const y=14+Math.abs(j)*15,x=j*24;tower(x,y,name==='gantry'?2:6);
          if(name==='temple'||name==='totem')for(let k=0;k<3;k++){
            const b=y+14*k;
            path(ink,x-15,b,x-6,b-4,x,b-12,x+6,b-4,x+15,b,x+11,b+3,x-11,b+3);
            box(glow,x-11,b+2,22,1);
          }
          if(name==='conductor'){gem(glow,x,y-6,5);ray(light,x,y-9,x+24,y+(j<0?-20:8),2);}
          if(name==='stacks')for(let k=0;k<4;k++)box(ink,x-12,y+12*k,24,3);
          if(name==='gantry')ray(ink,x-25,35,x,70,2);
          if(name==='canal'||name==='bridge')for(const s of [-1,1])ray(ink,x,76,x+s*11,51,6);
        }
        box(ink,-71,48,142,6);box(name==='canal'?'#91faeb':rim,-71,47,142,2);
        if(name==='gantry'){box(ink,-62,33,120,3);for(let j=0;j<6;j++)disc('#ff9667',j*20-48,40,2);}
        break;
      }
      case 'reef':case 'caps':case 'jellies':case 'bloom':case 'rose':{
        for(let i=-2;i<=2;i++){
          const x=i*23,y=16+Math.abs(i)*17;
          ray(ink,x,y,x*.7,95,5);ray(stone,x+2,y,x*.7+2,95,2);
          for(let j=0;j<7;j++){
            const a=j*.898;
            if(name==='reef'){ray(ink,x,y+35,x+sin(a)*17,y+15*cos(a),4);disc(glow,x+sin(a)*17,y+15*cos(a),3);}
            else if(name==='jellies')ray(rim,x+j*4-12,y,x+j*4-9,y+20+random()*32);
            else if(name!=='caps')disc(j%2?p.accent:ink,x+sin(a)*12,y+cos(a)*12,9);
          }
          if(name==='caps'||name==='jellies'){disc(stone,x,y,21,13);disc(ink,x,y+6,22,6);disc(glow,x,y+7,18,3);disc(rim,x+5,y-8,6,2);}
          else disc(light,x,y,5);
        }break;
      }
      case 'sail':case 'ribs':case 'skull':{
        for(const s of [-1,1])for(let j=0;j<4;j++){
          const x=s*(15+j*10);ray(ink,x,89,x+s*6,52,5);ray(ink,x+s*6,52,x-s*6,25+j*7,4);
        }
        if(name==='sail'){ray(ink,0,3,0,86,4);path(rim,-28,12,26,12,15,55,-35,55);gem(ink,-5,33,9);path(ink,-55,59,55,59,30,83,-30,83);}
        if(name==='skull'){disc(stone,0,44,27,31);for(const s of [-1,1]){disc(ink,12*s,43,8,11);gem(glow,11*s,44,3);}gem(ink,0,59,4);}
        break;
      }
      default:{
        tower(0,61,13);circle(0,36,31);circle(0,36,28,glow);
        const n=name==='clock'?12:name==='hive'?6:8;
        for(let j=0;j<n;j++){
          const a=j*Math.PI*2/n,x=sin(a),y=cos(a);
          if(name==='hive'){disc(ink,x*18,36+y*18,10);disc(glow,x*18,36+y*18,7);}
          if(name==='meteor')ray(rim,x*30,36+y*30,x*30+31,36+y*30-46,2);
          if(name==='dome'||name==='wheel')ray(ink,0,36,x*30,36+y*30,2);
          if(name==='wheel')box(ink,x*34-4,32+y*34,9,9);
          if(name==='orrery'||name==='astrolabe')disc(j%2?ink:light,x*39,36+y*39,j%3+2);
          gem(glow,x*26,36+y*26,2);
        }
        if(name==='clock'){ray(ink,0,36,0,15,3);ray(ink,0,36,13,42,3);gem(light,0,79,6);}
        if(name==='portal'){disc(ink,0,36,22);circle(0,36,17,rim);}
        if(name==='astrolabe'||name==='orrery')orbit(g,ink,0,36,46,.29,name==='orrery'?.6:-.55,2);
        if(name==='moth')for(const s of [-1,1]){path(ink,0,37,s*32,10,s*27,44,s*12,61);gem(p.accent,s*18,33,7);}
        gem(light,0,36,name==='meteor'?12:4);
      }
    }
    g.restore();
  }
  // Cache corner foliage, scattered sunlight and road shadows together.
  function canopy(w,h,p,index){
    const c=surface(w,h),g=c.getContext('2d'),random=rng(index*731+9);
    const forest=[0,1,5,8,10,14,15,19,22,25,30,32].includes(index);
    const shade=mix(p.dark,'#091c28',.54),edge=mix(p.leaf,p.dark,.48);
    const sun=w*.69;
    for(let j=0;j<8;j++){
      const x=sun+(random()-.5)*w*.58,dx=(x-w*.95)*.7;
      g.globalAlpha=j%2?.044:.085;
      poly(g,p.light,[x,0,x+random()*11+2,0,x+dx+22,h*.88,x+dx,h*.88]);
    }
    for(const s of [-1,1]){
      g.save();g.translate(s<0?w:0,0);g.scale(s,1);
      for(let j=0;j<12;j++){
        g.globalAlpha=.034;
        rect(g,'#09182d',0,0,w*(.005+j*.013),h);
      }
      for(let j=0;j<23;j++){
        g.globalAlpha=.14;
        oval(g,shade,random()*w*.2,h*(.72+random()*.21),random()*w*.095+2,1+random()*3);
      }
      g.globalAlpha=1;
      if(forest){
        const reach=Math.min(w*.42,136)*(s<0?.7:1);
        for(let j=0;j<32;j++){
          const x=random()*reach,y=(1-x/reach)*h*.16*random(),r=random()*12+3;
          oval(g,edge,x,y,r,r*.64);oval(g,shade,x-3,y-3,r,r*.7);
          if(j%4===0){
            const b=y+7+random()*h*.16;
            line(g,shade,x,y,x,b);
            for(let q=y+4;q<b;q+=5)poly(g,edge,[x,q,x+4,q-2,x+3,q+2,x,q+4]);
            if([1,22,32].includes(index)){oval(g,shade,x,b,4,5);oval(g,index===32?'#ff5389':'#ff8642',x,b,3,4);rect(g,lightGold,x-1,b-2,2,2);}
          }
        }
        for(let j=0;j<6;j++)frond(g,j*7,13-j,23,1,shade,edge);
      }
      for(let i=0;i<32;i++){
        const x=random()*w*.48,y=h-1-random()*3,r=(1-x/(w*.5))*16+3;
        poly(g,shade,[x-8,h,x-4,y-4,x-6,y-r,x+1,y-r*.5,x+4,y-r*.87,x+8,h]);
        line(g,edge,x,y,x-4,y-r*.7);
        if(i%6===0){rect(g,p.accent,x+4,y-r*.78,3,2);rect(g,p.light,x+4,y-r*.78,1,1);}
      }
      g.restore();
    }
    return c;
  }
  const lightGold='#fff2ab';
  function ambience(g,scene,t,d,reduced){
    const {w,h,region:i}=scene,p=palettes[i],clock=reduced?0:t;
    // A moving reflection follows the fen moon. Keep highlights behind actors.
    if(i===5||i===25)for(let j=0;j<7;j++){
      const x=w*.69+sin(clock*1.7+j*3)*14;
      rect(g,p.light,x-8,h*.615+j*1.6,10+sin(j+clock)*6,1);
    }
    if(reduced)return;
    const rising=[1,5,6,8,9,10,14,18,21,24,26,27,34].includes(i);
    for(let j=0;j<12;j++){
      const u=(j*.357+clock*(.054+j*.003))%1;
      const x=((j*151+clock*6+sin(j+clock*1.3)*10-d*.28)%(w+16)+w+16)%(w+16)-8;
      const y=(rising?1-u:u)*h*.68;
      if(rising){
        rect(g,p.accent,x,y,2,2);
        if(sin(j*12+t*2)>.6){rect(g,p.light,x-1,y,4,1);rect(g,p.light,x,y-1,1,4);}
      }else if(i===0||i===15||i===19||i===32){
        const dx=cos(j+clock*3)*3;
        line(g,j%3?p.leafTop:p.accent,x,y,x+dx,y+2,2);
        rect(g,p.light,x+dx,y+1,1,1);
      }else if(i===3||i===23||i===29)line(g,p.light,x,y,x-3,y+6);
      else rect(g,p.light,x,y,2,1);
    }
  }
  function buildScene(W,h,region){
    const p=palettes[region], horizon=R(h*.657),roadY=R(h*.704),bottom=R(h*.926);
    const make=width=>{let c=surface(width,h);return [c,c.getContext('2d')];};
    const [sky,sk]=make(W),[rays,ra]=make(W),[far,fa]=make(LOOP),[mid,mi]=make(LOOP),[near,ne]=make(LOOP),[road,ro]=make(LOOP),[front,fr]=make(LOOP);
    layers(sk,h,p,region);ridge(fa,p,h,rng(453+region),true,region);const ridgeAt=ridge(mi,p,h,rng(231+region),false,region);
    const [vistaLayer,vg]=make(W),art=surface(R(W*216/h),216);
    vista(art.getContext('2d'),art.width,216,p,region);
    vg.imageSmoothingEnabled=false;vg.drawImage(art,0,0,W,h);
    // Use concentric bands so the light retains stepped pixel edges.
    sk.save();
    for(let i=10;i>0;i--){
      sk.globalAlpha=.042;
      oval(sk,p.light,W*.69,h*([5,7].includes(region)?.21:.295),21+i*5,21+i*5);
    }
    sk.restore();
    let rnd=rng(region+170);
    if(region>=8)outerScenery(mi,ne,h,p,region,horizon,ridgeAt,rnd);
    else{
    for(let j=0;j<13;j++){
      const x=j*69+17+rnd()*20,y=ridgeAt(x)+2,s=.45+rnd()*.43;
      if(j%3===1 || region===6 || region===4)monument(mi,x,y,s,region,p.shade,mix(p.shade,p.mid,.3),mix(p.haze,p.mid,.78));
      else if(region===2)pine(mi,x,y,s,{...p,leafTop:p.far,leaf:p.mid,dark:p.shade,wood:p.shade});
      else if(region===0||region===5||region===1){
        let muted={...p,leafTop:mix(p.mid,p.haze,.15),leaf:p.mid,dark:p.shade,wood:p.shade};
        if(region===0)palm(mi,x,y,s*.8,muted,rnd); else crown(mi,x,y,s*.7,muted,rnd,region===5);
      }
    }
    // Descending water from the far escarpment, then horizontal bands of reflected light.
    if([0,2,5,6].includes(region)){
      for(let x of [98,314,602,768]){
        let y=ridgeAt(x)+9,hh=Math.max(2,horizon-y),ww=region===5?3:5;
        rect(mi,mix(p.haze,p.mid,.53),x,y,ww,hh);
        rect(mi,mix(p.light,p.mid,.48),x+1,y+2,1,hh*.7);
        rect(mi,mix(p.light,p.mid,.48),x-2,y+hh-2,ww+5,2);
      }
      rect(ne,mix(p.mid,p.haze,.47),0,horizon-8,LOOP,11);
      for(let i=0;i<160;i++)rect(ne,rnd()>.4?p.mid:mix(p.light,p.haze,.6),rnd()*LOOP,horizon-7+rnd()*10,2+rnd()*12,1);
    }
    // Individual tree groups leave open views to the distant ruins.
    for(let j=0;j<16;j++){
      let x=j*55+3+rnd()*15, y=horizon+3+rnd()*6;
      let size=j%5===0?1.44:j%5===1?.86:.36+rnd()*.47;
      if(region===0){palm(ne,x,y,size*1.18,p,rnd);if(j%5===0)palm(ne,x+16,y+2,size*.83,p,rnd);}
      else if(region===3){pine(ne,x,y,size*.92,p);if(j%4===1){line(ne,p.wood,x+10,y,x+10,y-19,2);poly(ne,p.accent,[x+10,y-19,x+21,y-17,x+15,y-14,x+10,y-14]);}}
      else if(region===2)pine(ne,x,y,size*1.18,p);
      else if(region===1||region===5)crown(ne,x,y,size,p,rnd,region===5);
      else if(region===6){if(j%3===0)monument(ne,x,y,size,6,p.leaf,p.dark,p.leafTop);else crown(ne,x,y,size*.8,p,rnd,true);}
      else if(region===7){monument(ne,x,y,size,7,p.leaf,p.dark,p.leafTop);}
      else {if(j%5===0)monument(ne,x,y,size,4,p.leaf,p.dark,p.grass);else boulder(ne,x,y,size,p);}

    }
    if(region===0||region===5){
      for(const x of [8,503,820])ancientTree(ne,x,horizon+4,p,region===5,rnd);
    }
    }
    // Repeating ground sentinels on the horizon.
    for(let x=0;x<LOOP;x+=3+rnd()*5){
      let y=horizon+rnd()*4;
      oval(ne,rnd()<.5?p.leaf:p.dark,x,y,4+rnd()*7,2+rnd()*5);
    }
    rect(ro,p.earth,0,roadY-5,LOOP,h-roadY+5);
    rect(ro,p.grass,0,roadY-6,LOOP,5);rect(ro,p.roadHi,0,roadY-1,LOOP,bottom-roadY+1);
    rect(ro,mix(p.road,p.roadHi,.38),0,roadY+2,LOOP,bottom-roadY-3);
    rect(ro,p.road,0,bottom-3,LOOP,6);rect(ro,p.wood,0,bottom+3,LOOP,2);
    rect(ro,mix(p.earth,p.leaf,.22),0,bottom+6,LOOP,h-bottom);
    for(let x=0;x<LOOP;x+=2+rnd()*9){
      rect(ro,p.leafTop,x,roadY-6-rnd()*2,3+rnd()*7,2);
      if(rnd()>.45)grass(ro,x,roadY-4,.22+rnd()*.19,p.leaf,p.leafTop);
      rect(ro,mix(p.earth,p.grass,.75),x,bottom+1,2+rnd()*5,2);
    }
    for(let i=0;i<180;i++){
      let x=rnd()*LOOP,y=roadY+2+rnd()*(bottom-roadY-5),w=2+rnd()*9;
      rect(ro,rnd()>.48?p.roadHi:p.road,x,y,w,1);
      if(rnd()>.70){rect(ro,p.road,x+2,y+1,w*.65,1);}
    }
    // Inlaid courses of broken flagstones define a continuous horizontal road.
    for(let row=0;row<3;row++){
      let y=roadY+row*(bottom-roadY)/3+1;
      for(let x=-40+row*24;x<LOOP;x+=23+floor(rnd()*27)){
        let w=12+floor(rnd()*20);
        if(rnd()>.33){rect(ro,mix(p.road,p.earth,.17),x,y,w,1);rect(ro,p.roadHi,x+2,y+1,w*.76,1);if(rnd()>.74)line(ro,p.road,x+w,y,x+w+3,y-4);}
      }
    }
    if(region>=8)outerRoad(ro,h,p,region,roadY,bottom,rnd);
    for(let j=0;j<65;j++){
      let x=rnd()*LOOP, y=bottom+7+rnd()*Math.max(3,h-bottom-8);
      if(region>=8&&j%5===0)waymark(fr,x,y,.22+rnd()*.18,region,p,true,j*31);
      else if(j%7===0)boulder(fr,x,y,.4+rnd()*.55,p);
      else groundPlants(fr,x,y,.33+rnd()*.72,p,region,rnd);
    }
    if(region===0||region===5){
      for(let j=0;j<20;j++){
        let x=j*45+rnd()*16,y=h+2+rnd()*5,size=.6+rnd()*.65;
        // Close broad-leaved understory along the path.
        for(let i=0;i<5;i++){
          let dx=(i-2)*(4+rnd()*2)*size,dy=(7+rnd()*10)*size,xx=x+dx,yy=y-dy;
          poly(fr,i%2===0?p.dark:p.leaf,[x,y,xx-4,yy+3,xx,yy,xx+3,yy+3,xx+4,yy+8]);
          line(fr,i%2===0?p.leaf:p.leafTop,x,y-1,xx,yy+3);
        }
        if(j%4===1){for(let i=0;i<3;i++){oval(fr,p.accent,x+i*3,y-4-i%2*3,2,2);rect(fr,p.light,x+i*3-1,y-5-i%2*3,1,1);}}
      }
      // Ferns creeping into the top edge frame the sky.
      [[4,2],[31,-3],[487,-4],[782,1]].forEach(([x,y])=>{
        line(fr,p.dark,x-8,y-3,x+12,y+2,3);
        frond(fr,x,y+2,24,1,p.dark,p.leaf);frond(fr,x+9,y+1,18,-1,p.dark,p.leaf);
        let xx=x+4;for(let i=0;i<14;i++){line(fr,p.dark,xx,y+i,xx+(i%5===0?1:0),y+i+1);if(i%5===0)rect(fr,p.leaf,xx+1,y+i,2,2);}
      });
    }
    if([0,1,6].includes(region)){
      ra.globalAlpha=.065;
      for(let j=0;j<3;j++){let xx=R(W*.56)+j*30;poly(ra,p.light,[xx,1,xx+11+j,1,xx-48+j,roadY+4,xx-64+j,roadY+4]);}
    }
    return {w:W,h,region,sky,vistaLayer,canopy:canopy(W,h,p,region),far,mid,near,road,front,rays,roadY,bottom,backdrop:surface(W,h)};
  }
  function scroll(g,layer,d){
    const x=((floor(d)%LOOP)+LOOP)%LOOP;
    g.drawImage(layer,-x,0);if(x+g.canvas.width>LOOP)g.drawImage(layer,LOOP-x,0);
  }
  function landscape(g,scene,d,time=0,reduced=true){
    // Repaint only on whole-pixel advances, keeping motes on their own clock.
    d=floor(d);
    if(scene.distance!==d){
      const b=scene.backdrop.getContext('2d');
      b.drawImage(scene.sky,0,0);scroll(b,scene.far,d*.09);b.drawImage(scene.vistaLayer,0,0);scroll(b,scene.mid,d*.22);
      if(scene.region===0||scene.region===1||scene.region===6)b.drawImage(scene.rays,0,0);
      scroll(b,scene.near,d*.58);scroll(b,scene.road,d);
      b.drawImage(scene.canopy,0,0);
      scene.distance=d;
    }
    g.drawImage(scene.backdrop,0,0);
    ambience(g,scene,time,d,reduced);
  }
  const actorCache=new Map();
  function monkey(g,t,stance){
    const dark='#312e33',shadow='#533b36',fur='#a25d37',light='#cf8650',face='#f4ba7b',cream='#ffe0a4',teal='#287a77',mint='#73d3af';
    const P=(c,...a)=>poly(g,c,a), O=(c,x,y,a,b)=>oval(g,c,x,y,a,b),B=(c,x,y,w,h)=>rect(g,c,x,y,w,h);
    const attack=stance==='cast',walk=stance==='walk'||attack,stride=walk?R(sin(t)*4):2,bob=walk?Math.abs(R(sin(t)*1.65)):0;
    // Curl is drawn behind the pack and remains visible while running.
    const sway=R(sin(t)*(walk?2:1));
    let tail=[[-6,-11],[-12,-9],[-16,-9],[-20,-12],[-22,-16+sway],[-22,-20+sway],[-19,-23+sway],[-16,-23+sway],[-14,-21+sway],[-14,-18+sway],[-16,-17+sway]];
    for(let pass=0;pass<2;pass++)for(let i=1;i<tail.length;i++)line(g,pass?light:dark,...tail[i-1],...tail[i],pass?2:4);
    // Rear foot, forward foot, boots.
    P(dark,-3,-14,4,-11,2+stride,-6,5+stride,-3,5+stride,-1,-2+stride,-1,-5,-6);
    B(shadow,-1+stride,-5,4,3);
    P(dark,-5,-12,1,-10,1-stride,-6,-2-stride,-4,2-stride,-3,3-stride,-1,1-stride,0,-7-stride,0,-7-stride,-3,-5,-7);
    B(fur,-6-stride,-4,4,3);B(face,-4-stride,-2,5,1);
    g.save();g.translate(0,-bob);
    // Torso, canvas satchel, bronze buckle, and scarf tails.
    O(dark,-1,-15,7,9);O(fur,0,-15,5,7);O(light,2,-17,3,5);
    P(dark,-6,-24,-10,-23,-12,-17,-12,-12,-8,-9,-4,-10,-3,-21);
    P('#a76e37',-8,-22,-10,-18,-10,-13,-7,-11,-4,-12,-5,-21);
    B('#ffce76',-10,-17,5,2);B(shadow,-8,-16,2,4);B(cream,-8,-16,2,2);
    let swing=attack?4:walk?stride:0;
    line(g,dark,3,-20,7+swing,-15,5);line(g,fur,3,-20,7+swing,-15,3);
    O(dark,8+swing,-15,3,3);O(face,8+swing,-15,2,2);
    P(teal,-4,-23,-9,-21,-16,-21+sway,-13,-24+sway,-17,-25+sway,-10,-25,-5,-26);
    B(mint,-14,-24+sway,5,1);
    // Large warm ears, cream mask and expressive eye.
    O(dark,1,-30,10,9);O(fur,1,-30,9,8);
    P(dark,-6,-35,-4,-39,-1,-38,2,-41,5,-37,8,-37,9,-33);
    P(light,-5,-35,-3,-38,0,-37,2,-39,5,-35,8,-34);
    O(dark,-7,-29,5,5);O(light,-7,-29,4,4);O('#b4684f',-7,-29,2,2);B(face,-9,-32,3,1);
    O(light,3,-30,7,7);O(face,5,-30,6,6);O(cream,6,-32,4,3);
    O(dark,9,-27,5,4);O(face,9,-27,4,3);B(cream,7,-29,5,1);
    B(cream,4,-34,5,4);B(dark,5,-34,3,4);B('#fff8d6',6,-34,2,1);B(light,4,-35,4,1);B(dark,11,-29,2,1);B(shadow,8,-25,3,1);
    // Headband and scarf separate silhouette from jungle greens.
    P(teal,-8,-35,-4,-37,4,-37,8,-36,9,-34,3,-35,-4,-35,-7,-33);
    B(mint,-5,-36,9,1);B('#fff8d6',6,-33,1,1);
    P(dark,-5,-24,0,-23,6,-24,5,-20,2,-17,-1,-20,-6,-21);
    P(teal,-5,-24,0,-23,6,-24,4,-21,2,-18,-1,-21,-5,-22);
    B(mint,-4,-23,6,1);g.restore();
  }
  function enemySprite(g,kind,base,frame,boss){
    const d='#322f3b',sh=mix(base,'#29353e',.57),mid=mix(base,'#46384a',.25),hi=mix(base,'#fff0bc',.46),pale='#ffdf9f',eye='#fff6c6';
    const P=(c,...a)=>poly(g,c,a),O=(c,x,y,a,b)=>oval(g,c,x,y,a,b),B=(c,x,y,w,h)=>rect(g,c,x,y,w,h);
    const L=(c,x,y,xx,yy,w=1)=>line(g,c,x,y,xx,yy,w);
    let n=R(sin(frame)*1.6), f=R(cos(frame)*2);
    const joint=(a,b,c,w,color=mid)=>{L(d,...a,...b,w+2);L(d,...b,...c,w+2);L(color,...a,...b,w);L(color,...b,...c,w);};
    const glint=(x,y)=>{B(d,x-1,y-1,4,4);B(pale,x,y,2,2);B(eye,x,y,1,1);};
    if(kind==='beetle'){
      for(let i=0;i<3;i++)joint([-5+i*8,-11],[-8+i*8+f,-5],[-10+i*8+f,-1],2,sh);
      O(d,3,-15,14,11);O(mid,3,-16,13,9);
      P(base,-9,-19,-4,-25,3,-27,12,-24,16,-19,14,-14,4,-12,-6,-14);
      P(hi,-7,-20,-2,-24,4,-25,8,-24,2,-22,0,-19);
      L(sh,-2,-21,9,-14);L(mid,-1,-23,11,-17);L(hi,-1,-24,10,-19);
      L(mid,3,-23,7,-24);L(sh,4,-19,3,-16);B(hi,9,-22,2,1);P(d,-18,-12,-24,-17,-25,-21,-21,-18,-16,-18);
      O(d,-11,-11,8,6);O(sh,-12,-12,6,4);
      P(base,-15,-15,-17,-22,-14,-26,-12,-24,-13,-20,-9,-17);glint(-16,-13);
      [[3,-25],[5,-21],[13,-18]].forEach(([x,y])=>B(hi,x,y,2,1));
    }else if(kind==='boar'||kind==='wolf'){
      const wolf=kind==='wolf';
      joint([8,-14],[12,-8],[11+f,-2],3,sh);joint([-8,-14],[-6,-7],[-7-f,-2],3,sh);
      if(wolf)P(d,10,-20,16,-19,23,-26,23,-21,18,-14,12,-13);
      else {L(d,12,-19,17,-22);L(d,17,-22,17,-25);B(hi,16,-25,3,1);}
      O(d,1,-17,wolf?14:16,wolf?8:11);O(mid,2,-17,wolf?12:14,wolf?7:9);
      P(base,-13,-20,-11,-25,-7,-24,-5,-29,-1,-26,3,-29,6,-25,11,-23,14,-18,6,-18,2,-16,-3,-18,-8,-16);
      P(d,-10,-24,-12,-31,-16,-29,-17,-24,-22,-20,-24,-13,-20,-10,-13,-10,-8,-15);
      P(base,-12,-23,-13,-28,-15,-26,-15,-23,-19,-20,-22,-16,-19,-13,-13,-13,-9,-18);
      P(hi,-17,-19,-22,-15,-20,-12,-14,-12,-12,-15);B(d,-22,-15,3,2);glint(-18,-21);
      if(!wolf)P(pale,-19,-12,-23,-12,-24,-18,-21,-16);
      else P(pale,-19,-12,-17,-12,-18,-9);
      for(let i=0;i<3;i++)L(hi,-6+i*5,-23,-3+i*5,-21);
      joint([6,-12],[5,-7],[6-f,-2],3,base);joint([-6,-14],[-10,-8],[-10+f,-2],3,base);
      B(d,4-f,-2,5,2);B(d,-12+f,-2,5,2);
    }else if(kind==='frog'){
      O(d,3,-9,13,8);O(base,3,-10,11,7);O(sh,7,-6,8,5);
      O(d,-7,-14,11,7);O(base,-7,-15,10,5);O(d,-11,-19,5,5);O(hi,-11,-19,4,4);
      glint(-13,-21);P(hi,-18,-15,-11,-14,-5,-14,-3,-12,-8,-11,-16,-12);
      L(d,-17,-13,-7,-12);B(mid,1,-14,2,2);B(hi,4,-11,3,2);B(hi,8,-10,2,1);
      joint([-6,-10],[-9,-4],[-14,-2+n],2,base);joint([11,-7],[13,-4],[7,-2],2,base);
      B(hi,-15,-2+n,5,1);B(hi,5,-2,4,1);
    }else if(kind==='moth'||kind==='bat'||kind==='bird'){
      const y=-21+n*2, flap=R(cos(frame)*6);
      g.save();g.translate(0,y);
      if(kind==='moth'){
        P(d,0,0,-9,-18-flap,-20,-22-flap,-22,-17-flap,-19,-7,-10,1,-18,3,-17,9,-12,12,-6,9,0,4);
        P(base,-2,-2,-10,-16-flap,-19,-19-flap,-19,-14-flap,-17,-7,-9,-1);
        P(mid,-2,2,-15,3,-15,8,-11,10,-5,7);
        P(d,1,1,5,-17-flap,16,-24-flap,20,-24-flap,21,-16-flap,17,-6,10,0,15,0,18,4,13,10,8,11,2,6);
        P(base,2,-1,7,-16-flap,17,-22-flap,19,-21-flap,18,-14-flap,14,-6,8,-1);
        P(hi,4,2,13,1,16,4,12,8,8,9);
        O(sh,-14,-10-flap*.6,3,4);O(hi,-14,-10-flap*.6,1,2);O(sh,13,-12-flap*.6,3,4);O(hi,13,-12-flap*.6,1,2);
        O(d,0,1,3,8);O(mid,0,2,2,6);O(d,-1,-6,4,4);glint(-3,-7);
        L(d,-3,-8,-6,-13);L(d,0,-8,2,-14);
      }else if(kind==='bat'){
        P(d,-1,-3,-9,-13-flap,-20,-18-flap,-26,-10,-22,-12,-18,-6,-16,-7,-10,-2,-7,3,0,5);
        P(base,-3,-3,-11,-11-flap,-20,-15-flap,-24,-11,-20,-11,-16,-7,-13,-6,-9,-3);
        P(d,2,-3,9,-13-flap,20,-18-flap,26,-10,22,-12,18,-6,16,-7,10,-2,7,3,0,5);
        P(mid,4,-3,11,-11-flap,20,-15-flap,24,-11,20,-11,16,-7,13,-6,9,-3);
        L(hi,-8,-6,-19,-14-flap);L(hi,8,-6,19,-14-flap);
        O(d,0,2,6,6);O(base,0,2,4,5);P(d,-5,0,-7,-11,-2,-7,2,-7,6,-11,5,1);
        O(base,-1,-3,5,4);B(pale,-5,-4,2,1);B(pale,-1,-4,2,1);B(d,-4,-1,3,1);B(eye,-4,0,1,2);
      }else{
        P(d,2,1,13,-3,22,-7,17,0,21,0,11,5,6,7,-1,7);
        P(mid,1,3,15,-1,11,3,6,5);
        O(d,-3,0,11,7);O(base,-3,-1,9,5);
        P(d,-4,-2,0,-10,7,-19-flap,17,-24-flap,15,-18-flap,19,-20-flap,14,-12,6,-5,2,1);
        P(base,-2,-2,3,-11,9,-18-flap,15,-21-flap,12,-15,7,-9);
        L(hi,4,-8,12,-16-flap);L(sh,2,-5,9,-12-flap);
        O(d,-10,-4,6,6);O(hi,-11,-5,4,4);P(pale,-15,-5,-21,-4,-17,-1,-14,-2);glint(-13,-6);
        L(sh,-5,5,-6,8);L(pale,-6,8,-9,8);
      }g.restore();
    }else if(kind==='serpent'){
      O(d,4,-5,14,5);O(base,3,-6,12,3);L(hi,0,-7,8,-7);
      let body=[[13,-5],[18,-7],[19,-11],[17,-13]];
      for(let i=1;i<body.length;i++)L(d,...body[i-1],...body[i],3);
      body=[[5,-5],[1,-9],[2,-13+n],[-1,-18+n],[-7,-20+n]];
      for(let k=0;k<2;k++)for(let i=1;i<body.length;i++)L(k?base:d,...body[i-1],...body[i],k?6:8);
      O(d,-8,-21+n,7,4);O(base,-9,-21+n,5,3);glint(-12,-23+n);
      B(hi,-10,-19+n,5,1);L('#dd8b72',-14,-20+n,-19-f,-20+n);B('#dd8b72',-20-f,-21+n,2,1);
      [[0,-16],[-1,-18],[1,-10]].forEach(([x,y])=>L(hi,x,y+n,x+3,y+n+1));
    }else if(kind==='golem'){
      P(d,-12,-16,-4,-16,-3,-2,-5,0,-14,0,-13,-6);P(sh,-10,-14,-5,-14,-5,-3,-11,-2);
      P(d,2,-15,10,-15,13,-4,12,0,2,0,1,-2);P(base,3,-12,9,-13,10,-3,3,-2);
      P(d,-13,-27,-8,-32,6,-31,13,-27,12,-17,6,-12,-6,-12,-13,-18);
      P(base,-11,-26,-7,-30,4,-29,11,-26,9,-19,4,-16,-6,-16,-11,-20);
      P(hi,-10,-26,-5,-29,3,-28,-1,-25,-7,-24);P(sh,5,-27,10,-26,9,-20,4,-17,1,-19);
      P(pale,-5,-23,-2,-25,0,-22,-3,-19);
      P(d,-10,-33,-8,-38,1,-39,6,-36,5,-30,-5,-29);P(mid,-8,-34,-7,-36,1,-37,4,-35,3,-32,-5,-31);B(pale,-8,-34,6,1);
      for(const [x,dy] of [[-15,n],[12,-n]]){
        P(d,x-4,-27+dy,x+1,-29+dy,x+6,-25+dy,x+4,-17+dy,x+5,-11+dy,x-1,-8+dy,x-6,-11+dy,x-6,-18+dy);
        P(base,x-4,-25+dy,x,-27+dy,x+3,-24+dy,x+2,-18+dy,x-4,-17+dy);
        B(mid,x-4,-16+dy,7,5);B(hi,x-4,-25+dy,3,2);
      }
    }else if(kind==='wisp'){
      const y=-16+n*2;
      g.save();g.translate(0,y);
      P(sh,-10,-1,-12,-9,-7,-14,-4,-24,-1,-19,0,-14,5,-18,5,-13,11,-9,13,-4,9,3,5,6,1,11,-1,6,-7,4);
      P(base,-9,-3,-8,-9,-3,-13,-2,-19,1,-12,5,-15,5,-10,10,-7,9,0,5,4,1,7,-1,4,-7,3);
      P(hi,-6,-3,-5,-7,-1,-10,1,-7,4,-9,6,-5,5,0,1,4,-4,1);
      B(d,-6,-5,2,3);B(d,0,-5,2,3);
      [[-11,-17],[12,-15],[7,7]].forEach(([x,yy])=>B(hi,x+f,yy-n,2,2));g.restore();
    }else if(kind==='crab'){
      for(let i=0;i<3;i++){joint([i*4,-10],[6+i*4,-8],[8+i*4+f,-2],2,sh);joint([-i*3,-10],[-5-i*4,-7],[-7-i*4-f,-2],2,mid);}
      O(d,1,-12,12,8);O(base,1,-13,10,6);P(hi,-8,-14,-5,-18,2,-19,6,-17,0,-17,-2,-15);
      for(let x of [-7,-2]){L(d,x,-17,x-1,-22,2);glint(x-2,-24);}
      for(let [x,y,dir] of [[-13,-14-n,-1],[13,-12+n,1]]){
        joint([x*.6,-12],[x,-8],[x+dir*2,y],2,mid);
        P(d,x,y,x+dir*4,y-5,x+dir*10,y-8,x+dir*8,y-2,x+dir*12,y-3,x+dir*8,y+3,x+dir*4,y+4);
        P(base,x+dir,y,x+dir*5,y-4,x+dir*8,y-6,x+dir*6,y-1,x+dir*10,y-2,x+dir*7,y+2,x+dir*4,y+2);
      }
    }else if(kind==='mantis'){
      // Slender runner with folded scythes and translucent, veined wing covers.
      joint([5,-15],[16,-17],[23+f,-2],1,sh);joint([2,-16],[11,-18],[13-f,-2],1,mid);
      joint([1,-13],[5,-16],[4+f,-2],2,base);joint([-3,-14],[-5,-11],[-7-f,-2],1,hi);
      P(d,-7,-18,-8,-27,-5,-31,-1,-27,-1,-21,6,-18,23,-22,20,-17,8,-12,0,-12);
      P(base,-6,-21,-6,-27,-3,-29,-2,-26,-3,-21,5,-16,0,-15);
      P(mid,0,-18,9,-19,23,-23,18,-17,5,-14);L(hi,4,-17,18,-21);
      P(d,-13,-30,-9,-34,-3,-34,1,-31,-5,-25,-9,-26);P(hi,-11,-30,-8,-32,-2,-32,-5,-28,-8,-27);
      glint(-11,-31);L(d,-9,-33,-15,-39+n);L(mid,-4,-33,-4,-40+n);
      joint([-6,-22],[-13,-15+n],[-17,-22+n],2,sh);
      joint([-5,-21],[-11,-12-n],[-19,-18-n],2,base);
      P(hi,-20,-17-n,-20,-26-n,-15,-32-n,-17,-25-n,-16,-21-n);
    }else if(kind==='turtle'){
      joint([-6,-10],[-8,-6],[-10-f,-2],4,sh);joint([8,-10],[11,-6],[11+f,-2],4,sh);
      P(d,12,-11,22,-11,26,-14,24,-8,16,-6);
      O(d,-13,-11,9,6);O(base,-15,-12,7,4);glint(-19,-14);L(sh,-21,-10,-18,-9);
      O(d,3,-14,15,12);O(mid,3,-15,13,10);P(base,-9,-15,-7,-20,-2,-24,7,-24,13,-20,16,-14,12,-11,-7,-11);
      for(const [xx,yy] of [[0,-19],[8,-18],[4,-12],[-6,-14]]){
        P(sh,xx-4,yy,xx-2,yy-3,xx+2,yy-3,xx+4,yy,xx+2,yy+3,xx-2,yy+3);
        P(base,xx-3,yy,xx-1,yy-2,xx+2,yy-2,xx+3,yy,xx+1,yy+2,xx-1,yy+2);B(hi,xx-1,yy-2,2,1);
      }
      L(d,-11,-9,16,-9,3);L(hi,-10,-10,13,-10);
      joint([-5,-8],[-6,-5],[-7+f,-2],3,base);joint([11,-8],[13,-6],[11-f,-2],3,base);
    }else if(kind==='scorpion'){
      for(let i=0;i<4;i++)joint([i*3-5,-9],[i*4-6,-6],[i*4-9+(i%2?f:-f),-2],1,mid);
      const tail=[[8,-11],[17,-13],[21,-20],[20,-26+n],[15,-30+n],[9,-28+n]];
      for(let j=0;j<tail.length;j++){const [x,y]=tail[j];O(d,x,y,j===0?5:4,4);O(mid,x,y-1,3,2);B(hi,x-1,y-2,2,1);}
      P(d,10,-29+n,5,-28+n,2,-23+n,3,-19+n,6,-24+n,11,-25+n);P(pale,9,-27+n,5,-26+n,3,-22+n,6,-24+n);
      O(d,0,-11,10,6);O(base,0,-12,8,4);L(sh,0,-15,2,-10);L(sh,4,-14,6,-11);
      O(d,-9,-11,5,4);O(mid,-10,-12,4,3);glint(-12,-13);
      for(let j=0;j<2;j++){let x=-14-j*5,y=-8-j*4+(j?f:-f);joint([-5,-11],[x+1,y+3],[x-3,y],2,mid);P(d,x-1,y+2,x-7,y+2,x-13,y-2,x-13,y-6,x-7,y-3,x-10,y-8,x-6,y-7,x-2,y-4);P(base,x-3,y,x-7,y,x-11,y-3,x-7,y-2,x-8,y-5,x-5,y-4);}
    }else if(kind==='stag'){
      for(let j=0;j<4;j++){let x=[-6,8,-4,11][j],u=(j===1||j===2?f:-f)*2;joint([x,-17],[x+u,-10],[x+u*1.5,-2],j<2?1:2,j<2?sh:mid);B(d,x+u*1.5-2,-2,3,2);}
      O(d,2,-21,13,7);O(base,2,-22,12,5);P(hi,10,-24,18,-29,16,-21,12,-19);
      P(d,-7,-17,-11,-21,-13,-30,-21,-32,-22,-36,-18,-38,-12,-36,-7,-36,-5,-28,-1,-24);
      P(base,-9,-21,-12,-31,-18,-33,-20,-35,-17,-36,-11,-34,-8,-34,-7,-27,-3,-23);
      P(hi,-11,-35,-10,-41,-4,-42,-7,-37);glint(-17,-35);B(sh,-22,-35,3,2);
      for(const [x,y] of [[-13,-36],[-10,-36]]){L(d,x,y,x-3,y-8,2);L(mid,x-3,y-8,x-8,y-12+n,2);L(hi,x-7,y-11+n,x-5,y-16+n);L(hi,x-4,y-8+n,x-1,y-15+n);}
      for(let j=0;j<5;j++)B(hi,j*3-4,-25+j%2*2,2,1);
    }else if(kind==='snail'){
      O(d,1,-5,18,5);O(mid,0,-5,17,3);P(d,-17,-4,-23,-8,-23,-15,-20,-18,-16,-17,-13,-12,-11,-10,-7,-6);
      P(base,-16,-5,-21,-9,-21,-15,-19,-16,-17,-15,-15,-11,-11,-8);
      for(const [x,y] of [[-21,-16],[-17,-15]]){L(sh,x,y,x-2-f,y-6,2);O(d,x-2-f,y-7,2,2);B(pale,x-3-f,y-8,2,1);}
      O(d,4,-18,13,13);O(base,4,-19,11,11);O(mid,4,-18,9,9);
      const coil=[[-4,-12],[-6,-19],[-2,-26],[5,-28],[11,-25],[14,-19],[11,-13],[4,-11],[-1,-14],[-2,-20],[2,-23],[7,-22],[9,-18],[7,-16],[4,-16],[3,-18]];
      for(let i=1;i<coil.length;i++)L(i%3?sh:hi,...coil[i-1],...coil[i],2);B(hi,0,-27,4,2);
      for(let i=0;i<6;i++)B(hi,-13+i*5+f,-4,2,1);
    }else if(kind==='fox'){
      P(d,5,-14,9,-21,15,-19,20,-21,24,-29,27,-31,28,-22,24,-13,17,-8,10,-8);
      P(base,8,-14,11,-19,16,-17,22,-21,25,-28,26,-22,22,-15,16,-11);P(hi,20,-18,24,-26,26,-29,26,-22,23,-17);
      for(let j=0;j<4;j++){let x=[-6,6,-4,9][j],u=(j===1||j===2?f:-f)*2;joint([x,-13],[x+u,-7],[x+u*1.5,-2],2,j<2?sh:base);B(d,x+u*1.5-2,-2,4,2);}
      O(d,1,-16,12,6);O(base,1,-17,11,4);
      P(d,-9,-13,-13,-15,-22,-16,-25,-19,-18,-21,-17,-31,-13,-28,-11,-24,-6,-29,-4,-28,-5,-19);
      P(base,-9,-16,-14,-17,-22,-18,-17,-21,-16,-28,-12,-23,-7,-26,-7,-20);P(hi,-23,-19,-16,-18,-13,-20,-10,-20,-12,-16,-18,-16);glint(-16,-22);B(d,-24,-20,3,2);
    }else if(kind==='spider'){
      for(let i=0;i<8;i++){const x=(i%4)*3-5,dir=i<4?-1:1,k=(i%2?f:-f);joint([x,-12],[x+dir*(9+i%4*2),-16-i%4],[x+dir*(14+i%4*2)+k,-2],2,i<4?sh:mid);}
      O(d,1,-19,11,10);O(mid,2,-20,9,8);O(base,2,-22,7,5);P(hi,-2,-22,2,-26,7,-22,4,-23,2,-20);
      O(d,-8,-12,8,6);O(base,-9,-13,6,4);glint(-13,-14);glint(-8,-14);B(hi,-12,-16,1,1);B(hi,-9,-16,1,1);
      P(pale,-14,-9,-11,-9,-12,-5);P(pale,-7,-9,-5,-9,-6,-5);
    }else if(kind==='axolotl'){
      // Gills fan out like branching coral; a translucent dorsal fin spans the tail.
      P(d,5,-11,10,-17,14,-13,21,-17,27,-23+n,27,-18+n,23,-10,14,-7,5,-7);
      P(hi,7,-11,11,-15,14,-12,22,-15,25,-20+n,24,-14+n,20,-11,13,-9);
      O(d,0,-11,12,6);O(base,0,-12,10,4);
      for(let j=0;j<4;j++){let x=[-4,6,-7,9][j],u=(j%2?f:-f);joint([x,-10],[x+u,-5],[x+u-3,-3],2,j<2?sh:mid);}
      const pink=mix(base,'#ff8f99',.57);
      for(const [xx,yy] of [[-6,-27],[-1,-24],[1,-19]]){L(d,-10,-14,xx+f,yy,3);L(pink,-10,-14,xx+f,yy,2);L(pink,xx+f-1,yy+4,xx+f+3,yy+1);L(hi,xx+f,yy+2,xx+f-2,yy-1);}
      O(d,-13,-13,9,6);O(base,-14,-14,7,4);glint(-19,-15);glint(-12,-16);L(sh,-18,-11,-14,-10);B(hi,-18,-12,2,1);
    }else if(kind==='octopus'){
      for(let j=0;j<8;j++){
        const dx=(j-3.5)*4,off=R(sin(frame+j)*2);
        const curve=[[dx*.42,-14],[dx*.67,-9],[dx,-4+off],[dx+(j<4?-3:3),-3+off],[dx+(j<4?-5:5),-6+off]];
        for(let i=1;i<curve.length;i++)L(d,...curve[i-1],...curve[i],i<3?5:3);
        for(let i=1;i<curve.length;i++)L(j%2?base:mid,...curve[i-1],...curve[i],i<3?3:1);
        B(hi,dx-1,-5+off,2,1);
      }
      O(d,0,-22+n,12,14);O(mid,0,-23+n,10,12);O(base,-2,-26+n,8,8);O(hi,-4,-29+n,3,2);
      O(d,-9,-18+n,4,4);O(hi,-10,-19+n,3,2);B(d,-12,-20+n,2,3);glint(-2,-19+n);
      for(const [xx,yy] of [[4,-29],[6,-23],[3,-14]])orbit(g,hi,xx,yy+n,2,.8,0);
    }else if(kind==='ray'){
      const flap=R(sin(frame)*4), yy=-19+n;
      const tail=[[3,yy],[14,yy-2],[22,yy+3],[28,yy+1+f],[31,yy-3+f]];
      for(let i=1;i<tail.length;i++)L(i<3?d:mid,...tail[i-1],...tail[i],i<3?3:1);
      P(d,-22,yy,-12,yy-6,-2,yy-11,10,yy-19-flap,10,yy-10,5,yy-2,12,yy+7,9,yy+17+flap,-1,yy+11,-14,yy+5);
      P(base,-20,yy,-10,yy-5,0,yy-10,8,yy-16-flap,7,yy-9,2,yy-2,9,yy+7,8,yy+13+flap,-2,yy+7,-11,yy+3);
      P(hi,-15,yy,-4,yy-3,0,yy-2,-2,yy+1,-11,yy+2);glint(-12,yy-4);
      L(sh,-3,yy-4,6,yy-12-flap);L(sh,-3,yy+3,6,yy+9+flap);B(hi,1,yy-8,2,1);
    }else if(kind==='ram'){
      for(let j=0;j<4;j++){const xx=[-7,8,-5,11][j],step=j%2?f:-f;joint([xx,-15],[xx+step,-8],[xx+step*1.3,-2],3,j<2?sh:mid);B(d,xx+step-2,-2,4,2);}
      O(d,2,-18,14,9);for(let i=0;i<5;i++)O(i%2?mid:base,-7+i*4,-20-(i%2),5,6);
      P(hi,10,-22,18,-26,17,-22,13,-18);O(d,-11,-22,9,8);P(mid,-15,-27,-9,-27,-7,-22,-12,-16,-18,-15,-23,-18,-23,-21);
      O(d,-10,-26,8,8);O(hi,-10,-26,7,7);O(mid,-10,-25,5,5);
      const horn=[[-14,-21],[-17,-25],[-15,-30],[-11,-32],[-6,-29],[-6,-25],[-9,-23],[-12,-25],[-11,-27]];
      for(let i=1;i<horn.length;i++)L(pale,...horn[i-1],...horn[i],2);
      glint(-18,-23);B(d,-22,-19,3,2);
    }else if(kind==='owl'){
      const flap=R(sin(frame)*3);
      P(d,3,-12,13,-15,20,-19,17,-11,18,-11,13,-6,5,-5);
      O(d,0,-17,12,13);O(mid,-1,-17,10,11);O(hi,-5,-15,6,8);
      P(d,0,-20,4,-29-flap,16,-38-flap,22,-41-flap,20,-34-flap,24,-36-flap,20,-28,12,-21,5,-16);
      P(base,2,-20,6,-28-flap,17,-36-flap,20,-38-flap,16,-31,10,-25);L(hi,5,-23,16,-33-flap);
      P(d,-16,-24,-17,-37,-11,-33,-5,-35,1,-34,6,-37,4,-24,-4,-19);
      O(base,-6,-28,10,7);O(hi,-11,-28,5,4);O(hi,-3,-28,5,4);glint(-13,-29);glint(-5,-29);P(pale,-10,-25,-7,-26,-8,-21);
      for(let i=0;i<4;i++)B(mid,-9+i*3,-18+i%2*3,2,2);
      L(pale,-5,-6,-6,-2);L(pale,1,-6,0,-2);
    }else if(kind==='pangolin'){
      joint([2,-12],[6,-6],[4+f,-2],2,sh);joint([-8,-12],[-11,-7],[-12-f,-2],2,sh);
      P(d,-13,-9,-19,-8,-25,-10,-23,-14,-15,-20,-12,-24,-4,-28,8,-26,15,-19,18,-14,28,-9,31,-6,24,-6,12,-8,4,-6,-5,-7);
      P(mid,-22,-11,-21,-14,-14,-19,-9,-24,0,-26,8,-24,14,-18,18,-12,26,-8,16,-9,7,-11,-1,-9,-11,-11);
      for(const [xx,yy,w] of [[-11,-21,6],[-6,-24,7],[0,-24,7],[6,-21,7],[-9,-17,6],[-3,-19,7],[3,-18,7],[9,-16,7],[14,-13,6],[19,-10,5]]){
        P(sh,xx-3,yy,xx,yy-3,xx+w,yy,xx+w-1,yy+5,xx+1,yy+3);P(base,xx-2,yy,xx,yy-2,xx+w-1,yy,xx+w-2,yy+3,xx+1,yy+2);B(hi,xx,yy-2,3,1);
      }glint(-18,-16);B(d,-24,-12,2,2);joint([-5,-11],[-7,-7],[-9+f,-2],2,base);joint([8,-11],[10,-6],[9-f,-2],2,mid);B(pale,-12+f,-2,4,1);
    }else if(kind==='hare'){
      const hop=Math.max(0,n);g.save();g.translate(0,-hop);
      O(d,12,-13,4,4);O(hi,12,-14,3,3);O(d,2,-12,12,10);O(base,2,-13,10,8);O(mid,5,-9,6,6);
      P(d,-14,-21,-18,-39-f,-17,-43-f,-13,-42-f,-9,-24,-5,-24,-5,-42+f,-2,-47+f,0,-45+f,-1,-25,-4,-19);
      P(hi,-14,-23,-16,-40-f,-14,-39-f,-10,-24);P(base,-4,-24,-4,-40+f,-2,-44+f,-2,-28);
      O(d,-10,-19,8,7);O(base,-10,-20,7,5);O(hi,-15,-17,4,3);glint(-15,-22);B(sh,-19,-18,2,1);
      L(d,-5,-10,-9-f,-3,3);B(hi,-12-f,-3,4,2);L(d,7,-5,2+f,-2,4);B(hi,-3+f,-3,6,2);g.restore();
    }else if(kind==='jellyfish'){
      const y=-26+n;
      for(let j=-3;j<=3;j++){let xx=j*3;for(let k=0;k<4;k++){const a=sin(frame+j+k)*2,b=sin(frame+j+k+1)*2;L(j%2?mid:hi,xx+a,y+k*5,xx+b,y+(k+1)*5,j%2?1:2);}}
      O(d,0,y,14,4);P(d,-15,y,-14,y-6,-9,y-13,-4,y-16,4,y-16,10,y-12,14,y-7,15,y);
      P(base,-13,y,-12,y-6,-8,y-11,-3,y-14,4,y-14,9,y-10,12,y-6,13,y);O(hi,-3,y-10,5,2);
      L(pale,-12,y+1,12,y+1);glint(-8,y-3);glint(-2,y-3);for(let i=0;i<3;i++)B(hi,4+i*3,y-4-i%2*2,1,2);
    }else if(kind==='dragonfly'){
      const y=-18+n,flap=R(cos(frame)*6);
      for(const [dx,dy] of [[-12,-17-flap],[11,-22-flap],[-7,11+flap],[14,10+flap]]){
        const px=dx*.6,py=y+dy*.6;P(d,-4,y,px-3,py-2,dx,y+dy,dx+4,y+dy+1,px+4,py,0,y+2);
        P(hi,-2,y,px-1,py-1,dx+1,y+dy+1,dx+3,y+dy+2,px+2,py);L(mid,-2,y,dx+2,y+dy+1);
      }
      for(let j=0;j<7;j++){const xx=2+j*3,yy=y+sin(frame*.7+j*.3)*2;O(d,xx,yy,j<4?3:2,2);B(base,xx-1,yy-1,3,2);}
      O(d,-4,y,6,4);O(base,-5,y-1,4,3);O(d,-11,y-2,5,5);O(hi,-12,y-3,4,3);B(sh,-14,y-4,2,2);
      L(d,-14,y-6,-17,y-10);L(mid,-9,y+2,-13,y+6);
    }else if(kind==='elk'){
      for(let i=0;i<4;i++){let x=[-8,8,-5,11][i],stride=(i%2?f:-f);joint([x,-16],[x+stride,-9],[x+stride*2,-2],2,i<2?sh:mid);B(d,x+stride*2-2,-2,4,2);}
      O(d,2,-21,15,9);O(base,3,-22,13,7);O(mid,-8,-24,8,10);P(hi,10,-23,18,-27,17,-22,13,-20);
      P(d,-8,-18,-15,-22,-15,-31,-23,-32,-26,-36,-23,-38,-16,-37,-13,-39,-6,-34,-5,-25);
      P(base,-10,-22,-13,-26,-13,-32,-20,-34,-22,-36,-16,-35,-13,-37,-8,-33,-7,-27);glint(-20,-36);B(sh,-25,-36,3,2);
      for(const [x,y,dir] of [[-14,-37,-1],[-10,-36,1]]){
        L(d,x,y,x+dir*5,y-9,3);P(hi,x+dir*2,y-5,x+dir*7,y-5,x+dir*12,y-12,x+dir*11,y-15,x+dir*7,y-10,x+dir*7,y-17,x+dir*5,y-15,x+dir*4,y-10,x+dir,y-13,x+dir,y-8);
      }for(let i=0;i<3;i++)L(hi,-3+i*4,-25,1+i*4,-24);
    }else if(kind==='griffin'){
      joint([9,-14],[13,-8],[11+f,-2],3,sh);joint([-6,-14],[-6,-7],[-9-f,-2],2,sh);
      L(d,9,-16,20,-15,3);L(d,20,-15,24,-22+f,2);O(hi,24,-23+f,2,3);
      O(d,1,-17,13,8);O(base,2,-17,11,6);
      P(d,-2,-18,2,-28,13,-42-n,20,-46-n,18,-39,24,-42,18,-31,21,-32,14,-23,5,-17);
      P(base,0,-20,5,-29,15,-40-n,18,-42-n,14,-34,18,-36,12,-28,15,-29,9,-22);L(hi,3,-23,14,-38-n);L(mid,5,-21,15,-31);
      P(d,-12,-16,-17,-22,-17,-31,-11,-35,-5,-35,-3,-37,-3,-32,-1,-32,-3,-27,-3,-19);
      P(hi,-12,-18,-15,-24,-15,-29,-10,-33,-5,-33,-4,-29,-6,-26,-3,-25,-6,-23,-6,-20);glint(-15,-29);
      P(pale,-17,-28,-22,-27,-24,-23,-21,-24,-20,-21,-19,-25,-15,-25);
      joint([5,-12],[6,-7],[6-f,-2],3,mid);joint([-9,-13],[-10,-8],[-13+f,-2],2,hi);B(pale,-15+f,-2,4,1);
    }else if(kind==='mole'){
      O(d,2,-13,13,10);O(mid,3,-14,11,8);O(base,-2,-17,8,5);O(d,-12,-13,8,6);
      P(base,-19,-13,-17,-17,-10,-18,-6,-15,-9,-12,-17,-11);P(hi,-19,-14,-23,-12,-21,-10,-17,-11);B('#f1ad9c',-23,-13,3,2);B(d,-16,-16,2,2);
      for(const [x,y] of [[-9,-7+n],[5,-6-n]]){O(d,x,y,6,4);O(hi,x,y-1,4,3);for(let j=0;j<3;j++)P(pale,x-4+j*3,y,x-3+j*3,y+4,x-1+j*3,y);}
      L(hi,-18,-12,-24,-14);L(mid,-18,-10,-24,-9);B(hi,1,-21,4,1);
    }else if(kind==='dragon'){
      joint([10,-15],[14,-8],[12+f,-2],3,sh);joint([-6,-15],[-7,-8],[-8-f,-2],3,sh);
      P(d,5,-17,16,-18,23,-23,27,-31+n,29,-32+n,28,-22,24,-15,17,-11,9,-10);
      P(base,9,-15,17,-17,24,-22,27,-28+n,26,-22,22,-17,15,-13);O(d,1,-18,14,8);O(base,1,-18,12,6);
      P(d,-4,-19,1,-32,13,-47-n,19,-49-n,17,-43-n,23,-41,26,-31,20,-34,16,-27,11,-29,4,-21);
      P(mid,-2,-20,3,-32,14,-45-n,16,-46-n,14,-40-n,21,-39,23,-34,18,-36,15,-30,10,-31);L(hi,0,-22,13,-43-n);L(base,13,-43-n,15,-31);
      P(d,-9,-16,-14,-21,-14,-29,-20,-28,-25,-29,-26,-33,-22,-35,-18,-36,-16,-40,-10,-37,-7,-40,-7,-34,-4,-30,-3,-23);
      P(base,-10,-19,-12,-24,-12,-31,-18,-31,-23,-30,-24,-32,-19,-34,-16,-34,-15,-37,-12,-35,-9,-36,-10,-31,-6,-30,-6,-24);glint(-17,-35);B(hi,-24,-33,3,1);P(pale,-21,-30,-18,-30,-20,-27);
      L(hi,-10,-37,-7,-43,2);B(hi,-1,-23,3,2);joint([5,-12],[5,-6],[3-f,-2],3,base);joint([-7,-14],[-9,-7],[-12+f,-2],2,base);
    }else{
      // Lantern mushroom.
      B(d,-7,-8,6,8);B(sh,-6,-8,4,6);B(d,2,-8,6,8);B(mid,3,-8,4,6);
      O(d,0,-13,8,9);O(hi,0,-13,6,7);glint(-5,-15);glint(1,-15);
      P(d,-16,-19,-13,-25,-7,-30+n,-1,-32+n,5,-30+n,12,-25,16,-20,16,-17,9,-16,-10,-16,-16,-17);
      P(base,-14,-20,-11,-24,-6,-29+n,0,-30+n,6,-28+n,11,-24,14,-20,9,-19,-11,-18);
      O(hi,-6,-25+n,3,2);O(hi,5,-24+n,2,2);B(hi,0,-28+n,2,1);L(sh,-13,-18,10,-17);
    }
    if(boss){
      // The hovering three-point crown is a readable boss marker even on pale backgrounds.
      const yy=-Math.min(55,Math.max(43,(stature[kind]||34)+3))+n;
      P('#5d4555',-7,yy-3,-3,yy,0,yy-6,3,yy,7,yy-3,5,yy+3,-5,yy+3);
      P(pale,-6,yy-2,-3,yy+1,0,yy-4,3,yy+1,6,yy-2,4,yy+2,-4,yy+2);
      B('#fff4c9',-1,yy,2,2);
    }
  }
  function actor(kind,base,t,stance,boss=false){
    const frame=((floor(t*(stance==='walk'||stance==='cast'?9:6))%8)+8)%8,key=[kind,base,frame,stance,boss].join('/');
    if(actorCache.has(key))return actorCache.get(key);
    const c=surface(72,68),g=c.getContext('2d');g.translate(35,61);
    if(kind==='monkey')monkey(g,frame*Math.PI/4,stance);
    else enemySprite(g,kind,base||'#a2bc75',frame*Math.PI/4,boss);
    if(actorCache.size>=210)actorCache.delete(actorCache.keys().next().value);
    actorCache.set(key,c);return c;
  }
  function place(g,kind,color,t,stance,boss,x,y,k){
    const a=actor(kind,color,t,stance,boss);
    g.drawImage(a,R(x-35*k),R(y-61*k),R(72*k),R(68*k));
  }
  function orbit(g,c,x,y,r,ratio,offset,width=1){
    for(let i=0;i<25;i++){
      const a=offset+i*Math.PI/12,b=a+Math.PI/12;
      line(g,c,x+cos(a)*r,y+sin(a)*r*ratio,x+cos(b)*r,y+sin(b)*r*ratio,width);
    }
  }
  function burst(g,c,x,y,r,count,age){
    for(let i=0;i<count;i++){let a=i*Math.PI*2/count-2.1,rr=r*(.85+.15*sin(i*71+1));line(g,c,x+cos(a)*(rr-3),y+sin(a)*(rr-3),x+cos(a)*rr,y+sin(a)*rr,age<.36?2:1);}
  }
  // Sparks are analytic, rather than a second particle simulation. Their seed,
  // position and lifetime come entirely from the event, so pausing/reloading
  // cannot advance them and a large hit never allocates hundreds of particles.
  const impactKinds=new Set(['attack','hit','kill','enemy','ability','special','synergy','consumable','supply']);
  const heroPower=event=>event.kind==='supply-find'||(!event.targetUid&&(['consumable','supply'].includes(event.kind)||event.kind==='synergy'&&event.pattern==='soulstone'));
  const sparkShades={leaf:['#cfff9c','#73c976','#376f51'],fire:['#fff3b1','#ffa451','#cc5940'],frost:['#f0ffff','#95e7ff','#5b99c7'],storm:['#fffbc4','#ffe57e','#b593e0'],stone:['#ffe7b2','#d8ac73','#8c6b56'],spirit:['#ffedff','#d8adff','#8f75c3']};
  function impactSparks(g,event,hx,ground,foe,reducedMotion){
    const kind=event.kind;if(!impactKinds.has(kind))return;
    const age=event.age||0,delay=['attack','enemy','ability'].includes(kind)?.18:0,a=age-delay;
    if(a<0||a>.66)return;
    const incoming=kind==='enemy',el=event.element||'fire',colors=sparkShades[el]||sparkShades.fire;
    const hero=incoming||event.hero===true||heroPower(event);
    const x=hero?hx:foe.x,y=hero?ground-24:foe.center;
    const major=['kill','special','synergy','consumable','supply'].includes(kind),power=Math.min(2.2,Math.max(1,Math.sqrt(event.strength||1)));
    g.save();g.globalAlpha*=Math.min(1,(.68-a)*3.5);
    if(reducedMotion){
      // Keep a quiet, stationary impact mark; no travel, shrapnel or strobing.
      const r=major?9:5;orbit(g,colors[1],x,y,r,.72,0);
      for(let j=0;j<4;j++){const q=j*Math.PI/2;rect(g,colors[0],x+cos(q)*(r+2),y+sin(q)*(r+2),1,1);}
      g.restore();return;
    }
    const seed=(event.targetUid||0)*.73+(event.itemId?.length||event.pattern?.length||3)*.31;
    const count=major?14:8,spread=(major?27:18)*power,u=a/.66;
    if(a<.15){
      const r=(major?7:4)*(1-a/.17);
      poly(g,colors[0],[x-r*1.7,y,x-r*.35,y-r*.35,x,y-r*1.6,x+r*.35,y-r*.35,x+r*1.7,y,x+r*.35,y+r*.35,x,y+r*1.6,x-r*.35,y+r*.35]);
    }
    if(major||el==='storm'||el==='stone'){
      orbit(g,colors[1],x,hero?ground-1:foe.y,5+u*spread*1.2,.22,0,1);
      if(a<.4)orbit(g,colors[0],x,y,4+u*spread*.7,.74,0,1);
    }
    for(let j=0;j<count;j++){
      const q=j*Math.PI*2/count+sin(j*19+seed)*.32,speed=.53+.47*(sin(j*43+seed)*.5+.5),r=3+u*spread*speed;
      const xx=x+cos(q)*r,yy=y+sin(q)*r*.76+u*u*(el==='frost'?8:14)-u*5;
      const tail=2+(1-u)*(major?5:3),tone=colors[j%3===0?0:1];
      if(el==='leaf'){
        poly(g,j%3?colors[1]:colors[2],[xx-2,yy,xx,yy-3,xx+3,yy-2,xx+1,yy+1]);
        if(j%3===0)rect(g,colors[0],xx,yy-1,1,1);
      }else if(el==='frost'){
        poly(g,tone,[xx-2,yy,xx,yy-3,xx+2,yy,xx,yy+2]);
      }else if(el==='stone'){
        rect(g,colors[j%3],xx,yy,j%3?2:3,j%2?2:3);rect(g,colors[0],xx,yy,1,1);
      }else{
        line(g,tone,xx-cos(q)*tail,yy-sin(q)*tail*.76,xx,yy,j%4===0&&a<.35?2:1);
        if(j%3===0&&a<.45){rect(g,colors[0],xx-1,yy,3,1);rect(g,colors[0],xx,yy-1,1,3);}
      }
    }
    g.restore();
  }
  function reaction(g,ev,x,y,age,reduced){
    const t=reduced?.32:Math.min(.8,age),strong=ev.strength>=2;
    const pearl='#fffbdc',mint='#98f8a5',gold='#ffdc58',purple='#edbaff';
    const r=strong?25:21;
    if(ev.pattern==='emberglass'){
      const split=Math.max(0,Math.min(1,(t-.19)*2.8));
      for(let j=0;j<8;j++){
        const a=j*Math.PI/4+.21,dx=cos(a),dy=sin(a);
        const xx=x+dx*(r+split*19),yy=y+dy*(r+split*19)+split*split*9;
        const x1=xx-dy*7,y1=yy+dx*7,x2=xx+dy*7,y2=yy-dx*7;
        poly(g,j%2?'#4dc4ee':'#a6f5ff',[x1,y1,xx+dx*6,yy+dy*6,x2,y2,xx-dx*9,yy-dy*9]);
        line(g,pearl,x1,y1,xx+dx*6,yy+dy*6);
        line(g,'#ff762e',x2,y2,xx-dx*10,yy-dy*10,2);
        if(strong)line(g,gold,xx-dx*11,yy-dy*11,xx-dx*15,yy-dy*15,2);
      }
      if(t>.16&&t<.45)burst(g,pearl,x,y,r+split*11,12,t);
    }else if(ev.pattern==='bramble_circuit'){
      const phase=t*3;
      for(let j=0;j<12;j++){
        const a=j*Math.PI/6+phase,b=a+Math.PI/6,xx=x+cos(a)*r,yy=y+sin(a)*r*.82;
        line(g,'#215f44',xx,yy,x+cos(b)*r,y+sin(b)*r*.82,4);
        line(g,j%3?mint:gold,xx,yy,x+cos(b)*r,y+sin(b)*r*.82,1);
        if(j%2===0)poly(g,mint,[xx,yy,xx+cos(a)*9,yy+sin(a)*8,xx-sin(a)*5,yy+cos(a)*5]);
      }
      if(strong)orbit(g,gold,x,y,r-4,.82,0);
      poly(g,gold,[x+3,y-18,x+10,y-18,x,y-2,x+9,y-3,x-7,y+19,x-2,y+4,x-11,y+4]);
    }else if(ev.pattern==='soulstone'){
      const pulse=reduced?0:Math.max(0,1-t*4);
      for(let j=0;j<6;j++){
        const a=j*Math.PI/3,xx=x+cos(a)*(r+10*pulse),yy=y+sin(a)*(r+10*pulse)*1.14;
        poly(g,'#3b324b',[xx-8,yy-6,xx+3,yy-9,xx+8,yy-4,xx+6,yy+6,xx,yy+9,xx-8,yy+6]);
        poly(g,'#c89c76',[xx-6,yy-4,xx+2,yy-7,xx+6,yy-3,xx+4,yy+4,xx,yy+6,xx-6,yy+4]);
        line(g,pearl,xx-6,yy-4,xx+2,yy-7);
        if(strong)line(g,purple,xx-3,yy+2,xx+2,yy-3,2);
      }
      orbit(g,purple,x,y,r-6,1.13,0,2);
    }
    // Echo the two slot affinities at the moment the set actually fires.
    [ev.element,ev.secondaryElement].forEach((el,i)=>{
      if(!affinitySigils[el])return;
      const left=x+(i?2:-10),top=y-r-12;
      rect(g,'#192532',left-2,top-2,9,9);
      affinitySigils[el].forEach((row,j)=>{for(let k=0;k<5;k++)if(row[k]==='1')rect(g,elements[el],left+k,top+j,1,1);});
    });
  }
  function circuitBranches(g,ev,z,slots,reduced){
    if(ev.age>.62)return;
    const pulse=reduced?3:Math.floor(ev.age*14)%7;
    for(const uid of ev.spreadUids||[]){
      const other=slots.get(uid);if(!other)continue;
      let x=z.x,y=z.center;
      for(let j=1;j<=7;j++){
        const xx=z.x+(other.x-z.x)*j/7,yy=z.center+(other.center-z.center)*j/7+(j===7?0:j%2?4:-4);
        line(g,'#22664b',x,y,xx,yy,4);line(g,j===pulse+1?'#fff7b1':'#98ec89',x,y,xx,yy,2);
        if(j%2===0)line(g,'#ffe680',xx,yy,xx+3,yy-6);
        x=xx;y=yy;
      }
    }
  }
  function expeditionPowerArt(g,event,a,hx,hand,foe,reducedMotion){
    const kind=event.kind,pat=event.pattern||event.supplyId||event.id||'',c=elements[event.element]||elements.leaf;
    const support=!event.targetUid&&(kind!=='synergy'||pat==='soulstone'),x=support?hx:foe.x,y=support?hand:foe.center;
    const u=Math.min(1,a/.7),r=10+(reducedMotion?0:sin(u*Math.PI)*15);
    if(a>.94)return;
    g.save();g.globalAlpha*=Math.min(1,(1-a)*4);
    if(kind==='synergy'){
      reaction(g,event,x,y,a,reducedMotion);
    }else if(pat==='quicksilver'){
      orbit(g,c,x,y,r,1,0,2);orbit(g,'#fff9cc',x,y,r-3,1,0);
      for(let j=0;j<4;j++){const q=j*Math.PI/2;rect(g,'#fff9cc',x+cos(q)*(r-6),y+sin(q)*(r-6),2,2);}
      const q=reducedMotion?-.8:-Math.PI/2-a*8;line(g,'#fff9cc',x,y,x+cos(q)*(r-7),y+sin(q)*(r-7),2);line(g,c,x,y,x-4,y-4);
    }else if(pat==='frost_bell'){
      orbit(g,c,x,y,r,.65,0);for(let j=-2;j<=2;j++){const xx=x+j*5,ht=(10-Math.abs(j)*2)*(reducedMotion?1:sin(u*Math.PI));poly(g,j%2?'#f0ffff':c,[xx-2,foe.y,xx,foe.y-ht,xx+3,foe.y]);}
    }else if(/ward|shield|bark|guard/.test(pat)){
      poly(g,'#42635e',[x-r*.65,y-r,x+r*.65,y-r,x+r*.6,y+r*.45,x,y+r,x-r*.6,y+r*.45]);
      orbit(g,c,x,y,r,1.2,0,2);line(g,'#f7ffcd',x,y-r*.55,x,y+r*.45,2);line(g,'#f7ffcd',x-r*.34,y-r*.08,x+r*.34,y-r*.08,2);
    }else if(support){
      for(let j=0;j<3;j++){const xx=x-11+j*11,yy=y+(reducedMotion?0:-a*13)+(j%2?4:-3);rect(g,j%2?'#fff4c9':c,xx-3,yy,7,2);rect(g,j%2?'#fff4c9':c,xx,yy-3,2,7);}
      orbit(g,c,x,hand+20,r,.23,0);
    }else{
      orbit(g,c,x,y,r,.85,0,2);orbit(g,'#fff1c8',x,y,r*.58,.85,0);
      if(!reducedMotion)for(let j=0;j<5;j++){const q=j*Math.PI*2/5-a*2;poly(g,c,[x+cos(q)*(r+5),y+sin(q)*(r+5),x+cos(q+.15)*(r+10),y+sin(q+.15)*(r+10),x+cos(q+.3)*(r+5),y+sin(q+.3)*(r+5)]);}
    }
    g.restore();
  }
  function supplyPickupArt(g,event,a,hx,hand,foe,reducedMotion){
    const c=elements[event.element]||elements.leaf,pat=event.supplyId||event.pattern||'',full=event.outcome==='full';
    const u=Math.min(1,Math.max(0,(a-.06)/.68)),travel=u*u*(3-2*u);
    const x=reducedMotion?hx-13:full?foe.x:foe.x+(hx-13-foe.x)*travel;
    const y=reducedMotion?hand-10:full?foe.center-a*9:foe.center+(hand-10-foe.center)*travel-sin(u*Math.PI)*25;
    g.save();g.globalAlpha*=Math.min(1,(1.1-a)*4);
    oval(g,'#2b3b3a',x,y,9,9);orbit(g,c,x,y,9,1,0);
    if(pat==='bark_ward'){
      poly(g,'#ad8c59',[x-5,y-6,x+5,y-6,x+4,y+3,x,y+7,x-4,y+3]);poly(g,'#cbe6a7',[x-3,y-4,x+3,y-4,x+2,y+2,x,y+5,x-2,y+2]);
    }else if(pat==='ember_bomb'){
      oval(g,'#9f5145',x,y+1,6,6);line(g,'#ffe0a0',x+1,y-5,x+5,y-8,2);poly(g,c,[x-3,y+4,x-2,y-2,x+1,y+1,x+3,y-4,x+4,y+4]);
    }else if(pat==='frost_bell'){
      poly(g,'#beeaf1',[x-5,y+4,x-4,y-3,x-1,y-5,x+1,y-5,x+4,y-3,x+5,y+4]);rect(g,'#f9e5a5',x-6,y+4,13,2);rect(g,'#f9e5a5',x-1,y+6,3,2);line(g,'#507e9d',x,y-3,x,y+2);
    }else{
      rect(g,'#dec694',x-3,y-7,7,3);poly(g,c,[x-3,y-4,x+3,y-4,x+3,y-1,x+6,y+3,x+5,y+6,x-5,y+6,x-6,y+3,x-3,y-1]);
      if(pat==='quicksilver')poly(g,'#fff2b7',[x+1,y-3,x-3,y+2,x,y+2,x-1,y+5,x+4,y,x+1,y]);
      else poly(g,'#e2ffc1',[x-3,y+1,x-1,y-2,x+3,y,x+1,y+3,x-2,y+4]);
    }
    if(!reducedMotion&&!full&&u<1)for(let j=0;j<3;j++){const q=j*2.095+a*5;rect(g,j%2?c:'#fff4d1',x+cos(q)*12,y+sin(q)*10,1,2);}
    g.restore();
  }
  // Spell artwork is drawn at the actors' current positions so entry and recoil never detach a projectile.
  function abilityArt(g,pattern,a,hx,hy,tx,ty,ground){
    if(a>.86)return;
    const u=Math.min(1,a/.60),wave=sin(Math.PI*u);
    const leaf=(x,y,w,h,c)=>poly(g,c,[x-w,y+2,x-w*.4,y-h*.6,x+w*.5,y-h,x+w,y-h,x+w*.5,y-1,x-w*.25,y+3]);
    g.save();g.globalAlpha=Math.min(1,(.88-a)*4);
    if(pattern==='briar_barrage'){
      for(let j=0;j<3;j++){const q=Math.min(1,Math.max(0,(a-j*.08)/.4)),x=hx+(tx-hx)*q,y=hy+(ty-hy)*q-sin(q*Math.PI)*14;
        line(g,'#426d49',hx,hy,x,y,2);leaf(x,y,4,7,'#a8ed76');rect(g,'#efffc3',x,y-3,2,2);}
      if(a>.3)orbit(g,'#83d964',tx,ty,4+u*15,.55,0);
    }else if(pattern==='inferno_ring'){
      for(let j=0;j<12;j++){const q=j*Math.PI/6,x=tx+cos(q)*(7+u*31),y=ty+sin(q)*(5+u*16);
        poly(g,j%2?'#ffb253':'#ea6547',[x-3,y+3,x-1,y-8-wave*7,x+3,y+1]);}
      orbit(g,'#fff0a8',tx,ty,8+u*26,.6,0,2);
    }else if(pattern==='crystal_chorus'){
      for(let j=0;j<5;j++){const x=tx+(j-2)*7,y=ground-(8+wave*22)*(1-Math.abs(j-2)*.13);
        poly(g,j%2?'#b9f5ff':'#79c9ed',[x-4,ground,x-3,y,x,y-7,x+4,y+1,x+3,ground]);line(g,'#f3ffff',x,y-3,x+1,ground-3);}
      orbit(g,'#c7faff',tx,ty,10+wave*16,1.1,0);
    }else if(pattern==='chainstorm'){
      for(let j=0;j<4;j++){let px=hx,py=hy-j*3;for(let z=1;z<=8;z++){const q=z/8,x=hx+(tx-hx)*q,y=hy+(ty-hy)*q+sin(z*29+j*6+floor(a*20))*6;
        line(g,j%2?'#e4d2ff':'#fff1a1',px,py,x,y,j===0?2:1);px=x;py=y;}}
      burst(g,'#f5eeff',tx,ty,8+wave*16,8,a);
    }else if(pattern==='avalanche_guard'){
      const rad=20+wave*4;poly(g,'#5b716e',[hx-rad,ground,hx-rad*.8,hy-18,hx,hy-31,hx+rad*.8,hy-18,hx+rad,ground]);
      orbit(g,'#ffe2a0',hx,hy,rad,1.3,0,2);orbit(g,'#d8f2d9',hx,hy,rad-4,1.3,0);
      for(let j=0;j<3;j++)rect(g,'#fff2ba',hx-1,hy-19+j*11,3,5);
    }else if(pattern==='spectral_guardian'){
      const x=hx+(tx-hx)*u*.65,y=hy-10-wave*8;g.globalAlpha*=.8;
      poly(g,'#bda0eb',[x-10,y+15,x-9,y-6,x-4,y-13,x+4,y-13,x+9,y-6,x+10,y+15,x+4,y+10,x,y+16,x-4,y+10]);
      rect(g,'#fff6ff',x-5,y-5,3,3);rect(g,'#fff6ff',x+3,y-5,3,3);line(g,'#ead7ff',x+9,y,x+18,y-9,2);
    }else if(pattern==='razor_bloom'){
      for(let i=0;i<3;i++){
        const p=Math.min(1,Math.max(0,(a-i*.07)/.38));if(!p||p>=1)continue;
        const x=hx+(tx-hx)*p,y=hy+(ty-hy)*p-(9+i*5)*sin(p*Math.PI);
        leaf(x,y,5,5,'#526c3d');leaf(x+1,y-1,4,4,'#b6f674');line(g,'#f4ffb4',x-3,y+1,x+3,y-3);
      }
      if(a>.35)burst(g,'#d3ff88',tx,ty,6+(a-.35)*27,6,a);
    }else if(pattern==='seismic_bell'){
      const d=6+u*21;orbit(g,'#4e4145',tx,ground,d,.23,0,2);orbit(g,'#ffd586',tx,ground-1,d,.23,0);
      for(let i=-1;i<=1;i++){const x=tx+i*10,h=(7+5*(1-Math.abs(i)))*wave;
        poly(g,'#6c5948',[x-4,ground,x-2,ground-h*.8,x+2,ground-h,x+4,ground]);line(g,'#f3c484',x-2,ground-1,x+1,ground-h+1);}
    }else if(pattern==='cinder_swarm'){
      for(let j=0;j<5;j++){
        const p=Math.max(0,Math.min(1,(a-j*.053)/.35));if(p===0||p>=1)continue;
        const xx=tx+(j-2)*4+8*(1-p),yy=ty-(1-p)*(29+j*3);
        line(g,'#e3543f',xx+3,yy-6,xx,yy,3);rect(g,'#ffb449',xx-2,yy-1,3,3);rect(g,'#fff3a2',xx-1,yy+1,2,1);
      }if(a>.33)burst(g,'#ff9c44',tx,ty+3,7+(a-.33)*20,8,a);
    }else if(pattern==='whiteout'){
      for(let j=0;j<3;j++){const w=7+14*wave;for(let b=0;b<5;b++){let q=(b+j*.7)*.55+a*6;line(g,b%2?'#e5ffff':'#84d8ec',tx+cos(q)*w,ty-13+j*10+sin(q)*3,tx+cos(q+.45)*w,ty-13+j*10+sin(q+.45)*3,2);}}
      for(let j=0;j<3;j++){let x=tx+(j-1)*9;poly(g,'#d7fcff',[x-3,ground,x-2,ground-8-5*wave,x+1,ground-11-5*wave,x+3,ground]);}
    }else if(pattern==='forked_sky'){
      if(a<.56){let px=hx,py=hy;
        for(let j=1;j<=7;j++){let r=j/7,x=hx+(tx-hx)*r,y=hy+(ty-hy)*r+(j===7?0:sin(j*43+floor(a*17))*7);
          line(g,'#a16fbd',px,py,x,y,3);line(g,'#ffef91',px,py,x,y);if(j%3===0)line(g,'#fbdaa3',x,y,x-4,y-6);px=x;py=y;}}
      burst(g,'#fdeb83',tx,ty,6+u*11,6,a);
    }else if(pattern==='jade_shelter'){
      orbit(g,'#4f9472',hx,hy,14+wave*7,1.2,0,2);orbit(g,'#abefb3',hx,hy,15+wave*7,1.2,0);
      for(let j=0;j<4;j++){let q=j*Math.PI/2+a*2;leaf(hx+cos(q)*(15+wave*6),hy+sin(q)*(18+wave*6),4,5,'#b9f98b');}
      rect(g,'#fff4b9',hx-3,hy,7,1);rect(g,'#fff4b9',hx,hy-3,1,7);
    }else if(pattern==='moon_siphon'){
      for(let j=0;j<13;j++){
        let p=j/12,x=tx+(hx-tx)*p,y=ty+(hy-ty)*p+sin(p*Math.PI*3-a*8)*4;
        if(j){const q=(j-1)/12;line(g,j%4?'#d19ceb':'#ffe2ff',tx+(hx-tx)*q,ty+(hy-ty)*q+sin(q*Math.PI*3-a*8)*4,x,y,j%4?1:2);}
      }orbit(g,'#f5c7ff',hx,hy,4+u*8,.65,0);
    }else if(pattern==='clockwork_lunge'){
      const x=hx+(tx-hx)*u,y=hy+(ty-hy)*u-10*wave,rad=5+wave*2;
      orbit(g,'#825c45',x,y,rad,1,0,3);orbit(g,'#ffe1a1',x,y,rad,1,0);
      for(let j=0;j<8;j++){let q=j*Math.PI/4+a*7;line(g,'#f3ba72',x+cos(q)*rad,y+sin(q)*rad,x+cos(q)*(rad+3),y+sin(q)*(rad+3),2);}
      line(g,'#fff4c5',x,y,x+cos(-a*14)*4,y+sin(-a*14)*4);
    }
    g.restore();
  }
  function relicGlow(g,rarity,x,y,size,t){
    const rank=['common','uncommon','rare','epic','mythic','ancient'].indexOf(rarity);if(rank<1)return;
    const mythic=rarity==='mythic',tone=window.Catalog.rarities[rarity]?.color||elements.leaf,r=size*.50+1;
    g.save();g.globalAlpha*=[0,.10,.17,.22,.28,.35][rank];oval(g,tone,x,y,r,r*.81);g.restore();
    if(rarity==='ancient'){
      orbit(g,'#fff5d5',x,y,r+3,.9,t*.2);orbit(g,tone,x,y,r+4,.45,-t*.2);
      for(let j=0;j<6;j++){const a=t*1.4+j*Math.PI/3,xx=x+cos(a)*(r+4),yy=y+sin(a)*(r+4)*.8;poly(g,tone,[xx,yy-3,xx+2,yy,xx,yy+3,xx-2,yy]);rect(g,'#fffde2',xx,yy,1,1);}
    }else if(mythic){
      orbit(g,'#735b3c',x,y,r+1,.72,0,2);orbit(g,tone,x,y,r+1,.72,0);
      for(let j=0;j<3;j++){const a=t*2.8+j*2.095;let xx=x+cos(a)*(r+1),yy=y+sin(a)*(r+1)*.72;
        poly(g,'#73523c',[xx,yy-3,xx+3,yy,xx,yy+3,xx-3,yy]);rect(g,j===1?'#ffd17a':'#fff1ac',xx-1,yy-1,3,2);}
    }else if(rarity==='epic'){
      orbit(g,tone,x,y,r,.72,.22);orbit(g,'#e9d1ff',x,y,r+2,.38,-.45);
      for(let j=0;j<4;j++){const a=t*1.8+j*Math.PI/2,xx=x+cos(a)*r,yy=y+sin(a)*r*.72;poly(g,tone,[xx,yy-2,xx+2,yy,xx,yy+2,xx-2,yy]);rect(g,'#f5e2ff',xx,yy,1,1);}
    }else if(rarity==='rare'){
      for(let j=0;j<2;j++){let xx=x+(j?1:-1)*(r*.64+1),yy=y+(j?-1:1)*(r*.54)+sin(t*3+j)*1.2;
        line(g,'#46607c',xx-2,yy,xx+2,yy,2);line(g,'#46607c',xx,yy-2,xx,yy+2,2);
        line(g,tone,xx-2,yy,xx+2,yy);line(g,tone,xx,yy-2,xx,yy+2);rect(g,'#fff2c7',xx,yy,1,1);}
    }else{
      // Uncommon relics carry one quiet green seed-light.
      const yy=y-r*.62+sin(t*2)*1.2;poly(g,tone,[x-2,yy,x,yy-3,x+2,yy,x,yy+2]);rect(g,'#e2f8cb',x,yy-1,1,1);
    }
  }
  function elementalStrike(g,el,pat,a,sx,sy,tx,ty,feet,seed){
    const c=elements[el]||'#e8ce9f',light='#fff5d5',u=Math.min(1,a/.25),flight=a<.25;
    const arch=el==='stone'?17:el==='spirit'?8:el==='leaf'?11:3;
    const at=q=>[sx+(tx-sx)*q,sy+(ty-sy)*q-arch*sin(q*Math.PI)];
    const [x,y]=at(u),strike=Math.max(0,(a-.18)/.47),bloom=sin(Math.min(1,strike)*Math.PI);
    g.save();g.globalAlpha*=Math.min(1,(.9-a)*4);
    if(el==='leaf'){
      if(flight)for(let j=0;j<3;j++){let q=Math.max(0,u-j*.065),[xx,yy]=at(q);yy+=sin(u*12+j*2)*3;poly(g,j===0?'#d1ff9c':c,[xx-6,yy+2,xx-1,yy-4,xx+5,yy-3,xx+2,yy+1,xx-3,yy+3]);line(g,'#f0ffc8',xx-4,yy+2,xx+3,yy-2);}
      if(a>.2&&a<.69){orbit(g,c,tx,feet,4+strike*19,.28,0);for(let j=0;j<4;j++){let xx=tx+(j-1.5)*6,ht=(9+j%2*6)*bloom;line(g,'#427d4d',xx,feet,xx+3,feet-ht,2);poly(g,c,[xx+1,feet-ht*.5,xx-3,feet-ht*.8,xx,feet-ht,xx+4,feet-ht*.6]);}}
    }else if(el==='fire'){
      if(flight){for(let j=4;j>=0;j--){let [xx,yy]=at(Math.max(0,u-j*.025));oval(g,j%2?'#bf4c35':'#ee7440',xx-j,yy,6-j*.7,3-j*.3);}poly(g,c,[x-7,y+2,x-3,y-6,x,y-2,x+3,y-7,x+7,y,x+3,y+4]);oval(g,light,x+2,y,2,2);}
      if(a>.18&&a<.74)for(let j=0;j<6;j++){let angle=j*Math.PI/3,xx=tx+cos(angle)*(4+strike*17),yy=ty+sin(angle)*(3+strike*13);line(g,'#bd4d36',tx,ty,xx,yy,2);rect(g,j%2?'#ffd47e':c,xx,yy,2,2);if(j%2===0)poly(g,c,[xx-3,feet,xx-2,feet-7*bloom,xx+1,feet-13*bloom,xx+3,feet-2]);}
    }else if(el==='frost'){
      if(flight){for(let j=0;j<3;j++){let [xx,yy]=at(Math.max(0,u-j*.06));poly(g,j?'#609cb9':c,[xx-8,yy,xx-1,yy-4,xx+7,yy,xx-1,yy+3]);line(g,light,xx-6,yy,xx+5,yy);}}
      if(a>.18&&a<.78){for(let j=-2;j<=2;j++){let xx=tx+j*6,ht=(15-Math.abs(j)*4)*bloom;poly(g,'#4789ad',[xx-3,feet,xx-3,feet-ht*.7,xx,feet-ht,xx+3,feet]);line(g,'#cbffff',xx,feet-1,xx,feet-ht+2);}
        for(let j=0;j<6;j++){let q=j*Math.PI/3;line(g,c,tx+cos(q)*3,ty+sin(q)*3,tx+cos(q)*(5+strike*13),ty+sin(q)*(5+strike*13));}}
    }else if(el==='storm'){
      if(a<.5){let px=sx,py=sy;for(let j=1;j<=9;j++){let q=j/9,xx=sx+(tx-sx)*q,yy=sy+(ty-sy)*q+(j===9?0:sin(j*17+floor(a*22)+seed)*5);line(g,'#81659c',px,py,xx,yy,4);line(g,c,px,py,xx,yy,2);line(g,light,px,py,xx,yy);if(j%3===0){line(g,c,xx,yy,xx-4,yy-8);line(g,light,xx-4,yy-8,xx,yy-12);}px=xx;py=yy;}}
      if(a>.2&&a<.67){orbit(g,c,tx,ty,3+strike*16,.65,0);for(let j=0;j<4;j++){let q=j*Math.PI/2+a*4;line(g,light,tx+cos(q)*5,ty+sin(q)*5,tx+cos(q)*(12*bloom+5),ty+sin(q)*(12*bloom+5),2);}}
    }else if(el==='stone'){
      if(flight){poly(g,'#5c5150',[x-7,y-2,x-2,y-7,x+5,y-5,x+7,y+1,x+2,y+5,x-5,y+4]);poly(g,c,[x-5,y-2,x-1,y-5,x+4,y-4,x+2,y+1,x-4,y+2]);line(g,'#ffe4b4',x-3,y-3,x,y-4);for(let j=1;j<4;j++){const [xx,yy]=at(Math.max(0,u-j*.045));rect(g,'#98846a',xx-2,yy+2,2,1);}}
      if(a>.18&&a<.8){orbit(g,c,tx,feet,3+strike*24,.20,0,2);for(let j=-2;j<=2;j++){let xx=tx+j*7,h=(5+j%2*3)*bloom;poly(g,j%2?c:'#a48360',[xx-3,feet,xx-2,feet-h,xx+2,feet-h+2,xx+4,feet]);line(g,'#51494a',tx,feet,tx+j*10,feet+Math.abs(j)*2);}}
    }else{
      if(flight){for(let j=0;j<7;j++){let q=Math.max(0,u-j*.018),[xx,yy]=at(q);yy+=sin(q*9-a*8)*3;oval(g,j%2?'#a57ab8':'#d0a2eb',xx,yy,Math.max(1,4-j*.4),Math.max(1,3-j*.3));}oval(g,'#f9e2ff',x,y,3,3);rect(g,'#534369',x+1,y-1,1,1);}
      if(a>.2&&a<.8){for(let j=0;j<3;j++){let q=j*2.095+a*4,xx=tx+cos(q)*(6+bloom*10),yy=ty+sin(q)*(7+bloom*12);orbit(g,c,xx,yy,3,.9,0);rect(g,'#f3d8ff',xx,yy-2,1,2);}orbit(g,'#f5d8ff',tx,feet,5+strike*20,.27,a*.3);}
    }
    // Piercing and rapid relics have a recognizable attack grammar in every school.
    if(pat==='pierce'&&a<.36)line(g,light,x-11,y+1,x+10,y-2,1);
    if(pat==='rapid'&&flight)for(let j=1;j<=2;j++){const [xx,yy]=at(Math.max(0,u-j*.12));rect(g,c,xx,yy+j*3,2,2);}
    g.restore();
  }
  function specialArt(g,id,a,hx,hy,tx,ty,feet,c){
    if(a>.98)return;const u=Math.min(1,a/.64),s=sin(u*Math.PI),cream='#fff4cf';
    g.save();g.globalAlpha*=Math.min(1,(1-a)*4);
    if(id==='ricochet'){const x=tx+(hx-tx)*u,y=ty+(hy-ty)*u-25*sin(u*Math.PI);poly(g,c,[x-5,y-3,x+5,y,x-5,y+3,x-1,y]);for(let j=0;j<3;j++)rect(g,cream,x-4-j*3,y+j,1,1);}
    else if(id==='execute'){for(const sign of [-1,1]){line(g,'#57394b',tx-sign*14*s,ty-18*s,tx+sign*14*s,ty+18*s,4);line(g,cream,tx-sign*14*s,ty-18*s,tx+sign*14*s,ty+18*s,2);}orbit(g,c,tx,ty,8+u*18,1,0);}
    else if(id==='rupture'){for(let j=0;j<7;j++){let q=j*.898;line(g,'#592f47',tx,ty,tx+cos(q)*(8+u*21),ty+sin(q)*(8+u*19),3);rect(g,c,tx+cos(q)*(8+u*21),ty+sin(q)*(8+u*19),3,2);}}
    else if(id==='chain'||id==='overload'||id==='superconduct'){elementalStrike(g,'storm','shock',Math.min(a,.44),hx,hy,tx,ty,feet,4);if(id!=='chain')for(let j=0;j<2;j++)orbit(g,j?cream:c,tx,ty,6+u*(16+j*7),j?.8:.3,j*.8);}
    else if(id==='leech'||id==='soulmark'){for(let j=0;j<5;j++){let q=Math.max(0,u-j*.06),x=tx+(hx-tx)*q,y=ty+(hy-ty)*q-sin(q*Math.PI)*15;oval(g,j%2?c:'#a2ebc0',x,y,2,2);}if(id==='soulmark'){orbit(g,c,tx,ty,11,1,0);line(g,cream,tx-4,ty-4,tx+4,ty+4);line(g,cream,tx+4,ty-4,tx-4,ty+4);}}
    else if(id==='wardbreak'){for(let j=0;j<8;j++){let q=j*Math.PI/4,x=tx+cos(q)*(8+u*17),y=ty+sin(q)*(11+u*20);poly(g,c,[x-3,y-3,x+2,y-2,x+3,y+3]);}line(g,cream,tx-4,ty-19,tx+3,ty-3,2);line(g,cream,tx+3,ty-3,tx-4,ty+15,2);}
    else if(id==='bloom'||id==='renewal'){const x=id==='renewal'?hx:tx,y=id==='renewal'?hy:ty;for(let j=0;j<6;j++){let q=j*Math.PI/3;poly(g,c,[x,y,x+cos(q-.3)*(7+14*s),y+sin(q-.3)*(7+14*s),x+cos(q)*(12+14*s),y+sin(q)*(12+14*s),x+cos(q+.3)*(7+14*s),y+sin(q+.3)*(7+14*s)]);}oval(g,cream,x,y,3,3);}
    else if(id==='permafrost'){for(let j=-3;j<=3;j++){let x=tx+j*6,h=(22-Math.abs(j)*4)*s;poly(g,c,[x-3,feet,x,feet-h,x+3,feet]);line(g,cream,x,feet-2,x,feet-h+2);}orbit(g,c,tx,feet,8+u*24,.25,0);}
    else if(id==='aftershock'){for(let j=0;j<3;j++)orbit(g,j%2?cream:c,tx,feet,Math.max(2,u*34-j*7),.23,0);for(let j=-2;j<=2;j++){line(g,'#473e44',tx,feet,tx+j*13,feet+Math.abs(j)*2,2);rect(g,c,tx+j*13,feet+Math.abs(j)*2,2,2);}}
    else if(id==='wildfire'){elementalStrike(g,'fire','burn',a,hx,hy,tx,ty,feet,0);for(let j=0;j<4;j++)poly(g,'#cbf27c',[tx-15+j*9,feet,tx-13+j*9,feet-19*s,tx-9+j*9,feet]);}
    else{orbit(g,c,tx,ty,4+u*17,1,a);burst(g,cream,tx,ty,6+u*15,5,a);}
    g.restore();
  }
  function statusAura(g,z,t,reduced){
    const e=z.e,tx=z.x,ty=z.center,feet=z.y,time=reduced?0:t;
    g.save();g.globalAlpha=.8;
    if(e.rooted>0)for(let j=-1;j<=1;j++){let x=tx+j*7;line(g,'#4e7951',x,feet,x-2,feet-13,2);line(g,'#b1e58c',x-2,feet-13,x+4,feet-9);}
    if(e.burn>0)for(let j=0;j<3;j++){let x=tx-8+j*8,ht=4+3*sin(time*9+j);poly(g,'#f9a15c',[x-2,feet-3,x,feet-10-ht,x+3,feet-3]);}
    if(e.chill>0||e.freeze>0){orbit(g,'#a8eeff',tx,feet,11,.25,0);for(let j=0;j<3;j++)rect(g,'#d1fbff',tx-9+j*9,ty-11+sin(time*2+j)*2,1,3);}
    if(e.freeze>0){
      g.globalAlpha=.35;
      poly(g,'#9ce4f4',[tx-14,feet,tx-18,ty-10,tx-5,ty-23,tx+11,ty-20,tx+18,ty-4,tx+13,feet]);
      g.globalAlpha=.9;line(g,'#e5fbff',tx-14,feet,tx-18,ty-10);line(g,'#e5fbff',tx-18,ty-10,tx-5,ty-23);line(g,'#e5fbff',tx+11,ty-20,tx+18,ty-4);line(g,'#e5fbff',tx+18,ty-4,tx+13,feet);
    }else if(e.stun>0){
      for(let j=0;j<3;j++){const q=time*3+j*2.095,x=tx+cos(q)*11,y=ty-17+sin(q)*3;line(g,'#fff1a8',x-2,y,x+2,y);line(g,'#fff1a8',x,y-2,x,y+2);}
    }
    if(e.fracture>0)for(let j=0;j<Math.min(5,e.fracture);j++){let q=j*1.257;poly(g,'#e8c18a',[tx+cos(q)*13,ty+sin(q)*12,tx+cos(q)*17,ty+sin(q)*16,tx+cos(q+.15)*13,ty+sin(q+.15)*12]);}
    if(e.haunt>0)for(let j=0;j<Math.min(2,e.haunt);j++){let q=time*1.5+j*Math.PI;oval(g,'#c6a0ee',tx+cos(q)*13,ty-12+sin(q)*6,2,3);rect(g,'#f7e4ff',tx+cos(q)*13,ty-13+sin(q)*6,1,1);}
    if(e.poison>0&&!e.rooted)for(let j=0;j<2;j++){let y=feet-4-((time*9+j*9)%18);orbit(g,'#8ed47b',tx-8+j*15,y,2,.9,0);}
    g.restore();
  }
  const afflictionColors={corrosive:'#b4dc72',entangling:'#86bf86',hexed:'#d2a0ee',scorching:'#ff9d63',freezing:'#b4ecff',shocking:'#ffe18a',bulwark:'#d8bd8c'};
  function afflictionAura(g,z,t,reduced){
    const kind=z.e.affliction,c=afflictionColors[kind];if(!c)return;
    const x=z.x,y=z.y,cy=z.center,clock=reduced?0:t;
    g.save();g.globalAlpha=.65;
    if(kind==='corrosive')for(let j=0;j<3;j++){const xx=x-10+j*10,yy=y-3-(clock*6+j*6)%13;poly(g,c,[xx,yy-3,xx-2,yy,xx,yy+2,xx+2,yy]);}
    else if(kind==='entangling'){orbit(g,c,x,y,13,.25,0);for(let j=-1;j<=1;j++){line(g,c,x+j*9,y,x+j*9-2,y-9);poly(g,c,[x+j*9-2,y-7,x+j*9-6,y-10,x+j*9,y-11]);}}
    else if(kind==='hexed'){for(let j=0;j<3;j++){let q=clock*.6+j*2.095,xx=x+cos(q)*15,yy=cy+sin(q)*18;poly(g,c,[xx,yy-3,xx+2,yy,xx,yy+3,xx-2,yy]);}}
    else if(kind==='scorching'){for(let j=-1;j<=1;j++){let xx=x+j*6,yy=z.barY-2;poly(g,c,[xx-2,yy,xx-1,yy-4,xx+1,yy-7-sin(clock*4+j)*2,xx+3,yy]);}}
    else if(kind==='freezing'){for(let j=-1;j<=1;j++){const xx=x+j*10;poly(g,c,[xx-2,y,xx,y-7-Math.abs(j)*3,xx+2,y]);}orbit(g,c,x,y,13,.23,0);}
    else if(kind==='shocking'){const yy=z.barY-6;line(g,c,x-11,yy,x-6,yy-3);line(g,c,x-6,yy-3,x-3,yy+1);line(g,c,x+3,yy+1,x+6,yy-3);line(g,c,x+6,yy-3,x+11,yy);}
    else{const points=[[x-17,cy-15],[x-17,cy+6],[x,cy+22],[x+17,cy+6],[x+17,cy-15],[x,cy-20],[x-17,cy-15]];for(let i=1;i<points.length;i++)line(g,c,...points[i-1],...points[i]);g.globalAlpha=.8;orbit(g,'#fff0c0',x,y,15,.25,0);}
    g.restore();
  }
  function heroAilmentArt(g,a,x,y,t,reduced){
    if(!a)return;const clock=reduced?0:t,center=y-25;
    g.save();g.globalAlpha=.8;
    if(a.corrosion>0)for(let j=0;j<3;j++){let xx=x-13+j*13,yy=y-4-(clock*7+j*5)%18;rect(g,'#c5de72',xx,yy,2,3);}
    if(a.snare>0){orbit(g,'#85bd7b',x,y,18,.26,0,2);line(g,'#a6d48a',x-12,y,x-8,y-12,2);line(g,'#a6d48a',x+12,y,x+8,y-12,2);}
    if(a.hex>0){orbit(g,'#c9a1ee',x,center,25,.78,clock*.4);for(let j=0;j<3;j++){const q=j*2.095+clock;rect(g,'#f4d7ff',x+cos(q)*25,center+sin(q)*18,2,2);}}
    if(a.burn>0)for(let j=-1;j<=1;j++){const xx=x+j*9;poly(g,'#ffa15c',[xx-2,y-3,xx-1,y-12-sin(clock*5+j)*3,xx+3,y-3]);}
    if(a.chill>0)for(let j=-2;j<=2;j++){const xx=x+j*7;poly(g,'#c8f3ff',[xx-2,y,xx,y-6-Math.abs(j)*2,xx+2,y]);}
    if(a.shock>0){let offset=sin(clock*10)*2;line(g,'#ffe48f',x-10,center-18,x-4,center-22+offset);line(g,'#ffe48f',x-4,center-22+offset,x+1,center-16);line(g,'#ffe48f',x+1,center-16,x+10,center-23+offset);}
    g.restore();
  }
  function cast(g,event,hx,ground,foe,i,showLabel,chain,reducedMotion){
    const a=event.age||0,k=event.kind,c=elements[event.element]||'#ffdb92',pat=event.pattern||event.abilityId||'',cream='#fff6c9';
    if(a>1.1)return;
    const fx=foe.x,fy=foe.center,feet=foe.y,hand=ground-24,incoming=k==='enemy';
    const sx=incoming?fx-5:hx+11,sy=incoming?fy:hand,ex=incoming?hx+4:fx,ey=incoming?hand:fy;
    if(k==='supply-find'){
      supplyPickupArt(g,event,a,hx,hand,foe,reducedMotion);
    }else if(k==='synergy'||k==='consumable'||k==='supply'){
      expeditionPowerArt(g,event,a,hx,hand,foe,reducedMotion);
    }else if(k==='special'){
      specialArt(g,event.specialId||event.special||pat,a,hx,hand,fx,fy,feet,c);
    }else if(k==='ability'){
      const ox=chain?chain.x:hx,oy=chain?chain.center:hand;
      abilityArt(g,pat,a,ox,oy,fx,fy,feet);
      if(!['razor_bloom','seismic_bell','cinder_swarm','whiteout','forked_sky','jade_shelter','moon_siphon','clockwork_lunge','briar_barrage','inferno_ring','crystal_chorus','chainstorm','avalanche_guard','spectral_guardian'].includes(pat)){
        const mythic=['perpetual_circuit','tempest_of_seasons','the_sixfold_crown','chronobloom','phoenix'].includes(pat),radius=5+Math.min(1,a/.6)*(mythic?42:19);
        if(pat==='phoenix'){
          for(let wing=-1;wing<=1;wing+=2)for(let j=0;j<4;j++)line(g,j%2?cream:'#ffad5c',hx,hand,hx+wing*(14+j*9)*sin(Math.min(1,a/.65)*Math.PI),hand-9-j*7,3);
          orbit(g,'#ffd27d',hx,hand,radius,1.1,0,2);
        }else if(pat==='chronobloom'||pat==='perpetual_circuit'){
          for(let j=0;j<4;j++){const q=a*4+j*Math.PI/2;orbit(g,j%2?cream:c,hx+cos(q)*radius,hand+sin(q)*radius*.6,5,.8,q);}
          line(g,cream,hx,hand,hx+cos(-a*10)*radius,hand+sin(-a*10)*radius*.6);
        }else if(pat==='tempest_of_seasons'||pat==='the_sixfold_crown'){
          const tones=Object.values(elements);for(let j=0;j<(pat==='the_sixfold_crown'?6:3);j++){const q=a*5+j*Math.PI/3;line(g,tones[j],fx+cos(q)*radius,fy+sin(q)*radius,fx+cos(q+.7)*(radius+10),fy+sin(q+.7)*(radius+10),2);}
          orbit(g,cream,fx,fy,radius,.85,a);
        }else elementalStrike(g,event.element,'rapid',a,ox,oy,fx,fy,feet,3);
        if(a<.8)burst(g,mythic?cream:c,fx,fy,radius,mythic?12:6,a);
      }
    }else if(k==='loot'){
      const sprite=window.ItemArt?.sprite(event.id);if(!sprite)return;
      const lane=event.lane??0,full=event.outcome==='full',delay=.09+(lane%3)*.045;
      const u=Math.max(0,Math.min(1,(a-delay)/.70)),travel=u*u*(3-2*u),arrival=delay+.70;
      const x=full?fx-a*20:fx+(hx-10-fx)*travel;
      const yy=full?feet-7-7*Math.max(0,sin(Math.min(1,a/.4)*Math.PI)):feet-12+(ground-24-(feet-12))*travel-(29+(lane%3)*7)*sin(u*Math.PI);
      const size=full?15:R(18-9*travel);
      g.save();g.globalAlpha=full?Math.min(1,(1.1-a)*2):Math.max(0,1-Math.max(0,a-arrival+.05)*9);
      relicGlow(g,window.Catalog.items[event.id]?.rarity,x,yy,size,reducedMotion?0:a*2);
      g.drawImage(sprite,R(x-size/2),R(yy-size/2),size,size);
      if(!full&&u<1){for(let j=0;j<3;j++){const z=a*6+j*2.1;rect(g,j===1?cream:c,x+cos(z)*9,yy+sin(z)*6,2,1);}}
      g.restore();if(!full&&a>=arrival&&a<arrival+.2)burst(g,cream,hx-10,ground-24,3+(a-arrival)*25,5,a);
    }else if(k==='attack'){
      elementalStrike(g,event.element,pat,a,sx,sy,ex,ey,feet,event.itemId?.length||0);
      const item=window.Catalog?.items[event.itemId];
      if(item&&a<.3&&['greatsword','rapier','saber','glaive','cleaver','cleavers','sicklestaff','cometblade'].includes(item.icon)){
        const u=Math.min(1,a/.3),angle=-1.1+u*2.5,r=14+Math.min(10,Math.sqrt(event.strength||1)*2);
        for(let j=0;j<9;j++){let q=angle-j*.075;line(g,j?c:cream,ex+cos(q)*(r-5),ey+sin(q)*(r-5),ex+cos(q)*r,ey+sin(q)*r,j?1:2);}
      }
    }else if(incoming){
      const t=Math.min(1,a/.21),arch=pat==='pierce'||event.element==='storm'?0:13;
      const at=u=>[sx+(ex-sx)*u,sy+(ey-sy)*u-arch*4*u*(1-u)];
      if(a<.21){
        const [x,y]=at(t);
        if(event.element==='storm'){
          let ox=sx,oy=sy;for(let j=1;j<=7;j++){const [xx,yy]=at(t*j/7),zz=yy+(j===7?0:sin(j*23+floor(a*14))*4);line(g,c,ox,oy,xx,zz,2);ox=xx;oy=zz;}
        }else{
          for(let j=4;j>=0;j--){const [xx,yy]=at(Math.max(0,t-j*.038));rect(g,j?c:cream,xx,yy,Math.max(1,5-j),j%2===0?2:1);}
          if(event.element==='leaf')poly(g,c,[x-4,y,x+1,y-4,x+7,y-5,x+3,y,x-2,y+2]);
          if(event.element==='frost')poly(g,c,[x-3,y,x+1,y-3,x+8,y,x+1,y+2]);
          if(event.element==='stone')oval(g,c,x,y,3,3);
          if(event.element==='spirit')orbit(g,c,x,y,4,.8,0);
        }
      }
      if(a>=.18&&a<.56)burst(g,c,ex,ey,4+(a-.18)*27,7,a);
    }else if(k==='hit'||k==='kill'){
      if(a<.64)burst(g,k==='kill'?cream:c,fx,fy,3+a*(k==='kill'?36:21),k==='kill'?10:5,a);
    }else if(k==='heal'&&(pat==='drain'||pat==='lifesteal')){
      // Each pulse leaves the struck body, then turns mint as it reaches Pip.
      for(let j=0;j<3;j++){
        const u=(a-j*.09)/.54;if(u<0||u>1)continue;
        const q=Math.max(0,u-.065),bend=10+j*4;
        const x=fx+(hx-fx)*u,y=fy+(hand-fy)*u-bend*sin(u*Math.PI);
        line(g,u<.5?'#ac76b6':'#80c9a9',fx+(hx-fx)*q,fy+(hand-fy)*q-bend*sin(q*Math.PI),x,y,2);
        oval(g,u<.5?'#e0a5df':'#b2f8ca',x,y,2,2);rect(g,'#fff1d8',x-1,y-1,2,1);
      }
      if(a>.53&&a<.86){
        const y=hand-(a-.53)*27;rect(g,'#b2f8ca',hx-2,y,5,1);rect(g,'#b2f8ca',hx,y-2,1,5);
      }
    }else if(pat==='shield'||pat==='guard'){
      const spread=13+sin(Math.min(1,a)*Math.PI)*7;
      orbit(g,c,hx,hand,spread,1.2,a*.4);orbit(g,cream,hx,hand,spread-2,.75,-a*.3);
    }else if(k==='heal'){
      for(let j=0;j<3;j++){let x=hx-15+j*14+sin(j+a*4)*2,y=ground-10-a*22-j%2*6;rect(g,c,x-2,y,5,1);rect(g,c,x,y-2,1,5);}
    }else if(k==='status'){
      if(pat==='root'||pat==='rooted')for(let j=-2;j<=2;j++){const x=fx+j*6;line(g,'#486e42',x,feet,x-3,feet-10,2);line(g,c,x-3,feet-10,x+2,feet-18,2);poly(g,c,[x-3,feet-9,x-8,feet-12,x-5,feet-15,x-1,feet-10]);}
      else if(pat==='freeze'||pat==='permafrost')specialArt(g,'permafrost',a,hx,hand,fx,fy,feet,c);
      else if(pat==='fracture')specialArt(g,'aftershock',a,hx,hand,fx,fy,feet,c);
      else if(pat==='haunt')specialArt(g,'soulmark',a,hx,hand,fx,fy,feet,c);
      else if(pat==='wildfire'||pat==='chain'||pat==='superconduct')specialArt(g,pat,a,hx,hand,fx,fy,feet,c);
      else if(pat==='chill')for(let j=0;j<3;j++)poly(g,c,[fx-10+j*8,feet-2,fx-9+j*8,feet-10-j*2,fx-5+j*8,feet-2]);
      else if(pat==='burn')for(let j=0;j<4;j++){let x=fx-12+j*8;poly(g,c,[x,feet-3,x+1,feet-9,x+4,feet-13-sin(a*12+j)*3,x+6,feet-5,x+4,feet-3]);}
      else if(pat==='shock'||pat==='stun'){
        for(let j=0;j<3;j++){const q=a*4+j*2.095,x=fx+cos(q)*13,y=fy-17+sin(q)*4;line(g,'#fff1a8',x-2,y,x+2,y);line(g,'#fff1a8',x,y-2,x,y+2);}
      }
      else for(let j=0;j<3;j++)orbit(g,c,fx-8+j*7,feet-7-a*15-(j%2)*6,2,.9,0);
    }else if(k==='milestone'){
      if(pat==='echo'){
        for(let j=0;j<3;j++){let u=Math.max(0,Math.min(1,(a-.08*j)/.45));if(u>0&&u<1){const x=hx+(fx-hx)*u,y=hand+(fy-hand)*u-sin(u*Math.PI)*7+j*3;poly(g,c,[x-6,y-2,x+1,y-2,x+5,y,x+1,y+2,x-6,y+2,x-2,y]);}}
      }else if(pat==='ring'){orbit(g,c,hx,hand,13+sin(a*Math.PI)*9,1.22,a);orbit(g,cream,hx,hand,12+sin(a*Math.PI)*8,.47,a);}
      else{const r=5+Math.min(1,a/.65)*28;orbit(g,c,fx,fy,r,.78,a);if(a<.8)burst(g,cream,fx,fy,r+4,10,a);}
    }
    if(showLabel&&event.label&&a>.16&&(['enemy','attack','hit','heal','special','synergy','consumable','supply','supply-find'].includes(k)||k==='status'&&['guard','shield','shock','stun','freeze'].includes(pat))){
      const hero=incoming||k==='heal'||pat==='shield'||pat==='guard'||heroPower(event),txt=String(event.label),y=R((hero?ground-52:foe.barY-4)-(reducedMotion?0:a*10)-(i%2)*6);
      g.save();g.globalAlpha=Math.max(0,Math.min(1,(1.12-a)*4));g.textAlign='center';g.font='bold 8px monospace';g.lineWidth=3;g.lineJoin='round';g.strokeStyle='#332e37';
      const x=R(Math.min(g.canvas.width-txt.length*2.5-2,Math.max(txt.length*2.5+2,hero?hx:fx)));
      g.strokeText(txt,x,y);g.fillStyle=incoming?'#ffb6a2':k==='heal'?'#caffac':cream;g.fillText(txt,x,y);g.restore();
    }
  }
  // Lanes stay fixed for a whole wave, including the gaps left by defeated enemies.
  const formations=[
    null,[[.69,.855,1.35]],
    [[.59,.877,1.22],[.83,.77,1.1]],
    [[.53,.878,1.14],[.715,.746,1.02],[.885,.883,1.16]],
    [[.50,.885,1.08],[.62,.746,.99],[.755,.89,1.1],[.89,.738,.99]],
    [[.45,.896,1.02],[.53,.731,.94],[.672,.906,1.10],[.77,.731,.95],[.906,.877,1.03]]
  ];
  const stature={octopus:38,ray:42,ram:34,owl:47,pangolin:30,hare:50,jellyfish:44,dragonfly:50,elk:54,griffin:49,mole:25,dragon:51,mantis:41,turtle:28,scorpion:36,stag:53,snail:32,fox:32,spider:31,axolotl:29,
    beetle:27,boar:32,wolf:33,frog:26,moth:50,bat:43,bird:47,serpent:28,golem:40,wisp:41,crab:25,shroom:33};
  const torsos={octopus:22,ray:20,ram:20,owl:23,pangolin:16,hare:17,jellyfish:29,dragonfly:20,elk:24,griffin:23,mole:15,dragon:23,mantis:22,turtle:13,scorpion:13,stag:22,snail:16,fox:18,spider:16,axolotl:13,
    beetle:15,boar:18,wolf:18,frog:13,moth:21,bat:24,bird:24,serpent:16,golem:24,wisp:21,crab:14,shroom:21};
  function location(e,count,w,h,t,entry,hit,recoil){
    const lane=Math.max(0,Math.min(count-1,e.lane||0)),[ax,ay,scale]=formations[count][lane];
    const compact=count>1?Math.min(1,Math.max(.65,(w+25)/260)):1;
    const size=e.titanId?Math.min(2.05,Math.max(1.65,w/250)):scale*compact*(e.boss?1.18:1),phase=(e.freeze>0?0:t)+lane*.71,near=e.attackProgress>.77&&!(e.stun>0||e.freeze>0);
    let x=w*(e.titanId?.67:ax)+(sin(phase*1.5)*2.5+sin(phase*.65)*2)*(count===1?1.7:.65);
    if(!e.titanId&&t>0&&entry<1){const u=Math.max(0,Math.min(1,1-(entry-.055*lane)/.71));x+=(w*(1-ax)+28)*u*u;}
    if(near)x+=R((e.attackProgress-.77)*13);
    if(hit)x+=sin((hit.age-.16)/.29*Math.PI)*3;
    if(recoil)x-=Math.max(0,1-recoil.age/.3)*6;
    const y=R(h*(e.titanId?.86:ay)),airborne=['bat','bird','moth','wisp','ray','owl','dragonfly','jellyfish'].includes(e.species);
    const hop=airborne?R(sin(phase*3)*2):e.species==='frog'?R(Math.max(0,sin(phase*5))*4):R(Math.abs(sin(phase*5)));
    let arrival=0;
    if(e.titanId&&entry<1&&t>0){
      const u=Math.max(0,1-entry),el=window.Titans.byId(e.titanId).element;
      arrival=R(({leaf:54,fire:-90,frost:-58,storm:-116,stone:90,spirit:0})[el]*u*u);
      if(el==='spirit')x+=R(sin(u*6)*u*w*.22);
    }
    const bodyY=y-hop+arrival,head=e.titanId?79:e.boss?Math.min(63,Math.max(51,(stature[e.species]||34)+11)):(stature[e.species]||32);
    return {x:R(x),y,size,bodyY,center:R(bodyY-(e.titanId?32:(torsos[e.species]||18))*size),barY:R(Math.max(9,bodyY-head*size-9)),e};
  }
  const affinitySigils={
    leaf:['00111','01110','11110','11100','10000'],fire:['00100','00110','10110','11111','01110'],
    frost:['10101','01110','11111','01110','10101'],storm:['00111','01110','11111','00110','01100'],
    stone:['01110','11111','11111','11111','01110'],spirit:['00100','01110','11011','01110','00100']
  };
  function foeGauge(g,z,compact){
    const e=z.e;if(!e.maxHp)return;
    const w=compact?21:27,y=z.barY,x=R(z.x-w/2),hp=Math.max(0,Math.min(1,e.hp/e.maxHp)),charge=Math.max(0,Math.min(1,e.attackProgress||0)),urgent=charge>=.79&&!(e.stun>0||e.freeze>0);
    rect(g,'#282b2e',x-1,y-1,w+2,8);rect(g,'#51654e',x+6,y,w-7,2);rect(g,'#594744',x+6,y+4,w-7,1);
    if(hp>0)rect(g,hp<.3?'#f29579':'#aaed9c',x+6,y,Math.max(1,(w-7)*hp),2);
    if(charge>.01)rect(g,e.stun>0||e.chill>0||e.freeze>0?'#93e6ff':urgent?'#ff8d70':'#edc875',x+6,y+4,Math.max(1,(w-7)*charge),1);
    const sigil=affinitySigils[e.weak],c=elements[e.weak]||'#eed58c';
    if(sigil)sigil.forEach((row,j)=>{for(let i=0;i<row.length;i++)if(row[i]==='1')rect(g,c,x+i,y+j,1,1);});
    if(urgent){
      rect(g,'#4e393c',x+w-2,y-7,5,7);rect(g,'#ffd099',x+w,y-6,1,3);rect(g,'#ffd099',x+w,y-2,1,1);
    }else if(e.freeze>0){
      line(g,'#d1fbff',x+w-2,y-5,x+w+2,y-1);line(g,'#d1fbff',x+w+2,y-5,x+w-2,y-1);line(g,'#d1fbff',x+w,y-6,x+w,y);
    }else if(e.stun>0){
      line(g,'#fff1a8',x+w-2,y-3,x+w+2,y-3);line(g,'#fff1a8',x+w,y-5,x+w,y-1);
    }
  }

  const cameras=new WeakMap();
  function frontierAir(g,p,r,t,d,w,h,reduced){
    if(r<20)return;const time=reduced?0:t;
    // Small, bounded ambient signatures: drifting ash, snow, petals, motes or
    // a sheet of rain. Geometry remains independent of simulation randomness.
    const snow=[22,28,33].includes(r),ash=[21,27].includes(r),petal=[26,31,32].includes(r),storm=[23,29].includes(r);
    const count=reduced?6:storm?18:12;
    for(let i=0;i<count;i++){
      const x=((i*79-d*.2+time*(snow?-3:petal?4:1))%(w+20)+w+20)%(w+20)-10;
      const y=(i*37+time*(snow?8:storm?31:ash?-6:2)+h*4)%(h*.72);
      if(storm)line(g,p.far,x,y,x-3,y+6);
      else if(snow){rect(g,i%3?p.light:p.accent,x,y,1,1);if(i%4===0){line(g,p.light,x-1,y,x+1,y);line(g,p.light,x,y-1,x,y+1);}}
      else if(petal){poly(g,i%3?p.leafTop:p.accent,[x-2,y,x,y-2,x+3,y,x,y+2]);}
      else rect(g,i%4?p.accent:p.light,x,y,1,i%3?1:2);
    }
    if(storm&&!reduced&&sin(time*.61+r)>.997){g.save();g.globalAlpha=.14;rect(g,p.light,0,0,w,h*.72);g.restore();line(g,p.light,w*.8,4,w*.76,20,2);line(g,p.light,w*.76,20,w*.81,25,2);line(g,p.light,w*.81,25,w*.75,43,2);}
  }
  function regionIndex(index){
    const n=Math.min(palettes.length,window.Catalog?.regions?.length||palettes.length);
    return ((floor(index||0)%n)+n)%n;
  }
  function draw(canvas,view){
    const v=view||{},idx=regionIndex(v.region);
    const width=canvas.clientWidth||544,height=canvas.clientHeight||width/2.5,ratio=width/height;
    // Keep the pixel size and actors proportional, with a tighter camera on square or portrait displays.
    const W=Math.min(690,Math.max(165,R(ratio*236))),h=Math.max(1,R(W/ratio));
    const t=v.reducedMotion?0:v.time||0,d=v.reducedMotion?0:v.distance||0,p=palettes[idx];
    if(canvas.width!==W||canvas.height!==h){canvas.width=W;canvas.height=h;}
    if(!cache||cache.w!==W||cache.h!==h||cache.region!==idx){
      previousScene=cache&&cache.w===W&&cache.h===h&&cache.region!==idx&&t>0?{art:cache,since:t}:null;
      cache=buildScene(W,h,idx);
    }
    const g=canvas.getContext('2d');g.imageSmoothingEnabled=false;
    landscape(g,cache,d,t,v.reducedMotion);
    let blend=0;
    if(previousScene){
      const age=t-previousScene.since;
      if(age>=0&&age<.62){blend=1-age/.62;g.save();g.globalAlpha=blend;landscape(g,previousScene.art,d);g.restore();}
      else previousScene=null;
    }
    for(let i=0;i<15;i++){
      let xx=((i*137+sin(i*9+t*.45)*5+t*(idx===2?5:1.75)-d*.4)%(W+14)+W+14)%(W+14)-7;
      let yy;
      if(idx===2) yy=(9+i*23+t*9)%(cache.roadY-5);
      else yy=h*.27+((i*19)%R(h*.47))+sin(t*.7+i)*4;
      if(sin(i*9+t*.73)>.10)rect(g,p.light,xx,yy,i%4===0?2:1,1);
    }
    frontierAir(g,p,idx,t,d,W,h,v.reducedMotion);
    const effects=v.effects||[];
    const foes=(v.phase==='fight'||v.phase==='dead')?(v.enemies||[v.enemy].filter(Boolean)):[];
    const ex=R(W*(v.enemyX??.69)),ground=R(h*.85);
    let camera=cameras.get(canvas);
    if(!camera||t<camera.clock||v.round<camera.round){
      camera={clock:t,round:v.round,count:1,entry:-10,hadFoes:foes.length>0,slots:new Map(),loot:new WeakMap(),
        hero:(v.heroX??.3)-(foes.length>1?.085:0),last:null};
      cameras.set(canvas,camera);
    }
    if(camera.round!==v.round){camera.round=v.round;camera.count=1;camera.hadFoes=false;}
    if(!camera.hadFoes&&foes.length)camera.entry=t;
    camera.hadFoes=foes.length>0;
    camera.count=Math.max(camera.count,Math.min(5,v.waveSize||0),Math.min(5,foes.length),...foes.map(e=>Math.min(5,1+(e.lane||0))));
    const count=camera.count,entry=foes.length?(v.encounterAge??(t-camera.entry)):1;
    const targetFraction=(v.heroX??.30)-(foes.length>0&&count>1?.085:0);
    camera.hero+=(targetFraction-camera.hero)*(t===0?1:Math.min(1,Math.max(0,t-camera.clock)*6));
    camera.clock=t;
    const attack=effects.find(a=>a.kind==='attack'&&a.age<.21),impact=effects.find(a=>a.kind==='enemy'&&a.age>.15&&a.age<.43);
    const heroX=R(W*camera.hero)+(attack?R(sin(attack.age/.21*Math.PI)*3):0)-(impact?2:0)+R(sin(t*.96)*2+sin(t*.37)*3);
    const k=count>2?1.25:1.38;
    const live=foes.map((e,index)=>{
      const uid=e.uid??(v.round+'-'+index),actor=e.lane===undefined?{...e,lane:index}:e;
      const hits=effects.find(a=>a.kind==='attack'&&a.age>.16&&a.age<.45&&(a.targetUid===uid||(foes.length===1&&!a.targetUid)));
      const swing=effects.find(a=>a.kind==='enemy'&&a.age<.30&&(a.sourceUid===uid||(foes.length===1&&!a.sourceUid)));
      const z=location(actor,count,W,h,t,entry,hits,swing);
      camera.slots.set(uid,z);camera.last=z;return z;
    });
    while(camera.slots.size>36)camera.slots.delete(camera.slots.keys().next().value);
    const titan=live.find(z=>z.e.titanId);
    if(titan)window.EpicArt?.stage(g,titan,entry,v.reducedMotion);
    const running=v.phase==='walk'||v.phase==='fight',stride=attack&&running?'cast':running?'walk':v.phase;
    if(running&&t>0){
      for(let i=0;i<3;i++){const a=(t*1.9+i/3)%1;if(a>.76)continue;
        rect(g,a<.35?p.road:p.roadHi,heroX-8-a*20,ground+1-sin(a*Math.PI)*5,2,1);
      }
    }
    oval(g,mix(p.road,p.earth,.42),heroX-1,ground+1,15,3);oval(g,mix(p.road,p.earth,.26),heroX-1,ground+2,19,2);
    if(v.heroShield>0){g.save();g.globalAlpha=.34;orbit(g,'#b8e4bd',heroX,ground-23,25,1.2,0,2);g.restore();for(let j=0;j<3;j++){const q=(v.reducedMotion?0:t*.8)+j*2.095;rect(g,'#d9f0bd',heroX+cos(q)*25,ground-23+sin(q)*29,2,2);}}
    const equippedElements=[...new Set((v.equipped||[]).map(it=>window.Catalog?.items[it.id]?.element).filter(Boolean))];
    if(equippedElements.length>1&&v.phase!=='dead')for(let j=0;j<equippedElements.length;j++){let q=(v.reducedMotion?0:t*.46)+j*Math.PI*2/equippedElements.length;rect(g,elements[equippedElements[j]],heroX+cos(q)*17,ground+sin(q)*3,2,1);}
    // Draw at most twelve allies; the simulation retains every capped summon.
    // Their stable positions and element palettes keep crowded Mythic builds readable.
    if(v.phase!=='dead')for(const [i,ally] of (v.companions||[]).slice(0,12).entries()){
      const clock=v.reducedMotion?0:t,stone=ally.id==='colossus',spirit=ally.element==='spirit',x=heroX-16-(i%4)*11+(i>3?37:0),y=ground-((i/4)|0)*12-2-sin(clock*2.6+i)*2,color=elements[ally.element]||elements.leaf;
      g.save();g.globalAlpha=spirit?.65:.95;
      oval(g,mix(p.road,p.earth,.3),x,ground+1,stone?12:6,2);
      if(stone){poly(g,'#817d70',[x-10,y,x-12,y-20,x-7,y-29,x+5,y-31,x+11,y-19,x+9,y]);rect(g,'#e6cf98',x-6,y-23,4,3);rect(g,'#e6cf98',x+2,y-23,4,3);line(g,color,x-3,y-17,x+4,y-8,2);}
      else if(spirit){poly(g,color,[x-6,y,x-6,y-12,x-3,y-17,x+3,y-17,x+6,y-12,x+6,y,x+2,y-3,x,y+1,x-2,y-3]);rect(g,'#fff0ff',x-3,y-12,2,2);rect(g,'#fff0ff',x+2,y-12,2,2);}
      else{line(g,'#4a8050',x,y,x,y-12,3);poly(g,color,[x,y-8,x-8,y-13,x-6,y-17,x,y-13,x+5,y-20,x+9,y-17,x+4,y-10]);rect(g,'#f2ffd4',x-2,y-14,2,2);}
      if(ally.timer<.3&&!v.reducedMotion)orbit(g,color,x,y-10,8,.65,clock);
      g.restore();
    }
    if(v.phase!=='dead')window.EpicArt?.ancientAura(g,v.equipped||[],heroX,ground,t,v.reducedMotion);
    if(v.phase==='dead'){
      g.save();g.translate(heroX,ground-5);g.rotate(-Math.PI/2);place(g,'monkey',null,t,'dead',false,-17,3,k);g.restore();
    }else place(g,'monkey',null,t,stride||'walk',false,heroX,ground,k);
    if(v.phase!=='dead')window.EpicArt?.ancientAura(g,v.equipped||[],heroX,ground,t,v.reducedMotion,true);
    if(v.heldId&&v.phase!=='dead'&&window.ItemArt?.sprite){
      const art=window.ItemArt.held?.(v.heldId),sprite=window.ItemArt.sprite(v.heldId),item=window.Catalog?.items[v.heldId];
      if(sprite&&item){
        const frame=(floor(t*(running?9:6))%8)*Math.PI/4;
        const swing=stride==='cast'?4:running?R(sin(frame)*4):0;
        const bob=running?Math.abs(R(sin(frame)*1.65)):0;
        const handX=R(heroX+(8+swing)*k),handY=R(ground-(15+bob)*k);
        const level=v.heldLevel||1,color=elements[item.element],clock=v.reducedMotion?0:t;
        g.save();g.translate(handX,handY);
        const slash=attack?sin(Math.min(1,attack.age/.24)*Math.PI):0;
        const angle=v.reducedMotion?0:slash*(art?.family==='ranged'?.18:.68)+sin(clock*2)*.035;
        g.rotate(angle);
        if(art){
          const cx=10,cy=-22;
          relicGlow(g,item.rarity,cx,cy,28,clock);
          if(item.rarity!=='common'||level>=3){g.save();g.globalAlpha=.13;oval(g,color,cx,cy,15,19);g.restore();}
          if(slash>.1&&!v.reducedMotion&&art.family==='blade'){g.save();g.globalAlpha=.19;g.rotate(-.13);g.drawImage(art.canvas,-art.grip.x,-art.grip.y);g.restore();}
          g.drawImage(art.canvas,-art.grip.x,-art.grip.y);
          const sockets=level>=10?3:level>=5?2:level>=3?1:0;
          for(let q=0;q<sockets;q++){rect(g,'#252a32',2-q*2,-7+q*5,4,4);rect(g,q===2?'#fff0ae':color,3-q*2,-6+q*5,2,2);}
          const tierRank=Math.max(0,['common','uncommon','rare','epic','mythic','ancient'].indexOf(item.rarity));
          if(!v.reducedMotion&&tierRank)for(let q=0;q<tierRank;q++){const a=clock*1.7+q*Math.PI*2/tierRank,x=cx+cos(a)*13,y=cy+sin(a)*17;rect(g,q%2?'#fff4d1':window.Catalog.rarities[item.rarity].color,x,y,1,2);}
          if(item.special){line(g,color,3,-8,7,-8);line(g,'#fff0c1',5,-10,5,-6);}
        }else g.drawImage(sprite,-5,-20,25,25);
        g.restore();
        rect(g,'#533b36',handX-1,handY+1,3,2);rect(g,'#f4ba7b',handX-2,handY-1,4,2);
      }
    }
    const killed=effects.filter(ev=>ev.kind==='kill'&&ev.age<.6),ghosts=[];
    const fallenWaveSize=Math.min(5,Math.max(count,...killed.map(ev=>(ev.lane??ev.enemy?.lane??0)+1)));
    for(const ev of killed){
      const e=ev.enemy||v.defeated||camera.last?.e;if(!e)continue;
      const uid=ev.targetUid??e.uid;
      const saved=camera.slots.get(uid);
      const z=saved||location(e,fallenWaveSize,W,h,t,1);
      if(!saved&&uid!==undefined)camera.slots.set(uid,z);
      ghosts.push({...z,e,age:ev.age});camera.last=z;
    }
    // Depth sort keeps rear ranks behind the nearer bodies; gauges are drawn in a separate pass.
    const bodies=[...ghosts,...live].sort((a,b)=>a.y-b.y);
    for(const z of bodies){
      const e=z.e,x=z.x,y=z.y,phase=(e.freeze>0?0:t)+(e.lane||0)*.71;
      if(z.age!==undefined){
        const u=z.age/.6;g.save();g.globalAlpha=1-u;g.translate(R(x+u*12),y);g.rotate(u*.65);
        if(e.titanId)window.EpicArt?.boss(g,{...z,x:0,bodyY:R(u*2)},phase,v.reducedMotion);else place(g,e.species,e.color,phase,'enemy',e.boss,0,R(u*2),z.size);g.restore();
        if(u<.85)burst(g,p.light,x,z.center,5+u*14,7,u);
        continue;
      }
      oval(g,mix(p.road,p.earth,.38),x,y+1,Math.max(8,13*z.size),2);
      if(e.attackProgress>.79&&!(e.stun>0||e.freeze>0))orbit(g,'#c36a50',x,y+1,12*z.size+(e.attackProgress-.79)*12,.18,0);
      if(e.titanId){window.EpicArt?.bossAura(g,z,t,v.reducedMotion);window.EpicArt?.boss(g,z,t,v.reducedMotion);}
      else place(g,e.species,e.color,phase,'enemy',e.boss,x,z.bodyY,z.size);
      afflictionAura(g,z,t,v.reducedMotion);
      statusAura(g,z,t,v.reducedMotion);
    }
    scroll(g,cache.front,d*1.13);
    if(v.phase!=='dead')heroAilmentArt(g,v.heroAilments,heroX,ground,t,v.reducedMotion);
    if(blend){g.save();g.globalAlpha=blend;scroll(g,previousScene.art.front,d*1.13);g.restore();}
    const fallback=live[0]||camera.last||{x:ex,y:ground,center:ground-21,barY:ground-46};
    // Preserve every individual drop in a crowded frame, even when later attacks have filled the FX budget.
    const visibleEffects=effects.length>62?effects.filter((ev,i)=>ev.kind==='loot'||i>=effects.length-62):effects;
    const labelCounts=new Map(),labels=new Set();
    for(let i=visibleEffects.length-1;i>=0;i--){
      const ev=visibleEffects[i];if(!(ev.age>.16&&ev.label&&(['attack','hit','enemy','heal','special','synergy','consumable','supply','supply-find'].includes(ev.kind)||ev.kind==='status'&&['guard','shield','shock','stun','freeze'].includes(ev.pattern))))continue;
      const key=ev.kind==='enemy'||ev.kind==='heal'||ev.pattern==='shield'||ev.pattern==='guard'||heroPower(ev)?'pip':ev.targetUid??'foe',n=labelCounts.get(key)||0;
      if(n<(count>2?1:2)){labels.add(i);labelCounts.set(key,n+1);}
    }
    let firstBolt=null;
    // The impact layer has its own small budget independent of the combat event
    // count. Every hit still resolves, even during a formation-wide combo.
    const sparkEvents=new Set(visibleEffects.filter(ev=>impactKinds.has(ev.kind)).slice(-16));
    visibleEffects.forEach((ev,i)=>{
      const uid=ev.kind==='enemy'||ev.kind==='heal'?(ev.sourceUid??ev.targetUid):ev.targetUid;
      let z=camera.slots.get(uid);
      if(!z&&(ev.lane!==undefined||ev.enemyId!==undefined)){
        const match=f=>(ev.lane===undefined||ev.lane===f.e.lane)&&(ev.enemyId===undefined||ev.enemyId===f.e.id);
        z=ghosts.find(match)||live.find(match);
      }
      if(ev.kind==='loot'){
        z=camera.loot.get(ev)||z||camera.last||fallback;
        camera.loot.set(ev,z);
      }else z=z||fallback;
      if(ev.kind==='synergy'&&ev.pattern==='bramble_circuit')circuitBranches(g,ev,z,camera.slots,v.reducedMotion);
      const fork=ev.kind==='ability'&&ev.pattern==='forked_sky';
      const chain=fork&&firstBolt&&Math.abs(firstBolt.age-ev.age)<.002&&firstBolt.z!==z?firstBolt.z:null;
      if(ev.kind==='boss'||ev.kind==='ancient')window.EpicArt?.cast(g,ev,heroX,ground,z,v.reducedMotion);
      else cast(g,ev,heroX,ground,z,i,labels.has(i),chain,v.reducedMotion);
      if(sparkEvents.has(ev))impactSparks(g,ev,heroX,ground,z,v.reducedMotion);
      if(fork)firstBolt={age:ev.age,z};
    });
    for(const z of live)foeGauge(g,z,count>2||W<210);
    if(titan)window.EpicArt?.telegraph(g,titan,heroX,ground);

  }
  function portrait(canvas,species,color,boss=false,titanId=null){
    canvas.width=64;canvas.height=64;
    const g=canvas.getContext('2d');g.clearRect(0,0,64,64);g.imageSmoothingEnabled=false;
    if(titanId)window.EpicArt?.boss(g,{x:32,bodyY:62,size:.8,e:{species,color,titanId,titan:{phase:1}}},0,true);
    else place(g,species,color,0,'enemy',boss,33,boss?59:54,boss?.93:1);
  }
  function regionPortrait(canvas,index){
    canvas.width=368;canvas.height=136;
    const scene=buildScene(canvas.width,canvas.height,regionIndex(index)),g=canvas.getContext('2d');
    g.imageSmoothingEnabled=false;landscape(g,scene,12);scroll(g,scene.front,14);
  }
  window.WorldArt={draw,portrait,regionPortrait};
})();
