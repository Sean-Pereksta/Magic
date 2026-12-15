// A small articulated model kit. One instance buffer per primitive, shared by the
// entire visible village and its inhabitants. No per-actor materials or mixers.
import * as T from './three.module.js';

const { sin, cos, PI } = Math, Q = PI / 2, sides = [-1, 1];
const ink = 0x251d29, cream = 0xffedc0, brass = 0xe8aa50, gold = 0xffda78;
const wood = 0x995234, pine = 0xcd8551, oak = 0x60372c, slate = 0x394b5d;
const iron = 0x6f8991, teal = 0x208682, ruby = 0xb73436, blue = 0x507ab7;
const pink = 0xee9387, white = 0xfff8df, moss = 0x558344, violet = 0x774787;
const scarves = [0x18c4bb, 0xff8840, 0x768bfc, 0xf55991];
const flash = (now, then, length) => then == null || now < then ? 0 : Math.max(0, 1 - (now - then) / length);
const seed = id => {
  let h=0;
  for(let i=0; i<id.length; i++) h = (h * 31 + id.charCodeAt(i)) | 0;
  return (h & 255) * 0.053;
};

function primitives() {
  const kit = {
    block: new T.BoxGeometry(),
    ball: new T.IcosahedronGeometry(.5, 1),
    face: new T.IcosahedronGeometry(.5, 3),
    bead: new T.IcosahedronGeometry(.5),
    tube: new T.CylinderGeometry(.5, .5, 1, 10),
    tip: new T.ConeGeometry(.5, 1, 7),
    cap: new T.ConeGeometry(.5, 1, 4).rotateY(PI / 4).scale(Math.SQRT2, 1, Math.SQRT2),
    ring: new T.TorusGeometry(.425, .075, 4, 12).rotateX(Q),
    lamp: new T.IcosahedronGeometry(.5, 1),
    shade: new T.CircleGeometry(.5, 14).rotateX(-Q)
  };
  // A gentle local value gradient keeps forms readable in flat ambient light.
  for (const [key, g] of Object.entries(kit)) {
    if (key === 'lamp' || key === 'shade') continue;
    const p = g.attributes.position, c = [];
    for (let i = 0; i < p.count; i++) {
      const value = .82 + p.getY(i)*.34;
      c.push(value, value, .12+.88*value);
    }
    g.setAttribute('color', new T.Float32BufferAttribute(c, 3));
  }
  return kit;
}

export class ModelBatch {
  constructor(scene) {
    this.scene = scene;
    this.geos = primitives();
    this.lit = new T.MeshLambertMaterial({vertexColors:true});
    this.light = new T.MeshBasicMaterial({toneMapped:false});
    this.shade = new T.MeshBasicMaterial({transparent:true, opacity:.32, depthWrite:false});
    this.ghost = new T.MeshBasicMaterial({transparent:true, opacity:.48, depthWrite:false});
    this.pool = new Map();
    this.frames = Array.from({length:18}, () => new T.Matrix4());
    this.m = new T.Matrix4();
    this.euler = new T.Euler(0, 0, 0, 'YXZ');
    this.scale = new T.Vector3();
    this.palette = new Map();
    this.mix = new T.Color();
    this.hitColor = new T.Color(0xff8055);
  }
  dispose() {
    for (const mesh of this.pool.values()) { this.scene.remove(mesh); mesh.dispose(); }
    this.pool.clear();
    for (const geo of Object.values(this.geos)) geo.dispose();
    for (const mat of [this.lit,this.light,this.shade,this.ghost]) mat.dispose();
  }
  begin(timeMs, reducedMotion=false, low=false) {
    this.ms = timeMs;
    this.t = reducedMotion ? 0 : timeMs * .001;
    this.calm = reducedMotion;
    this.low = low;
    for (const mesh of this.pool.values()) mesh.count = 0;
  }
  end() {
    for (const mesh of this.pool.values()) {
      mesh.visible = mesh.count > 0;
      if (!mesh.visible) continue;
      mesh.instanceMatrix.needsUpdate = true;
      mesh.instanceColor.needsUpdate = true;
    }
  }
  grow(key, kind, prev) {
    const material = this.preview ? this.ghost : kind === 'lamp' ? this.light : kind === 'shade' ? this.shade : this.lit;
    const mesh = new T.InstancedMesh(this.geos[kind], material, prev ? prev.count*2 : 64);
    mesh.instanceMatrix.setUsage(T.DynamicDrawUsage);
    mesh.setColorAt(0, this.hitColor);
    mesh.instanceColor.setUsage(T.DynamicDrawUsage);
    mesh.count = prev?.count || 0;
    if (prev) {
      mesh.instanceMatrix.array.set(prev.instanceMatrix.array);
      mesh.instanceColor.array.set(prev.instanceColor.array);
      this.scene.remove(prev);
      prev.dispose();
    }
    mesh.frustumCulled = false; // Caller already selects visible entities.
    mesh.castShadow = mesh.receiveShadow = material === this.lit;
    this.pool.set(key, mesh);
    this.scene.add(mesh);
    return mesh;
  }
  // Position, dimensions, roll around Z, pitch around X, yaw around Y.
  frame(x,y,z,w,h,d,roll,pitch,yaw) {
    const m = this.m;
    if (roll || pitch || yaw) m.makeRotationFromEuler(this.euler.set(pitch, yaw, roll)).scale(this.scale.set(w,h,d));
    else m.makeScale(w,h,d);
    return m.setPosition(x,y,z).premultiply(this.frames[this.depth]);
  }
  push(x,y,z,roll=0,pitch=0,yaw=0,s=1) {
    this.frames[this.depth+1].copy(this.frame(x,y,z,s,s,s,roll,pitch,yaw));
    this.depth++;
  }
  pop() { this.depth--; }
  part(kind, color, x,y,z,w,h,d,roll=0,pitch=0,yaw=0) {
    const key = this.preview ? 'ghost-' + kind : kind;
    let mesh = this.pool.get(key);
    if (!mesh || mesh.count === mesh.instanceMatrix.count) mesh = this.grow(key,kind,mesh);
    const tint = this.preview === true ? color : this.preview || color;
    let c = this.palette.get(tint);
    if (!c) { c = new T.Color(tint); this.palette.set(tint,c); }
    if (this.hit && !this.preview && kind !== 'shade') c = this.mix.copy(c).lerp(this.hitColor,this.hit*.75);
    mesh.setMatrixAt(mesh.count, this.frame(x,y,z,w,h,d,roll,pitch,yaw));
    mesh.setColorAt(mesh.count++, c);
  }
  box(c,x,y,z,w,h,d,r=0,p=0,a=0) { this.part('block',c,x,y,z,w,h,d,r,p,a); }
  oval(c,x,y,z,w,h,d,r=0,p=0,a=0) { this.part(this.lite ? 'bead':'ball',c,x,y,z,w,h,d,r,p,a); }
  pin(c,x,y,z,w,h,d=w,r=0,p=0,a=0) { this.part('tube',c,x,y,z,w,h,d,r,p,a); }
  cone(c,x,y,z,w,h,d=w,r=0,p=0,a=0) { this.part('tip',c,x,y,z,w,h,d,r,p,a); }
  glow(c,x,y,z,w,h=w,d=w) { this.part('lamp',c,x,y,z,w,h,d); }
  hoop(c,x,y,z,w,h=w,d=w,r=0,p=0) { this.part('ring',c,x,y,z,w,h,d,r,p); }
  draw(e, category, o={}) {
    const type = category === 'mouse' ? 'mouse' : e.type;
    const building = category === 'building', big = type === 'cat';
    const facing = o.facing ?? e.facing ?? 0;
    const dead = o.dead ?? (e.hp <= 0 ? 1 : 0);
    const size = (o.scale ?? 1) * (building ? 1-.67*dead : 1-.22*dead);
    this.lite = this.low && !big && category !== 'mouse';
    this.close = !this.low && (big || category === 'mouse');
    // Foreground cutaways share the ghost batch but retain their own colors.
    this.preview = o.ghost ? (o.ghost === 'invalid' ? 0xfa6758 : 0x62ebbc) : !!o.occluded;
    this.hit = flash(this.ms,e.lastHitAt,180);
    this.fire = flash(this.ms,e.lastAttackAt,260);
    this.wind = e.windupUntil > this.ms;
    this.depth = 0;
    this.frames[0].makeTranslation(o.x ?? e.x ?? 0,o.y ?? 0,o.z ?? e.y ?? 0);
    this.push(0,0,0,0,0,building ? 0 : -facing,size);
    const phase = seed(String(e.id || ''));
    const t = this.t;
    const airborne = category === 'mouse' && (e.climbPhase === 'up' || e.climbPhase === 'down');
    if (!this.preview && !airborne) {
      const w = big ? 2.02 : building ? 1.1 : category === 'cheese' ? .52 : .89;
      this.part('shade',0x100b22,0,.018,0,w,1,w*(building?1:.7));
    }
    if (dead) this.push(0,dead*(big ? .4 : .17),0,0,dead*Q);
    if (category === 'cheese') {
      this.push(0,.24+.052*sin(t*2.8+phase),0,0,0,t+phase);
      this.pin(0xff9b23,0,0,0,.47,.205);
      this.pin(gold,0,.109,0,.46,.03);
      this.pin(0xcb6623,.075,.125,.06,.08,.01);
      this.pin(0xcb6623,-.11,.125,-.04,.10,.01);
      this.glow(cream,0,.21,0,.05,.08,.05);
      return;
    }
    if (building) return this.building(e, facing, o.links || [], phase, o.open);
    const speed = Math.min(1,Math.hypot(e.vx||0,e.vy||0)*.7);
    const move = this.calm ? 0 : speed;
    const cycle = t*(big ? 7.5 : 13)+phase;
    const attack = this.calm ? 0 : this.fire;
    this.push(attack*.15-this.hit*.055,0,0);
    if (big) this.cat(e,move,cycle,attack);
    else if (type === 'vulture') this.bird(move,cycle,attack);
    else if (type === 'flea') this.flea(cycle);
    else if (type === 'ox') this.ox(move,cycle,attack);
    else this.rodent(type,category,move,cycle,attack,e,o.color || scarves[e.color] || scarves[0]);
  }

  cat(e,move,cycle,attack) {
    // Broad charcoal tabby, amber eyes, copper collar, white socks and bib.
    const fur = 0x53444a, stripe = 0x2a2534, high = 0x80615a;
    const raging = e.enraged || e.hp < .2*e.maxHp;
    const focus = this.wind || ['stalking','tracking','ambushing'].includes(e.intent);
    const duck = focus ? .19 : 0;
    const t=this.t, bounce = move*.045*sin(cycle*2), breath = .025*sin(t*2.8);
    const lift = e.lastAttackKind === 'pounce' ? sin(attack*PI)*.46 : 0;
    this.push(0,lift,0,0,0,e.lastAttackKind === 'tail-sweep' ? sin(attack*PI)*1.12 : 0);
    for (const j of sides) for (const s of sides) {
      const stride = s*j*move;
      const rake = j>0 && s>0 ? attack : 0;
      const foot = .09 + Math.max(0,cos(cycle)*stride)*.17 + rake*.46;
      const x = j*.46 + stride*.21*sin(cycle) + rake*.49;
      this.oval(fur,j*.47,.49+bounce-duck*.45+.055*stride*cos(cycle),s*.207,.4,.64-duck,.27,.15+stride*.2*sin(cycle));
      this.oval(fur,(x+j*.45)*.5,.26+foot*.5-duck*.3,s*.21,.2,.41-duck*.4,.21,j*.06+stride*.45*sin(cycle)+rake*.97);
      this.oval(cream,x+.05,foot,s*.21,.31,.17,.235);
      if (rake>.22) for (let i=-1; i<=1; i++) this.cone(white,x+.23,foot,s*.21+i*.06,.05,.15,.045,-Q);
    }
    this.push(0,.63+bounce-duck*.58,0,-.03-duck*.5);
    this.oval(fur,0,0,0,1.55,.72+breath,.74);
    this.oval(fur,-.46,.056,0,.84,.78,.78);
    this.oval(cream,.52,.025,0,.5,.67,.58,.18);
    for (let i=-2; i<=2; i++) {
      this.oval(stripe,i*.205,.27-.034*i,0,.091,.22,.59,.25);
      for (const s of sides) this.cone(stripe,i*.204,.10,s*.335,.106,.31,.09,PI+.27, s*.14);
    }
    // Tapered segmented tail. Each joint inherits the preceding bend.
    this.push(-.69,.13,0, -.14);
    for(let i=0;i<8;i++) {
      const width=.18-i*.006;
      this.push(i?-.156:0,0,0,-.15+.1*cos(t*2+i*.65),0,sin(t*2.1-i*.55)*.21);
      this.oval(i===7?cream:i%2?stripe:fur,-.072,0,0,.25,width,width);
    }
    this.depth -= 9;
    const sniff=e.intent==='listening' || e.intent==='tracking';
    this.push(.67,.3+breath-duck*.2+attack*.12,0,-.18+attack*.4-(sniff ? .265:0),0,move||focus?0:.13*sin(t*1.7));
    this.pin(raging?ruby:0x962e30,-.05,-.16,0,.73,.14,.74,-.4);
    this.glow(brass,.29,-.35,0,.17);
    this.part('face',fur,.057,.14,0,.83,.78,.92);
    this.part('face',high,.21,.18,0,.56,.64,.84);
    this.oval(cream,.34,-.065,0,.42,.25,.43);
    const blink = t % 4.4 > 4.24;
    for (const s of sides) {
      const tilt = s*(.27+(focus ? .45:0)+.085*sin(t*4+s));
      this.cone(stripe,-.03,.52,s*.304,.36,.54,.38,.14,tilt);
      this.cone(0xe48b77,.056,.52,s*.32,.23,.39,.27,.14,tilt);
      this.oval(cream,.408,.008,s*.106,.305,.237,.234);
      this.oval(ink,.38,.22,s*.232,.194,blink ? .06:.24,.233,0,0,-s*.46);
      if (!blink) {
        const look=move||focus?0:.021*sin(t*2.1);
        this.glow(raging?0xff5731:0xffd046,.414,.223,s*.255,.163,.193,.177);
        this.oval(ink,.47,.225,s*.277+look,.059,.175,focus ? .088:.055);
        this.glow(white,.491,.274,s*.292+look,.035);
      }
      if(this.close) {
        for(let j=0;j<4;j++) {
          const h=.01+j*.056;
          this.cone(j%2?fur:stripe,.019+j*.036,h,s*.426,.105,.235,.097,1.24,s*.44);
          this.cone(j%2?fur:high,.031+j*.061,.387+j*.012,s*.114,.076,.183,.069,1.1);
        }
        this.oval(high,.206,.282,s*.374,.259,.027,.049,.23,-s*.3,-s*.4);
      }
      this.oval(stripe,.345,.346,s*.22,.172,.074,.32,0,-s*.31,-s*.39);
      for(let i=0;i<3;i++) {
        this.box(cream,.48,-.024+i*.036,s*.319,.012,.012,.395,0,s*(i-1)*.16,s*.34);
        this.oval(stripe,.024+.09*i,.50-.036*i,s*.117,.136,.112,.072,-.34);
      }
      if (this.wind || attack>.1) this.cone(white,.432,-.131,s*.139,.064,.126,.057,PI);
      if (e.hp < e.maxHp*.52) this.box(ruby,.045,.117,s*.457,.21,.022,.031,-.63);
    }
    this.cone(0x9a474a,.55,.086,0,.14,.099,.16,PI);
    if (this.wind && e.attackKind === 'roar') this.oval(ink,.457,-.16,0,.208,.205,.29);
  }

  bird(move,c,attack) {
    this.push(0,.76+.104*cos(c*.4)-attack*.34,0,-attack*.4);
    this.oval(slate,0,0,0,.64,.33,.32);
    this.oval(cream,.219,.083,0,.26,.34,.37);
    this.oval(pink,.33,.15,0,.23,.236,.21);
    this.cone(brass,.48,.12,0,.145,.21,.16,-Q-.19);
    for (const s of sides) {
      this.oval(ink,.38,.165,s*.083,.068,.074,.06);
      this.push(0,0,s*.09,0,s*sin(c*.53)*(.47+.15*move));
      for (let i=0;i<5;i++) this.oval(i%2?ink:slate,.125-i*.096,0,s*(.31-i*.015),.17,.093,.58-i*.023,0,0,-s*i*.087);
      this.pop();
    }
  }
  flea(c) {
    this.push(0,.147+.24*Math.abs(sin(c*.55)),0,-.36,0,0,.79);
    this.oval(violet,-.064,.012,0,.338,.264,.227);
    this.oval(ink,.111,.016,0,.175,.19,.19);
    for (const s of sides) {
      this.glow(0x9ff5e9,.151,.05,s*.071,.077);
      for (let i=-1;i<=1;i++) this.pin(0x624583,i*.094,-.054,s*.12,.035,.246,.035,i*.64,-s*.6);
    }
  }
  ox(move,c,attack) {
    this.oval(oak,-.05,.475,0,1.06,.686,.61);
    this.oval(wood,.2,.61,0,.53,.57,.69);
    this.hoop(brass,.2,.566,0,.77,.8,.77,Q);
    for (const s of sides) for(const j of sides) {
      const step = s*j*move;
      this.oval(oak,.32*j,.273,.196*s,.19,.43,.184,.47*step*sin(c));
      this.pin(ink,.32*j+.085*step*sin(c),.084+Math.max(0,step*cos(c))*.1,.196*s,.175,.147);
    }
    this.push(.422,.55-attack*.165,0,this.wind?-.55:0);
    this.oval(wood,0,0,0,.5,.49,.54);
    this.oval(pine,.189,-.111,0,.28,.236,.37);
    for(const s of sides) {
      this.cone(cream,.063,.19,s*.294,.17,.43,.14,-.29,s*.81);
      this.glow(gold,.135,.039,s*.202,.085);
      this.oval(ink,.294,-.12,s*.08,.068,.043,.046);
    }
  }
  rodent(type,category,move,cycle,attack,e,color) {
    const mouse=category==='mouse', ally=category==='ally', friendly=mouse||ally;
    const rabbit=ally&&['rabbit','ranger','captainrabbit','guardian'].includes(type);
    const rat=!friendly, king=type==='king', hush = !!e.sneak || this.wind;
    const captain=type==='captain'||type==='captainrabbit';
    const prickles=type==='hedgehog', bushy=type==='squirrel';
    const armored=type==='armored'||type==='guardian';
    const fur=COATS[type] || (rabbit ? 0xf2d2ac : friendly ? 0xc8906f : 0x735d68);
    const pale=friendly?cream:0xd8a599;
    const accent=mouse?color:ally?teal:ruby;
    const size=king?1.36:captain||armored?1.17:mouse?1.06:type==='runner' ? .79:1;
    // Climbing is tied to the actual traversal, not the walk clock. The
    // forepaws trade grips, then both pull down as the hips clear the lip.
    const phase = mouse && !this.calm && e.climbPhase;
    const p = phase ? Math.min(1,Math.max(0,e.climbProgress || 0)) : 0;
    const up = phase === 'up';
    const grip = up ? Math.min(1,p*6,Math.max(0,(.81-p)*5)) : 0;
    const crest = up && p>.52 ? sin(PI*(p-.52)/.48) : 0;
    const drop = phase === 'down' ? sin(PI*p) : 0;
    const land = phase === 'land' ? sin(PI*p)*(1.35-.85*p) : 0;
    const stroke = up ? cos(PI*(p-.18)*3.4) : 0;
    const balance = Math.max(grip,crest,drop,land);
    const gait = move*(1-balance);
    const bounce=gait*Math.max(0,sin(cycle))*(rabbit ? .19:.044);
    const run=gait*(hush ? .38:1);
    this.push(0,bounce,0,0,0,0,size);
    for (const s of sides) {
      const side=rabbit ? 1 : s;
      const forward=side*run*sin(cycle);
      const kick = grip*(.5-.5*s*stroke);
      const foot=.061 + Math.max(0,cos(cycle)*side*run)*.102 + kick*.143
        + crest*(.061-.05*s) + drop*(.056+.037*s);
      const step=.127*forward+.114*grip+.052*kick+.116*s*crest+.109*s*drop;
      this.oval(fur,-.052+step*.44,.163+.058*kick-.042*land,s*.103,.187,.237,.168,step*4);
      this.oval(rat?pink:cream,.026+step,foot,s*(.117+.055*land),rabbit ? .26:.216,.106,.125,
        forward*.289+.6*grip-.39*crest-.36*drop);
    }
    const lean=-.19-run*.28-(hush ? .18:0)-attack*.37+.134*grip-.78*crest-.3*drop-.44*land;
    this.push(-.025-.063*grip+.035*crest,.327+.012*sin(cycle*.4)-(hush ? .079:0)
      +.022*grip*stroke*stroke-.093*land,0,lean,.12*grip*stroke);
    if (rabbit) this.oval(white,-.195,-.083,0,.233,.199,.21);
    else if(bushy) {
      this.oval(wood,-.338,.105,0,.285,.747,.278,.36);
      this.oval(pine,-.321,.384,0,.351,.316,.269,-.26);
      this.oval(cream,-.435,.165,0,.147,.375,.14,.32);
    } else if(prickles) {
      for(const i of [-1,0,1]) for(const j of [-1,0,1]) {
        this.cone(i===j?pine:oak,-.214,i*.105,.108*j,.191,.355,.141,Q-i*.44,.45*j);
      }
    } else if (type!=='mole') {
      // Drag the tail down the wall, then flick it up to balance the drop.
      this.push(-.136,-.115,0,.497+.96*grip-.44*drop);
      for (let i=0; i<4; i++) {
        this.push(i?-.124:0,0,0,-.286+.17*grip+.14*land,0,sin(cycle*.31-i*.72)*.477+.12*grip*stroke);
        this.oval(pink,-.067,0,0,.189,.058-.008*i,.054-.007*i);
      }
      this.depth-=5;
    }
    this.oval(fur,0,0,0,.38,.47,.35);
    this.oval(pale,.101,0,0,.221,.338,.245);
    this.pin(accent,0,.156,0,.386,.081,.394);
    if (mouse || captain || king || type==='ranger') {
      const flutter=.075*drop-.073*grip;
      this.box(king?violet:accent,-.26,.038+.5*flutter,0,.385,.038,.308,-.68+.12*sin(cycle*.63)-flutter*3);
      this.box(king?violet:accent,-.47,-.029+flutter,.049,.217,.029,.155,.054+.17*sin(cycle*.62)-flutter*3);
      this.glow(gold,.208,.137,0,.076);
    }
    for(const s of sides) {
      const swing=run*(rabbit ? .66 : s)*sin(cycle);
      const reach=grip*(.5+.5*s*stroke);
      const arm=-.55*swing+attack*1.24+(this.wind ? .52:0)+grip*1.32+reach*.64+crest*.91+.41*drop+.53*land;
      const extend=.061*grip+.078*reach+.069*crest;
      this.push(.013,.106,s*.161,arm,-s*(.94*drop+.32*land));
      this.oval(armored?slate:fur,.055+.258*extend,-.095-.43*extend,.026*s,.137,.243+extend,.123,.49);
      this.oval(s===1&&captain?brass:pale,.115+.516*extend,-.174-.86*extend,.047*s,.122,.116,.117);
      if (armored) {
        this.oval(slate,.014,.024,s*.041,.215,.158,.224);
        this.pin(iron,.174,-.144,s*.084,.422,.098,.407,0,Q);
        this.pin(brass,.174,-.144,s*.142,.23,.041,.23,0,Q);
        this.pin(accent,.174,-.144,s*.173,.159,.031,.159,0,Q);
      }
      this.pop();
      if(mouse && s>0) {
        // Clip the lantern to the pack to free both paws during a climb.
        const holster=Math.max(grip,crest,drop);
        this.push(.013,.106,.161,arm*(1-holster));
        this.push(.189-.374*holster,-.184+.043*holster,.066+.032*holster,-holster*lean);
        this.pin(oak,0,0,0,.1,.19);
        this.glow(gold,.001,.011,0,.145,.126,.145);
        this.cone(brass,0,.095,0,.162,.076);
        this.depth-=2;
      }
    }
    // Distinct silhouettes carry role information even at a distance.
    switch(type) {
      case 'sapper':
        for(const s of sides) {
          this.pin(ruby,-.215,.019,.084*s,.157,.39);
          this.pin(slate,-.215,.061,.084*s,.168,.086);
          this.glow(gold,-.215,.249,.084*s,.06);
        }
        break;
      case 'thief':
        this.oval(pine,-.241,.07,0,.363,.4,.409);
        this.cone(brass,-.261,.282,0,.135,.15,.156,PI);
        this.pin(gold,-.196,.335,0,.163,.109);
        break;
      case 'mender': case 'medic': case 'engineer': case 'mouse':
        this.box(mouse?oak:type==='engineer'?wood:cream,-.202,.039,0,.17,.293,.353);
        this.box(mouse?pine:brass,-.216,.156,0,.178,.082,.371);
        if(mouse || type==='engineer') {
          this.pin(mouse?teal:iron,-.199,.223,0,.153,.407,.146,0,Q);
          for(const s of sides) this.pin(brass,-.199,.223,s*.107,.158,.051,.158,0,Q);
          this.box(brass,-.28,.048,0,.055,.074,.107);
        } else for(const s of sides) this.cross(-.219,.037,s*.183,ruby,.148);
        break;
      case 'stink':
        this.pin(moss,-.21,.051,0,.294,.391);
        this.glow(0xb2e44e,-.21,.227,0,.238,.25,.238);
        this.pin(oak,-.21,.358,0,.117,.091);
        break;
      case 'scout': case 'scoutmouse': case 'captain': case 'captainrabbit':
        this.pin(pine,-.2,.29,.157,.032,.895);
        this.box(captain?accent:brass,-.34,.63,.155,.272,.193,.039,0,.07*sin(cycle*.53));
        this.glow(cream,-.2,.756,.157,.063);
        if(captain) this.pin(brass,.08,.06,0,.32,.064,.373);
        break;
      case 'ranger': case 'rabbit':
        this.pin(oak,-.207,.033,.01,.155,.409,.136,.07,.445);
        for(let i=-1;i<=1;i++) this.oval(i?moss:gold,-.21,.267,.101*i+.088,.077,.197,.078,.07,.45+i*.23);
        break;
    }
    this.push(.09,.287,0,.163+run*.16+(hush ? .2:0)+.31*grip+.55*crest-.16*drop+.17*land,
      0,move||this.wind ? 0 : sin(cycle*.22)*.18);
    this.part(this.close?'face':'ball',fur,0,0,0,.42,.378,.411);
    const snout=rat ? .273:.211;
    this.oval(pale,.142,-.034,0,rat ? .284:.228,.166,.242,-.209);
    this.oval(type==='tracker'?ink:pink,snout,-.007,0,.082,.072,type==='tracker' ? .151:.089);
    for(const s of sides) {
      const size=rabbit ? .37:mouse ? .218:.16;
      const tilt=s*((rabbit ? .258:.681)+.25*land-.13*drop)+.067*sin(cycle*.4+s);
      this.oval(fur,-.084,size*.788,.154*s,rabbit ? .126:size,rabbit ? .51:size*1.13,rabbit ? .128:size,-.06+run*.38,tilt);
      this.oval(pink,-.041,size*.788,s*.179,rabbit ? .069:size*.755,rabbit ? .415:size*.904,rabbit ? .071:size*.789,-.06+run*.38,tilt);
      const blink=mouse && !this.calm && this.t%3.53 > 3.39;
      this.oval(ink,.13,.033,s*.131,.094,blink ? .031:.125,.093);
      if(!blink) this.glow(rat?0xff653e:white,.16,.057,s*.15,rat ? .059:.034);
      if(mouse) {
        this.oval(0x8e4c39,.116,.114,.101*s,.105,.026,.031,-.313,0,s*.54);
        this.oval(pink,.127,-.031,.144*s,.067,.049,.032,0,0,s*.55);
        this.box(ink,.222,-.078,s*.031,.013,.009,.074,0,s*.148);
        this.box(white,.223,-.091,s*.012,.011,.026,.019);
        this.oval(cream,.011,.161,.071*s,.039,.137,.044,-.53);
        this.oval(cream,-.12,.164,.184*s,.096,.051,.088,.08,s*.3);
      }
      if(rat) this.box(ink,.145,.103,.13*s,.153,.041,.055,-.325,0,s*.61);
      if(!this.lite) for(const i of sides) {
        this.box(cream,.169,-.039+.014*i,s*.194,.009,.009,.25,0,.11*i*s,-.28*s);
      }
      if(type==='tracker'||type==='scout'||type==='engineer'||type==='ranger') {
        this.pin(brass,.103,.137,.082*s,.135,.084,.138,-1.03);
        this.pin(teal,.147,.165,.082*s,.096,.033,.098,-1.03);
      }
      if(type==='runner') this.box(brass,-.162,.115,s*.111,.337,.047,.062,-.372);
    }
    if (king) {
      this.pin(brass,0,.18,0,.36,.151);
      for(let i=0; i<6; i++) this.cone(gold,cos(i*PI/3)*.132,.3,sin(i*PI/3)*.132,.108,.183);
      this.glow(ruby,.18,.21,0,.089);
    } else if(armored||captain||type==='burrow'||type==='mole'||type==='medic'||type==='mender') {
      const healer=type==='medic'||type==='mender';
      const hat=healer?cream:armored||captain?slate:brass;
      this.oval(hat,0,.139,0,.468,.227,.473);
      this.pin(captain?gold:hat,0,.116,0,.499,.052);
      if(captain) this.oval(accent,-.043,.298,0,.364,.234,.113,-.255);
      else if(healer) {
        this.box(ruby,0,.251,0,.243,.025,.066);
        this.box(ruby,0,.251,0,.066,.025,.243);
      } else if(!armored) this.glow(white,.226,.166,0,.135);
    }
  }
  cross(x,y,z,c,width) {
    this.box(c,x,y,z,width,.325*width,.034);
    this.box(c,x,y,z,.325*width,width,.034);
  }
  banner(x,y,z,c) {
    this.pin(oak,x,y+.287,z,.036,.574);
    this.glow(gold,x,y+.593,z,.078);
    this.box(c,x+.106,y+.439,z,.208,.208,.033);
    this.box(brass,x+.107,y+.422,z+.001,.044,.17,.046);
    this.box(c,x+.273,y+.446,z+.029*sin(this.t*3.4),.135,.171,.031,0,0,-.32*sin(this.t*3.4));
  }
  lamp(x,y,z,c=gold) {
    this.pin(oak,x,y,z,.112,.209);
    this.glow(c,x,y,z,.158,.171,.158);
    this.cone(brass,x,y+.12,z,.182,.088);
  }
  gear(x,y,z,d,angle,c=brass) {
    this.push(x,y,z,angle,0,0,d);
    this.pin(oak,0,0,0,.817,.16,.817,0,Q);
    this.hoop(c,0,0,.083,.881,.91,.881,0,Q);
    this.pin(gold,0,0,.096,.276,.17,.276,0,Q);
    this.pin(slate,0,0,.194,.127,.059,.127,0,Q);
    for (let i=0; i<4; i++) {
      this.box(c,0,0,0,1.025,.165,.148,i*PI/4);
      if (!this.lite) this.box(c,0,0,.084,.823,.076,.074,i*PI/4);
    }
    this.pop();
  }
  roof(y,c,w=.948) {
    this.box(oak,0,y,0,w,.054,w);
    this.part('cap',c,0,y+.182,0,w,.344,w);
    this.part('cap',c,0,y+.271,0,w*.706,.295,w*.706);
    this.part('cap',brass,0,y+.402,0,.16,.121,.16);
  }
  building(e,facing,links,phase,open) {
    const type=e.type, level=e.level||1;
    const active=!(e.disabledUntil>this.ms || e.dismantleAt);
    const t=active?this.t:0;
    const damage = 1-(e.hp/(e.maxHp||1));
    const stage = this.calm ? 1 : e.dismantleAt ? Math.max(.1,Math.min(1,(e.dismantleAt-this.ms)/1400))
      : e.readyAt > this.ms ? Math.max(.12,1-(e.readyAt-this.ms)/700) : 1;
    this.frames[this.depth].scale(this.scale.set(1,stage,1));
    if (WALLS.has(type)) this.wall(e,links,damage,open);
    else {
      this.box(level>3?slate:oak,0,.087,0,.917,.148,.917);
      this.box(level>3?iron:pine,0,.18,0,.879,.055,.879);
      for(const s of sides) for(const j of sides) {
        this.box(level>2?brass:wood,.395*s,.127,.395*j,.122,.237,.122);
      }
      if (e.shield) this.hoop(0x78efff,0,.242,0,1.15,.5,1.15);
      if (level>3) this.banner(-.369,.247,-.36,level===5?violet:teal);
      this.push(0,0,0,damage>.58 ? .082:0);
      if (TURRETS.has(type)) this.tower(e,facing);
      else if (type==='drum'||type==='slime'||type==='shield'||type==='diffuser') this.support(type,t,active);
      else if (type==='generator'||type==='decoy'||type==='workshop'||type==='repair') this.machine(type,t,phase,damage);
      else if (type==='tunnel'||type==='burrow'||type==='flea'||type==='rabbit') this.den(type,e.travelAt>this.ms);
      else if (type==='lookout'||type==='watchtower'||type==='alarm') this.outpost(type,t);
      else if (type==='depot'||type==='storage'||type==='farm') this.resources(type,t);
      else this.hall(type,level,t);
      this.pop();
    }
    if(damage>.28) {
      this.box(ink,.271,.17,.46,.026,.244,.026,-.38);
      this.box(ink,.166,.148,.466,.026,.159,.026,.99);
      for(let i=0;i<3;i++) {
        this.box(i===1?oak:slate,.422-i*.144,.068,.483,.131,.108,.109,.644,0,i);
        if(damage>.58) {
          const f=(this.t*.668+phase+i*.324)%1;
          const w=.201*(1-f)+.061;
          this.oval(i%2?slate:ink,.212+f*.15,.52+f*.829,.19+sin(i)*.058,w,w,w);
        }
      }
    }
  }
  wall(e,links,damage,open) {
    const gate=e.type==='gate', high=e.type==='ultra-wall', medium=e.type==='barricade';
    const post=high?slate:medium?oak:wood, trim=high?brass:medium?iron:pine;
    const h=(high ? .93:medium ? .754:.61)*(damage>.65 ? .74:1);
    const axisY=links.length ? !!links[0].y : e.axis==='y';
    if(gate) {
      this.push(0,0,0,0,0,axisY?-Q:0);
      for(const s of sides) {
        this.box(oak,.401*s,.555,0,.197,1.11,.361);
        this.box(iron,.401*s,.16,0,.213,.214,.395);
        this.part('cap',teal,.401*s,1.136,0,.294,.176,.492);
        this.lamp(.401*s,.801,.185);
      }
      this.box(oak,0,1.009,0,.869,.166,.318);
      for(let i=-2;i<=2;i++) {
        this.box(pine,.124*i,open ? .916:.5,0,.106,open ? .32:.844,.126);
        this.cone(slate,.124*i,open ? .724:.081,0,.132,.157,.148,PI);
      }
      this.box(brass,0,open ? .84:.312,0,.662,.097,.165);
      this.box(iron,0,.818,0,.662,.099,.165);
      this.pop();
      return;
    }
    this.box(post,0,h*.51,0,.304,h,.304);
    this.box(trim,0,h,0,.349,.102,.349);
    this.box(slate,0,.1,0,.381,.172,.381);
    this.part('cap',high?teal:post,0,h+.108,0,.301,.144,.301);
    if(high) this.glow(gold,0,h+.184,0,.088);
    // Rails terminate on the shared tile edge. Turns, junctions and end caps
    // never grow into a neighboring footprint without a matching link.
    for(const dir of links.length?links:axisY?NORTH_SOUTH:EAST_WEST) {
      this.push(0,0,0,0,0,-Math.atan2(dir.y,dir.x));
      this.box(post,.318,h*.499,0,.363,h*.824,.234);
      for(let i=0;i<3;i++) {
        const chip = damage>.45 && i===1;
        this.box(high?iron:i===1?wood:pine,.206+.117*i,h*(chip ? .405:.47),0,.107,h*(chip ? .6:.866),.265);
        if (!high && !chip) this.part('cap',pine,.206+.117*i,h*.969,0,.105,.126,.259);
      }
      this.box(trim,.313,h*.699,0,.375,.081,.299);
      this.box(high?slate:oak,.313,h*.254,0,.375,.102,.295);
      if (high) {
        this.box(trim,.316,h*.886,0,.368,.077,.294);
        this.box(slate,.318,h*.963,0,.223,.149,.207);
      }
      this.pop();
    }
  }
  tower(e,facing) {
    const type=e.type, multi=e.branch==='burst'||e.branch==='cluster';
    const trim=e.branch?gold:teal;
    this.pin(oak,0,.394,0,.693,.42);
    this.pin(slate,0,.245,0,.782,.106);
    for(let i=0; i<6; i++) {
      this.push(0,0,0,0,0,i*PI/3);
      this.box(wood,.323,.427,0,.114,.443,.107,.097);
      this.pin(trim,.331,.414,0,.087,.174,.087,Q);
      this.pop();
    }
    this.pin(iron,0,.631,0,.857,.094);
    this.pin(trim,0,.692,0,.793,.074);
    this.pin(ink,0,.751,0,.66,.066);
    const recoil=this.calm?0:this.fire*.095;
    this.push(0,.846,0,0,0,-facing);
    if (type==='laser'||type==='tesla') {
      const laser=type==='laser', glow=laser?0xfa4e87:0x62ecff;
      this.cone(slate,0,.196,0,.468,.612);
      for(let i=0;i<4;i++) {
        this.pin(i%2?brass:iron,0,.104+i*.107,0,.504-.052*i,.053);
      }
      this.push(0,.548,0,0,0,laser?0:this.t);
      this.hoop(brass,0,0,0,.461,.486,.498,0,Q);
      this.glow(this.wind?white:glow,0,0,0,.309);
      if(laser) this.pin(iron,.18,0,0,.266,.139,.25,Q);
      for(const s of sides) this.cone(brass,0,.017,s*.251,.124,.346,.106,0,-s*.158);
      this.pop();
    } else if(type==='acorn') {
      for (const s of sides) this.box(pine,-.073,.14,.182*s,.122,.424,.086,-.23);
      this.pin(brass,0,.183,0,.127,.485,.127,0,Q);
      this.box(wood,-.124,.198,0,.68,.078,.277,-.51+recoil*4);
      this.oval(wood,-.241,.438,0,.309,.35,.299);
      this.oval(brass,-.241,.553,0,.36,.188,.33);
      this.pin(oak,-.22,.648,0,.055,.112,.052,-.434);
    } else if(type==='web') {
      this.pin(violet,0,.093,0,.437,.275);
      this.push(.159,.222,0,.137);
      this.hoop(slate,0,0,0,.679,.64,.672,Q);
      this.hoop(white,0,0,0,.346,.325,.332,Q);
      for(let i=0;i<4;i++) this.box(cream,0,0,0,.042,.655,.026,0,i*.785);
      this.glow(0xe4b2ff,.074,0,0,.162);
      this.pop();
    } else {
      const rocket=type==='rocket';
      this.box(rocket?ruby:slate,-.046,.136,0,.472,.389,.522);
      this.box(trim,-.096,.145,0,.131,.419,.551);
      this.box(iron,-.048,.345,0,.416,.055,.471);
      this.push(.034-recoil,.172,0,rocket ? .485:.082);
      for(let i=multi?-1:0; i<=(multi?1:0);i++) {
        const d=multi ? .134:rocket ? .313:.204;
        const length=e.branch==='marksman' ? .569:.414;
        const z=i*.167;
        this.pin(rocket?cream:iron,length*.644,0,z,d,length,d,Q);
        this.pin(brass,length*1.14,0,z,d*1.14,.078,d*1.14,Q);
        if (rocket) this.cone(ruby,length*1.14+.087,0,z,d,.213,d,-Q);
        else this.pin(ink,length*1.14+.046,0,z,d*.739,.036,d*.739,Q);
        if (this.wind || this.fire>.65) this.glow(gold,length*1.14+(rocket ? .226:.083),0,z,d*.826);
      }
      this.pop();
    }
    this.pop();
  }
  support(type,t,active) {
    if (type==='drum') {
      this.pin(ruby,0,.536,0,.73,.532);
      for(const j of sides) this.pin(brass,0,.53+j*.24,0,.784,.072);
      this.pin(cream,0,.82,0,.726,.057);
      this.hoop(pine,0,.856,0,.556,.227,.556);
      for (let i=0;i<8;i++) {
        this.push(0,0,0,0,0,i*PI/4);
        this.box(cream,.356,.532,0,.034,.456,.036,0,i%2 ? .369:-.369);
        this.pop();
      }
      for (const s of sides) {
        const h=.972+.078*sin(t*5.3+s);
        this.pin(oak,.028,h,.128*s,.042,.513,.042,1.967+.29*sin(t*5.3+s));
        this.oval(cream,.24,h+.093,.128*s,.124,.114,.116);
      }
      return;
    }
    const colour=type==='slime'?0xb1ec45:type==='shield'?0x5cf2ff:0xcba2ff;
    this.pin(iron,0,.323,0,.744,.197);
    this.pin(slate,0,.472,0,.704,.163);
    this.pin(brass,0,.581,0,.745,.066);
    if(type==='shield') {
      this.push(0,1,0,0,0,t);
      this.glow(colour,0,0,0,.367);
      this.hoop(brass,0,0,0,.722,.767,.723,0,1.245);
      this.hoop(teal,0,0,0,.838,.828,.833,.925);
      this.pop();
    } else {
      this.pin(colour,0,.61,0,.638,.055);
      if(type==='diffuser') {
        this.oval(violet,0,.684,0,.625,.484,.626);
        this.pin(gold,0,.925,0,.249,.177);
        this.cone(teal,0,1.058,0,.418,.144,.418,PI);
      }
      if(active) for(let i=0;i<4;i++) {
        const v=(t*.65+i*.247)%1;
        const d=.182*(1-v)+.04;
        this.glow(colour,.179*cos(i*3.7+t), (type==='slime' ? .617:1.11)+.485*v,.158*sin(i*3.7+t),d);
      }
    }
  }
  machine(type,t,phase,damage) {
    const generator=type==='generator', fake=type==='decoy';
    const c=generator?teal:fake?violet:type==='repair'?ruby:blue;
    this.box(oak,-.087,.482,-.028,.731,.543,.65);
    this.box(c,-.083,.633,-.027,.753,.219,.687);
    this.box(brass,-.083,.752,-.027,.797,.054,.711);
    this.pin(slate,.219,.801,-.241,.207,.969);
    this.pin(brass,.219,1.239,-.241,.268,.107);
    this.pin(ink,.219,1.304,-.241,.162,.041);
    for(const s of sides) {
      this.pin(brass,.219,.477+s*.18,-.241,.254,.052);
      this.glow(t?gold:iron,-.341,.457,.101*s,.131);
    }
    const angle=t*2+phase;
    this.gear(-.123,.533,.35,.532,angle);
    this.gear(.199,.746,.349,.267,-angle*2,iron);
    if (generator || fake) {
      for(const s of sides) {
        this.pin(iron,-.153,.851,s*.133,.198,.199);
        this.pin(fake?violet:gold,-.153,.944+.05*sin(angle*3+s),s*.133,.141,.242);
      }
      if(fake) this.cone(brass,-.38,1,0,.334,.314,.312,1.09);
      if(t && damage<.6 && !this.lite) for(let i=0;i<3;i++) {
        const v=(t*.688+i/3+phase)%1;
        const w=.06+.096*sin(PI*v);
        this.oval(0xc6bbad,.215+v*.133,1.34+.453*v,-.243+v*.05,w,w,w);
      }
    } else if(type==='repair') {
      this.box(cream,-.123,1.017,.017,.446,.429,.147);
      for(const s of sides) this.cross(-.123,1.017,.017+s*.078,ruby,.315);
    } else {
      this.gear(-.125,1.023,.063,.566,-angle*1.7);
      this.gear(-.225,1.013,-.095,.415,angle,iron);
    }
  }
  den(type,cooldown) {
    const rabbit=type==='rabbit', flea=type==='flea';
    if (rabbit || flea) {
      this.oval(rabbit?moss:violet,0,.254,0,.927,.897,.848);
      this.oval(0x81954e,-.194,.295,-.123,.532,.697,.678);
      this.pin(oak,0,.342,.317,.543,.19,.541,0,Q);
      this.pin(ink,0,.344,.418,.402,.052,.418,0,Q);
      this.hoop(pine,0,.35,.446,.45,.257,.451,0,Q);
      if(rabbit) {
        this.box(wood,0,.692,.11,.447,.101,.236);
        for(const s of sides) {
          this.oval(cream,.093*s,.866,.108,.121,.387,.108,-.247*s);
          this.oval(pink,.093*s,.864,.147,.065,.316,.083,-.247*s);
        }
      } else for(let i=0;i<3;i++) {
        this.oval(0xd9c9ff,(i-1)*.143,.639,0,.166,.303,.162,i-.6);
        this.glow(0xaff8dc,(i-1)*.095,.34,.451,.042);
      }
      return;
    }
    const tunnel=type==='tunnel';
    this.pin(ink,0,.22,0,.68,.071);
    for (let i=0;i<10;i++) {
      this.push(0,0,0,0,0,i*PI/5);
      this.box(tunnel?iron:wood,.334,.289,0,.17,.189,.214);
      this.pop();
    }
    this.hoop(cooldown?slate:tunnel?teal:brass,0,.394,0,.708,.431,.708);
    this.box(oak,-.306,.653,-.267,.094,.832,.112);
    if(tunnel) {
      this.box(pine,-.1,.939,-.263,.529,.076,.109);
      this.pin(brass,.096,.843,-.261,.035,.267);
      this.lamp(.095,.637,-.26,0x99fffd);
      for(const s of sides) this.box(pine,.134*s,.278,.183,.056,.259,.054,-.031,.153);
      this.box(pine,0,.354,.188,.278,.05,.044);
    } else {
      this.box(ruby,-.099,.823,-.246,.616,.334,.083);
      this.box(cream,-.121,.83,-.199,.293,.071,.03);
      this.cone(cream,.069,.831,-.193,.168,.172,.052,-Q);
    }
  }
  outpost(type,t) {
    const alarm=type==='alarm', lookout=type==='lookout';
    for(const s of sides) for(const j of sides) {
      this.box(oak,.274*s,.616,.279*j,.102,.892,.109,.112*s,-.117*j);
      this.box(wood,.223*s,1.217,.221*j,.083,.494,.083);
    }
    for(const s of sides) {
      this.box(pine,0,.566,.289*s,.084,.837,.084,s*.59);
      this.box(pine,.289*s,.566,0,.084,.837,.084,0,s*.59);
    }
    this.box(oak,0,1,0,.836,.143,.801);
    this.box(brass,0,1.014,0,.849,.036,.815);
    if (alarm) {
      this.push(0,1.444,0,.136*sin(t*3));
      this.oval(brass,0,-.11,0,.397,.354,.383);
      this.pin(gold,0,-.211,0,.469,.103);
      this.oval(oak,0,-.302,0,.129,.156,.143);
      this.pop();
    } else if(lookout) {
      this.push(0,1.285,0,0,0,t*.51);
      this.pin(iron,0,-.117,0,.11,.313);
      this.pin(brass,.034,.018,0,.162,.649,.162,-1.378);
      this.pin(oak,.331,.084,0,.229,.138,.229,-1.378);
      this.glow(0x6edbe7,.399,.091,0,.082,.183,.183);
      this.pop();
    } else {
      this.glow(gold,0,1.266,0,.431,.345,.417);
      this.pin(brass,0,1.122,0,.392,.081);
    }
    if(!lookout) this.roof(1.443,alarm?ruby:blue,.861);
    else this.banner(-.25,1.11,-.25,teal);
  }
  resources(type,t) {
    if (type==='farm') {
      this.box(0x492827,0,.211,0,.799,.115,.804);
      for(const s of sides) {
        this.box(pine,.396*s,.287,0,.054,.199,.885);
        this.box(pine,0,.288,.395*s,.83,.193,.061);
      }
      for(let i=-1;i<=1;i++) {
        for(const s of sides) {
          const r=.128*sin(t*1.5+i);
          this.pin(moss,.223*i,.429,s*.135,.032,.43,.032,r);
          this.oval(i?gold:brass,.221*i-r*.234,.626,s*.135,.141,.256,.149,r);
          this.oval(moss,.221*i+.044,.467,s*.157,.118,.22,.065,-.688);
        }
      }
      this.pin(gold,-.171,.395,.276,.298,.171);
      this.pin(cream,-.171,.486,.276,.282,.021);
      return;
    }
    if(type==='storage') {
      this.box(oak,0,.387,0,.71,.406,.599);
      this.pin(wood,0,.554,0,.585,.727,.582,Q);
      for(const s of sides) {
        this.pin(slate,.233*s,.552,0,.61,.067,.615,Q);
        this.box(slate,.233*s,.38,0,.073,.411,.619);
      }
      this.box(brass,0,.532,.337,.196,.223,.077);
      this.pin(ink,0,.531,.385,.077,.022,.077,0,Q);
    } else {
      for(const s of sides) {
        this.pin(wood,.177*s,.433,-.167,.324,.418);
        this.pin(pine,.177*s,.646,-.167,.325,.034);
        for (const j of sides) this.pin(slate,.177*s,.434+.147*j,-.167,.345,.048);
        this.box(pine,.204*s,.381,.179,.36,.327,.346);
        this.box(wood,.204*s,.382,.362,.045,.432,.054,.794*s);
      }
      this.pin(brass,.074,.654,.166,.339,.157);
      this.pin(gold,-.044,.751,.007,.326,.139);
      this.banner(-.327,.542,-.289,moss);
    }
  }
  hall(type,level,t) {
    if (type==='canopy') {
      for(const s of sides) for(const j of sides) {
        this.pin(oak,.308*s,.503,.319*j,.078,.701);
        this.oval(s===j?moss:0x799947,.209*s,.897,.197*j,.648,.438,.633,.207*s);
      }
      this.oval(0x87af53,0,1.004,0,.608,.549,.562);
      for (let i=-1;i<=1;i++) this.oval(moss,i*.213,.703,.383,.147,.428,.072,.18*sin(t*2+i));
      return;
    }
    const aid = type==='medical', command=type==='command';
    const c=aid?ruby:command?violet:teal;
    this.box(aid?cream:pine,0,.519,0,.764,.656,.737);
    this.box(oak,0,.314,0,.822,.139,.817);
    for (const s of sides) {
      for(const j of sides) this.box(wood,s*.353,.568,j*.347,.131,.73,.128);
      this.box(oak,s*.382,.613,0,.055,.292,.35);
      this.glow(gold,s*.403,.613,0,.061,.224,.312);
      this.box(wood,s*.422,.609,0,.056,.225,.038);
      if(!aid) this.lamp(.283*s,.609,.396);
    }
    this.box(oak,0,.447,.38,.328,.501,.099);
    this.pin(oak,0,.673,.38,.33,.098,.307,0,Q);
    this.box(wood,0,.418,.424,.24,.446,.034);
    this.pin(brass,.062,.458,.447,.053,.043,.063,0,Q);
    this.roof(.891,c);
    if (aid) {
      this.box(white,0,1.078,.315,.353,.302,.098);
      this.cross(0,1.078,.375,ruby,.23);
      this.box(white,0,1.349,0,.301,.034,.102);
      this.box(white,0,1.349,0,.102,.034,.301);
    } else if(command) {
      this.banner(-.14,1.19,0,ruby);
      this.box(brass,0,.859,.392,.589,.067,.077);
    } else {
      for (const s of sides) this.box(teal,.266*s,.637,.408,.135,.42,.054);
      this.box(brass,0,.929,.414,.453,.061,.054);
      this.banner(-.172,1.085,0,c);
    }
    if(level>=2) this.pin(slate,-.28,1.04,-.233,.127,.572);
  }
}

const WALLS=new Set(['wall','barricade','ultra-wall','gate']);
const TURRETS=new Set(['turret','rocket','web','acorn','laser','tesla']);
const NORTH_SOUTH=[{x:0,y:-1},{x:0,y:1}];
const EAST_WEST=[{x:-1,y:0},{x:1,y:0}];
const COATS={
  mouse:0xd19a73, rat:0x746171, runner:0xab6241, stink:0x6c8245, king:0xc29e8e,
  mender:0xbe9352, sapper:0x685058, burrow:0x966844, tracker:0x3d3744,
  captain:0x554953, armored:0x403946, scout:0x987175, thief:0x443f5a,
  rabbit:0xffdfbf, engineer:0xa7724e, guardian:0xd2ba99, squirrel:0xce7444,
  hedgehog:0xc1845e, scoutmouse:0xe4bc9f, mole:0x695560, medic:cream,
  ranger:0xb6957f, captainrabbit:0xefe1cb
};
