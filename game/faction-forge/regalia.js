import {COMBOS} from './combos.js';
import {evolutionFor} from './evolutions.js';

// Each engraving is a set of strokes on a 10 by 10 grid. Coordinates start
// at the top left. Leave the very corners clear for the beveled setting.
const engravings={
  'static-tempest':['#87eaff',[[6,0,2,6,7,4,4,10],[1,3,2,1],[8,9,9,7]]],
  'thunderclap':['#ffcf58',[[2,2,8,2,9,5,1,5,2,2],[5,5,5,9],[1,8,2,9],[9,8,8,9]]],
  'lightning-echo':['#c09bff',[[4,1,1,5,4,5,2,9],[8,1,6,5,9,5,6,9]]],
  'arcane-fortress':['#80ffd1',[[1,2,1,7,5,9,9,7,9,2,7,4,5,1,3,4,1,2],[5,6,5,7]]],
  'blood-chain':['#ff547a',[[5,0,2,5,2,7,5,10,8,7,8,5,5,0],[5,5,5,7]]],
  'underground-detonation':['#ff9c52',[[1,4,3,4,5,7,7,4,9,4],[2,7,5,10,8,7],[5,1,5,3]]],
  'plague-explosion':['#caff41',[[5,2,1,3,1,6,4,7,5,10,6,7,9,6,9,3,5,2],[4,5,4,5.1],[6,5,6,5.1]]],
  'brood-detonation':['#ff83e2',[[0,4,3,2,5,6,7,2,10,4],[1,6,5,9,9,6],[5,1,5,2]]],
  'predators-feast':['#ff7867',[[1,3,3,9,4,4,6,4,7,9,9,3],[3,1,5,2,7,1]]],
  'guided-barrage':['#81ddff',[[5,1,9,5,5,9,1,5,5,1],[4.5,5,5.5,5]]],
  'suppression-bombardment':['#ffb359',[[1,3,1,6,4,9],[5,1,5,6],[9,3,9,6,6,9]]],
  'electromagnetic-barrage':['#78ffe5',[[0,5,2,5,4,1,6,9,8,5,10,5]]],
  'fortified-artillery':['#ffe8a0',[[5,1,9,2,8,7,5,9,2,7,1,2,5,1],[4,4,5,5,6,4]]],
  'precision-execution':['#ff8154',[[1,5,3,5],[5,1,5,3],[7,5,9,5],[5,7,5,9],[2,8,8,2]]]
};
const jewels=COMBOS.map(({id,name,units},index)=>({id,name,units,index,accent:engravings[id][0]}));
// Helions grow spines from the shell, neck or wing roots rather than a
// shoulder plate. Local x, y, z, backward pitch, length, height of seals.
const shoulders=[.163,.21,-.08,-.09,.4,.436];
const carapace={
  hellspawn:[.098,.16,-.21,-.17,.32,.36],
  huskeater:[.162,.215,-.098,-.065,.39,.38],scentstalker:[.12,.17,-.07,-.14,.35,.39],luremaw:[.128,.247,-.079,-.084,.37,.41],
  roach:[.162,.215,-.098,-.065,.39,.38],
  matron:[.157,.2,-.15,-.13,.335,.4],
  blood:[.17,.205,-.124,-.13,.36,.42],
  defiler:[.113,.07,-.082,-.22,.34,.355],
  viper:[.143,.357,-.066,.123,.355,.505],
  burrower:[.128,.247,-.079,-.084,.37,.41],
  siphonleech:[.096,.136,-.088,-.19,.334,.354],
  spitter:[.143,.194,-.038,-.054,.362,.407],
  hiveherald:[.089,.205,-.056,.131,.37,.426],
  carrion:[.089,.205,-.056,.131,.37,.426]
};
const pigments={
  radar:'#ffa348',flak:'#87efff',driver:'#da785e',ram:'#efc55c',concrete:'#8cdfff',wire:'#ffc25e',
  total:'#d05bff',creep:'#a08aff',restore:'#5cffc2',revenge:'#ff7397',horizon:'#9062ff',collapse:'#ff82fc',
  plate:'#ffcf89',gorge:'#ff724a',scent:'#c1fa62',feral:'#ff5395',fork:'#ff886e',hook:'#bca3ff',
  burst:'#ffa348',pierce:'#f9eb85','outer-blast':'#ff7846',salvo:'#ffd860',
  sweep:'#ffe38f','shield-pulse':'#55ceff',snare:'#ae90ff','heal-pulse':'#5affac',triage:'#a0ff55',
  'suppression-spread':'#ffb249','range-lock':'#81dcff',counter:'#ff8751',execute:'#ff5577',
  'emp-field':'#56e2ff','emp-echo':'#c18cff','rail-pierce':'#98fbff','quick-rail':'#f9b84e',
  'wide-scan':'#65ffc7','rapid-scan':'#fff269',illusion:'#cf87ff','storm-chains':'#70eaff',
  'storm-field':'#967aff','shield-on-hit':'#70eaff','ward-pulse':'#87bfff',turret:'#ffc760',
  'counter-shield':'#66ffef','bind-spread':'#bd87ff','rune-echo':'#70efff','wide-time':'#eb92ff',
  'strong-time':'#88aaff','many-mirrors':'#ed8dff','toxic-field':'#b0ff34','wound-spread':'#ff507d',
  'blood-field':'#ff285c','acid-field':'#ceff46','fast-brood':'#ff7748','royal-brood':'#f898ff',
  opening:'#43ffd8',rupture:'#ff8555'
};

/** Battle rank adds equipment independently of permanent Forge cosmetics. */
export function describeRegalia(unit){
  const rank=unit.illusion?1:Math.max(1,Math.min(3,Math.floor(unit.battleRank||unit.lvl||1)||1));
  const path=rank>1?evolutionFor(unit.type,unit.evolution):null;
  const ids=unit.comboEnhancements;
  const combos=Array.isArray(ids)&&!unit.illusion
    ?jewels.filter(j=>j.units.includes(unit.type)&&ids.includes(j.id)):[];
  return {rank,path:path?.id||null,name:path?.name||'',signature:path?.signature||'',
    accent:pigments[path?.signature]||combos[0]?.accent||'#f6d193',combos};
}

// A single shared texture keeps all fourteen luminous seals in one draw call.
// Rasterize the strokes once, independent of the DOM and the display DPI.
let atlasPixels;
function engravingsData(tile,n){
  const data=new Uint8Array(n*n*4),distance=new Float32Array(tile*tile);
  for(const {id,index} of jewels){
    const strokes=engravings[id][1],x0=index%4*tile,y0=Math.floor(index/4)*tile;
    distance.fill(20);
    // Visit only the bounding box of each stroke and its penumbra.
    for(const line of strokes)for(let k=2;k<line.length;k+=2){
      const dx=line[k]-line[k-2],dy=line[k+1]-line[k-1],lengthSq=dx*dx+dy*dy;
      const left=Math.floor(Math.min(line[k],line[k-2])*4),right=Math.ceil(Math.max(line[k],line[k-2])*4)+24;
      const bottom=Math.floor((10-Math.max(line[k+1],line[k-1]))*4),top=Math.ceil((10-Math.min(line[k+1],line[k-1]))*4)+24;
      for(let y=bottom;y<top;y++)for(let x=left;x<right;x++){
        const ax=(x+.5)/4-3-line[k-2],ay=13-(y+.5)/4-line[k-1];
        const t=Math.max(0,Math.min(1,(ax*dx+ay*dy)/lengthSq)),j=y*tile+x;
        distance[j]=Math.min(distance[j],(ax-t*dx)**2+(ay-t*dy)**2);
      }
    }
    for(let y=0;y<tile;y++)for(let x=0;x<tile;x++){
      const dist=distance[y*tile+x];
      const i=4*(x+x0+n*(y+y0));
      data[i]=Math.min(255,Math.max(0,(.84-Math.sqrt(dist))*1020));
      data[i+1]=Math.round(255*Math.exp(-dist*.62));data[i+3]=255;
    }
  }
  return data;
}
function engravedAtlas(T){
  const tile=64,n=tile*4;
  const atlas=new T.DataTexture(atlasPixels??=engravingsData(tile,n),n,n);
  atlas.generateMipmaps=true;atlas.minFilter=T.LinearMipmapLinearFilter;atlas.magFilter=T.LinearFilter;
  atlas.needsUpdate=true;return atlas;
}

// Each vane folds around a central ridge. Mirrored pairs have real thickness,
// with separate facets for the steel bevel, dark recess and luminous inlay.
function vane(T){
  const positions=[],bands=[];
  const edges=[[-1,0],[-.67,.67],[-.47,.78],[0,1],[.47,.78],[.67,.67],[1,0],[.67,-.67],[.47,-.78],[0,-1],[-.47,-.78],[-.67,-.67]];
  // The last coordinate lifts the center of the band into a chevron.
  const profile=[[0,.16,.55,0,0],[.2,.92,1,-.02,.05],[.29,1,1,-.04,.05],
    [.48,.84,.9,-.06,.077],[.515,.83,.88,-.065,.077],[.7,.76,.73,-.094,0],[1,.02,.03,-.175,0]];
  function corner(i,j,band){
    const [y,w,d,z,lift]=profile[i],[x,h]=edges[j%edges.length];
    positions.push(x*w,y+lift*(1-Math.abs(x)),z+h*d*.11);bands.push(band);
  }
  for(let i=0;i<profile.length-1;i++)for(let j=0;j<edges.length;j++){
    const band=i===3?1:i<2?i:[1,0,2,2,0,1][j%6];
    corner(i,j,band);corner(i,j+1,band);corner(i+1,j,band);
    corner(i,j+1,band);corner(i+1,j+1,band);corner(i+1,j,band);
  }
  const g=new T.BufferGeometry();
  g.setAttribute('position',new T.Float32BufferAttribute(positions,3));
  g.setAttribute('band',new T.Float32BufferAttribute(bands,1));
  g.computeVertexNormals();return g;
}

function vaneMaterial(T,gold){
  return new T.ShaderMaterial({
    uniforms:{metal:{value:new T.Color(gold?0xffb641:0xb9dcff)}},
    vertexShader:`
      attribute float band;
      varying vec3 shade;
      uniform vec3 metal;
      void main(){
        mat3 m=mat3(instanceMatrix);
        vec3 n=normalize(normalMatrix*m*(normal/vec3(dot(m[0],m[0]),dot(m[1],m[1]),dot(m[2],m[2]))));
        float glint=pow(abs(dot(n,normalize(vec3(-.4,.42,.8)))),12.);
        float light=.22+.86*abs(dot(n,normalize(vec3(.45,.74,.5))));
        vec3 steel=metal*light+glint*1.55;
        vec3 inset=instanceColor*(.28+light*position.y*1.65)+glint*.3+pow(position.y,5.)*.54;
        shade=band>1.5?inset:band>.5?steel:steel*.07;
        gl_Position=projectionMatrix*modelViewMatrix*instanceMatrix*vec4(position,1.);
      }`,
    fragmentShader:`
      varying vec3 shade;
      void main(){
        gl_FragColor=vec4(shade,1.);
        #include <tonemapping_fragment>
        #include <colorspace_fragment>
      }`
  });
}

function sealMaterial(T,atlas){
  return new T.ShaderMaterial({
    transparent:true,depthWrite:false,uniforms:{atlas:{value:atlas}},
    vertexShader:`
      attribute vec3 engraving;
      varying vec2 p,stamp;
      varying vec3 tint;
      void main(){
        p=position.xy*2.;
        stamp=(uv+vec2(mod(engraving.x,4.),floor(engraving.x/4.)))*.25;
        tint=instanceColor;
        vec4 center=modelViewMatrix*instanceMatrix*vec4(0.,0.,0.,1.);
        center.xy+=(position.xy+engraving.yz)*length(instanceMatrix[0].xyz);
        center.z+=length(instanceMatrix[0].xyz)*1.7;
        gl_Position=projectionMatrix*center;
      }`,
    fragmentShader:`
      varying vec2 p,stamp;
      varying vec3 tint;
      uniform sampler2D atlas;
      void main(){
        vec2 q=abs(p);
        float r=max(.93*q.x+.38*q.y,.38*q.x+.93*q.y);
        float aa=max(.008,fwidth(r)*.52);
        vec2 glyph=texture2D(atlas,stamp).rg;
        float gleam=.63+.27*p.y-.28*p.x+.22*cos((p.x-p.y)*12.);
        vec3 rim=vec3(1.,.61,.22)*gleam+vec3(.06,.09,.12);
        vec3 enamel=vec3(.009,.015,.033)+tint*(.12+glyph.g*.26);
        enamel=mix(enamel,tint*1.3+.36,glyph.r);
        vec3 color=mix(enamel,rim,smoothstep(.71-aa,.71+aa,r));
        float coverage=1.-smoothstep(.81-aa,.81+aa,r);
        float halo=.52*(1.-smoothstep(.81,1.,r));
        gl_FragColor=vec4(mix(tint,color,coverage),max(coverage,halo));
        #include <tonemapping_fragment>
        #include <colorspace_fragment>
      }`
  });
}

// Grow only when a larger army arrives. Store a whole army in three batches
// (silver, gold and seals) regardless of troop, faction or number of upgrades.
function batch(T,scene,geometry,material,seals=false){
  let mesh,count=0;
  function resize(capacity){
    const next=new T.InstancedMesh(geometry,material,capacity);
    next.instanceMatrix.setUsage(T.DynamicDrawUsage);
    next.instanceColor=new T.InstancedBufferAttribute(new Float32Array(capacity*3),3).setUsage(T.DynamicDrawUsage);
    if(seals){
      const engraving=next.instanceColor.clone(),old=geometry.getAttribute('engraving');
      if(old)engraving.array.set(old.array);
      geometry.setAttribute('engraving',engraving);
      next.renderOrder=3;
    }
    next.frustumCulled=false;
    if(mesh){
      next.instanceMatrix.array.set(mesh.instanceMatrix.array);
      next.instanceColor.array.set(mesh.instanceColor.array);
      scene.remove(mesh);mesh.dispose();
    }
    mesh=next;scene.add(mesh);
  }
  return {
    begin(){count=0;},
    add(matrix,color,index,x,y){
      if(!mesh||count===mesh.instanceMatrix.count)resize(count*2||8);
      mesh.setMatrixAt(count,matrix);mesh.setColorAt(count,color);
      if(seals)geometry.getAttribute('engraving').setXYZ(count,index,x,y);
      count++;
    },
    flush(){
      if(!mesh)return;
      mesh.visible=!!count;mesh.count=count;
      if(!count)return;
      mesh.instanceMatrix.needsUpdate=mesh.instanceColor.needsUpdate=true;
      if(seals)geometry.getAttribute('engraving').needsUpdate=true;
    },
    dispose(){
      if(mesh){scene.remove(mesh);mesh.dispose();}
      geometry.dispose();material.dispose();
    }
  };
}

export function createRegalia(T,scene){
  const silver=batch(T,scene,vane(T),vaneMaterial(T,false)),gold=batch(T,scene,vane(T),vaneMaterial(T,true));
  const body=new T.Matrix4(),matrix=new T.Matrix4(),part=new T.Object3D(),pigment=new T.Color();
  let time=0,still=false,atlas,seals;
  function begin(seconds,reducedMotion){
    time=seconds;still=reducedMotion;
    silver.begin();gold.begin();seals?.begin();
  }
  function draw(unit,placement,{torso,phase=0,attack=0,cast=0,death=0}={}){
    if(death>=1||unit.illusion)return;
    if((unit.battleRank||unit.lvl||1)<=1&&!unit.comboEnhancements?.length)return;
    const gear=describeRegalia(unit);
    if(!gear.path&&!gear.combos.length)return;
    const organic=carapace[unit.type],royal=gear.rank>=3;
    const [x,y,z,pitch,span,sealHeight]=organic||shoulders;
    placement.updateMatrix();
    body.copy(placement.matrix);
    if(torso)body.multiply(torso);
    else body.multiply(matrix.makeTranslation(0,organic?.31:.45,0));
    const strike=still?0:Math.sin(Math.PI*Math.max(attack,cast));
    const wave=still?0:Math.sin(time*2.8+phase);
    if(gear.path){
      const wide=gear.path==='b',pair=royal?gold:silver;
      const length=span*(royal?1.125:1),width=(wide?.069:.052)*(royal?1.1:1);
      pigment.set(gear.accent).multiplyScalar(1.13+wave*.18+strike*.72);
      for(let wing=0;wing<(royal?2:1);wing++)for(let side=-1;side<=1;side+=2){
        const sweep=(wide?.58:.26)+wing*.47;
        part.position.set(side*(x+wing*.015),y,z-wing*.016);
        part.rotation.set(pitch,side*.18,-side*sweep);
        part.scale.set(width*(wing?.8:1),length*(wing?.76:1),organic?.92:.76);
        part.updateMatrix();
        pair.add(matrix.multiplyMatrices(body,part.matrix),pigment);
      }
    }
    if(gear.combos.length){
      if(!seals){
        atlas=engravedAtlas(T);
        seals=batch(T,scene,new T.PlaneGeometry(1,1),sealMaterial(T,atlas),true);
      }
      const size=.225*(1+strike*.06)*(1-death);
      part.rotation.set(0,0,0);part.scale.setScalar(size);
      part.position.set(0,sealHeight,0);
      part.updateMatrix();matrix.multiplyMatrices(body,part.matrix);
      gear.combos.forEach(({index,accent},i)=>{
        const side=i%2?-1:1,row=Math.floor(i/2);
        const float=still?0:.061*Math.sin(time*2.2+phase+i);
        pigment.set(accent).multiplyScalar(.9+wave*.12+strike*.44);
        seals.add(matrix,pigment,index,side*(1.91+row*.08),.415+float-row*.98);
      });
    }
    return gear;
  }
  return {begin,draw,
    flush(){silver.flush();gold.flush();seals?.flush();},
    dispose(){silver.dispose();gold.dispose();seals?.dispose();atlas?.dispose();}
  };
}
