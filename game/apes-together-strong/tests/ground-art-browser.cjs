'use strict';
const assert=require('node:assert/strict'),path=require('node:path'),{pathToFileURL}=require('node:url');
const {chromium}=require('playwright');
(async()=>{
 const browser=await chromium.launch({headless:true,executablePath:process.env.CHROMIUM_PATH||undefined});
 try{
  const page=await browser.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.goto(pathToFileURL(process.argv[2]||path.resolve(__dirname,'../../apes-together-strong.html')).href,{timeout:90000});
  await page.waitForFunction(()=>window.ATSVisualAssets?.status==='ready',null,{timeout:60000});
  const report=await page.evaluate(async()=>{
   const A=ATSVisualAssets,M=A.manifest.characters,F=M.frames;
   const cv=document.createElement('canvas');cv.width=cv.height=112;
   const c=cv.getContext('2d',{willReadFrequently:true});
   const check=(yes,why)=>{if(!yes)throw Error(why)};
   const bytes=()=>c.getImageData(0,0,cv.width,cv.height).data;
   function crop(atlas,row,col,look){
    const f=F[atlas][row+':'+col],im=A.get('characters-'+atlas);
    c.clearRect(0,0,cv.width,cv.height);
    const tint=ATSCoats.tile({atlas,row,column:col,coat:look},im,f);
    if(tint)c.drawImage(tint,0,0,cv.width,cv.height);
    else c.drawImage(im,f.x,f.y,f.w,f.h,0,0,cv.width,cv.height);
    return bytes();
   }
   let plants=0,walkFrames=0;
   for(const sheet of A.manifest.march.atlases){
    if(sheet.id.startsWith('characters-march-human'))continue;
    const atlas=sheet.id.slice('characters-'.length);
    await A.preload([sheet.id]);
    // Read native atlas pixels. Bilinear resizing at this step can turn
    // a one-pixel wisp into an apparent second shape on the 96px sheets.
    const n=sheet.width/sheet.columns,stride=n+2;
    cv.width=cv.height=n;
    const neighbours=[1,-1,stride-1,1-stride,stride,-stride,stride+1,-stride-1];
    for(let row=0;row<5;row++)for(let col=1;col<=12;col++){
     const data=crop(atlas,row,col),body=new Set(),parts=[];
     for(let y=0;y<n;y++)for(let x=0;x<n;x++)if(data[(y*n+x)*4+3]>=80){
      check(x>0&&x<n-1&&y>0&&y<n-1,'Cut off at '+atlas+' '+row+':'+col);
      body.add(y*stride+x);
     }
     check(body.size>1000*n*n/(112*112),'Missing pose');
     for(const [x,y] of sheet.steps[row*12+col-1]){
      let touches=false;
      for(let i=-4;i<=4;i++)for(let j=-3;j<=2;j++)if(body.has((y+j)*stride+x+i))touches=true;
      check(touches,'Empty foot contact '+atlas+' '+row+':'+col);plants++;
     }
     while(body.size){
      const first=body.values().next().value,stack=[first];body.delete(first);
      let count=0;
      while(stack.length){
       const p=stack.pop();count++;
       for(const d of neighbours)if(body.delete(p+d))stack.push(p+d);
      }
      if(count>1)parts.push(count);
     }
     check(parts.length===1,'Detached limb '+atlas+' '+row+':'+col+' '+parts.join(','));
    }
    walkFrames+=60;
   }
   check(walkFrames===3600,'Missing directional strides');
   cv.width=cv.height=112;
   let variants=0,images=0;
   const names=ATSCharacterArt.species;
   for(const species of names){
    const base='march-'+species;
    for(const row of [0,1,2,3,4]){
     const poses=new Set(),plain=crop(base,row,0);
     for(let i=0;i<5;i++){
      const a={species,id:'ape-'+i,coatVariant:0,fur:(i+.3)/5};
      const coat=ATSCoats.profile(a);
      check(coat.style===i&&coat.style===ATSCoats.profile({...a}).style,'Unstable appearance');
      const data=crop(base,row,0,coat);
      let n=0;
      for(let j=0;j<data.length;j+=4){
       check(data[j+3]===plain[j+3],'Changed silhouette '+base);
       n+=data[j]*3+data[j+1]*5+data[j+2];
      }
      poses.add(n);
      // Exercise the shared tile eviction path across all twelve footfalls.
      for(let col=1;col<=12;col++){
       const f=F[base][row+':'+col];
       ATSCoats.tile({atlas:base,column:col,row,fieldCoat:true,coat},A.get('characters-'+base),f);
       images++;
      }
     }
     check(poses.size===5,'Identical coats '+base);variants+=poses.size;
    }
   }
   check(!ATSCoats.profile({id:'king',species:'gorilla',coatVariant:1}),'Royal regalia was recolored');
   const stats=ATSCoats.stats();check(stats.pixels<=stats.pixelBudget,'Unbounded tiles');
   const metal='march-armor-orangutan-tier3';
   await A.preload(['characters-'+metal]);
   const plate=crop(metal,0,0),personal=crop(metal,0,0,{kind:'orangutan',style:3});
   for(let i=112*62*4;i<plate.length;i++)check(Math.abs(plate[i]-personal[i])<=1,'Armor color leak');
   check(ATSProvinceArt.source('lineages')?.naturalWidth===576,'Missing facial and helmet art');
   let crests=0;
   for(const species of names)for(const tier of [2,3]){
    const name='march-armor-'+species+'-tier'+tier;
    await A.preload(['characters-'+name]);
    for(const row of [0,1,2,3,4]){
     if(row===4&&species==='capuchin')continue; // tail in front of the helm
     const heads=new Set();
     for(let style=0;style<5;style++){
      const data=crop(name,row,0,{kind:species,style});
      let n=1;
      for(let i=0;i<112*50*4;i++)n=(Math.imul(n,31)+data[i])|0;
      heads.add(n);
     }
     check(heads.size===5,'Helmet details missing on '+name+'/'+row);
     crests+=heads.size;
    }
   }
   cv.width=158;cv.height=150;
   const flags=new Set(),poles=new Set();
   function flag(t){
    c.clearRect(0,0,158,150);
    ATSStandards.pole(c,15,134,104,112,72,'#932313','city',t);
    function sum(x,y,w,h){
     const data=c.getImageData(x,y,w,h).data;
     let n=1;for(const v of data)n=(Math.imul(n,31)+v)|0;
     return n;
    }
    flags.add(sum(23,0,135,150));
    // Check the pole centreline, not the anti-aliased edges of the finial.
    const shaft=c.getImageData(10,38,5,94).data;
    const bounds=[];
    for(let y=0;y<94;y++){
     let first=5;
     for(let x=0;x<5;x++)if(shaft[(y*5+x)*4+3]>185){first=x;break}
     check(first<5,'Broken flagpole');
     bounds.push(first);
    }
    poles.add(bounds.join(''));
   }
   for(let j=0;j<32;j++)flag(j*Math.PI/16+.001);
   flag(0);flag(2*Math.PI);
   check(flags.size===32&&poles.size===1,'Unpinned flag or missing frames '+poles.size+' poles '+flags.size+' frames');
   return {plants,walkFrames,variants,images,crests,flags:flags.size,poles:poles.size,stats};
  });
  assert.deepEqual(errors,[]);
  console.log(report);
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
