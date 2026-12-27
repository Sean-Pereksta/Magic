// Bake a local 8-by-12 draw sheet directly from the production rigs.
// Run with Node + Playwright. Only needed after changing miniature designs.
import {createRequire} from 'node:module';
import {writeFile,readFile} from 'node:fs/promises';
import {basename} from 'node:path';
const {chromium}=createRequire(import.meta.url)('playwright');
const browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH,args:['--enable-unsafe-swiftshader']});
try{
  const page=await browser.newPage();
  await page.route('http://localhost/**',async route=>{
    const file=basename(new URL(route.request().url()).pathname);
    await route.fulfill({contentType:'text/javascript',body:await readFile(new URL('../'+file,import.meta.url))});
  });
  await page.goto('http://localhost/foundry.js');
  const result=await page.evaluate(async()=>{
    const T=await import('/three.module.js');
    const {createArmies,illuminate}=await import('/foundry.js');
    const {FACTION_TROOPS}=await import('/decks.js');
    const renderer=new T.WebGLRenderer({alpha:true,antialias:true,preserveDrawingBuffer:true});
    const scene=new T.Scene(),camera=new T.OrthographicCamera(-.7,.7,.7,-.7,.1,15);
    const troops=Object.fromEntries(Object.entries(FACTION_TROOPS).flatMap(([faction,list])=>list.map(k=>[k,{faction}])));
    const {PORTRAITS:keys}=await import('/painting.js'),n=164;
    if(keys.length!==32)throw Error('Update the sheet grid for the new roster.');
    const canvas=document.createElement('canvas');canvas.width=8*n;canvas.height=12*n;
    const ctx=canvas.getContext('2d');ctx.imageSmoothingQuality='high';
    renderer.setSize(n*2,n*2);const sun=illuminate(scene);sun.intensity=3;
    const fill=new T.DirectionalLight(0xf7e0c8,1.3);fill.position.set(3,2,4);scene.add(fill);
    const placement=new T.Object3D(),tint=new T.Color(0xffffff);
    placement.rotation.y=-.51;
    for(let tier=1;tier<=3;tier++)for(const [i,key] of keys.entries()){
      const army=createArmies(scene,troops);
      const creature=troops[key].faction==='Helions';
      // Leave headroom for the tallest horns without changing scale between tiers.
      const highCrest=['spitter','viper','carrion','hiveherald','burrower'].includes(key);
      camera.position.set(0,creature?1.97:1.22,3.4);
      camera.lookAt(0,highCrest?.49:creature?.38:.54,0);
      camera.zoom=highCrest?.98:creature?1.065:1.116;camera.updateProjectionMatrix();
      army.draw(key,tier,{time:0,phase:.4,attack:0,cast:0,move:0,hit:0,death:0,reduce:true},placement,tint);
      army.flush();renderer.render(scene,camera);
      ctx.drawImage(renderer.domElement,(i%8)*n,(Math.floor(i/8)+(tier-1)*4)*n,n,n);
      army.dispose();
    }
    return canvas.toDataURL('image/webp',.87).split(',')[1];
  });
  await writeFile(new URL('../miniatures.webp',import.meta.url),Buffer.from(result,'base64'));
}finally{await browser.close();}

