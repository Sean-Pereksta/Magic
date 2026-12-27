// Portable archive builder. Requires esbuild and fflate in the Node search path.
// Writes only the playtest HTML, asset directory, instructions and zip it owns.
const fs=require('node:fs'),path=require('node:path');
const {build}=require('esbuild');
const {zipSync}=require('fflate');
const game=path.resolve(__dirname,'..');
const resource=name=>fs.readFileSync(path.join(game,name),'utf8');
if(!process.argv[2])throw Error('Pass a destination directory for the playtest.');
const out=path.resolve(process.argv[2]);
if(out===game||out.startsWith(game+path.sep))throw Error('Choose a destination outside the game directory.');
const name='Play Monkey Trails.html',base='Monkey Trails files',doc='Playtest guide.txt';
const bundle='Monkey Trails - The Orchard.zip';
const archive={},skipZip=process.argv.includes('--no-zip');
function publish(rel,body){
  const target=path.join(out,rel);
  const buf=Buffer.from(body);
  fs.mkdirSync(path.dirname(target),{recursive:true});
  fs.writeFileSync(target,buf);
  if(!skipZip)archive[rel]=[buf,{level:rel.endsWith('.webp')?0:6}];
}
function staticTree(dir){
  const parent=path.join(game,dir);
  for(const f of fs.readdirSync(parent,{withFileTypes:true})){
    const src=dir+'/'+f.name;
    if(f.isDirectory())staticTree(src);
    else if(f.isFile()&&/\.(webp|svg|png|json|woff2)$/i.test(f.name)){
      const dest=path.join(out,base,src);
      // The caller may rebuild often. Unchanged art need not be rewritten.
      const data=fs.readFileSync(path.join(game,src));
      if(fs.existsSync(dest)&&fs.readFileSync(dest).equals(data)){
        if(!skipZip)archive[base+'/'+src]=[data,{level:src.endsWith('.webp')?0:6}];
      }else publish(base+'/'+src,data);
    }
  }
}
function replace(text,from,to){
  const result=text.replace(from,to);
  if(result===text)throw Error('The source template changed at '+String(from).slice(0,65));
  return result;
}
async function run(){
  const policy="default-src 'none'; script-src 'self' file:; style-src 'self' file: 'unsafe-inline'; img-src 'self' file: data: blob:; font-src 'self' file:; connect-src 'none'; media-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'";
  let page=resource('../monkey-trails.html');
  page=replace(page,/<script[^>]*play-signal\.mjs[^>]*><\/script>/,'');
  page=replace(page,'<meta charset="utf-8">','<meta charset="utf-8">\n  <meta http-equiv="Content-Security-Policy" content="'+policy+'">');
  page=replace(page,/<a class="back-link"[^>]*>(.*?)<\/a>/,'<button type="button" class="back-link" data-action="start-menu" aria-label="Return to the starting menu">$1</button>');
  page=replace(page,'<span>Library</span>','<span>Menu</span>');
  page=replace(page,/<title>[^<]*<\/title>/,'<title>Monkey Trails · Offline playtest</title>');
  page=replace(page,'</head>','  <link rel="stylesheet" href="./monkey-trails/cover.css">\n</head>');
  page=replace(page,/<button type="button" id="practice-button"[^>]*>[^<]+<\/button>/,`
        <div class="offline-launch"><button id="practice-button" type="button">Play</button>
          <button type="button" id="open-showcase">Try a scene</button></div>
        <button id="choose-first" type="button" data-action="welcome-new">Choose a different starter</button>
        <p class="offline-note">Each starter has a separate trail in this browser. Showcase scenes reset on exit.</p>`);
  page=replace(page,/<div><h3>Treadmill mode<\/h3>[\s\S]*?(?=<div><h3>Look up)/,`<div><h3>Walking in this edition</h3><p>Tap a direction to travel 15 metres. Open More practice options to cover 250 feet. Switch between Path and GPS map to follow the same progress. This local edition simulates movement and uses no sensors or cloud.</p></div>
      <div><h3>Saves</h3><p>Each starter has one Practice save on this browser. Use the same file location and browser next time. Opening a scene leaves your main adventure untouched.</p></div>`);
  page=replace(page,'Help &amp; field guide · element counters, walking and saves','Playtest help · movement, elements and saves');
  page=replace(page,'<script type="module" src="./monkey-trails/app.mjs"></script>','<script src="./monkey-trails/play.js"></script>');
  page=page.replaceAll('./monkey-trails/','./'+base+'/');
  let src=replace(resource('app.mjs'),"name='Trail Practice',password=","name='Trail '+C.SPECIES[selected].name,password=");
  src+='\n'+resource('playtest/bind.js.txt');
  const result=await build({
    stdin:{contents:src,resolveDir:game,sourcefile:'app.mjs',loader:'js'},
    bundle:true,platform:'browser',format:'iife',write:false,minify:true,target:['chrome112','edge112'],
    define:{'import.meta.url':'bundleLocation'},
    banner:{js:'(()=>{const bundleLocation=document.currentScript.src;'},
    footer:{js:'})();'},
    plugins:[{name:'offline-edition',setup(b){
      b.onResolve({filter:/^(https:|.*lobby\/firebase-config\.mjs$)/},()=>({path:'offline',namespace:'offline'}));
      b.onLoad({filter:/.*/,namespace:'offline'},()=>({contents:'throw new Error("Cloud services are unavailable in the offline playtest.");'}));
    }}]
  });
  if(/(gstatic\.com|firebaseapp\.com|firebase-config\.mjs|\.googleapis\.com)/.test(result.outputFiles[0].text))throw Error('Found a remote service URL in the offline bundle.');
  publish(base+'/play.js',result.outputFiles[0].contents);
  for(const link of page.matchAll(/<link rel="stylesheet" href="[^"]+\/([\w-]+\.css)"/g)){
    const id=link[1];
    publish(base+'/'+id,resource(id==='cover.css'?'playtest/'+id:id));
  }
  staticTree('paint');
  staticTree('assets');
  publish(name,page);
  publish(doc,resource('playtest/guide.txt').replace(/\r?\n/g,'\r\n'));
  console.log('Ready',path.join(out,name));
  if(!skipZip){
    const buf=zipSync(archive);
    fs.writeFileSync(path.join(out,bundle),buf);
    console.log('Zipped',Object.keys(archive).length,'files,',buf.length,'bytes.');
  }
}
run().catch(error=>{console.error(error);process.exitCode=1;});
