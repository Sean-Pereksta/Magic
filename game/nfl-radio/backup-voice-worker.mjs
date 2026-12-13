// Loaded only when browser speech fails or the listener selects the backup.
import createPico from './vendor/pico/svoxpico.mjs';

const RATE=16000, PCM_BYTES=16384, IDLE=200, BUSY=201;
const resources=['en-US_ta.bin','en-US_lh0_sg.bin'];

async function asset(name){
 const response=await fetch(new URL('./vendor/pico/'+name,import.meta.url));
 if(!response.ok)throw new Error('Voice file unavailable');
 return new Uint8Array(await response.arrayBuffer());
}

function check(code){
 if(code!==0)throw new Error('Pico error '+code);
}

async function initialize(){
 const [wasmBinary,...files]=await Promise.all(['svoxpico.wasm',...resources].map(asset));
 const m=await createPico({wasmBinary});
 // All handles and scratch buffers belong to this worker. Pico accepts a
 // separate caller-owned arena for its engine and language data.
 const arenaSize=3*1024*1024;
 const handle=m._malloc(4), name=m._malloc(200);
 check(m._pico_initialize(m._malloc(arenaSize),arenaSize,handle));
 const system=m.HEAPU32[handle>>2];
 const voice='English';
 const load=m.cwrap('pico_loadResource','number',['number','string','number']);
 const add=m.cwrap('pico_addResourceToVoiceDefinition','number',['number','string','number']);
 check(m.cwrap('pico_createVoiceDefinition','number',['number','string'])(system,voice));
 for(const [i,path] of resources.entries()){
  m.FS.writeFile(path,files[i]);
  check(load(system,path,handle));
  m.FS.unlink(path);
  check(m._pico_getResourceName(system,m.HEAPU32[handle>>2],name));
  check(add(system,voice,name));
 }
 check(m.cwrap('pico_newEngine','number',['number','string','number'])(system,voice,handle));
 const engine=m.HEAPU32[handle>>2];
 const pcm=m._malloc(PCM_BYTES), count=m._malloc(2), format=m._malloc(2);
 const encoder=new TextEncoder();
 return text=>{
  // Only read plain text. Pico treats markup as engine commands and NUL as a flush.
  const bytes=encoder.encode(text.replace(/[<>\0]/g,' ')+'\0');
  const input=m._malloc(bytes.length);
  m.HEAPU8.set(bytes,input);
  const chunks=[];
  let length=0;
  try{
   for(let offset=0;offset<bytes.length;){
    check(m._pico_putTextUtf8(engine,input+offset,Math.min(32767,bytes.length-offset),count));
    const accepted=m.HEAP16[count>>1];
    if(accepted<=0)throw new Error('Pico input stalled');
    offset+=accepted;
    while(true){
     const step=m._pico_getData(engine,pcm,PCM_BYTES,count,format);
     if(step!==BUSY&&step!==IDLE)throw new Error('Pico synthesis failed');
     const size=m.HEAP16[count>>1];
     if(size){
      if(size<0||size>PCM_BYTES||size%2||m.HEAP16[format>>1]!==1)throw new Error('Invalid audio format');
      length+=size/2;
      if(length>RATE*240)throw new Error('Speech too long');
      chunks.push(m.HEAP16.slice(pcm>>1,(pcm+size)>>1));
     }
     if(step===IDLE)break;
    }
   }
  }finally{m._free(input);}
  const samples=new Float32Array(length);
  let peak=0,at=0;
  for(const chunk of chunks)for(const value of chunk){
   samples[at++]=value;
   peak=Math.max(peak,Math.abs(value));
  }
  if(peak<32)throw new Error('Silent audio');
  const scale=.9/peak;
  for(let i=0;i<length;i++)samples[i]*=scale;
  return samples;
 };
}

let voice;
self.onmessage=async({data:{id,text}})=>{
 try{
  const synthesize=await (voice??=initialize());
  const samples=synthesize(text);
  self.postMessage({id,type:'audio',samples,rate:RATE},[samples.buffer]);
 }catch{
  voice=null;
  self.postMessage({id,type:'error'});
 }
};
