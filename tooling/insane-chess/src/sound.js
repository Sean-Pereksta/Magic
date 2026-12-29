// Short non-musical arcade cues. One pooled noise source, never one sound per bot.
let audio, buffer, bus, current=true
const active=new Set()
export function silence(){
 for(const src of active)src.stop()
 active.clear()
}
export function enableSound(on) {
  current=on
  if(bus)bus.gain.value=on?.42:0
  if(!on)silence()
}
export function wake(){
 if(!current || !window.AudioContext)return
 if(!audio){
  audio=new AudioContext()
  bus=audio.createGain(); bus.gain.value=.42;bus.connect(audio.destination)
  buffer=audio.createBuffer(1,audio.sampleRate,audio.sampleRate)
  const samples=buffer.getChannelData(0)
  for(let i=0;i<samples.length;i++)samples[i]=Math.random()*2-1
 }
 if(audio.state==='suspended')audio.resume().catch(()=>{})
}
function burst(t,len,hz,to,volume,wave) {
 const source=wave?audio.createOscillator():audio.createBufferSource(),gain=audio.createGain()
 let freq
 if(wave) {
   source.type=wave;freq=source.frequency;source.connect(gain)
 } else {
   source.buffer=buffer;const filter=audio.createBiquadFilter()
   filter.type='lowpass';freq=filter.frequency;source.connect(filter).connect(gain)
 }
 freq.setValueAtTime(hz,t);freq.exponentialRampToValueAtTime(to,t+len)
 gain.gain.setValueAtTime(.0001,t);gain.gain.exponentialRampToValueAtTime(volume,t+.006)
 gain.gain.exponentialRampToValueAtTime(.0001,t+len)
 gain.connect(bus)
 active.add(source);source.onended=()=>active.delete(source)
 source.start(t);source.stop(t+len)
}
function comicEffect(t,style) {
 const ping=(when,from,to,len=.16,volume=.25)=>burst(t+when,len,from,to,volume,'triangle')
 const noise=(when,from,to,len=.16,volume=.45)=>burst(t+when,len,from,to,volume)
 switch(style){
  case 4: // Tightening ratchet, a rubbery punch and a receding whistle.
   for(let i=0;i<6;i++)ping(.45+i*.08,170+85*i,80+i*23,.085,.3)
   ping(.927,120,850,.155,.41);noise(1.047,5200,110,.27,.86);ping(1.06,345,39,.31,.67)
   ping(1.152,716,2371,.77,.234);break
  case 5: // Saucer engine and raster beam.
   ping(.097,425,71,.79,.24);ping(.119,451,86,.79,.25)
   for(let j=0;j<14;j++)ping(.62+j*.096,242+j*32,670+j*46,.161,.124)
   noise(1.9,560,3600,.7,.48);ping(1.937,173,1134,.56,.24);break
  case 6: // Slide whistle, collapsing strings and a shower of loose keys.
   noise(.58,2700,540);ping(.713,1940,137,.725,.21)
   noise(1.36,4000,123,.54,.81);ping(1.366,113,42,.47,.61)
   for(let k=0;k<12;k++)ping(1.37+k*.043,313+(k*421)%827,79+k*16,.265,.18)
   break
  case 7: // Bubbles, a big splash, snapping jaws.
   for(let k=0;k<8;k++)ping(.275+k*.087,140+k*21,370+k*46,.119,.19)
   noise(.92,1420,5630,.62,.61);noise(1.503,3200,99,.256,.89);ping(1.506,235,44,.253,.58)
   noise(1.831,3310,150,.48,.64);break
  case 8: // Buckles, sparking fuse and rocket thrust.
   noise(.554,3700,221,.1);noise(.686,2900,334,.105);ping(.754,1371,790,.155)
   for(let i=0;i<10;i++)noise(.76+i*.06,6600,2300,.117,.18)
   noise(1.282,492,4300,.861,.77);ping(1.395,81,1937,.754,.43)
   noise(2.08,4290,266,.363,.54);break
  case 9: // Elastic squeeze, shaking, then a cork popping.
   noise(.38,1730,330,.15);ping(.487,187,65,.224,.35)
   for(let k=0;k<7;k++)ping(.762+k*.193,217+k*52,127+k*20,.15,.31)
   ping(2.084,250,1678,.4,.245);ping(2.49,133,56,.139,.63);break
  case 10: // Grabbing, stretching and snapping the painted chess piece.
   noise(.537,2114,230,.129);noise(.646,1954,205,.14)
   ping(.752,88,662,.824,.28);ping(.773,85,723,.824,.224)
   for(let j=0;j<12;j++)noise(1.537+j*.073,4810,159,.145,.619)
   ping(2.32,952,65,.538,.27);break
 }
}
export function sound(cue,style=2,impact=.467){
 if(!current||!audio||document.hidden)return
 const t=audio.currentTime
 if(cue==='tap')return burst(t,.089,580,170,.16,'square')
 if(cue==='order')return burst(t,.15,240,1350,.17,'triangle')
 if(cue==='step'){
   burst(t,.085,2000,142,.42)
   burst(t+.035,.115,208,98,.4,'triangle')
   return
 }
 if(cue==='boom'){
   if(style<2){burst(t+.44,.12,1100,4000,.33);burst(t+.57,.098,2500,520,.3)}
   if(style===0)for(let i=0;i<14;i++){
     const at=t+.85+i*.064
     burst(at,.125,4700,220,.55);burst(at+.006,.07,176,67,.29,'triangle')
   }
   if(style===1)for(let i=0;i<9;i++){
     const at=t+.85+i*.233
     burst(at,.18,610,7300,.65);burst(at+.113,.137,3400,270,.68)
     burst(at+.105,.12,180+i*12,82,.27,'triangle')
   }
   if(style>=4)comicEffect(t,style)
   const b=t+impact
   burst(b,.81,5400,110,.95);burst(b,.72,143,27,.75,'sine')
   burst(b+.06,.93,920,95,.8);burst(b+.21,.52,3700,190,.37)
   for(let i=0;i<5;i++)burst(b+.24+i*.081,.16,580+Math.random()*890,136,.1,'square')
 }
}
