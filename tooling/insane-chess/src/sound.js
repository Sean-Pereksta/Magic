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
export function sound(cue,style=2){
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
   const b=t+(style===0?2.15:style===1?3.12:.467)
   burst(b,.81,5400,110,.95);burst(b,.72,143,27,.75,'sine')
   burst(b+.06,.93,920,95,.8);burst(b+.21,.52,3700,190,.37)
   for(let i=0;i<5;i++)burst(b+.24+i*.081,.16,580+Math.random()*890,136,.1,'square')
 }
}
