// Tap a copy of the output where the browser permits it. Never reroute the
// media element through Web Audio: cross-origin stations could become silent.
export function createSpectrum(){
 let context,source,analyser,original,frame,stream,failed,values;
 function stop(){
  cancelAnimationFrame(frame);frame=null;
  source?.disconnect();analyser?.disconnect();
  stream?.getTracks().forEach(track=>track.stop());
  source=analyser=original=stream=null;
  if(context?.state==='running')context.suspend().catch(()=>{});
 }
 function show(audio,container){
  if(!audio||!container||document.hidden||document.documentElement.dataset.motion==='reduced'||matchMedia('(prefers-reduced-motion: reduce)').matches){
   if(original)stop();
   return;
  }
  if(original===audio||failed===audio||!audio.captureStream||!window.AudioContext)return;
  stop();
  try{
   stream=audio.captureStream();
   if(!stream.getAudioTracks().length)throw new Error('No audio track');
   context??=new AudioContext();
   context.resume().catch(()=>{});
   original=audio;
   source=context.createMediaStreamSource(stream);
   analyser=context.createAnalyser();analyser.fftSize=512;
   values=new Uint8Array(analyser.frequencyBinCount);
   source.connect(analyser);
   const bars=Array.from(container.children);
   let previous=0;
   const paint=now=>{
    if(original!==audio)return;
    frame=requestAnimationFrame(paint);
    if(now-previous<50)return;
    previous=now;
    analyser.getByteFrequencyData(values);
    if(!values.some(Boolean))return;
    container.classList.add('metering');
    bars.forEach((bar,i)=>{bar.style.height=(5+values[i*3]/2.7)+'%';});
   };
   frame=requestAnimationFrame(paint);
  }catch{failed=audio;stop();}
 }
 window.addEventListener('pagehide',stop);
 return show;
}
