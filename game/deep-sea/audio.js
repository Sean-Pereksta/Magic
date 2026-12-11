/* The ocean bed and animal calls are synthesized locally, after the first gesture. */
(() => {
  'use strict';
  const voices = {
    reef:[58,870,398], kelp:[49,520,252], wreck:[42,710,184],
    cathedral:[55,940,442], vents:[37,1160,146], trench:[31,430,108],
    brine:[38,365,142],ossuary:[31,510,91],rift:[43,705,184]
  };
  function create(){
    let context, master, wash, bass, playing=false, enabled=true;
    let nextCall=0, nextAlarm=0, nextGiant=0, lastFeed=-1, previousWarning=false;
    try { enabled=localStorage.getItem('deepSea.sound')!=='off'; } catch {}

    function unlock(){
      if(!enabled) return;
      const Audio = globalThis.AudioContext || globalThis.webkitAudioContext;
      if(!Audio) return;
      try {
        if(!context){
          context=new Audio();
          master=context.createGain(); master.gain.value=0; master.connect(context.destination);
          const noise=context.createBuffer(1,context.sampleRate*3,context.sampleRate);
          const samples=noise.getChannelData(0);
          let low=0, seed=61743;
          for(let i=0;i<samples.length;i++){
            seed=(Math.imul(seed,1664525)+1013904223)>>>0;
            low=.975*low+.025*(seed/2147483648-1);
            samples[i]=low*.70;
          }
          const source=context.createBufferSource();
          source.buffer=noise; source.loop=true;
          wash=context.createBiquadFilter(); wash.type='lowpass'; wash.frequency.value=850;
          source.connect(wash); wash.connect(master); source.start();
          bass=context.createOscillator(); bass.frequency.value=55;
          const bed=context.createGain(); bed.gain.value=.012;
          bass.connect(bed); bed.connect(master); bass.start();
        }
        if(context.state==='suspended') context.resume().catch(()=>{});
        setPlaying(playing);
      } catch { /* Browsers may disable audio while the game runs in an iframe. */ }
    }
    function setPlaying(active){
      playing=active;
      if(master) master.gain.setTargetAtTime(enabled && active ? .48 : 0,context.currentTime,.09);
    }
    function tone(from,to,duration,level,delay=0){
      if(!playing || !enabled || context?.state!=='running') return;
      const start=context.currentTime+delay, stop=start+duration;
      const osc=context.createOscillator(), volume=context.createGain();
      osc.frequency.setValueAtTime(from,start);
      osc.frequency.exponentialRampToValueAtTime(to,stop);
      volume.gain.setValueAtTime(.0001,start);
      volume.gain.exponentialRampToValueAtTime(level,start+Math.min(.035,duration*.19));
      volume.gain.exponentialRampToValueAtTime(.0001,stop);
      osc.connect(volume); volume.connect(master);
      osc.onended=()=>{osc.disconnect(); volume.disconnect();};
      osc.start(start); osc.stop(stop+.01);
    }
    function update(zone,depth,threat,sprinting,sighting){
      if(!playing || !enabled || !bass || context.state!=='running') return;
      const now=context.currentTime, [root,cutoff,call]=voices[zone]||voices.reef;
      bass.frequency.setTargetAtTime(root,now,.85);
      wash.frequency.setTargetAtTime(cutoff*(sprinting?1.55:1)*(1-depth*.35),now,.45);
      const warning=sighting?.phase==='warning';
      if(sighting && (now>=nextGiant || (warning && !previousWarning))){
        nextGiant=now+8;
        if(sighting.kind==='whale'){
          tone(118,66,1.75,.085);tone(184,130,1.3,.024,.27);
        }else if(sighting.kind==='siphon'){
          for(let bell=0;bell<3;bell++)tone(450+bell*95,230+bell*80,.48,.024,bell*.26);
        }else{
          tone(warning?115:69,37,1.18,warning?.14:.08);tone(67,43,.75,.05,.36);
        }
      }
      previousWarning=warning;
      if(now>=nextCall){
        nextCall=now+8+(1+Math.sin(now*.51))*4;
        tone(call,call*.75,.86,.016);
        tone(call*.93,call*.68,.66,.009,.31);
      }
      if(threat>.4 && now>=nextAlarm){
        nextAlarm=now+1.6-threat*.7;
        tone(83,46,.18,.075);
        tone(76,44,.15,.046,.23);
      }
    }
    function feed(combo){
      if(!context || context.currentTime-lastFeed<.065) return;
      lastFeed=context.currentTime;
      tone(160,50,.13,.13);
      tone(320+Math.min(10,combo)*32,500+Math.min(10,combo)*32,.14,.048,.055);
    }
    function toggle(){
      enabled=!enabled;
      try { localStorage.setItem('deepSea.sound',enabled?'on':'off'); } catch {}
      if(enabled) unlock();
      setPlaying(playing);
    }
    return {unlock,setPlaying,update,feed,toggle,get enabled(){return enabled;}};
  }
  globalThis.DeepSeaAudio={create};
})();
