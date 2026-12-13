// Quiet, adaptive instrumental score. Schedule only the next beat so a tab
// suspension never produces a burst of stale notes when play resumes.
export class Score {
  constructor(context){
    this.context=context;this.next=0;this.tick=0;
    this.music=context.createGain();this.effects=context.createGain();
    this.music.connect(context.destination);this.effects.connect(context.destination);
  }
  volumes(music,effects){
    const t=this.context.currentTime;
    this.music.gain.setTargetAtTime(music/100,t,.045);
    this.effects.gain.setTargetAtTime(effects/70,t,.025);
  }
  play(bus,hz,duration,volume,wave='sine',end=hz,delay=0){
    const c=this.context,t=c.currentTime+delay,v=c.createGain(),osc=c.createOscillator();
    osc.type=wave;osc.frequency.setValueAtTime(hz,t);osc.frequency.exponentialRampToValueAtTime(end,t+duration);
    v.gain.setValueAtTime(.0001,t);v.gain.exponentialRampToValueAtTime(volume,t+Math.min(.13,duration*.12));
    v.gain.exponentialRampToValueAtTime(.0001,t+duration);
    osc.connect(v);v.connect(bus);osc.start(t);osc.stop(t+duration+.01);
    osc.onended=()=>{osc.disconnect();v.disconnect();};
  }
  horn(slot){
    const root=[146.83,196,110,98][slot];
    [1,1.5,2].forEach((n,i)=>this.play(this.effects,root*n*.88,slot===3?1.7:.62,.038/(i+1),'sawtooth',root*n,i*.05));
    if(slot===3)for(let i=0;i<8;i++)this.play(this.effects,180+i*32,.26,.032,'triangle',125+i*21,.1*i+.36);
  }
  step(game){
    const t=this.context.currentTime;
    if(t<this.next||this.context.state!=='running'||document.hidden)return;
    const h=game?.player, battle=h&&game.time-h.lastDamageAt<4;
    const boss=h&&game.units.some(u=>u.kind==='beast'&&u.alive&&Math.hypot(h.x-u.x,h.y-u.y)<360&&game.canSee(h.team,u));
    const finale=game?.winner!=null;
    const chord=(finale?[196,246.94,293.66,392]:boss?[82.41,87.31,98,73.42]:game?[98,77.78,116.54,87.31]:[110,130.81,98,146.83])[Math.floor(this.tick/8)%4];
    const p=this.tick%8;
    this.next=Math.max(this.next,t-.04)+((battle||boss) ? .255 : .39);
    if(!p){
      this.play(this.music,chord,3.7,.044,'triangle');
      this.play(this.music,chord*1.5,3.4,.031,'sine',chord*1.501,.11);
    }
    if(p!==3&&p!==7)this.play(this.music,chord*[2,3,4,3,4,4.5,3,2][p],1.5,.023,'sine');
    if((battle||boss)&&!(p%2))this.play(this.music,126,.34,.085,'sine',41);
    if(h?.moving&&!game.paused&&!finale)this.play(this.effects,85,.09,.018,'triangle',46);
    this.tick++;
  }
}
