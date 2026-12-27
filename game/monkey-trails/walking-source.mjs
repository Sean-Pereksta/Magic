// During handoff only the owner is allowed to credit movement or publish a
// position. The other sensor is being observed for a fresh, valid baseline.
export class WalkingSource {
  constructor(trackers,{changed=()=>{},failed=()=>{},status=()=>{},now=Date.now,timeout=18000}={}){
    this.trackers=trackers;
    this.changed=changed;
    this.failed=failed;
    this.status=status;
    this.now=now;
    this.timeout=timeout;
    this.owner=null;
    this.pending=null;
    this.sequence=0;
    this.lock=null;
    this.lockRequest=0;
    this.lastCredit=-Infinity;
  }

  get active(){return !!this.owner&&this.trackers[this.owner].active;}
  async wake(enabled){
    const ticket=++this.lockRequest;
    if(!enabled||!this.active){
      const lock=this.lock;
      this.lock=null;
      try{await lock?.release();}catch{}
      return;
    }
    if(this.lock&&!this.lock.released)return;
    try{
      const lock=await globalThis.navigator?.wakeLock?.request('screen');
      if(ticket===this.lockRequest&&this.active)this.lock=lock;
      else await lock?.release();
    }catch{} // Wake locks are optional. A release cannot grant distance.
  }

  async start(source,keepAwake){
    if(this.active||!this.trackers[source])return;
    this.owner=source;
    const ticket=++this.sequence;
    try{
      const start=this.trackers[source].start({wakeLock:false});
      void this.wake(keepAwake);
      await start;
    }catch(error){
      if(ticket!==this.sequence||this.owner!==source)return;
      this.stop();
      throw error;
    }
  }

  cancel(message){
    const candidate=this.pending;
    if(!candidate)return;
    clearTimeout(candidate.timer);
    this.pending=null;
    this.trackers[candidate.source].stop();
    if(message)this.failed(candidate.source,message);
  }

  stop(){
    ++this.sequence;
    this.cancel();
    this.owner=null;
    this.lastCredit=-Infinity;
    for(const sensor of Object.values(this.trackers))sensor.stop();
    void this.wake(false);
  }

  async request(source){
    this.cancel();
    if(this.owner===source||!this.trackers[source]||!this.active)return;
    const candidate={source,since:this.now()};
    this.pending=candidate;
    candidate.timer=setTimeout(()=>{
      if(this.pending===candidate)this.cancel(source==='gps'?'GPS still weak.':'No motion data.');
    },this.timeout);
    try{
      // Start synchronously within the permission gesture.
      await this.trackers[source].start({wakeLock:false});
    }catch(error){
      if(this.pending===candidate)this.cancel(error.message);
    }
  }

  observe(source,info){
    const sensor=this.trackers[source];
    const candidate=this.pending;
    if(candidate?.source===source){
      if(!sensor.active){this.cancel(info.reason);return false;}
      const boundary=Math.max(this.lastCredit,candidate.since);
      if(info.ready===true&&Number.isFinite(info.timestamp)&&info.timestamp>=boundary&&this.active){
        // Even a valid candidate segment can overlap an accepted step.
        // Start from its endpoint and suppress this entire callback.
        if(source==='gps'&&!sensor.filter.reanchor(info.timestamp))return false;
        clearTimeout(candidate.timer);
        this.pending=null;
        this.trackers[this.owner].stop();
        this.owner=source;
        this.lastCredit=info.timestamp;
        this.changed(source,info);
      }
      return false;
    }
    if(this.owner!==source)return false;
    if(!sensor.active){
      this.stop();
      this.status(source,info);
      return false;
    }
    this.status(source,info);
    if(info.meters>0){
      if(!Number.isFinite(info.timestamp)||info.timestamp<=this.lastCredit)return false;
      this.lastCredit=info.timestamp;
    }
    return true;
  }

  error(source,reason){
    if(this.pending?.source===source)this.cancel(reason);
  }
}
