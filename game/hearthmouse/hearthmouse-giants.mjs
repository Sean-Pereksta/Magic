import { installGiantHouse } from "./hearthmouse-giant-house.mjs";
import { installGiantPredators } from "./hearthmouse-giant-predators.mjs";
import { warmGiantModels } from "./hearthmouse-giant-models.mjs";
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";
import "./hearthmouse-giant-audio.mjs";

function mount(engine){
  const host=document.querySelector(".game-shell");
  if(!host) return;
  const leap=document.createElement("button"), hint=document.createElement("div");
  leap.className="giant-leap"; leap.type="button"; leap.textContent="↑";
  leap.setAttribute("aria-label","Jump or pull up");
  leap.addEventListener("pointerdown",e=>{e.preventDefault();e.stopPropagation();engine.jumpQueued=true;});
  leap.addEventListener("click",e=>{if(!e.detail)engine.jumpQueued=true;});
  hint.className="giant-climb-tip"; host.append(leap,hint);
  return engine.__giantControls={leap,hint};
}
registerFrameVisualStage("climbing-guidance",engine=>{
  if(typeof document==="undefined") return;
  const t=engine.__survival?.traversal, controls=engine.__giantControls ?? mount(engine);
  if(!controls) return;
  const {leap,hint}=controls;
  const playing=t && engine.snapshot.phase==="foraging" && !engine.__giantJournal?.open;
  leap.hidden=!playing||!(engine.isTouchOnlyDevice() || navigator.maxTouchPoints>0);
  let label="";
  if(playing && !engine.__livingHouse?.playerTunnelTransit) {
    if(t.hang) label="Hold forward to pull up · Back to drop";
    else if(t.climb) label=(t.climb.route.label??"Climbing")+" · Back to drop";
    else {
      const p=engine.playerPosition;
      for(const r of t.routes) {
        if(Math.abs((r.base??0)-t.elevation)>.065||Math.abs(r.start.x-p.x)>.61||Math.abs(r.start.z-p.z)>.61)continue;
        if(Math.hypot(r.start.x-p.x,r.start.z-p.z)<.6) {label=(r.label??r.kind)+" · Push toward the gold to climb";break;}
      }
    }
    if(!label && engine.insideNest() && engine.snapshot.night===1)label="Behind the sofa · Follow the gold to the attic";
  }
  hint.hidden=!label;
  if(hint.textContent!==label)hint.textContent=label;
},.09);
function install(){
  const I=window.HearthmouseInternals,p=I?.Engine?.prototype;
  if(!p?.__survivalUpgradeInstalled)return window.setTimeout(install,24);
  installGiantHouse(I);
  installGiantPredators(I);
  warmGiantModels(I);
  const dispose=p.dispose;
  p.dispose=function(){
    this.__giantControls?.leap.remove();this.__giantControls?.hint.remove();
    return dispose.call(this);
  };
}
if(typeof window!=="undefined")install();

// Most of the upper floor is occluded from the floor below. Keep the actual
// deck and entry shafts visible at all times, and reveal interiors on approach.
registerFrameVisualStage("giant-house-lighting", (engine,{delta})=>{
  const home=engine.__giantHouse;
  if(!home)return;
  const {x,z}=engine.playerPosition, y=engine.playerElevation??0;
  const nearShaft=(z>3.15&&x<.5&&x>-7.1)||(z>1&&z<5.35&&x>1&&x<7);
  const upper=home.groups.get("upper");
  upper.visible = y>1.1 || nearShaft;
  const light=home.light;
  if(!light)return;
  const yard=z>6.38&&x<0;
  const area=yard?"garden":y>2.45?(x<0?"attic":"glass"):nearShaft?"stairs":"off";
  if(home.area!==area){
    home.area=area;
    const glass=area==="glass";
    light.color.setHex(yard?0xa7ccff:glass?0xafffef:0xffc07b);
    light.position.set(yard?-5.8:glass?4.6:area==="attic"?-3.8:x<0?-5.4:1,
      yard?3.6:area==="stairs"?1.8:4.54, yard?9.6:glass?.13:area==="attic"?1.4:x<0?5.32:3);
    light.updateMatrix();
  }
  const strength=area==="off"?0:area==="stairs"?5:yard?21:14;
  light.intensity+=(strength*(engine.__survival?.lightExposure??1)-light.intensity)*(1-Math.exp(-7.5*delta));
});
