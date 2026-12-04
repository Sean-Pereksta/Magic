/* The crossing owns height and timing. The normal character renderer still
   selects the King's crown, each species, equipment and the current outfit. */
(() => {
'use strict';
const P=ATSRenderer.prototype,ape=P.drawApe,sprite=P.drawApeSprite,geometry=P.drawPrimateGeometry;
P.drawApe=function(c,a,king,exposure){
 const p=window.ATSPalisadePose?.(a);
 if(!p||a.hp<=0){
   const age=this.time-a._palisadeLandedAt;
   if(this.reducedMotion||a.hp<=0||!(age>=0&&age<.14))return ape.call(this,c,a,king,exposure);
   const settle=Math.sin(Math.PI*age/.14);
   c.save();c.scale(1+.025*settle,1-.065*settle);
   ape.call(this,c,a,king,exposure);c.restore();return;
 }
 const wall=a.palisadeClimb,lift=Math.min(1,p.height/Math.max(1,wall.height));
 const side=Math.sign((wall.exitX-wall.fromX)-(wall.exitY-wall.fromY));
 c.save();
 // A single ground shadow fades at the top. Never raise a second shadow
 // under the feet while the body is in the air.
 c.beginPath();c.ellipse(0,3,(king?20:13)*(1-.25*lift),5,0,0,Math.PI*2);
 c.fillStyle='rgba(0,8,10,'+(.32-.26*lift)+')';c.fill();
 c.translate(0,-p.height);
 if(!this.reducedMotion){
   const t=p.progress;
   const lean=p.phase==='jump' ? .15*Math.sin(Math.PI*t):p.phase==='climb' ? .035*Math.sin(2*Math.PI*t):0;
   const crouch=p.phase==='climb'?t*t:p.phase==='crest'?1:(1-t)*(1-t);
   c.rotate(side*lean);c.scale(1,1-.08*crouch);
 }
 ape.call(this,c,a,king,exposure);c.restore();
};
P.drawApeSprite=function(c,a){if(a.palisadeClimb){this.drawApe(c,a,false);return false}return sprite.call(this,c,a)};
P.drawPrimateGeometry=function(c,a,options={}){
 // Only the old source fixture needs a substitute climbing flag. The painted
 // renderer reads the real actor so animation events retain a stable identity.
 if(a.palisadeClimb&&!window.ATSVisualAssets?.manifest?.march&&window.ATSPalisadePose?.(a)?.phase!=='jump')
   return geometry.call(this,c,{...a,moving:false,climbingVehicleId:'friendly-palisade',climbUntil:Infinity},options);
 return geometry.call(this,c,a,options);
};
})();
