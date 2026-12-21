/* Offline skinning shared by the directional sprite bakers. Coordinates are
 * relative to the 112-unit turnarounds, independent of the output resolution. */
'use strict';
const cell=112;
const turn=2*Math.PI;
const leg=(mask,hip,knee,ankle,foot)=>({mask,hip,knee,ankle,foot});
const add=(a,b)=>[a[0]+b[0],a[1]+b[1]],length=(a,b)=>Math.hypot(a[0]-b[0],a[1]-b[1]);
const angles=(a,b)=>Math.atan2(b[1]-a[1],b[0]-a[0]);
// Local texture coordinates follow each individual bone. The wrist rotates
// independently so a supporting palm stays flat while the elbow opens.
function bone(c,part,a,b,A,B,top,end){
 const scale=length(A,B)/length(a,b);
 c.save();c.translate(...A);c.rotate(angles(A,B));c.scale(scale,1);
 c.rotate(-angles(a,b));c.translate(-a[0],-a[1]);
 strip(c,part,top,end);c.restore();
}
function strip(c,part,top,end){
 const k=part.layer.width/cell;
 c.drawImage(part.layer,0,top*k,cell*k,(end-top)*k,0,top,cell,end-top);
}
module.exports={leg,add,length,turn,strip,bone};
