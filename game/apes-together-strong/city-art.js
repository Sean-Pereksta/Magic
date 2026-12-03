/* Bottom-centred city sprites share a single decoded texture. */
(()=>{
 const xs=[0,313,626,940,1254],ys=[0,317,609,938,1254];
 const frames=Array.from({length:16},(_,i)=>{
  const col=i%4,row=i>>2,x=xs[col],y=ys[row];
  return [x,y,xs[col+1]-x,ys[row+1]-y-[0,5,6,9,1,8,2,3,1,1,17,22,15,17,14,10][i]];
 });
 function draw(c,i,x,y,w,h){
  const im=window.ATSVisualAssets?.get('urban'),f=frames[i];if(!im||!f)return false;
  const k=Math.min(w/f[2],h/f[3]),a=f[2]*k,b=f[3]*k;
  c.drawImage(im,...f,x-a/2,y-b,a,b);return true;
 }
 window.ATSCityArt={draw,frames};
})();
