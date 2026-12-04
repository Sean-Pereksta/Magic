// One shared sheet for field sprites and village orders. Keep the existing
// artwork available while the browser decodes the new sheet.
(()=>{
 'use strict';
 const data=window.ATS_WALL_ART;if(!data)return;
 const image=new Image(),frames=new Map();
 const ready=new Promise(resolve=>{
  image.onload=()=>{for(const [id,[x,y,w,h]] of Object.entries(data.frames))frames.set(id,{image,x,y,w,h});resolve(true)};
  image.onerror=()=>resolve(false);
 });
 window.ATSWallArt={get:id=>frames.get(id)||null,ready};
 image.src=data.src;delete window.ATS_WALL_ART;
})();
