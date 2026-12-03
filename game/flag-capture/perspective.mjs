// Project a square grid and keep its occupants upright. The browser hit-tests
// the actual transformed buttons, including during simultaneous touch drags.
export function projection(width,height,cols,rows,flat=true) {
  const compact=width<540 || height<370;
  const angle=flat?0:(compact?26:34)*Math.PI/180;
  const a=Math.cos(angle),s=Math.sin(angle);
  const across=cols*a+rows*s,down=cols*s+rows*a;
  const roomW=Math.max(1,width-18),roomH=Math.max(1,height-10);
  const tilt=flat?1:Math.min(.87,Math.max(.55,(roomH*across/roomW-1.38)/down));
  const top=flat ? .18 : .48,depth=flat ? .38 : .9;
  const cell=Math.min(roomW/across,roomH/(down*tilt+top+depth));
  // Inverse projection maps screen vertical to (s/tilt,a/tilt) on the board.
  const vx=s/tilt,vy=a/tilt;
  return {
    '--plane':`matrix(${a},${s*tilt},${-s},${a*tilt},0,0)`,
    '--face':`matrix(${a},${-s},${vx},${vy},0,0)`,
    '--south':`matrix(1,0,${vx},${vy},0,0)`,
    '--east':`matrix(0,1,${vx},${vy},0,0)`,
    '--square':cell+'px','--island':depth*cell+'px',
    '--lift':(top-depth)*cell/2+'px',
    '--grid-w':cols*cell+'px','--grid-h':rows*cell+'px'
  };
}

if(typeof document!=='undefined'){
  const root=document.documentElement,app=document.getElementById('app');
  // Start everyone overhead, including returning players from the angled release.
  const cameraKey='rift.camera.v2';
  let flat=true,arena=null;
  try{flat=localStorage.getItem(cameraKey)!=='angled'}catch{}
  function fit(){
    if(!arena?.isConnected)return;
    const board=arena.querySelector('.board');
    if(!board)return;
    const cols=Number(board.style.getPropertyValue('--columns')),rows=Number(board.style.getPropertyValue('--rows'));
    if(!cols||!rows)return;
    root.dataset.camera=flat?'flat':'angled';
    for(const [name,value] of Object.entries(projection(arena.clientWidth,arena.clientHeight,cols,rows,flat))){
      if(root.style.getPropertyValue(name)!==value)root.style.setProperty(name,value);
    }
  }
  const observer=new ResizeObserver(fit);
  function mount(){
    const next=app.querySelector('.arena');
    if(arena!==next){observer.disconnect();arena=next;if(arena)observer.observe(arena)}
    fit();
  }
  new MutationObserver(mount).observe(app,{childList:true});
  document.addEventListener('click',event=>{
    const button=event.target.closest('button[data-camera]');
    if(!button)return;
    flat=!flat;
    try{localStorage.setItem(cameraKey,flat?'flat':'angled')}catch{}
    fit();
    button.textContent=flat?'Use angled board':'Use overhead board';
  });
  mount();
}

