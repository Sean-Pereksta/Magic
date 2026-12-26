/* Two identical controllers, independent bindings, both teams and both splits.
 * Only the physical Gamepad API is simulated. The court fixture disables RAF. */
const assert=require('node:assert/strict');
const onCourt=require('./court-fixture.cjs');

onCourt(async page=>{
  await page.evaluate(()=>{
    window.pads=[0,1].map(index=>({index,id:'Xbox Wireless Controller',mapping:'standard',connected:true,
      timestamp:performance.now(),axes:[0,0,0,0],
      buttons:Array.from({length:17},()=>({pressed:false,touched:false,value:0}))}));
    Object.defineProperty(navigator,'getGamepads',{configurable:true,value:()=>pads});
    window.press=(index,button,down=true)=>{
      pads[index].buttons[button]={pressed:down,touched:down,value:Number(down)};
      pads[index].timestamp=performance.now();
    };
    for(const pad of pads){
      const event=new Event('gamepadconnected');
      Object.defineProperty(event,'gamepad',{value:pad});window.dispatchEvent(event);
    }
    inputManager.tick();
  });
  await page.locator('#primaryLocalBtn').click();
  await page.locator('[data-team-size="1"]').click();
  await page.locator('#localTeamModeSelect').selectOption('cooperative');
  assert.deepEqual(await page.evaluate(()=>[twoPlayerMode,localTeamMode,teamSize]),[true,'cooperative',2]);
  const assignments=()=>page.evaluate(()=>['p1','p2'].map(slot=>{
    const profile=controllerConfig.getPlayer(slot);
    return [profile.inputMode,profile.assignment.index,inputManager.getAssignedGamepad(slot)?.index];
  }));
  await page.locator('#pairGamepads').click();
  assert.deepEqual(await assignments(),[['controller',0,0],['controller',1,1]]);
  await page.locator('#swapGamepads').click();
  assert.deepEqual(await assignments(),[['controller',1,1],['controller',0,0]]);

  // Remap the second player's Shoot on the newly swapped physical pad.
  await page.locator('[data-quick-map="p2"]').click();
  assert.equal(await page.locator('[data-controller-player="p2"]').getAttribute('aria-selected'),'true');
  assert.equal(await page.locator('#controllerAssignment').inputValue(),'pad:0');
  await page.locator('[data-bind-action="shoot"]').click();
  await page.waitForFunction(()=>document.getElementById('controllerCaptureHint').textContent.startsWith('Press a button'));
  await page.evaluate(()=>press(0,3));
  await page.waitForFunction(()=>controllerConfig.getPlayer('p2').bindings.shoot?.index===3);
  await page.evaluate(()=>press(0,3,false));
  assert.equal(await page.evaluate(()=>controllerConfig.getPlayer('p1').bindings.shoot.index),2);
  await page.locator('#controlsBackBtn').click();
  await page.locator('[data-team-size="3"]').click();

  for(const mode of ['cooperative','competitive']) for(const layout of ['vertical','horizontal']){
    await page.locator('#localTeamModeSelect').selectOption(mode);
    await page.locator('#splitLayoutSelect').selectOption(layout);
    await page.locator('#startBtn').click();
    await page.waitForFunction(()=>gameStarted&&matchPlayers.length===6);
    assert.deepEqual(await assignments(),[['controller',1,1],['controller',0,0]]);
    const result=await page.evaluate(()=>{
      countdownTimer=0;possessionFrozen=false;
      gameSettings.set('controlStyle','modern');
      // Start clear of traffic so each player's displacement tests only their own input.
      matchPlayers.filter(p=>!p.controllerSlot).forEach((p,i)=>p.group.position.set(-6+i*4,0,-8));
      p1.group.position.set(-4,0,0);p2.group.position.set(4,0,0);
      takePossession(p1,{silent:true});inputManager.tick();
      const frame=()=>{
        inputManager.tick();
        for(const p of [p1,p2]) processUnifiedInputActions(p,inputManager.getState(p.controllerSlot));
        simulateBasketball(1/60);
      };
      pads[1].axes[0]=.9;pads[0].axes[1]=-.9;press(1,7);
      for(let i=0;i<20;i++) frame();
      const one=inputManager.getState('p1'),two=inputManager.getState('p2');
      const motion=one.moveX>.8&&!one.moveY&&one.sprint&&two.moveY>.8&&!two.moveX&&!two.sprint;
      const positions=[p1.group.position.toArray(),p2.group.position.toArray()];
      pads.forEach(p=>p.axes.fill(0));press(1,7,false);frame();

      // Observe both actual WebGL draws without replacing the renderer.
      const views=[],before=scene.onBeforeRender;
      scene.onBeforeRender=function(renderer,scene,camera,...rest){
        views.push([camera===camP1?'p1':camera===camP2?'p2':'other',...renderer.getScissor(new THREE.Vector4()).toArray()]);
        before.call(this,renderer,scene,camera,...rest);
      };
      try{updateCameras(1/60);updateHUD();renderScene();}finally{scene.onBeforeRender=before;}
      press(1,2);frame();
      const first=shotCharging&&chargingPlayer===p1;
      press(1,2,false);takePossession(p2,{silent:true});frame();
      press(0,3);frame();
      const second=shotCharging&&chargingPlayer===p2;
      press(0,3,false);
      return {teams:[p1.teamId,p2.teamId],slots:[p1.controllerSlot,p2.controllerSlot],motion,positions,
        views,first,second,width:innerWidth,height:innerHeight};
    });
    const {width:w,height:h,positions:[one,two]}=result;
    const details=JSON.stringify({mode,layout,result});
    assert.deepEqual(result.teams,mode==='cooperative'?[0,0]:[0,1],details);
    assert.deepEqual(result.slots,['p1','p2'],details);
    assert.ok(result.motion&&one[0]>-3.7&&Math.abs(one[2])<.05&&two[2]<-.3&&Math.abs(two[0]-4)<.05,details);
    assert.ok(result.first&&result.second,details);
    assert.deepEqual(result.views,layout==='vertical'
      ?[['p1',0,0,w/2,h],['p2',w/2,0,w/2,h]]
      :[['p1',0,h/2,w,h/2],['p2',0,0,w,h/2]],details);
    await page.evaluate(()=>showQuickPlaySetup());
  }
  console.log('PASS: two gamepads pair, swap, remap and independently play co-op and versus in both split layouts');
}).catch(error=>{console.error(error);process.exitCode=1;});
