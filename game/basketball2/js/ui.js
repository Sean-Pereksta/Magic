function buildMenu(){
  loadMatchSetup();
  buildPrimaryMenu();
  buildTeamTacticsSelectors();
  buildCharacterCards("tourP1Cards","tournamentP1");
  setupSneakerSelectors();
  setupJerseySelectors();
  buildEquipmentSelectors();
  setupCourtSelector();
  setupTournamentSelectors();
  buildCustomRosterSetup();

  document.getElementById("onePlayerBtn").onclick = () => {
    twoPlayerMode = false;
    refreshMatchSetup();
    saveMatchSetup();
  };

  document.getElementById("twoPlayerBtn").onclick = () => {
    twoPlayerMode = true;
    refreshMatchSetup();
    saveMatchSetup();
  };

  document.querySelectorAll("[data-team-size]").forEach(button=>{
    button.onclick=()=>{
      teamSize=Number(button.dataset.teamSize);
      if(teamSize===1) localTeamMode="competitive";
      syncCustomRosterBudget();
      if(customRosterDraft.enabled){
        customRosterDraft=BasketballCustomRosters.fill(customRosterDraft,teamSize,customRosterCatalog(),[`classic:${selectedP1}`,`classic:${selectedP2}`]);
        saveCustomRosterDraft();
      }
      refreshMatchSetup();
      saveMatchSetup();
    };
  });
  document.getElementById("localTeamModeSelect").onchange=event=>{
    localTeamMode=event.target.value;
    if(localTeamMode==="cooperative"&&teamSize===1){
      // Use the existing size handler to fill both teams within their budgets.
      document.querySelector('[data-team-size="2"]').click();
      return;
    }
    refreshMatchSetup();
    saveMatchSetup();
  };
  document.getElementById("splitLayoutSelect").onchange=event=>{
    splitLayout=event.target.value;
    saveMatchSetup();
  };
  refreshMatchSetup();

  const diffBox = document.getElementById("difficultyButtons");
  Object.keys(difficultySettings).forEach(d => {
    const btn = document.createElement("button");
    btn.className = "difficultyBtn" + (d === selectedDifficulty ? " selected" : "");
    btn.textContent = d.toUpperCase();
    btn.setAttribute("aria-pressed",String(d===selectedDifficulty));
    btn.onclick = () => {
      selectedDifficulty = d;
      saveMatchSetup();
      document.querySelectorAll(".difficultyBtn").forEach(b => {b.classList.remove("selected");b.setAttribute("aria-pressed","false");});
      btn.classList.add("selected");
      btn.setAttribute("aria-pressed","true");
    };
    diffBox.appendChild(btn);
  });

  buildOptionButtons("gameModeButtons",[
    {label:"First to 7",onClick:()=>targetScore=7,selected:()=>targetScore===7},
    {label:"First to 11",onClick:()=>targetScore=11,selected:()=>targetScore===11},
    {label:"First to 21",onClick:()=>targetScore=21,selected:()=>targetScore===21}
  ]);
  buildOptionButtons("ruleButtons",[
    {label:"Win by 2",onClick:()=>{gameMode.winBy2=!gameMode.winBy2;winBy=gameMode.winBy2?2:1;},selected:()=>gameMode.winBy2},
    {label:"Make it take it",onClick:()=>gameMode.makeItTakeIt=!gameMode.makeItTakeIt,selected:()=>gameMode.makeItTakeIt},
    {label:"Loser's ball",onClick:()=>gameMode.losersBall=!gameMode.losersBall,selected:()=>gameMode.losersBall},
    {label:"Simulation",onClick:()=>gameSettings.set("gameplayPreset","simulation"),selected:()=>gameSettings.get("gameplayPreset")==="simulation"},
    {label:"Arcade",onClick:()=>gameSettings.set("gameplayPreset","arcade"),selected:()=>gameSettings.get("gameplayPreset")==="arcade"}
  ]);
  buildOptionButtons("qualityButtons",[
    {label:"Auto",onClick:()=>{gameSettings.set("quality","auto");adaptiveQuality.applyRequestedLevel();},selected:()=>gameSettings.get("quality")==="auto"},
    {label:"Low",onClick:()=>{gameSettings.set("quality","low");adaptiveQuality.applyRequestedLevel();},selected:()=>gameSettings.get("quality")==="low"},
    {label:"Medium",onClick:()=>{gameSettings.set("quality","medium");adaptiveQuality.applyRequestedLevel();},selected:()=>gameSettings.get("quality")==="medium"},
    {label:"High",onClick:()=>{gameSettings.set("quality","high");adaptiveQuality.applyRequestedLevel();},selected:()=>gameSettings.get("quality")==="high"},
    {label:"Ultra",onClick:()=>{gameSettings.set("quality","ultra");adaptiveQuality.applyRequestedLevel();},selected:()=>gameSettings.get("quality")==="ultra"}
  ]);

  document.getElementById("startBtn").onclick = ()=>{ tutorialMode=false; startGame(); };
  document.getElementById("hideUiBtn").onclick = toggleUI;
  document.getElementById("rematchBtn").onclick = () => rematchSamePlayers();
  document.getElementById("changeCharsBtn").onclick = () => returnToCharacterMenu();
  showPrimaryMenu();
  document.querySelectorAll("#menu .sneakerArrow").forEach(button=>{
    if(button.hasAttribute("aria-label")) return;
    const title=button.closest(".sneakerBox")?.querySelector(".sneakerTitle")?.textContent||"style";
    button.setAttribute("aria-label",`${button.id.endsWith("Prev")?"Previous":"Next"} ${title}`);
  });
}

function buildPrimaryMenu(){
  document.getElementById("primaryQuickPlayBtn").onclick = ()=>showQuickPlaySetup();
  document.getElementById("primary1v1Btn").onclick = ()=>showQuickPlaySetup(1,false);
  document.getElementById("primary2v2Btn").onclick = ()=>showQuickPlaySetup(2,false);
  document.getElementById("primary3v3Btn").onclick = ()=>showQuickPlaySetup(3,false);
  document.getElementById("primaryLocalBtn").onclick = ()=>showQuickPlaySetup(null,true);
  document.getElementById("primaryTournamentBtn").onclick = ()=>showTournamentSetup();
  document.getElementById("primaryLoadTournamentBtn").onclick = ()=>loadTournament();
  document.getElementById("quickPlayBackBtn").onclick = ()=>showPrimaryMenu();
  document.getElementById("tournamentSetupBackBtn").onclick = ()=>showPrimaryMenu();
  document.getElementById("startTournamentBtn").onclick = ()=>startNewTournament();
  document.getElementById("saveTournamentBtn").onclick = ()=>saveTournament();
  document.getElementById("continueTournamentBtn").onclick = ()=>continueTournamentFlow();
  document.getElementById("betweenMainMenuBtn").onclick = ()=>showPrimaryMenu();
}

function showMenuScreen(id){
  document.querySelectorAll("#menuBox .menuScreen").forEach(el=>el.classList.remove("active"));
  const target = document.getElementById(id);
  if(target) target.classList.add("active");
  document.getElementById("menu").style.display = "flex";
  document.getElementById("menuBox").scrollTop=0;
  if(typeof updateControllerSettingsVisibility==="function") updateControllerSettingsVisibility();
  if(target){
    const heading=target.querySelector("h1");
    if(heading){ heading.tabIndex=-1; heading.focus({preventScroll:true}); }
  }
}
function showPrimaryMenu(message=""){
  if(typeof readChallenge!=="undefined") readChallenge.stop();
  if(typeof leaveRiseMatch==="function") leaveRiseMatch();
  customMatchRoster=null;
  inputManager.clearAll();
  resetPlayerShotFeedback();
  gameStarted = false;
  gamePaused = false;
  tutorialMode = false;
  tutorialCoach?.stop();
  document.body.classList.remove("tutorial-active","touch-controls-active");
  isTournamentGame = false;
  isChampionshipGame = false;
  showMenuScreen("primaryMenuScreen");
  document.getElementById("primaryMenuMsg").textContent = message;
  updateSavedMatchSummary();
}
function showQuickPlaySetup(size=null,local=null){
  if(typeof readChallenge!=="undefined") readChallenge.stop();
  if(typeof leaveRiseMatch==="function") leaveRiseMatch();
  customMatchRoster=null;
  gameStarted=false;
  gamePaused=false;
  tutorialMode=false;
  tutorialCoach?.stop();
  inputManager.clearAll();
  resetPlayerShotFeedback();
  document.body.classList.remove("tutorial-active","touch-controls-active");
  loadMatchSetup();
  const previousTeamSize=teamSize;
  isTournamentGame=false;
  isChampionshipGame=false;
  if(size!==null) teamSize=size;
  if(local!==null) twoPlayerMode=local;
  if(teamSize===1) localTeamMode="competitive";
  const budgetChanged=loadCustomRosterDraft();
  customRosterDraft.enabled=true;
  const pool=customRosterCatalog();
  const hasPicks=customRosterDraft.teams.some(ids=>ids.some(Boolean));
  if(!hasPicks){
    customRosterDraft=BasketballCustomRosters.rollRandom(customRosterDraft,teamSize,pool.filter(entry=>entry.source==='Quick Play'));
  }else if(previousTeamSize!==teamSize||budgetChanged){
    customRosterDraft=BasketballCustomRosters.fill(customRosterDraft,teamSize,pool);
  }
  saveCustomRosterDraft();
  refreshMatchSetup();
  refreshSneakerSelectorUI();
  refreshJerseySelectorUI();
  document.querySelectorAll(".equipment-picker").forEach(picker=>picker.remove());
  buildEquipmentSelectors();
  saveMatchSetup();
  showMenuScreen("quickPlayScreen");
}

function loadMatchSetup(){
  try{
    const saved=JSON.parse(localStorage.getItem("basketball2MatchV1")||"null");
    if(!saved) return;
    teamSize=[1,2,3].includes(saved.teamSize)?saved.teamSize:1;
    twoPlayerMode=!!saved.twoPlayerMode;
    localTeamMode=saved.localTeamMode==="cooperative"&&teamSize>1?"cooperative":"competitive";
    splitLayout=saved.splitLayout==="horizontal"?"horizontal":"vertical";
    if(difficultySettings[saved.difficulty]) selectedDifficulty=saved.difficulty;
    for(const [key,items] of [["p1Jersey",jerseys],["p2Jersey",jerseys],["p1Sneaker",sneakers],["p2Sneaker",sneakers]]){
      if(!Object.hasOwn(items,saved[key])) continue;
      if(key==="p1Jersey") selectedP1Jersey=saved[key];
      else if(key==="p2Jersey") selectedP2Jersey=saved[key];
      else if(key==="p1Sneaker") selectedP1Sneaker=saved[key];
      else selectedP2Sneaker=saved[key];
    }
    if(Object.hasOwn(profiles,saved.p1Profile)) selectedP1=saved.p1Profile;
    if(Object.hasOwn(profiles,saved.p2Profile)) selectedP2=saved.p2Profile;
    selectedP1Equipment=sanitizeBasketballEquipment(saved.p1Equipment);
    selectedP2Equipment=sanitizeBasketballEquipment(saved.p2Equipment);
    if(Array.isArray(saved.offensiveStyles)){
      teamOffensiveStyles=teamOffensiveStyles.map((fallback,index)=>
        Object.hasOwn(OFFENSIVE_STYLES,saved.offensiveStyles[index])?saved.offensiveStyles[index]:fallback);
    }
  }catch(error){ /* Unavailable storage leaves the playable defaults intact. */ }
}

function saveMatchSetup(){
  try{
    localStorage.setItem("basketball2MatchV1",JSON.stringify({teamSize,twoPlayerMode,localTeamMode,splitLayout,difficulty:selectedDifficulty,offensiveStyles:[...teamOffensiveStyles],p1Profile:selectedP1,p2Profile:selectedP2,p1Jersey:selectedP1Jersey,p2Jersey:selectedP2Jersey,p1Sneaker:selectedP1Sneaker,p2Sneaker:selectedP2Sneaker,p1Equipment:selectedP1Equipment,p2Equipment:selectedP2Equipment}));
  }catch(error){ /* Private browsing can disallow persistent settings. */ }
}

function refreshMatchSetup(){
  document.getElementById("readChallengeBtn").hidden=teamSize!==3||twoPlayerMode;
  if(teamSize===1) localTeamMode="competitive";
  document.querySelectorAll("[data-team-size]").forEach(button=>{
    const selected=Number(button.dataset.teamSize)===teamSize;
    button.classList.toggle("selected",selected);
    button.setAttribute("aria-pressed",String(selected));
  });
  document.getElementById("onePlayerBtn").classList.toggle("selected",!twoPlayerMode);
  document.getElementById("twoPlayerBtn").classList.toggle("selected",twoPlayerMode);
  document.getElementById("onePlayerBtn").setAttribute("aria-pressed",String(!twoPlayerMode));
  document.getElementById("twoPlayerBtn").setAttribute("aria-pressed",String(twoPlayerMode));
  document.getElementById("localSetupOptions").hidden=!twoPlayerMode;
  const assignment=document.getElementById("localTeamModeSelect");
  assignment.value=localTeamMode;
  assignment.querySelector('[value="cooperative"]').textContent=teamSize===1?"Same team vs. AI · Switch to 2v2":"Same team vs. AI";
  document.getElementById("splitLayoutSelect").value=splitLayout;
  document.getElementById("p2Title").textContent=twoPlayerMode?(localTeamMode==="cooperative"?"Player 2 · Teammate":"Player 2 · Opponent"):"Opponent Captain";
  const count=teamSize-1;
  const description=twoPlayerMode
    ?(localTeamMode==="cooperative"?`You and Player 2${teamSize===3?" + one AI teammate":""} against ${teamSize} AI opponents.`:`Player 1 versus Player 2${count?`, each with ${count} AI teammate${count>1?"s":""}`:""}.`)
    :`You${count?` + ${count} AI teammate${count>1?"s":""}`:""} against ${teamSize} AI opponent${teamSize>1?"s":""}.`;
  document.getElementById("matchSetupSummary").textContent=description;
  document.getElementById("quickPlayTitle").textContent=`${teamSize}v${teamSize} · ${twoPlayerMode?"Local Split Screen":"Quick Play"}`;
  document.getElementById("modeText").textContent=`${teamSize}v${teamSize}${twoPlayerMode?" · Local":""}`;
  refreshTeamTacticsSelectors();
  refreshCustomRosterSetup();
  updateInputDeviceUI();
}

function buildTeamTacticsSelectors(){
  ["blue","coral"].forEach((team,index)=>{
    const select=document.getElementById(`${team}OffenseSelect`);
    Object.entries(OFFENSIVE_STYLES).forEach(([key,style])=>{
      const option=document.createElement("option");
      option.value=key;
      option.textContent=style.label;
      select.appendChild(option);
    });
    select.onchange=()=>{
      if(!Object.hasOwn(OFFENSIVE_STYLES,select.value)) return;
      teamOffensiveStyles[index]=select.value;
      refreshTeamTacticsSelectors();
      saveMatchSetup();
    };
  });
}

function refreshTeamTacticsSelectors(){
  const tactics=document.getElementById("teamTacticsCard");
  if(!tactics) return;
  tactics.hidden=teamSize===1;
  ["blue","coral"].forEach((team,index)=>{
    const key=Object.hasOwn(OFFENSIVE_STYLES,teamOffensiveStyles[index])?teamOffensiveStyles[index]:"balanced";
    const select=document.getElementById(`${team}OffenseSelect`);
    select.value=key;
    select.disabled=teamSize===1;
    document.getElementById(`${team}OffenseDescription`).textContent=OFFENSIVE_STYLES[key].description;
    document.getElementById(`${team}OffenseDiagram`).innerHTML=offensiveStyleDiagram(key,team);
  });
}

function offensiveStyleDiagram(key,team){
  const routes={
    balanced:'<path d="M24 61 60 73 96 54"/><path d="M60 68V43"/>',
    motion:'<path d="M24 61Q26 29 54 24M96 54Q73 46 60 73M60 73Q30 80 24 61"/>',
    pick_roll:'<path d="M24 61Q43 46 60 55T75 25"/><path d="M59 54 62 26"/><path class="tactic-screen" d="m49 49 13 8"/>',
    drive_kick:'<path d="M60 73V38M60 38 26 54M60 38 96 54"/>',
    pick_pop:'<path d="M24 61Q43 46 60 55T75 25M59 54 98 61"/><path class="tactic-screen" d="m49 49 13 8"/>',
    isolation:'<path d="M60 73Q84 60 65 28M24 61 15 46M96 54 105 40"/>',
    give_go:'<path d="M24 61 96 54M24 61Q30 30 60 24M96 54 60 24"/>',
    post_up:'<path d="M24 61 63 32M63 32 63 20M96 54 103 65"/>',
    fast_break:'<path d="M24 75 35 28M60 73 60 23M96 75 85 28M60 62 85 28"/>'
  };
  return `<svg viewBox="0 0 120 88" focusable="false"><defs><marker id="tactic-arrow-${team}" viewBox="0 0 6 6" refX="5" refY="3" markerWidth="5" markerHeight="5" orient="auto-start-reverse"><path d="M0 0 6 3 0 6"/></marker></defs><path class="tactic-court" d="M8 81V7h104v74M38 7v28h44V7M38 35a22 22 0 0 0 44 0M18 7v10a42 42 0 0 0 84 0V7"/><path class="tactic-hoop" d="M51 14h18m-9 0v5"/><g class="tactic-routes" style="marker-end:url(#tactic-arrow-${team})">${routes[key]||routes.balanced}</g><circle cx="24" cy="61" r="5"/><circle cx="60" cy="73" r="5"/><circle cx="96" cy="54" r="5"/><circle class="tactic-ball" cx="28" cy="59" r="2"/></svg>`;
}

function updateSavedMatchSummary(){
  let size=teamSize,local=twoPlayerMode;
  try{
    const saved=JSON.parse(localStorage.getItem("basketball2MatchV1")||"null");
    if(saved){size=[1,2,3].includes(saved.teamSize)?saved.teamSize:1;local=!!saved.twoPlayerMode;}
  }catch(error){ /* A missing save uses the current playable matchup. */ }
  document.getElementById("savedMatchSummary").textContent=`${size}v${size} · ${local?"Local Split Screen":"Solo"} · Your saved matchup`;
}
function showTournamentSetup(message=""){
  showMenuScreen("tournamentSetupScreen");
  document.getElementById("tournamentSetupMsg").textContent = message;
  refreshTournamentSelectorUI();
}

function setupSneakerSelectors(){
  const rotate = (which,dir)=>{
    if(which === "p1"){
      const i = sneakerKeys.indexOf(selectedP1Sneaker);
      selectedP1Sneaker = sneakerKeys[(i + dir + sneakerKeys.length) % sneakerKeys.length];
    }else{
      const i = sneakerKeys.indexOf(selectedP2Sneaker);
      selectedP2Sneaker = sneakerKeys[(i + dir + sneakerKeys.length) % sneakerKeys.length];
    }
    refreshSneakerSelectorUI();
    saveMatchSetup();
  };
  document.getElementById("p1SneakerPrev").onclick = ()=>rotate("p1",-1);
  document.getElementById("p1SneakerNext").onclick = ()=>rotate("p1",1);
  document.getElementById("p2SneakerPrev").onclick = ()=>rotate("p2",-1);
  document.getElementById("p2SneakerNext").onclick = ()=>rotate("p2",1);
  refreshSneakerSelectorUI();
}

function refreshSneakerSelectorUI(){
  document.getElementById("p1SneakerName").textContent = sneakers[selectedP1Sneaker].name;
  document.getElementById("p2SneakerName").textContent = sneakers[selectedP2Sneaker].name;
  document.getElementById("p1SneakerStyle").textContent = sneakers[selectedP1Sneaker].style || "Style";
  document.getElementById("p2SneakerStyle").textContent = sneakers[selectedP2Sneaker].style || "Style";
  drawSneakerPreview(document.getElementById("p1SneakerPreview"),sneakers[selectedP1Sneaker],performance.now()*.001);
  drawSneakerPreview(document.getElementById("p2SneakerPreview"),sneakers[selectedP2Sneaker],performance.now()*.001 + .8);
  refreshCharacterCardPreviews();
}

function setupJerseySelectors(){
  const rotate = (which,dir)=>{
    if(which === "p1"){
      const i = jerseyKeys.indexOf(selectedP1Jersey);
      selectedP1Jersey = jerseyKeys[(i + dir + jerseyKeys.length) % jerseyKeys.length];
    }else{
      const i = jerseyKeys.indexOf(selectedP2Jersey);
      selectedP2Jersey = jerseyKeys[(i + dir + jerseyKeys.length) % jerseyKeys.length];
    }
    refreshJerseySelectorUI();
    saveMatchSetup();
  };
  document.getElementById("p1JerseyPrev").onclick = ()=>rotate("p1",-1);
  document.getElementById("p1JerseyNext").onclick = ()=>rotate("p1",1);
  document.getElementById("p2JerseyPrev").onclick = ()=>rotate("p2",-1);
  document.getElementById("p2JerseyNext").onclick = ()=>rotate("p2",1);
  refreshJerseySelectorUI();
}
function refreshJerseySelectorUI(){
  document.getElementById("p1JerseyName").textContent = jerseys[selectedP1Jersey].name;
  document.getElementById("p2JerseyName").textContent = jerseys[selectedP2Jersey].name;
  document.getElementById("p1JerseyStyle").textContent = jerseys[selectedP1Jersey].style || "Style";
  document.getElementById("p2JerseyStyle").textContent = jerseys[selectedP2Jersey].style || "Style";
  drawJerseyPreview(document.getElementById("p1JerseyPreview"),jerseys[selectedP1Jersey]);
  drawJerseyPreview(document.getElementById("p2JerseyPreview"),jerseys[selectedP2Jersey]);
  refreshCharacterCardPreviews();
}

function setupTournamentSelectors(){
  const rotateSneaker = (dir)=>{
    const i = sneakerKeys.indexOf(selectedP1Sneaker);
    selectedP1Sneaker = sneakerKeys[(i + dir + sneakerKeys.length) % sneakerKeys.length];
    refreshTournamentSelectorUI();
  };
  const rotateJersey = (dir)=>{
    const i = jerseyKeys.indexOf(selectedP1Jersey);
    selectedP1Jersey = jerseyKeys[(i + dir + jerseyKeys.length) % jerseyKeys.length];
    refreshTournamentSelectorUI();
  };
  document.getElementById("tourP1SneakerPrev").onclick = ()=>rotateSneaker(-1);
  document.getElementById("tourP1SneakerNext").onclick = ()=>rotateSneaker(1);
  document.getElementById("tourP1JerseyPrev").onclick = ()=>rotateJersey(-1);
  document.getElementById("tourP1JerseyNext").onclick = ()=>rotateJersey(1);
  refreshTournamentSelectorUI();
}
function refreshTournamentSelectorUI(){
  document.getElementById("tourP1SneakerName").textContent = sneakers[selectedP1Sneaker].name;
  document.getElementById("tourP1SneakerStyle").textContent = sneakers[selectedP1Sneaker].style || "Style";
  drawSneakerPreview(document.getElementById("tourP1SneakerPreview"),sneakers[selectedP1Sneaker],performance.now()*.001 + .3);
  document.getElementById("tourP1JerseyName").textContent = jerseys[selectedP1Jersey].name;
  document.getElementById("tourP1JerseyStyle").textContent = jerseys[selectedP1Jersey].style || "Style";
  drawJerseyPreview(document.getElementById("tourP1JerseyPreview"),jerseys[selectedP1Jersey]);
  document.querySelectorAll("#tourP1Cards .card").forEach((card)=>{
    const key = card.querySelector(".cardPreview")?.dataset.profile;
    if(key && profiles[key]) drawProfileCardPreview(card.querySelector(".cardPreview"),profiles[key],selectedP1Jersey,selectedP1Sneaker);
    card.classList.toggle("selected",key === selectedP1);
    card.setAttribute("aria-pressed",String(key===selectedP1));
  });
}

function setupCourtSelector(){
  const rotate=(dir)=>{
    const i = courtKeys.indexOf(selectedCourt);
    selectedCourt = courtKeys[(i + dir + courtKeys.length) % courtKeys.length];
    refreshCourtSelectorUI();
  };
  document.getElementById("courtPrev").onclick = ()=>rotate(-1);
  document.getElementById("courtNext").onclick = ()=>rotate(1);
  refreshCourtSelectorUI();
}
function refreshCharacterCardPreviews(){
  document.querySelectorAll("#p1Cards .card").forEach((card)=>{
    const key = card.querySelector(".cardPreview")?.dataset.profile;
    if(key && profiles[key]) drawProfileCardPreview(card.querySelector(".cardPreview"),profiles[key],selectedP1Jersey,selectedP1Sneaker);
    card.classList.toggle("selected",key===selectedP1);card.setAttribute("aria-pressed",String(key===selectedP1));
  });
  document.querySelectorAll("#p2Cards .card").forEach((card)=>{
    const key = card.querySelector(".cardPreview")?.dataset.profile;
    if(key && profiles[key]) drawProfileCardPreview(card.querySelector(".cardPreview"),profiles[key],selectedP2Jersey,selectedP2Sneaker);
    card.classList.toggle("selected",key===selectedP2);card.setAttribute("aria-pressed",String(key===selectedP2));
  });
}

function refreshCourtSelectorUI(){
  document.getElementById("courtName").textContent = courts[selectedCourt].name;
  document.getElementById("courtStyle").textContent = courts[selectedCourt].style || (courts[selectedCourt].theme || "Theme");
  drawCourtPreview(document.getElementById("courtPreview"),courts[selectedCourt]);
}

function createTournamentEnemies(){
  return createNationalTourEnemies();
  /* Legacy opponent ladder retained below only for save migration reference. */
  return [
    {id:"e1",name:"Rookie Park Guard",profileKey:"sky",sneakerKey:"classic",jerseyKey:"classicBlue",courtKey:"classicArena",difficultyKey:"rookie",wins:0,losses:0},
    {id:"e2",name:"Street Slasher",profileKey:"rocket",sneakerKey:"street",jerseyKey:"cityRush",courtKey:"neonStreet",difficultyKey:"easy",wins:0,losses:0},
    {id:"e3",name:"Neon Shooter",profileKey:"smooth",sneakerKey:"midnightPulse",jerseyKey:"neonNight",courtKey:"beachCourt",difficultyKey:"easy",wins:0,losses:0},
    {id:"e4",name:"Paint Bully",profileKey:"bruiser",sneakerKey:"beastClaws",jerseyKey:"beastMode",courtKey:"royalCourt",difficultyKey:"normal",wins:0,losses:0},
    {id:"e5",name:"Coastline Wing",profileKey:"flash",sneakerKey:"lightning",jerseyKey:"skyline",courtKey:"blacktop",difficultyKey:"normal",wins:0,losses:0},
    {id:"e6",name:"Royal Defender",profileKey:"claw",sneakerKey:"royalRush",jerseyKey:"royalGold",courtKey:"galaxyCourt",difficultyKey:"hard",wins:0,losses:0},
    {id:"e7",name:"Blacktop Claw",profileKey:"claw",sneakerKey:"tigerClaw",jerseyKey:"darkClaw",courtKey:"lavaRun",difficultyKey:"hard",wins:0,losses:0},
    {id:"e8",name:"Galaxy Shotmaker",profileKey:"smooth",sneakerKey:"galaxyFoams",jerseyKey:"galaxy",courtKey:"thunderCourt",difficultyKey:"elite",wins:0,losses:0},
    {id:"e9",name:"Lava Bruiser",profileKey:"bruiser",sneakerKey:"lavaBurst",jerseyKey:"inferno",courtKey:"sunsetPark",difficultyKey:"elite",wins:0,losses:0},
    {id:"e10",name:"Ice Tower",profileKey:"tower",sneakerKey:"iceFangHighs",jerseyKey:"frostbite",courtKey:"icePalace",difficultyKey:"nightmare",wins:0,losses:0},
    {id:"e11",name:"Cyber Reaper",profileKey:"rimreaper",sneakerKey:"chromeFlash",jerseyKey:"chromeElite",courtKey:"cyberGrid",difficultyKey:"nightmare",wins:0,losses:0},
    {id:"e12",name:"Final Boss Sniper",profileKey:"deeprange",sneakerKey:"thunderBeasts",jerseyKey:"royalLegacy",courtKey:"jungleRun",difficultyKey:"legend",wins:0,losses:0}
  ];
}
function startNewTournament(){
  tournamentState = createNationalTourState();
  gameSettings.set("gameplayPreset","simulation");
  saveTournament(false);
  showTournamentBetweenRounds("Your national tour begins in Seattle.");
}
function startTournamentRound(){
  if(!tournamentState) return;
  const idx = Math.max(0,Math.min(tournamentState.currentStopIndex ?? tournamentState.round-1,tournamentState.enemies.length-1));
  currentTournamentEnemy = tournamentState.enemies[idx];
  tournamentState.currentStopIndex = idx;
  tournamentState.round = idx+1;
  tournamentState.nextOpponentId = currentTournamentEnemy.id;
  tournamentState.nextCourtKey = currentTournamentEnemy.courtKey;
  isTournamentGame = true;
  isChampionshipGame = idx === NATIONAL_TOUR_STOPS.length-1;
  gameSettings.set("gameplayPreset","simulation");
  startGame();
}
function finishTournamentGame(winner){
  gameStarted = false;
  updateTouchPresentation();
  const playerWon = winner === "p1";
  if(playerWon) tournamentState.playerWins += 1; else tournamentState.playerLosses += 1;
  if(currentTournamentEnemy){
    if(playerWon) currentTournamentEnemy.losses += 1; else currentTournamentEnemy.wins += 1;
  }
  const stopIndex = tournamentState.currentStopIndex ?? tournamentState.round-1;
  const stop = NATIONAL_TOUR_STOPS[stopIndex];
  const earnedXP = awardTourResult(playerWon);
  tournamentState.completedGames.push({
    round:stopIndex+1,
    type:isChampionshipGame?"championship":"tour-stop",
    city:stop?.city,
    opponentId:currentTournamentEnemy?.id,
    result:playerWon?"W":"L",
    xp:earnedXP,
    score:[scoreP1,scoreP2]
  });
  triggerSlowMo(.35,.65);
  if(isChampionshipGame){
    tournamentState.finalsComplete = playerWon;
    tournamentState.champion = playerWon ? TOURNAMENT_PLAYER_ID : null;
    saveTournament(false);
    if(playerWon) showTournamentVictory();
    else showTournamentBetweenRounds(`Las Vegas defended the crown. You earned ${earnedXP} XP—study the matchup and try again.`);
    return;
  }
  tournamentState.travelFrom = stopIndex;
  if(playerWon) tournamentState.currentStopIndex = Math.min(NATIONAL_TOUR_STOPS.length-1,stopIndex+1);
  tournamentState.travelTo = tournamentState.currentStopIndex;
  tournamentState.round = tournamentState.currentStopIndex+1;
  const next = tournamentState.enemies[tournamentState.currentStopIndex];
  tournamentState.nextOpponentId = next.id;
  tournamentState.nextCourtKey = next.courtKey;
  saveTournament(false);
  const result = playerWon
    ? `${stop.city} conquered. +${earnedXP} XP. The tour moves to ${NATIONAL_TOUR_STOPS[tournamentState.currentStopIndex].city}.`
    : `${stop.city} stays unfinished. +${earnedXP} XP. Rematch when ready.`;
  showTournamentBetweenRounds(result);
}
function simulateEnemyRoundResults(){
  if(!tournamentState) return;
  const shuffled = [...tournamentState.enemies].sort(()=>Math.random()-.5);
  for(let i=0;i<shuffled.length-1;i+=2){
    const a = shuffled[i], b = shuffled[i+1];
    const sa = tournamentDifficultyStrength[a.difficultyKey] || 1;
    const sb = tournamentDifficultyStrength[b.difficultyKey] || 1;
    let chanceA = sa/(sa+sb);
    chanceA = THREE.MathUtils.clamp(chanceA + (Math.random()-.5)*0.18,0.12,0.88);
    const aWon = Math.random() < chanceA;
    if(aWon){ a.wins++; b.losses++; } else { b.wins++; a.losses++; }
    tournamentState.completedGames.push({round:tournamentState.round,type:"sim",a:a.id,b:b.id,winner:aWon?a.id:b.id});
  }
}
function updateTournamentStandings(){
  if(!tournamentState) return;
  const rows = [{id:TOURNAMENT_PLAYER_ID,name:"You",wins:tournamentState.playerWins,losses:tournamentState.playerLosses,strength:6,difficultyKey:"player"}];
  tournamentState.enemies.forEach(e=>rows.push({id:e.id,name:e.name,wins:e.wins,losses:e.losses,strength:tournamentDifficultyStrength[e.difficultyKey]||1,difficultyKey:e.difficultyKey}));
  rows.sort((a,b)=> (b.wins-a.wins) || (a.losses-b.losses) || (b.strength-a.strength) || (Math.random()-.5));
  tournamentState.standings = rows.map((r,idx)=>({...r,rank:idx+1}));
}
function standingsHTML(){
  const rows = (tournamentState?.standings || []).map(r=>{
    const last = [...(tournamentState.completedGames||[])].reverse().find(g=>g.opponentId===r.id || g.a===r.id || g.b===r.id || (r.id===TOURNAMENT_PLAYER_ID && g.result));
    const lastResult = r.id===TOURNAMENT_PLAYER_ID ? (last?.result || "-") : (last?.winner===r.id?"W":(last?"L":"-"));
    return `<tr class="${r.id===TOURNAMENT_PLAYER_ID?"playerRow":""}"><td>${r.rank}</td><td>${r.name}</td><td>${r.wins}-${r.losses}</td><td>${lastResult}</td><td>${r.difficultyKey.toUpperCase()}</td></tr>`;
  }).join("");
  return `<div class="sectionTitle">Tournament Standings</div><table class="standingsTable"><thead><tr><th>Rank</th><th>Player/Enemy</th><th>Record</th><th>Last Result</th><th>Difficulty/Strength</th></tr></thead><tbody>${rows}</tbody></table><div class="sub">Top 2 after Round 12 advance to the Championship.</div>`;
}
function showTournamentBetweenRounds(resultText="Tour updated."){
  showMenuScreen("tournamentBetweenScreen");
  const stop = getCurrentTourStop();
  document.getElementById("saveTournamentBtn").textContent = "Save Tour";
  document.getElementById("continueTournamentBtn").textContent = tournamentState.finalsComplete ? "Champion" : `Play ${stop.city}`;
  document.getElementById("betweenMainMenuBtn").textContent = "Main Menu";
  document.getElementById("saveTournamentBtn").onclick = ()=>saveTournament();
  document.getElementById("continueTournamentBtn").onclick = ()=>continueTournamentFlow();
  document.getElementById("betweenMainMenuBtn").onclick = ()=>showPrimaryMenu();
  document.getElementById("tournamentBetweenTitle").textContent = tournamentState.finalsComplete ? "National 1v1 Champion" : "National 1v1 Tour";
  document.getElementById("tournamentBetweenSub").textContent = resultText;
  renderNationalTour(document.getElementById("tournamentStandingsWrap"),tournamentState);
  document.getElementById("tournamentNextPreview").textContent = tournamentState.finalsComplete ? "The national crown is yours." : `${stop.city} · ${(courts[stop.courtKey]||{}).name || stop.courtKey}`;
  document.getElementById("tournamentBetweenMsg").textContent = "";
}
function saveTournament(showToast=true){
  if(!tournamentState) return;
  localStorage.setItem(TOURNAMENT_SAVE_KEY,JSON.stringify(tournamentState));
  if(showToast){
    const el = document.getElementById("tournamentBetweenMsg");
    if(el) el.textContent = "Tour saved.";
  }
}
function loadTournament(){
  const raw = localStorage.getItem(TOURNAMENT_SAVE_KEY) || localStorage.getItem(LEGACY_TOURNAMENT_SAVE_KEY);
  if(!raw){ showPrimaryMenu("No saved tour found."); return; }
  try{
    tournamentState = normalizeNationalTourState(JSON.parse(raw));
  }catch(e){ showPrimaryMenu("The saved tour could not be loaded."); return; }
  if(!tournamentState?.active){ showPrimaryMenu("No saved tour found."); return; }
  selectedP1 = tournamentState.playerProfileKey || selectedP1;
  selectedP1Sneaker = tournamentState.playerSneakerKey || selectedP1Sneaker;
  selectedP1Jersey = tournamentState.playerJerseyKey || selectedP1Jersey;
  saveTournament(false);
  showTournamentBetweenRounds(tournamentState.finalsComplete ? "Championship tour loaded." : "Tour loaded.");
}
function continueTournamentFlow(){
  if(!tournamentState) return;
  if(tournamentState.finalsComplete){ showTournamentVictory(); return; }
  startTournamentRound();
}
function showTournamentFinalsScreen(){
  updateTournamentStandings();
  const top2 = tournamentState.standings.slice(0,2);
  const playerTop2 = top2.some(r=>r.id===TOURNAMENT_PLAYER_ID);
  tournamentState.finalsQualified = playerTop2;
  if(!playerTop2){
    showTournamentLoss("You finished outside the Top 2. Tournament over.");
    saveTournament(false);
    return;
  }
  const other = top2.find(r=>r.id!==TOURNAMENT_PLAYER_ID);
  const opp = tournamentState.enemies.find(e=>e.id===other.id);
  currentTournamentEnemy = opp;
  showMenuScreen("tournamentBetweenScreen");
  document.getElementById("tournamentBetweenTitle").textContent = "You made the Championship!";
  document.getElementById("tournamentBetweenSub").textContent = `${opp.name} (${opp.wins}-${opp.losses}) at ${(courts.goldLeague||courts[opp.courtKey]).name}. Championship opponent is faster and stronger.`;
  document.getElementById("tournamentStandingsWrap").innerHTML = standingsHTML();
  document.getElementById("tournamentNextPreview").textContent = "Championship game to 11, win by 2.";
  document.getElementById("continueTournamentBtn").textContent = "Start Championship";
  document.getElementById("continueTournamentBtn").onclick = ()=>startChampionshipGame();
}
function startChampionshipGame(){
  if(!currentTournamentEnemy) return;
  isTournamentGame = true;
  isChampionshipGame = true;
  selectedCourt = "goldLeague" in courts ? "goldLeague" : currentTournamentEnemy.courtKey;
  tournamentState.nextCourtKey = selectedCourt;
  startGame();
}
function showTournamentVictory(){
  isTournamentGame = false;
  showMenuScreen("tournamentBetweenScreen");
  document.getElementById("tournamentBetweenTitle").textContent = "NATIONAL 1V1 CHAMPION";
  document.getElementById("tournamentBetweenSub").textContent = `Final record ${tournamentState.playerWins}-${tournamentState.playerLosses}. Las Vegas belongs to you.`;
  renderNationalTour(document.getElementById("tournamentStandingsWrap"),tournamentState);
  document.getElementById("tournamentNextPreview").textContent = "SEATTLE TO LAS VEGAS · TOUR COMPLETE";
  document.getElementById("continueTournamentBtn").textContent = "New Tour";
  document.getElementById("continueTournamentBtn").onclick = ()=>showTournamentSetup();
  document.getElementById("betweenMainMenuBtn").textContent = "Main Menu";
  document.getElementById("saveTournamentBtn").textContent = "Quick Play";
  document.getElementById("saveTournamentBtn").onclick = ()=>showQuickPlaySetup();
  spawnConfetti();
  updateLEDBoards("NATIONAL CHAMPION");
}
function showTournamentLoss(message){
  isTournamentGame = false;
  showMenuScreen("tournamentBetweenScreen");
  document.getElementById("tournamentBetweenTitle").textContent = "Tour Paused";
  document.getElementById("tournamentBetweenSub").textContent = message;
  renderNationalTour(document.getElementById("tournamentStandingsWrap"),tournamentState);
  document.getElementById("tournamentNextPreview").textContent = "The route remains open.";
  document.getElementById("continueTournamentBtn").textContent = "Return to Tour";
  document.getElementById("continueTournamentBtn").onclick = ()=>showTournamentBetweenRounds("Ready for the next matchup.");
}
function createTournamentBoostedProfile(enemy,isFinal=false){
  // Tour difficulty comes from better decisions; every opponent keeps its
  // authored character attributes instead of gaining hidden late-tour boosts.
  return JSON.parse(JSON.stringify(profiles[enemy.profileKey] || profiles.claw));
}

function toHex(n){ return "#" + n.toString(16).padStart(6,"0"); }

function drawPattern(ctx,patternName,palette,area={x:0,y:0,w:256,h:256}){
  const {x,y,w,h} = area;
  ctx.save();
  ctx.beginPath(); ctx.rect(x,y,w,h); ctx.clip();
  const c1 = toHex(palette.primary || 0x222222);
  const c2 = toHex(palette.secondary || 0xffffff);
  const trim = toHex(palette.trim || palette.accent || 0xffd56a);
  if(patternName === "stripe"){
    ctx.fillStyle=toHex(palette.secondary);ctx.fillRect(x+w*.4,y,w*.2,h);
    ctx.fillStyle=toHex(palette.trim);ctx.fillRect(x+w*.37,y,w*.025,h);ctx.fillRect(x+w*.605,y,w*.025,h);
  }else if(patternName === "split"){
    ctx.fillStyle=toHex(palette.secondary);ctx.fillRect(x+w*.5,y,w*.5,h);
  }else if(patternName === "chevron"){
    ctx.strokeStyle=toHex(palette.secondary);ctx.lineWidth=w*.13;ctx.beginPath();ctx.moveTo(x,y+h*.22);ctx.lineTo(x+w*.5,y+h*.45);ctx.lineTo(x+w,y+h*.22);ctx.stroke();
  }else if(patternName === "flames"){
    for(let i=0;i<8;i++){ ctx.fillStyle = i%2?"rgba(255,210,120,.5)":"rgba(255,90,40,.5)"; ctx.beginPath(); ctx.moveTo(x+i*w/8,y+h); ctx.quadraticCurveTo(x+i*w/8+w/18,y+h*.35-Math.random()*h*.2,x+i*w/8+w/10,y+h); ctx.fill(); }
  }else if(patternName === "lightning"){
    ctx.strokeStyle = trim; ctx.lineWidth = 3;
    for(let i=0;i<4;i++){ const sx=x+w*(.08+i*.24); ctx.beginPath(); ctx.moveTo(sx,y+h*.1); ctx.lineTo(sx+w*.07,y+h*.35); ctx.lineTo(sx+w*.02,y+h*.37); ctx.lineTo(sx+w*.11,y+h*.78); ctx.stroke(); }
  }else if(patternName === "ice"){
    ctx.strokeStyle = "rgba(255,255,255,.55)"; ctx.lineWidth = 2;
    for(let i=0;i<11;i++){ ctx.beginPath(); const sx=x+Math.random()*w, sy=y+Math.random()*h; ctx.moveTo(sx,sy); ctx.lineTo(sx+(Math.random()-.5)*36,sy+(Math.random()-.5)*36); ctx.stroke(); }
  }else if(patternName === "slime" || patternName === "drip"){
    ctx.fillStyle = "rgba(100,255,70,.45)";
    for(let i=0;i<7;i++) ctx.fillRect(x+i*w/7,y+h*.05,w/12,h*(.28+Math.random()*.46));
  }else if(patternName === "claw"){
    ctx.strokeStyle = "rgba(255,255,255,.75)"; ctx.lineWidth = 4;
    for(let i=0;i<3;i++){ ctx.beginPath(); ctx.moveTo(x+w*(.15+i*.2),y+h*.15); ctx.lineTo(x+w*(.35+i*.2),y+h*.9); ctx.stroke(); }
  }else if(patternName === "city"){
    ctx.fillStyle = "rgba(255,255,255,.22)";
    for(let i=0;i<12;i++) ctx.fillRect(x+i*w/12,y+h*(.45+Math.random()*.3),w/15,h*.5);
  }else if(patternName === "stars"){
    ctx.fillStyle = "rgba(255,255,255,.82)";
    for(let i=0;i<30;i++) ctx.fillRect(x+Math.random()*w,y+Math.random()*h,2,2);
  }else if(patternName === "chrome"){
    const g = ctx.createLinearGradient(x,y,x+w,y+h); g.addColorStop(0,"rgba(255,255,255,.45)"); g.addColorStop(.5,"rgba(80,120,160,.25)"); g.addColorStop(1,"rgba(255,255,255,.5)");
    ctx.fillStyle = g; ctx.fillRect(x,y,w,h);
  }else if(patternName === "pulse" || patternName === "wave"){
    ctx.strokeStyle = trim; ctx.lineWidth = 2;
    for(let i=0;i<6;i++){ ctx.beginPath(); for(let px=0;px<=w;px+=8){ const py = y + h*(.2+i*.12) + Math.sin(px*.08+i)*6; if(px===0)ctx.moveTo(x+px,py); else ctx.lineTo(x+px,py);} ctx.stroke(); }
  }else if(patternName === "camo"){
    [c1,c2,trim].forEach((col,idx)=>{ ctx.fillStyle = col + (idx===2?"aa":"99"); for(let i=0;i<9;i++) ctx.fillRect(x+Math.random()*w,y+Math.random()*h,20+Math.random()*25,12+Math.random()*20); });
  }else if(patternName === "sunburst"){
    ctx.strokeStyle = "rgba(255,235,150,.5)"; ctx.lineWidth = 3;
    for(let i=0;i<14;i++){ const a=(i/14)*Math.PI*2; ctx.beginPath(); ctx.moveTo(x+w/2,y+h/2); ctx.lineTo(x+w/2+Math.cos(a)*w*.55,y+h/2+Math.sin(a)*h*.55); ctx.stroke(); }
  }else if(patternName === "crown"){
    ctx.strokeStyle = trim; ctx.lineWidth = 3; ctx.strokeRect(x+w*.32,y+h*.28,w*.36,h*.3);
    ctx.beginPath(); ctx.moveTo(x+w*.32,y+h*.28); ctx.lineTo(x+w*.42,y+h*.15); ctx.lineTo(x+w*.5,y+h*.28); ctx.lineTo(x+w*.58,y+h*.13); ctx.lineTo(x+w*.68,y+h*.28); ctx.stroke();
  }else if(patternName === "fang"){
    ctx.fillStyle = "rgba(255,255,255,.7)";
    for(let i=0;i<5;i++) ctx.fillRect(x+w*(.12+i*.16),y+h*.1,8,h*.75);
  }else if(patternName === "prism" || patternName === "geo"){
    for(let i=0;i<12;i++){ ctx.fillStyle = `hsla(${(i*33)%360},80%,70%,.35)`; ctx.beginPath(); ctx.moveTo(x+Math.random()*w,y+Math.random()*h); ctx.lineTo(x+Math.random()*w,y+Math.random()*h); ctx.lineTo(x+Math.random()*w,y+Math.random()*h); ctx.fill(); }
  }else if(patternName === "petal"){
    ctx.fillStyle = "rgba(255,190,220,.45)";
    for(let i=0;i<11;i++){ ctx.beginPath(); const px=x+Math.random()*w, py=y+Math.random()*h; ctx.ellipse(px,py,8,14,Math.random()*Math.PI,0,Math.PI*2); ctx.fill(); }
  }else if(patternName === "slash" || patternName === "slash_city"){
    ctx.fillStyle = "rgba(255,255,255,.25)";
    for(let i=0;i<5;i++){
      const sx = x + w*(0.1 + i*0.18);
      ctx.beginPath();
      ctx.moveTo(sx,y+h*.06);
      ctx.lineTo(sx+w*.11,y+h*.06);
      ctx.lineTo(sx-w*.07,y+h*.94);
      ctx.lineTo(sx-w*.18,y+h*.94);
      ctx.closePath();
      ctx.fill();
    }
    if(patternName === "slash_city"){
      ctx.fillStyle = "rgba(220,240,255,.35)";
      for(let i=0;i<8;i++) ctx.fillRect(x+w*(0.05+i*0.115),y+h*.55,w*.07,h*.4-(i%3)*h*.08);
    }
  }else if(patternName === "royal_trim"){
    ctx.strokeStyle = trim;
    ctx.lineWidth = Math.max(2,w*0.02);
    ctx.strokeRect(x+w*.08,y+h*.08,w*.84,h*.84);
    ctx.strokeRect(x+w*.18,y+h*.18,w*.64,h*.64);
    ctx.fillStyle = "rgba(255,213,106,.22)";
    ctx.fillRect(x+w*.2,y+h*.2,w*.6,h*.6);
  }else if(patternName === "scratch" || patternName === "talon" || patternName === "beast" || patternName === "venom"){
    ctx.strokeStyle = patternName === "venom" ? "rgba(130,255,120,.7)" : "rgba(255,255,255,.7)";
    ctx.lineWidth = Math.max(2,w*0.015);
    for(let i=0;i<5;i++){
      const sx = x + w*(0.08+i*0.17);
      ctx.beginPath();
      ctx.moveTo(sx,y+h*.15);
      ctx.lineTo(sx+w*.12,y+h*.88);
      ctx.stroke();
    }
    if(patternName === "beast"){
      ctx.fillStyle = "rgba(255,140,70,.22)";
      for(let i=0;i<4;i++) ctx.fillRect(x+w*(.12+i*.2),y+h*.2,w*.1,h*.6);
    }
  }else if(patternName === "frost"){
    ctx.strokeStyle = "rgba(255,255,255,.6)";
    ctx.lineWidth = Math.max(1.5,w*0.008);
    for(let i=0;i<7;i++){
      const sy = y+h*(0.12+i*0.11);
      ctx.beginPath();
      ctx.moveTo(x+w*.08,sy);
      ctx.lineTo(x+w*.92,sy+h*.04*Math.sin(i*1.6));
      ctx.stroke();
    }
    ctx.fillStyle = "rgba(255,255,255,.24)";
    for(let i=0;i<16;i++){
      const px = x+w*(0.08 + (i%8)*0.11);
      const py = y+h*(0.1 + Math.floor(i/8)*0.36 + ((i%2)*0.03));
      ctx.fillRect(px,py,3,3);
    }
  }
  ctx.restore();
}

function makeJerseyTexture(jerseyDef,numberText="23"){
  const c = document.createElement("canvas"); c.width = 512; c.height = 512;
  const ctx = c.getContext("2d");
  const primary = toHex(jerseyDef.primary);
  const secondary = toHex(jerseyDef.secondary);
  const trim = toHex(jerseyDef.trim);
  const bodyX = 88, bodyY = 62, bodyW = 336, bodyH = 382;
  ctx.fillStyle = primary; ctx.fillRect(0,0,512,512);
  const panelGrad = ctx.createLinearGradient(0,bodyY,0,bodyY+bodyH);
  panelGrad.addColorStop(0,secondary);
  panelGrad.addColorStop(1,primary);
  ctx.fillStyle = panelGrad;
  ctx.fillRect(bodyX,bodyY,bodyW,bodyH);
  drawPattern(ctx,jerseyDef.pattern,{primary:jerseyDef.primary,secondary:jerseyDef.secondary,trim:jerseyDef.trim},{x:bodyX+8,y:bodyY+16,w:bodyW-16,h:bodyH-42});
  ctx.fillStyle = trim;
  ctx.fillRect(bodyX-18,bodyY+20,14,bodyH-38); ctx.fillRect(bodyX+bodyW+4,bodyY+20,14,bodyH-38);
  ctx.fillRect(bodyX+16,bodyY+22,bodyW-32,12);
  ctx.fillRect(bodyX+26,bodyY+bodyH-26,bodyW-52,11);
  ctx.fillRect(bodyX+14,bodyY+56,18,bodyH-112);
  ctx.fillRect(bodyX+bodyW-32,bodyY+56,18,bodyH-112);
  ctx.strokeStyle = "rgba(255,255,255,.42)";
  ctx.lineWidth = 3;
  ctx.strokeRect(bodyX+5,bodyY+5,bodyW-10,bodyH-10);
  ctx.fillStyle = "#ffffff";
  ctx.strokeStyle = "rgba(0,0,0,.35)";
  ctx.lineWidth = 7;
  ctx.font = "bold 136px Arial";
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.strokeText(numberText,256,250);
  ctx.fillText(numberText,256,250);
  ctx.fillStyle = trim;
  ctx.font = "bold 36px Arial";
  ctx.fillText("ACADEMY",256,327);
  const tex = new THREE.CanvasTexture(c); tex.needsUpdate=true; return tex;
}
function makeShortsTexture(jerseyDef){
  const c = document.createElement("canvas"); c.width=256; c.height=256; const ctx=c.getContext("2d");
  ctx.fillStyle = toHex(jerseyDef.secondary); ctx.fillRect(0,0,256,256);
  drawPattern(ctx,jerseyDef.pattern,{primary:jerseyDef.primary,secondary:jerseyDef.secondary,trim:jerseyDef.trim},{x:16,y:18,w:224,h:212});
  ctx.fillStyle = toHex(jerseyDef.trim); ctx.fillRect(0,0,256,16); ctx.fillRect(0,240,256,16); ctx.fillRect(20,0,10,256); ctx.fillRect(226,0,10,256);
  ctx.fillRect(106,0,44,256);
  ctx.fillStyle = "rgba(255,255,255,.18)";
  ctx.fillRect(36,38,18,162); ctx.fillRect(202,38,18,162);
  const tex = new THREE.CanvasTexture(c); tex.needsUpdate=true; return tex;
}
function makeShoeTexture(shoeDef){
  const c = document.createElement("canvas"); c.width=320; c.height=160; const ctx=c.getContext("2d");
  const bodyGrad = ctx.createLinearGradient(0,0,320,0);
  bodyGrad.addColorStop(0,toHex(shoeDef.primary)); bodyGrad.addColorStop(.62,toHex(shoeDef.accent)); bodyGrad.addColorStop(1,toHex(shoeDef.primary));
  ctx.fillStyle = bodyGrad; ctx.fillRect(0,0,320,160);
  drawPattern(ctx,shoeDef.pattern||"geo",{primary:shoeDef.primary,secondary:shoeDef.accent,trim:shoeDef.sole,accent:shoeDef.accent},{x:16,y:20,w:288,h:104});
  ctx.fillStyle = toHex(shoeDef.sole); ctx.fillRect(0,126,320,34);
  ctx.fillStyle = "rgba(255,255,255,.48)"; ctx.fillRect(10,114,300,3);
  ctx.fillStyle = "rgba(0,0,0,.22)"; ctx.fillRect(0,141,320,5);
  ctx.fillStyle = "#f6f6f6";
  for(let i=0;i<6;i++) ctx.fillRect(108 + i*21,72 + (i%2)*2,10,4);
  ctx.fillStyle = toHex(shoeDef.accent); ctx.fillRect(18,46,26,42); ctx.fillRect(250,84,58,18); ctx.fillRect(120,102,80,8);
  if(shoeDef.type === "high" || shoeDef.type === "boost") ctx.fillRect(34,28,44,32);
  if(shoeDef.type === "boost") ctx.fillRect(72,132,40,11);
  if(shoeDef.type === "glow") { ctx.fillStyle = "rgba(120,244,255,.62)"; ctx.fillRect(224,126,72,13); }
  const tex = new THREE.CanvasTexture(c); tex.needsUpdate=true; return tex;
}

function drawSneakerPreview(canvas,sneaker,time=0){
  const slot=canvas.id.startsWith("p2")?"p2":"p1";
  sneaker=resolveBasketballEquipment({}, {},sneaker,basketballEquipmentForSlot(slot)).sneakerStyle;
  const ctx = canvas.getContext("2d"); const w = canvas.width, h = canvas.height;
  ctx.clearRect(0,0,w,h); ctx.fillStyle = "rgba(8,14,26,.86)"; ctx.fillRect(0,0,w,h);
  const swing = Math.sin(time*2.1)*6; const x = w*.52 + swing; const y = h*.58;
  ctx.save(); ctx.translate(x,y); ctx.rotate(-0.07);
  const soleH = sneaker.type==="boost"?18:14;
  ctx.fillStyle = toHex(sneaker.sole); ctx.fillRect(-68,6,136,soleH);
  ctx.fillStyle = "rgba(255,255,255,.36)"; ctx.fillRect(-64,8,124,3);
  ctx.fillStyle = toHex(sneaker.primary);
  ctx.beginPath(); ctx.moveTo(-66,11); ctx.quadraticCurveTo(-18,-31,46,-19); ctx.lineTo(66,2); ctx.lineTo(58,12); ctx.lineTo(-56,20); ctx.closePath(); ctx.fill();
  ctx.fillStyle = toHex(sneaker.accent); ctx.fillRect(-50,-6,18,18); ctx.fillRect(-8,-10,44,6); ctx.fillRect(30,4,22,9);
  ctx.fillStyle = "#f2f2f2";
  for(let i=0;i<5;i++){ ctx.fillRect(-18 + i*12,-5 + (i%2),7,3); }
  ctx.fillStyle = "rgba(255,255,255,.3)"; ctx.fillRect(-14,-8,30,2);
  if(sneaker.type==="high" || sneaker.type==="boost"){ ctx.fillStyle = toHex(sneaker.accent); ctx.fillRect(-60,-20,28,17); }
  if(sneaker.type==="boost"){ ctx.fillStyle = "rgba(165,248,255,.82)"; ctx.fillRect(10,12,34,6); }
  if(sneaker.type==="glow"){ ctx.fillStyle = "rgba(120,240,255,.65)"; ctx.fillRect(22,10,28,7); ctx.fillRect(-4,10,16,6); }
  ctx.restore();
}

function drawJerseyPreview(canvas,jersey){
  const slot=canvas.id.startsWith("p2")?"p2":"p1";
  const appearance=resolveBasketballEquipment({},jersey,{},basketballEquipmentForSlot(slot));
  jersey=appearance.jerseyStyle;
  const ctx = canvas.getContext("2d"); const w = canvas.width, h = canvas.height;
  ctx.clearRect(0,0,w,h); ctx.fillStyle="rgba(8,14,26,.8)"; ctx.fillRect(0,0,w,h);
  const tex = makeJerseyTexture(jersey,"23");
  ctx.drawImage(tex.image,78,10,100,56);
  const shorts = makeShortsTexture(appearance.shortsStyle);
  ctx.drawImage(shorts.image,184,20,56,44);
  tex.dispose();shorts.dispose();
}
function drawCourtPreview(canvas,court){
  const ctx = canvas.getContext("2d"); const w = canvas.width, h = canvas.height;
  ctx.clearRect(0,0,w,h); ctx.fillStyle = court.woodA; ctx.fillRect(0,0,w,h); ctx.fillStyle = court.woodB; ctx.fillRect(0,h*.2,w,h*.16); ctx.fillRect(0,h*.62,w,h*.16);
  drawPattern(ctx,court.theme,{primary:parseInt(court.woodA.replace('#',''),16),secondary:parseInt(court.woodB.replace('#',''),16),trim:court.trimColor},{x:14,y:12,w:w-28,h:h-24});
  ctx.strokeStyle = toHex(court.lineColor); ctx.lineWidth=2.4; ctx.strokeRect(10,8,w-20,h-16); ctx.beginPath(); ctx.moveTo(w/2,8); ctx.lineTo(w/2,h-8); ctx.stroke(); ctx.beginPath(); ctx.arc(w/2,h/2,12,0,Math.PI*2); ctx.stroke();
  ctx.fillStyle = toHex(court.trimColor); ctx.fillRect(0,0,w,4); ctx.fillRect(0,h-4,w,4);
  ctx.fillStyle = "rgba(255,255,255,.95)"; ctx.font = "bold 13px Arial"; ctx.textAlign = "center"; ctx.fillText(court.logoText,w/2,h/2+4);
}

function buildOptionButtons(containerId, options){
  const box = document.getElementById(containerId);
  options.forEach(opt=>{
    const btn = document.createElement("button");
    btn.className = "optionBtn";
    btn.textContent = opt.label;
    btn.setAttribute("aria-pressed",String(opt.selected()));
    btn.onclick = () => {
      opt.onClick();
      [...box.children].forEach(c=>c.classList.remove("selected"));
      options.forEach((o,i)=>{ box.children[i].classList.toggle("selected",o.selected());box.children[i].setAttribute("aria-pressed",String(o.selected())); });
    };
    if(opt.selected()) btn.classList.add("selected");
    box.appendChild(btn);
  });
}

function drawProfileCardPreview(canvas,profile,jerseyKey,sneakerKey){
  const ctx = canvas.getContext("2d");
  const w = canvas.width, h = canvas.height;
  ctx.clearRect(0,0,w,h);
  ctx.fillStyle = "rgba(8,14,24,.9)"; ctx.fillRect(0,0,w,h);
  const slot=canvas.closest("#p2Cards")?"p2":"p1";
  const resolved=resolveBasketballEquipment(profile,jerseys[jerseyKey]||jerseys.classicBlue,sneakers[sneakerKey]||sneakers.classic,basketballEquipmentForSlot(slot));
  const jersey = resolved.jerseyStyle;
  const shoe = resolved.sneakerStyle;
  const scale = THREE.MathUtils.clamp(profile.height,0.9,1.24);
  const bw = 26*profile.width, bh = 34*scale;
  ctx.fillStyle = toHex(profile.skin); ctx.beginPath(); ctx.arc(40,24,10*scale,0,Math.PI*2); ctx.fill();
  ctx.fillStyle = toHex(profile.hair); ctx.fillRect(30,13,20,6);
  ctx.fillStyle = toHex(jersey.primary); ctx.fillRect(28,34,bw,bh);
  ctx.fillStyle = toHex(resolved.regions.shorts.color); ctx.fillRect(30,58,bw-4,18*scale);
  ctx.fillStyle = toHex(jersey.trim); ctx.fillRect(28,34,bw,4);
  ctx.fillStyle = "rgba(255,255,255,.9)"; ctx.font = "bold 11px Arial"; ctx.fillText(profile.number || "0",40,52);
  ctx.fillStyle = toHex(shoe.primary); ctx.fillRect(24,76,18,7); ctx.fillRect(46,76,18,7);
  ctx.fillStyle = toHex(shoe.sole); ctx.fillRect(24,82,18,3); ctx.fillRect(46,82,18,3);
  const regions=resolved.regions;
  if(regions.socks){ ctx.fillStyle=toHex(regions.socks.color);ctx.fillRect(29,70,10,6);ctx.fillRect(47,70,10,6); }
  if(regions.headband?.enabled){ctx.fillStyle=toHex(regions.headband.color);ctx.fillRect(30,20,20,3);}
  if(regions.sleeve?.enabled){ctx.fillStyle=toHex(regions.sleeve.color);ctx.fillRect(22,36,5,22);}
  if(regions.wristband?.enabled){ctx.fillStyle=toHex(regions.wristband.color);ctx.fillRect(21,56,6,4);}
  ctx.fillStyle = "rgba(255,255,255,.75)"; ctx.font = "bold 10px Arial"; ctx.fillText(profile.bodyType || "",104,18);
  ctx.fillStyle = toHex(jersey.primary); ctx.fillRect(84,30,56,20); ctx.fillStyle = toHex(resolved.regions.shorts.color); ctx.fillRect(84,50,56,12);
  ctx.fillStyle = toHex(shoe.primary); ctx.fillRect(84,66,26,10); ctx.fillStyle = toHex(shoe.sole); ctx.fillRect(84,76,26,4);
}

function buildCharacterCards(containerId, which){
  const box = document.getElementById(containerId);
  Object.entries(profiles).forEach(([key,p]) => {
    const div = document.createElement("button");
    div.type="button";
    const selected = which === "p1" ? key === selectedP1 : (which === "tournamentP1" ? key === selectedP1 : key === selectedP2);
    div.className = "card" + (selected ? " selected" : "");
    div.setAttribute("aria-pressed",String(selected));
    div.innerHTML = `
      <div class="cardName">${p.name} #${p.number}</div>
      <div class="cardDesc">${p.desc}</div>
      <canvas class="cardPreview" width="160" height="86" data-profile="${key}"></canvas>
      <div class="cardDesc">${p.bodyType || "Balanced"} • Speed ${Math.round(p.speed*100)} | Handle ${Math.round(p.handle*100)} | Block ${Math.round(p.block*100)}</div>
    `;
    div.onclick = () => {
      if(which === "p1") selectedP1 = key;
      else if(which === "tournamentP1") selectedP1 = key;
      else selectedP2 = key;
      box.querySelectorAll(".card").forEach(c => {c.classList.remove("selected");c.setAttribute("aria-pressed","false");});
      div.classList.add("selected");
      div.setAttribute("aria-pressed","true");
      if(which === "tournamentP1") refreshTournamentSelectorUI();
      else saveMatchSetup();
    };
    box.appendChild(div);
    const canvas = div.querySelector(".cardPreview");
    const jerseyKey = which === "p1" || which === "tournamentP1" ? selectedP1Jersey : selectedP2Jersey;
    const sneakerKey = which === "p1" || which === "tournamentP1" ? selectedP1Sneaker : selectedP2Sneaker;
    if(canvas) drawProfileCardPreview(canvas,p,jerseyKey,sneakerKey);
  });
}

function startGame(){
  if(typeof stopRisePreview==="function") stopRisePreview();
  if(riseMatch||isTournamentGame||tutorialMode) customMatchRoster=null;
  else if(!prepareCustomMatchRoster()) return false;
  inputManager.clearAll();
  resetPlayerShotFeedback();
  if(tutorialMode){ teamSize=1; localTeamMode="competitive"; twoPlayerMode=false; }
  if(isTournamentGame && tournamentState){
    twoPlayerMode = false;
    teamSize=1;
    localTeamMode="competitive";
    const enemy = currentTournamentEnemy || tournamentState.enemies.find(e=>e.id===tournamentState.nextOpponentId);
    if(enemy){
      selectedP1 = tournamentState.playerProfileKey;
      selectedP1Sneaker = tournamentState.playerSneakerKey;
      selectedP1Jersey = tournamentState.playerJerseyKey;
      selectedP1Equipment=sanitizeBasketballEquipment(tournamentState.playerEquipment||selectedP1Equipment);
      selectedP2 = enemy.profileKey;
      selectedP2Sneaker = enemy.sneakerKey;
      selectedP2Jersey = enemy.jerseyKey;
      selectedCourt = enemy.courtKey || tournamentState.nextCourtKey || selectedCourt;
      selectedDifficulty = enemy.difficultyKey || "normal";
      targetScore = 11;
      winBy = 2;
    }
    gameSettings.set("gameplayPreset","simulation");
  }
  winBy = isTournamentGame ? 2 : (gameMode.winBy2 ? 2 : 1);
  disposeMatchPlayers();
  if(debugDirHelpers && debugDirHelpers.group){
    scene.remove(debugDirHelpers.group);
    debugDirHelpers = null;
  }

  const p1Profile = riseMatch ? riseRuntimeProfile(riseMatch.home[0],0) : customMatchProfile(0,0)||JSON.parse(JSON.stringify(profiles[selectedP1]));
  p1 = createCharacter(p1Profile, P1_OFFENSE_START, "p1");
  const cooperative=twoPlayerMode&&teamSize>1&&localTeamMode==='cooperative';
  let p2Profile = riseMatch ? riseRuntimeProfile(riseMatch.away[0],1) : customMatchProfile(cooperative?0:1,cooperative?1:0)||JSON.parse(JSON.stringify(profiles[selectedP2]));
  if(isTournamentGame && currentTournamentEnemy){
    p2Profile = createTournamentBoostedProfile(currentTournamentEnemy,isChampionshipGame);
  }
  p2 = createCharacter(p2Profile, P2_DEFENSE_START, "p2");
  applyCourtTheme(selectedCourt);

  scene.add(p1.group);
  scene.add(p2.group);
  setupMatchPlayers();
  ensureDebugDirectionMeshes();

  document.getElementById("menu").style.display = "none";
  updateControllerSettingsVisibility();
  document.getElementById("p1Label").style.display = "none";
  document.getElementById("p2Label").style.display = "none";
  document.getElementById("modeText").textContent = `${teamSize}v${teamSize}${twoPlayerMode?" · Split Screen":" · Solo"}`;

  gameStarted = true;
  gamePaused = false;
  gameOver = false;
  scoreP1 = 0;
  scoreP2 = 0;
  hideWinnerOverlay();
  updateScoreboard();
  document.getElementById("p1HudName").textContent = teamSize>1?"BLUE TEAM":p1.profile.name;
  document.getElementById("p2HudName").textContent = teamSize>1?"CORAL TEAM":p2.profile.name;
  document.body.classList.toggle("tutorial-active",tutorialMode);
  gameSettings.apply();
  adaptiveQuality.applyRequestedLevel();
  updateTouchPresentation();
  if(isTournamentGame){
    const stop = getCurrentTourStop();
    updateLEDBoards(`${stop.city.toUpperCase()} · NATIONAL TOUR`);
  }
  initBotBrain();
  resetPossession("p1", true,3);
  if(riseMatch) initializeRisePlayers();
}
