(function (root) {
  "use strict";

  const TURNCRAFT_COVER = "https://pub-cb55798f1eeb4f80a85463da3612ed61.r2.dev/effects/ui/turncraft-lobby.webp";
  const turncraftCoverLoads = new WeakMap();
  const FLAG_FACTIONS = `<div class="fc-factions" aria-label="Three factions: Lumen Brood, Crooked Carnival and Aureate Choir">
    <span class="fc-brood" title="Lumen Brood">✧ Brood</span><span class="fc-carnival" title="Crooked Carnival">◈ Carnival</span><span class="fc-choir" title="Aureate Choir">◎ Choir</span>
  </div>`;
  const TURNCRAFT_ART = `<div class="tc-faction-art" aria-hidden="true">
    <span class="tc-portrait tc-frontier"><img src="/game/turncraft/assets/factions/frontier.webp" alt="" loading="lazy" decoding="async"></span>
    <span class="tc-portrait tc-ascendant"><img src="/game/turncraft/assets/factions/ascendant.webp" alt="" loading="lazy" decoding="async"></span>
    <span class="tc-portrait tc-brood"><img src="/game/turncraft/assets/factions/brood.webp" alt="" loading="lazy" decoding="async"></span>
    <img class="tc-cover" alt="" decoding="async" hidden>
  </div><span class="tc-art-badge">Faction warfare</span><span class="tc-art-rule" aria-hidden="true"></span>`;
  const TURNCRAFT_FACTIONS = `<div class="tc-factions" aria-label="Three playable factions">
    <span class="tc-frontier"><svg viewBox="0 0 16 16" aria-hidden="true"><path d="M3 2h10v7l-5 5-5-5V2Z M5 6h6 M8 3v7"/></svg>Frontier</span>
    <span class="tc-ascendant"><svg viewBox="0 0 16 16" aria-hidden="true"><path d="m8 1 5 7-5 7-5-7 5-7Z M3 8h10 M8 1v14"/></svg>Ascendant</span>
    <span class="tc-brood"><svg viewBox="0 0 16 16" aria-hidden="true"><path d="m3 2 3 4 2-2 2 2 3-4 M2 7l4 2 2 5 2-5 4-2 M3 13l3-4 M13 13l-3-4"/></svg>Brood</span>
  </div>`;

  function loadTurncraftCover(card, document) {
    // All catalog, recent and favorite cards share one probe. An unavailable
    // upload leaves the tracked faction artwork in place without retry loops.
    let ready = turncraftCoverLoads.get(document);
    if (!ready) {
      ready = new Promise(resolve => {
        const probe = document.createElement("img");
        probe.addEventListener("load", () => resolve(TURNCRAFT_COVER), { once: true });
        probe.addEventListener("error", () => resolve(null), { once: true });
        probe.src = TURNCRAFT_COVER;
      });
      turncraftCoverLoads.set(document, ready);
    }
    const cover = card.querySelector(".tc-cover");
    ready.then(url => {
      if (!url) return;
      cover.addEventListener("load", () => {
        cover.hidden = false;
        card.classList.add("tc-cover-ready");
      }, { once: true });
      cover.src = url;
    });
    card.querySelectorAll(".tc-portrait img").forEach(image => {
      image.addEventListener("error", () => { image.hidden = true; }, { once: true });
    });
  }

  // The hub's existing registry remains the source of truth. A shared world is
  // not a hosted room: retain its working entry action instead of creating a
  // lobby that the game's networking code cannot use.
  function getActions(game) {
    if (!game) return [];
    const modes = Array.isArray(game?.modes) ? game.modes : [];
    const single = modes.includes("single");
    const multi = modes.includes("multi");
    const actions = [];
    if (single) actions.push({ type: "single", label: game.singleLabel || (game.liveLobbyGame ? "Play in Browser" : multi ? "Play Offline" : "Play") });
    if (single && game.hotseatRoute) actions.push({ type: "hotseat", label: game.hotseatLabel || "Hot Seat" });
    if (game.liveLobbyGame) {
      if (multi && game.multiplayerRoute && game.liveJoinLabel) {
        actions.push({ type: "online", label: game.joinLabel || "Browse Lobbies" });
      }
      actions.push({ type: "live", label: game.liveJoinLabel || "Live Multiplayer", href: "#live-lobbies" });
    } else if (multi) {
      if (game.multiplayerRoute) {
        actions.push({ type: "online", label: game.joinLabel || "Join Match" });
      } else if (game.launchMode === "realm") {
        actions.push({ type: "online", label: game.joinLabel || "Enter World" });
      } else if (game.launchMode === "matchmaking") {
        actions.push({ type: "online", label: game.joinLabel || "Find Match" });
      } else {
        actions.push({ type: "lobby", label: "Create Lobby" });
        if (game.findRooms) actions.push({ type: "rooms", label: "Find lobby" });
      }
    }
    return actions;
  }

  function runAction(game, action, hooks) {
    // Do not allow an unsupported action, including accidental solo launches
    // of online-only games. Keep account gates and lobby selection in the hub.
    if (!getActions(game).some(candidate => candidate.type === action)) {
      throw new Error("This game does not support the selected action.");
    }
    if (action === "single") return hooks.playSingle(game, true);
    if (action === "hotseat") return hooks.playSingle({ ...game, singleRoute: game.hotseatRoute }, true);
    if (action === "live") return hooks.openLiveLobbies(game.liveLobbyGame);
    if (action === "lobby") return hooks.openCreateLobby(game.key);
    if (action === "rooms") return hooks.findRooms(game.key);
    return hooks.joinOnlineGame(game, true);
  }

  function hostButton(game, escapeHtml) {
    if (!game.hostRoute) return "";
    return `<a class="btn secondary small" href="${escapeHtml(game.hostRoute)}" aria-label="${escapeHtml(`Host Lobby: ${game.title}`)}">Host Lobby</a>`;
  }

  function localEditionButton(game, escapeHtml) {
    if (!game.localEditionRoute || !game.localEditionLabel) return "";
    return `<a class="btn secondary small" href="${escapeHtml(game.localEditionRoute)}" aria-label="${escapeHtml(`${game.localEditionLabel}: ${game.title}`)}">${escapeHtml(game.localEditionLabel)}</a>`;
  }

  function showTrailer(event,game,document,escapeHtml){
    event.stopPropagation();
    if(event.button||event.metaKey||event.ctrlKey||event.shiftKey||event.altKey)return;
    const dialog=document.createElement("dialog");
    if(typeof dialog.showModal!=="function")return;
    event.preventDefault();
    if(document.querySelector("dialog.game-trailer"))return;
    const trigger=event.currentTarget,media=game.trailer;
    dialog.className="game-trailer";
    dialog.setAttribute("aria-labelledby","gameTrailerTitle");
    dialog.setAttribute("aria-describedby","gameTrailerStory");
    dialog.innerHTML=`
      <header><h2 id="gameTrailerTitle">${escapeHtml(game.title)}</h2>
        <button type="button" aria-label="Close trailer" autofocus>×</button></header>
      <video controls playsinline preload="none" aria-label="${escapeHtml(game.title)} trailer">
        <track kind="captions" srclang="en" label="English" src="${escapeHtml(media.captions)}">
      </video>
      <footer><span id="gameTrailerStory">${escapeHtml(media.summary)}</span>
        <a href="${escapeHtml(media.src)}" target="_blank" rel="noopener">Open video</a></footer>`;
    const video=dialog.querySelector("video");
    const pauseHidden=()=>{if(document.hidden)video.pause()};
    const close=()=>dialog.close();
    function release(){
      document.removeEventListener("visibilitychange",pauseHidden);
      document.defaultView.removeEventListener("pagehide",close);
      video.pause();
      video.removeAttribute("src");
      video.load();
      dialog.remove();
      if(trigger.isConnected)trigger.focus({preventScroll:true});
    }
    // A native modal isolates game shortcuts and restores keyboard navigation.
    dialog.addEventListener("keydown",e=>e.stopPropagation());
    dialog.addEventListener("click",e=>{
      e.stopPropagation();
      if(e.target===dialog)close();
    });
    dialog.querySelector("button").addEventListener("click",close);
    dialog.addEventListener("close",release,{once:true});
    document.addEventListener("visibilitychange",pauseHidden);
    document.defaultView.addEventListener("pagehide",close);
    document.body.appendChild(dialog);
    dialog.showModal();
    video.poster=media.poster;
    video.src=media.src;
    // Keep controls and the direct link available if autoplay is disabled.
    video.play()?.catch(()=>{});
  }

  function playControls(game, escapeHtml, expanded = false, buttonClass = "btn small play-game-btn") {
    const actions = getActions(game);
    const host = hostButton(game, escapeHtml);
    const local = localEditionButton(game, escapeHtml);
    const multiple = [...actions, host, local].filter(Boolean).length > 1;
    const title = escapeHtml(game.title);
    const options = actions.map(action => {
      const label = multiple ? escapeHtml(action.label) : "Play";
      const style = multiple ? "btn secondary" : buttonClass;
      if (action.href) return `<a class="${style}" data-live-game="${escapeHtml(game.liveLobbyGame)}" href="${action.href}">${label}</a>`;
      return `<button type="button" class="${style}" data-game-action="${action.type}" aria-label="${label}: ${title}">${label}</button>`;
    }).join("") + host + local;
    if (!multiple || expanded) return `<span class="game-actions">${options}</span>`;
    return `<span class="game-actions"><button type="button" class="${buttonClass}" aria-haspopup="dialog" aria-label="Play: ${title}" data-choose-mode>Play</button></span>
      <dialog class="play-modes" aria-label="How to play ${title}">
        <div class="mode-panel">
          <header><div><small>Choose how to play</small><h2>${title}</h2></div>
            <button type="button" aria-label="Close" data-close-modes>×</button></header>
          ${options}
        </div>
      </dialog>`;
  }

  function bindPlay(card, game, hooks) {
    const dialog = card.querySelector(".play-modes");
    const trigger = card.querySelector("[data-choose-mode]");
    if (dialog) {
      trigger.addEventListener("click", () => dialog.showModal());
      dialog.addEventListener("keydown", event => event.stopPropagation());
      dialog.addEventListener("click", event => {
        if (event.target === dialog || event.target.closest("a, [data-close-modes]")) dialog.close();
      });
    }
    let busy = false;
    const actionButtons = [...card.querySelectorAll("[data-game-action]")];
    const controls = trigger ? [...actionButtons, trigger] : actionButtons;
    actionButtons.forEach(button => button.addEventListener("click", async () => {
      if (busy) return;
      if (dialog?.open) dialog.close();
      busy = true;
      controls.forEach(item => { item.disabled = true; });
      try {
        await runAction(game, button.dataset.gameAction, hooks);
      } catch (error) {
        console.error("Game Library action failed", game.key, error);
        hooks.toast("Could not open that game. Please try again.", "bad");
      } finally {
        busy = false;
        controls.forEach(item => { item.disabled = false; });
      }
    }));
  }

  function mountPlay(container, game, hooks, buttonClass) {
    container.innerHTML = playControls(game, hooks.escapeHtml, false, buttonClass);
    bindPlay(container, game, hooks);
  }

  function createGameCard(game, hooks, expanded = false) {
    const { document, escapeHtml, gameColor, gameVisual, favorites, gamePlayCounts } = hooks;
    const card = document.createElement("article");
    const isTurncraft = game.key === "turncraft" && !root.GameHubArtwork;
    const isFlagCapture = game.key === "flag";
    const artwork = game.paintedTile
      ? '<span class="game-visual game-visual-art has-image" aria-hidden="true"><img src="'+escapeHtml(game.paintedTile)+'" alt="" width="640" height="360" loading="lazy" decoding="async"></span>'
      : isTurncraft ? TURNCRAFT_ART : gameVisual(game, "art");
    const fitCard = isFlagCapture || game.key === "monkeytrails" || game.key === "arcaneopen";
    const cover = fitCard ? artwork.replace(/ sizes="[^"]*"/, ' sizes="auto, (max-width:600px) 92vw, (max-width:1000px) 45vw, 320px"') : artwork;
    card.className = isTurncraft ? "game-card tc-tile" : isFlagCapture ? "game-card fc-tile" : "game-card";
    card.dataset.gameKey = game.key;
    card.style.setProperty("--game", isFlagCapture ? "#8de4d6" : gameColor(game.key));
    const favorite = favorites.has(game.key);
    const modeTags = isFlagCapture ? '<span class="tag fc-mode">AI / local 2P</span><span class="tag">5-mission campaign</span>' : game.modes.map(mode => `<span class="tag">${mode === "single" ? "Solo" : "Multiplayer"}</span>`).join("");
    const download = game.downloadRoute
      ? `<a class="download-game-btn" href="${escapeHtml(game.downloadRoute)}" download>${escapeHtml(game.downloadLabel || "Download")}</a>` : "";
    const trailer = game.trailer
      ? `<a class="watch-trailer" href="${escapeHtml(game.trailer.src)}" aria-haspopup="dialog" aria-label="Watch ${escapeHtml(game.title)} trailer, ${escapeHtml(game.trailer.duration)}">Trailer <span>${escapeHtml(game.trailer.duration)}</span></a>` : "";
    const credit = game.creator ? `<span class="game-credit">By ${escapeHtml(game.creator)}</span>` : "";
    card.innerHTML = `
      <div class="game-art">${cover}${credit}${trailer}${isFlagCapture ? '<span class="fc-art-badge">COOLDOWN TACTICS</span>' : ""}<button type="button" class="favorite-btn ${favorite ? "active" : ""}" title="Favorite" aria-label="Favorite ${escapeHtml(game.title)}" aria-pressed="${favorite}">${favorite ? "★" : "☆"}</button></div>
      <div class="game-content">${isTurncraft ? '<p class="tc-card-kicker">Build. Command. Conquer.</p>' : ""}<div class="game-name">${escapeHtml(game.title)}</div>${isFlagCapture ? FLAG_FACTIONS : ""}<div class="game-description">${escapeHtml(game.desc)}</div>${isFlagCapture ? '<p class="fc-features">21 troops <span>·</span> formations <span>·</span> living ground</p>' : ""}${isTurncraft ? TURNCRAFT_FACTIONS : ""}<div class="game-meta"><span class="tag">${escapeHtml(game.category)}</span>${modeTags}${game.hotseatRoute ? '<span class="tag">Hot Seat</span>' : ""}</div>
      <div class="game-bottom"><span class="play-count">🎮 ${Number(gamePlayCounts[game.key]) || 0} plays</span>${download}${playControls(game, escapeHtml, expanded)}</div></div>`;
    if (game.trailer) {
      card.dataset.hasTrailer = "true";
      card.querySelector(".watch-trailer").addEventListener("click", event => showTrailer(event, game, document, escapeHtml));
    }
    if (game.paintedTile) {
      // Custom covers skip gameVisual, so use the same missing-image state.
      card.querySelector('.game-visual img').addEventListener('error', event => {
        event.target.hidden = true;
        event.target.parentElement.classList.add('image-missing');
      }, { once: true });
    }
    if (isTurncraft) loadTurncraftCover(card, document);
    card.querySelector(".favorite-btn").addEventListener("click", event => {
      event.stopPropagation();
      hooks.toggleFavorite(game.key);
    });
    bindPlay(card, game, hooks);
    return card;
  }

  const MARKER = "<!-- game-hub-library:v1 -->";
  const COPY = "Every game in one place. Play solo, create a multiplayer lobby, or enter a shared online world.";
  const STYLES = `<style id="gameLibraryStyles">
    dialog.play-modes{width:min(390px,calc(100vw - 32px));max-height:85dvh;margin:auto;padding:0;border:1px solid var(--line);border-radius:20px;background:var(--surface);color:var(--ink);box-shadow:0 24px 80px #0008;text-align:left;white-space:normal}
    .play-modes::backdrop{background:#060c16b8;backdrop-filter:blur(4px)}
    .play-modes .mode-panel{display:grid;gap:10px;padding:22px}
    .play-modes header{display:flex;align-items:flex-start;justify-content:space-between;gap:12px;margin-bottom:8px}
    .play-modes small{color:var(--muted);font-size:14px}
    .play-modes h2{margin:4px 0 0;font-size:22px;line-height:1.2;overflow-wrap:anywhere}
    .play-modes [data-close-modes]{background:transparent;color:inherit;border:1px solid var(--line);border-radius:50%;width:44px;height:44px;flex:none;font-size:24px;cursor:pointer}
    dialog.play-modes .mode-panel .btn{width:100%;min-height:48px;font-size:15px;white-space:normal;text-decoration:none}
    .play-modes :focus-visible{outline:3px solid var(--brand);outline-offset:2px}
    .game-card .game-art:has(.game-credit){position:relative}
    .game-card .game-credit{position:absolute;left:10px;bottom:10px;z-index:4;background:#101924ed;color:#fff3d3;padding:4px 10px;font:700 13px/1.3 system-ui,sans-serif;border:1px solid #ffcf73;border-radius:5px;pointer-events:none}
    .game-card[data-has-trailer] .game-art{position:relative;isolation:isolate}
    .game-card .game-art .watch-trailer{position:absolute;left:12px;bottom:12px;z-index:5;display:inline-flex;align-items:center;gap:8px;min-height:44px;padding:0 13px;color:#fff4d9;background:#101911ec;border:1px solid #d4a153;border-radius:20px;box-shadow:0 3px 14px #070a06a6;font:750 13px/1.1 'Segoe UI',sans-serif;letter-spacing:.1px;text-decoration:none;cursor:pointer;pointer-events:auto;white-space:nowrap}
    .game-card .watch-trailer::before{content:"";border-left:10px solid #ffd576;border-top:6px solid transparent;border-bottom:6px solid transparent}
    .game-card .watch-trailer span{color:#f5ce83;font-size:12px;font-variant-numeric:tabular-nums}
    .game-card .game-art .watch-trailer:hover{background:#29412d;border-color:#fff0b1}
    .game-card .watch-trailer:focus-visible,.game-trailer :focus-visible{outline:3px solid #ffe5a2;outline-offset:2px}
    dialog.game-trailer{color:#fff5dc;width:min(1180px,95vw,calc((100dvh - 130px)*16/9));max-width:96vw;max-height:98dvh;padding:0;margin:auto;border:1px solid #a07c48;border-radius:15px;background:#0e1816;box-shadow:0 12px 86px #000d;overflow:auto}
    .game-trailer::backdrop{background:#010805e8}
    .game-trailer header,.game-trailer footer{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:7px 18px;position:static}
    .game-trailer h2{margin:0;font:700 clamp(17px,2.3vw,25px)/1.15 Georgia,serif;letter-spacing:0;text-transform:none;color:inherit}
    .game-trailer button{display:grid;place-items:center;background:#19312a;color:#fbe9bf;min-width:44px;height:44px;border-radius:50%;border:1px solid #567361;cursor:pointer;font:26px/1 sans-serif}
    .game-trailer video{display:block;width:100%;aspect-ratio:16/9;background:#050807;max-height:calc(100dvh - 112px);object-fit:contain}
    .game-trailer footer{padding-block:12px;color:#bacac3;font:14px/1.4 'Segoe UI',sans-serif}
    .game-trailer footer a{color:#f5ce83;white-space:nowrap}
    body:has(dialog.game-trailer[open]){overflow:hidden}
    @media(max-width:600px){.game-card .game-art .watch-trailer{left:9px;bottom:9px}.game-trailer footer{font-size:12px;align-items:flex-start;flex-direction:column;gap:6px}}
    @media(max-height:490px) and (orientation:landscape){
      dialog.game-trailer{width:min(96vw, calc(96dvh*16/9));overflow:hidden}
      .game-trailer header{position:absolute;top:0;right:0;z-index:1;padding:6px}
      .game-trailer button{background:#08100fd4}
      .game-trailer h2,.game-trailer footer{position:absolute;clip-path:inset(50%);width:1px;height:1px;overflow:hidden;padding:0}
      .game-trailer video{max-height:96dvh}
    }
    .arcade-hub .game-card.fc-tile,.game-card.fc-tile{background:linear-gradient(145deg,#21464b,#142f37);border-color:#416c6a;overflow:hidden}
    .game-card.fc-tile .game-art{position:relative;aspect-ratio:16/9;background:#163a42;overflow:hidden}
    .game-card.fc-tile .game-visual-art{position:absolute;inset:0;width:100%;height:100%}
    .game-card.fc-tile .game-visual-art img{width:100%;height:100%;object-fit:cover;object-position:center}
    .game-card.fc-tile .fc-art-badge{position:absolute;left:12px;top:12px;z-index:2;padding:6px 8px;border:1px solid #a1dfcf88;border-radius:6px;background:#10343de8;color:#d3f4dc;font:800 8px 'Segoe UI',sans-serif;letter-spacing:1.1px;pointer-events:none;box-shadow:0 2px 8px #0c25376b}
    .game-card.fc-tile .favorite-btn{z-index:3}
    .game-card.fc-tile .game-content{gap:8px}
    .game-card.fc-tile .game-name{font-family:'Trebuchet MS','Segoe UI',sans-serif;color:#f3f3db}
    .game-card.fc-tile .game-description{color:#b9cfcc}
    .game-card.fc-tile .fc-factions{display:flex;flex-wrap:wrap;gap:5px;margin:0}
    .fc-factions>span{border:1px solid currentColor;border-radius:5px;padding:3px 6px;font:700 9px 'Segoe UI',sans-serif;line-height:1.1;white-space:nowrap;background:#102e345c}
    .fc-factions .fc-brood{color:#9ee8ca}.fc-factions .fc-carnival{color:#ffb4c3}.fc-factions .fc-choir{color:#f2db91}
    .game-card.fc-tile .fc-features{margin:0;color:#d6e8d2;font-size:10px;line-height:1.5;font-weight:650}
    .fc-features>span{color:#679e93;margin:0 3px}
    .game-card.fc-tile .game-meta{gap:5px}.game-card.fc-tile .tag{font-size:9px;border-color:#46716d;background:#1d4148;color:#c4ded5}
    .game-card.fc-tile .fc-mode{color:#d0f3db}.game-card.fc-tile .play-game-btn{background:#a2e8c3;border-color:#a2e8c3;color:#173c40}
    .arcade-hub .game-card.fc-tile:hover{border-color:#8ed7c4;box-shadow:0 10px 26px #061c2f50}
    @media(max-width:600px){.game-card.fc-tile .fc-art-badge{left:10px;top:10px}.game-card.fc-tile .fc-factions>span{font-size:10px}.game-card.fc-tile .fc-features{font-size:11px}.game-card.fc-tile .tag{font-size:10px}}
    .arcade-hub #cnmRecentGrid .game-card.fc-tile .fc-art-badge,.arcade-hub #cnmRecentGrid .game-card.fc-tile .fc-factions,.arcade-hub #cnmRecentGrid .game-card.fc-tile .fc-features{display:none}
    .game-card[data-game-key="crowncouncil"] .game-art{position:relative;overflow:hidden;background:#17232b}
    .game-card[data-game-key="crowncouncil"] .game-visual-art{width:100%;height:100%;position:absolute;inset:0}
    .game-card[data-game-key="crowncouncil"] .game-visual-art img{object-fit:cover;object-position:center 30%}
    .game-card[data-game-key="crowncouncil"] .favorite-btn{z-index:2}
    .game-card .download-game-btn{margin-left:auto;color:var(--ink);font-size:.78rem;text-decoration:underline;text-underline-offset:3px}
    .game-card .game-bottom{align-items:flex-start;gap:10px;flex-wrap:wrap}
    .game-card .game-actions{display:flex;flex-wrap:wrap;justify-content:flex-end;gap:8px;min-width:0;max-width:100%}
    .game-card .game-actions .btn{min-height:44px;white-space:normal;text-align:center}
    .game-card .game-actions .btn:focus-visible,.game-card .favorite-btn:focus-visible{outline:3px solid var(--brand);outline-offset:3px}
    @media(max-width:760px){.game-card .game-actions{width:100%}.game-card .game-actions .btn{flex:1 1 120px}}
  </style>`;

  function replaceOnce(html, before, after, name) {
    if (html.split(before).length !== 2) {
      throw new Error(`Game Library could not find a unique ${name} in the hub core.`);
    }
    return html.replace(before, () => after);
  }

  function upgradeHtml(input) {
    if (typeof input !== "string") throw new TypeError("Game Library requires HTML text.");
    if (input.includes(MARKER)) return input;
    let html = input;
    // Keep the internal singleplayer view id and saved gh.lastTab values. Only
    // its visible name and contents change, so old navigation remains valid.
    let navCount = 0;
    html = html.replace(/(data-view="singleplayer"[^>]*>)([\s\S]*?)(<\/button>)/g, (match, start, label, end) => {
      if (!label.includes("Singleplayer")) return match;
      navCount++;
      return start + label.replace("Singleplayer", "Library") + end;
    });
    if (navCount !== 2) throw new Error("Game Library could not find both navigation buttons.");
    html = replaceOnce(html, ">Singleplayer Library</div>", ">Game Library</div>", "library heading");
    html = replaceOnce(html, "Continue recent games, save favorites, or browse by category.", COPY, "library introduction");
    html = replaceOnce(html, "let games=SINGLE_GAMES.filter(", "let games=GAMES.filter(", "catalog filter");
    html = replaceOnce(html,
      '.filter(k=>getGame(k).modes.includes("single")).slice(0,8)',
      '.filter(k=>Object.prototype.hasOwnProperty.call(GAME_BY_KEY,k)).slice(0,8)',
      "recent games filter");
    html = replaceOnce(html,
      'const favGames=[...favorites].map(getGame).filter(g=>g.modes.includes("single"));',
      'const favGames=[...favorites].map(getGame).filter(g=>Object.prototype.hasOwnProperty.call(GAME_BY_KEY,g.key));',
      "favorites filter");
    html = replaceOnce(html, "</head>", `${MARKER}\n${STYLES}\n<link rel="stylesheet" href="./turncraft-tile.css?v=1">\n</head>`, "document head");
    return html;
  }

  const api = Object.freeze({ getActions, runAction, hostButton, localEditionButton, createGameCard, mountPlay, upgradeHtml });
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.GameHubLibrary = api;
})(globalThis);
