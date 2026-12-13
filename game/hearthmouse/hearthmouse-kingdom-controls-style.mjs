// Inline with the fingerprinted module so the offline build needs no extra fetch.
export const controlsStyle = `
.trail-hud {
  position:absolute; inset:0; z-index:8; pointer-events:none;
  --mist:#ff1b1bee; --wine:#d00000a1;
}
.trail-hud[hidden], .game-shell[data-phase=foraging] :is(.whisker-warning,.danger-vignette) { display:none }
body:has(dialog[open]) :is(.trail-hud,.touch-controls,.giant-leap,.survival-drop-food,.giant-climb-tip,.colony-policy-badge,.gj-badge,.kb-action,.kb-toggle,.kb-toast) {
  visibility:hidden;
}
.trail-edge {
  opacity:0; position:absolute; display:grid; place-items:center;
  background:radial-gradient(ellipse var(--ellipse) at var(--at),var(--mist) 0%,var(--wine) 26%,#fc000047 62%,transparent 100%);
  transition: opacity .09s linear;
}
.trail-edge i { display:none; line-height:1; text-shadow:0 1px 2px #330305,0 0 3px #420404;
  font:800 clamp(15px,3.6vmin,24px)/1 system-ui; color:#fff9ce; }
.trail-arrows .trail-edge i { display:block }
.trail-edge.trail-windup { animation:trail-pulse .37s ease-in-out infinite; --wine:#f00808dd }
.trail-edge.trail-strike { --mist:#ffe5ac; --wine:#ff0b0b; transition:none }
.trail-e0,.trail-e4,.trail-e8 { width:90%; height:max(20px,5.8%); left:5%; --ellipse:50% 100% }
.trail-e0,.trail-e8 { top:0; --at:50% 0% }
.trail-e8 { width:100%; left:0; height:max(27px,7%); --ellipse:72% 100% }
.trail-e4 { bottom:0; --at:50% 100% }
.trail-e0 i,.trail-e8 i { justify-self:start; margin-left:21% }
.trail-e2,.trail-e6 { width:min(62px,max(21px,5.6%)); height:88%; top:6%; --ellipse:100% 50% }
.trail-e2 { right:0; --at:100% 50% }
.trail-e6 { left:0; --at:0% 50% }
.trail-e1,.trail-e3,.trail-e5,.trail-e7 {
  width:42%; height:42%; --ellipse:100% 100%;
  background:radial-gradient(ellipse var(--ellipse) at var(--at),var(--mist),var(--wine) 8%,transparent 53%);
}
.trail-e1 i,.trail-e3 i,.trail-e5 i,.trail-e7 i { position:absolute; margin:8px }
.trail-e1,.trail-e1 i { right:0; top:0; --at:100% 0% }
.trail-e3,.trail-e3 i { right:0; bottom:0; --at:100% 100% }
.trail-e5,.trail-e5 i { left:0; bottom:0; --at:0% 100% }
.trail-e7,.trail-e7 i { left:0; top:0; --at:0% 0% }
@keyframes trail-pulse { 0%,100% { opacity:var(--trail-bright) } 50% { opacity:calc(var(--trail-bright)*.5) } }
.trail-calm :is(.trail-edge,.pounce-flash) { animation:none; transition:none }
@media (prefers-reduced-motion:reduce) { .trail-hud .trail-edge, .game-shell .pounce-flash { animation:none; transition:none } }

.game-shell { --trail-top:max(10px,env(safe-area-inset-top)); --trail-left:max(12px,env(safe-area-inset-left)); }
.trail-badge {
  pointer-events:auto; cursor:pointer; touch-action:manipulation;
  position:absolute; display:flex; align-items:center; gap:6px; top:var(--trail-top); left:var(--trail-left);
  color:#ffe7ba; font:700 11px/1 system-ui; letter-spacing:.04em; padding:4px 10px 4px 4px;
  border:1px solid #be9a5e99; background:linear-gradient(115deg,#231b12ec,#141713be); border-radius:25px 12px 12px 25px;
}
.trail-slots { display:flex; align-items:center; gap:6px; min-height:14px }
.trail-slots b { color:#fb8669; font-size:14px }
.trail-meter { margin-top:4px; background:#fff3; border-radius:4px; width:46px; height:4px; overflow:hidden }
.trail-meter i { display:block; height:100%; background:linear-gradient(90deg,#c9ac62,#96edb4); transform-origin:left }
.game-shell .gj-badge {
  top:calc(var(--trail-top) + 44px); left:var(--trail-left); padding:6px 9px; max-width:min(30vw,220px);
  border-radius:10px; background:#101710c9; border-color:#caaf7666; text-align:left;
}
.game-shell .gj-badge strong { letter-spacing:.03em }
.game-shell .colony-policy-badge {
  left:auto; right:max(12px,env(safe-area-inset-right)); top:calc(var(--trail-top) + 47px); border-radius:12px;
}
.game-shell .hud { top:var(--trail-top); background:linear-gradient(#16130ebf,#16130e85);
  border-radius:0 0 14px 14px; border-bottom:1px solid #ceb47666; min-width:0; padding:6px 14px }
.game-shell .hud-secondary { margin-top:5px; gap:12px; letter-spacing:.055em; color:#f2ddb9 }
.game-shell .hud-primary { color:#ffebc7 }
.game-shell .carry-readout { top:calc(var(--trail-top) + 46px) }
.game-shell .game-message { top:max(14%,calc(var(--trail-top) + 65px)); font-size:clamp(11px,1.7vmin,15px); width:50%; }
.game-shell .game-prompt { bottom:max(72px,calc(env(safe-area-inset-bottom) + 68px)); }
.game-shell .giant-climb-tip { bottom:max(99px,14%); }
.trail-pace { display:none }
@media(max-width:680px), (pointer:coarse) {
  .game-shell { --trail-left:max(5px,env(safe-area-inset-left)); --trail-top:max(6px,env(safe-area-inset-top)); }
  .game-shell .gj-badge { top:calc(var(--trail-top) + 39px); max-width:25vw; padding:5px; min-height:34px; line-height:1.15 }
  .game-shell .gj-badge span { max-height:2.3em; overflow:hidden }
  .game-shell .hud { padding:6px; }
  .game-shell .hud-primary { font-size:9px; letter-spacing:.06em; gap:6px }
  .game-shell .hud-secondary { font-size:8px; letter-spacing:0; gap:7px }
  .game-shell .colony-policy-badge { right:max(6px,env(safe-area-inset-right)); top:calc(var(--trail-top) + 44px); }
  .game-shell .carry-readout { top:calc(var(--trail-top) + 39px); font-size:9px }
  .game-shell .game-prompt { top:calc(var(--trail-top) + 52px); bottom:auto; font-size:9px; width:46% }
  .game-shell .game-message { top:calc(var(--trail-top) + 85px); font-size:11px; width:50% }
  .trail-badge { padding:3px 7px 3px 3px; font-size:10px; gap:4px }
  .trail-badge svg { width:25px; height:25px }
  .trail-meter { width:38px }
}
@media(max-width:380px) {
  .game-shell .hud-primary { font-size:8px }
  .game-shell .hud-secondary { font-size:7.5px; gap:4px }
  .trail-badge svg { display:none }
  .trail-badge { border-radius:7px; padding:4px 6px }
}
@media(pointer:coarse) and (any-hover:none) {
  .game-shell {
    --trail-ring:calc(clamp(82px,22vmin,104px)*var(--trail-scale));
    --trail-y:calc(max(17px,env(safe-area-inset-bottom)) + min(9vh,var(--trail-lift)));
    --trail-x:calc(max(20px,env(safe-area-inset-right),env(safe-area-inset-left)) + min(6vw,var(--trail-inset)));
    --trail-btn:min(55vh,calc(var(--trail-y) + var(--trail-ring) + 10px + var(--trail-buttons)));
  }
  .game-shell .touch-zone { height:74% }
  .game-shell .touch-ring {
    height:var(--trail-ring); width:var(--trail-ring); bottom:var(--trail-y);
    border:1px solid #dfc58f69; background:radial-gradient(circle,#634c3336,#17181049);
  }
  .game-shell .touch-nub { width:39%; height:39%; border-color:#ffe2a578; background:#ffe9c138 }
  .game-shell .touch-ring:after {
    display:block; top:auto; bottom:9%; color:#ffe7b699; font-size:8px; pointer-events:none;
    text-shadow:0 1px 3px #000;
  }
  .game-shell .facing-stick .touch-ring:after { content:"LOOK" }
  .game-shell .move-stick .touch-ring, .game-shell.trail-left .look-zone .touch-ring {
    left:var(--trail-x); right:auto;
  }
  .game-shell .look-zone .touch-ring, .game-shell.trail-left .move-zone .touch-ring {
    right:var(--trail-x); left:auto;
  }
  .game-shell.trail-left .look-zone { left:0; right:auto }
  .game-shell.trail-left .move-zone { right:0; left:auto }
  .trail-pace,.game-shell .giant-leap {
    position:absolute; bottom:var(--trail-btn); height:41px; width:46px; border-radius:50%;
    background:linear-gradient(#332c20d9,#11180fde); border:1px solid #f2d39499;
    color:#ffe2a0; pointer-events:auto;
  }
  .trail-pace::before { display:block; content:"PACE"; font-size:7px; opacity:.7; margin-bottom:2px }
  .trail-pace { display:block; font:700 10px/1 system-ui; left:calc(var(--trail-x) + 15px) }
  .game-shell .giant-leap { right:calc(var(--trail-x) + 15px) }
  .game-shell.trail-left .giant-leap { left:calc(var(--trail-x) + 15px); right:auto }
  .trail-left .trail-pace { right:calc(var(--trail-x) + 15px); left:auto }
  .game-shell .survival-drop-food {
    right:calc(var(--trail-x) + 67px); bottom:var(--trail-btn);
    width:67px; height:41px; padding:3px; font-size:8px; line-height:1.3;
  }
  .trail-left .survival-drop-food { left:calc(var(--trail-x) + 67px); right:auto }
  .game-shell .mobile-rest-button {
    bottom:max(18px,env(safe-area-inset-bottom)); min-height:34px; max-width:32vw;
    font-size:9px; letter-spacing:.02em; padding:6px; white-space:normal;
  }
  .game-shell:has(.kb-action:not([hidden])) .mobile-rest-button { bottom:calc(max(16px,env(safe-area-inset-bottom)) + 51px) }
  .game-shell:has(.kb-action:not([hidden])):has(.mobile-rest-button) .kb-toast { bottom:calc(max(16px,env(safe-area-inset-bottom)) + 91px) }
  .game-shell .giant-climb-tip { bottom:calc(max(16px,env(safe-area-inset-bottom)) + 91px); max-width:32vw }
  .game-shell:has(.kb-toast:not([hidden])) .giant-climb-tip { bottom:calc(max(16px,env(safe-area-inset-bottom)) + 116px) }
  .game-shell:has(.kb-toast:not([hidden])):has(.mobile-rest-button) .giant-climb-tip { display:none }
  .game-shell .kb-toast { bottom:calc(max(16px,env(safe-area-inset-bottom)) + 51px) }
}
@media(pointer:coarse) and (max-height:440px) {
  .game-shell .giant-climb-tip { bottom:calc(max(16px,env(safe-area-inset-bottom)) + 51px); max-width:31vw }
  .game-shell .game-message { width:42vw }
  .game-shell:has(.mobile-rest-button) .giant-climb-tip { display:none }
}
@media(pointer:coarse) and (max-width:600px) {
  .game-shell {
    --trail-ring:min(28vw,calc(clamp(82px,22vmin,104px)*var(--trail-scale)));
    --trail-x:min(calc(32vw - var(--trail-ring)),calc(16px + var(--trail-inset)));
  }
  .game-shell :is(.kb-action,.kb-toast) { max-width:33vw; font-size:10px }
  .game-shell .survival-drop-food { right:8px; top:calc(var(--trail-top) + 77px); bottom:auto }
  .game-shell.trail-left .survival-drop-food { left:8px; right:auto; top:calc(var(--trail-top) + 91px) }
}
.trail-dialog {
  background:radial-gradient(ellipse at 15% 0%,#383b2c,#18201c); color:#f6e9cf;
  border:1px solid #b68f59; border-radius:16px; padding:0; width:min(450px,94vw);
  max-height:92dvh; overflow-y:auto; color-scheme:dark; overscroll-behavior:contain;
  font:600 14px/1.35 system-ui;
}
.trail-dialog::backdrop { background:#090a09b0 }
.trail-dialog header,.trail-dialog label { display:flex; align-items:center; gap:10px; justify-content:space-between }
.trail-dialog header { position:sticky; top:0; background:#253126; padding:10px 16px; z-index:1; border-bottom:1px solid #b68f5988 }
.trail-dialog h2 { margin:0; font:400 clamp(18px,4vw,24px)/1.1 Georgia,serif; color:#ffdea0 }
.trail-dialog button,.giant-journal .trail-settings {
  color:#ffe5ae; background:#45361e; border:1px solid #dfbd7e99; border-radius:10px;
  padding:10px 14px; font:600 13px/1.35 system-ui; cursor:pointer;
}
.trail-settings { margin:10px 0 0 }
.trail-options { padding:0 16px 18px }
.trail-options label { min-height:43px; border-bottom:1px solid #cab1832c }
.trail-options p { color:#dfd5bb; font-weight:400 }
.trail-options label span { flex:1 }
.trail-options output { width:42px; text-align:right; color:#ffe0a0; font-size:12px }
.trail-options input { accent-color:#efc674; margin:0; }
.trail-options input[type=range] { width:32%; min-width:72px; height:34px }
.trail-options input[type=checkbox] { width:20px; height:20px }
`;
