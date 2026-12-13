export const menuStyles = `
/* React still owns the primary action, its lifecycle and controller focus. */
.game-shell .title-screen.kt-title {
  --gold:#e3bb70;--cream:#fff0ce;--stitch:#c9985f87;
  background:linear-gradient(90deg,#100f11fc,#160f0de8 21%,#1b0f0af2 24%,#1b0f0a77 44%,#27130a00 66%),radial-gradient(ellipse at 72% 42%,#f3a42c09 20%,#26140728 40%,#0f0b0bad 95%);
  justify-items:start;align-items:safe center;padding:clamp(20px,5vw,80px);overflow-y:auto;
  color:var(--cream);touch-action:pan-y;
}
.game-shell .kt-title .title-copy {
  margin:0;width:min(43vw,530px);text-align:center;position:relative;animation:none;
  display:flex;flex-direction:column;align-items:center;
}
.game-shell .kt-title .title-copy>:is(.eyebrow,.title-subtitle,.control-hint,.gj-controls,.hearthmouse-cat-difficulty-control),
body:has(.game-shell .kt-title) .hearthmouse-graphics-menu {display:none!important}
.game-shell .kt-title .title-copy h1 {
  color:#ffe6b1;letter-spacing:-.045em;font:normal min(7.6vw,93px)/1.1 Georgia,"Times New Roman",serif;
  font-variant:small-caps;text-shadow:0 2px #794123,0 5px #2b150c,0 8px 28px #100608;margin:0;white-space:nowrap
}
.kt-sub {display:flex;align-items:center;justify-content:center;gap:.82em;margin:8px 0;color:var(--gold);
  font:700 clamp(9px,1vw,13px)/1.3 system-ui,sans-serif;letter-spacing:.25em;text-transform:uppercase}
.kt-sub svg{width:4.4em}
.kt-sub svg:last-child{transform:scaleX(-1)}
.kt-save {margin:clamp(16px,4dvh,52px) auto clamp(12px,2.3dvh,28px);font-size:clamp(15px,1.5vw,20px);line-height:1.4}
.kt-save strong {font-weight:400;font-style:italic}
.kt-save small {font:500 12px/1.5 system-ui,sans-serif;display:block;color:#e7ccab;letter-spacing:.03em;margin-top:5px}
.kt-title button,.kt-sheet select {color:var(--cream);font:500 clamp(15px,1.4vw,19px)/1.2 Georgia,serif;
  background:#261a14aa;border:1px solid var(--stitch);border-radius:9px;cursor:pointer;touch-action:manipulation}
.kt-title button {display:flex;align-items:center;justify-content:center;gap:.62em;min-height:48px;padding:8px 10px}
.kt-title button svg {color:var(--gold);width:1.16em;height:1.16em;flex:none}
.kt-title button:is(:hover,:focus-visible),.kt-sheet button[aria-pressed=true] {background-color:#504027;border-color:#f5d48c}
.kt-title :is(button,select,input):focus-visible {outline:2px solid #ffde91;outline-offset:3px}
.kt-title .title-copy .primary-action,.kt-sheet .kt-main {min-height:58px;width:min(100%,410px);letter-spacing:.01em;
  color:#ffedbf;position:relative;background:linear-gradient(135deg,#39644b,#1d4639 65%);border:1px solid #e1b668;border-radius:10px;
  box-shadow:inset 0 0 12px #6b8d5a4d,0 4px #442815,0 8px 20px #0003;font:600 clamp(18px,1.7vw,23px)/1.15 Georgia,serif}
.kt-title .kt-main::before {content:"";position:absolute;inset:4px;pointer-events:none;border:1px dashed #efca8680;border-radius:6px}
.kt-title .kt-main:hover {filter:brightness(1.15)}
.kt-options {margin-top:14px;width:min(100%,410px);display:grid;grid-template-columns:1fr 1fr;gap:8px}
.kt-options .kt-new {grid-column:1/-1}
.kt-options button {box-shadow:inset 0 1px #e2aa5940,0 2px 12px #140c0988;background:linear-gradient(115deg,#50372488,#261c16cc),#251813}
.kt-dust {position:fixed;inset:0;overflow:hidden;pointer-events:none}
.kt-dust i {display:block;position:absolute;width:3px;height:3px;box-shadow:0 0 8px #ffd672;background:#ffea9d;border-radius:50%;opacity:0;animation:kt-drift 12s ease-in-out infinite}
@keyframes kt-drift {0% {opacity:0}40% {opacity:.57}70% {opacity:.1}100% {opacity:0;transform:translate(7vw,-29dvh)}}
.kt-sheet {color-scheme:dark;max-height:91dvh;width:min(420px,95vw);padding:0;touch-action:pan-y;
  background:linear-gradient(160deg,#3d2c21,#191912 70%);color:var(--cream);border:1px solid var(--gold);
  border-radius:16px;overscroll-behavior:contain;box-shadow:0 24px 130px #000a;font:500 14px/1.45 system-ui,sans-serif}
.kt-sheet::backdrop{background:#0e0a08cf}
.kt-sheet.kt-wide {width:min(745px,95vw)}
.kt-sheet header,.kt-sheet footer {display:flex;justify-content:space-between;align-items:center;gap:14px;
  padding:10px 20px;position:sticky;z-index:1;top:0;background:#281f17;border-bottom:1px solid #bd916740}
.kt-sheet footer {top:auto;bottom:0;border:0;border-top:1px solid #bd916740;justify-content:flex-end}
.kt-sheet footer small {color:#ffdfa7;max-width:48%}
.kt-sheet footer .kt-main {width:auto;min-width:200px;min-height:48px;font-size:18px}
.kt-sheet h2,.kt-sheet h3 {font:400 26px/1.2 Georgia,serif;margin:0;color:#f9d593}
.kt-sheet h3 {font-size:21px;margin-top:14px}
.kt-sheet .kt-close {width:40px;min-height:40px}
.kt-sheet section {padding:16px 20px 22px}
.kt-sheet p {margin:5px 0 14px;font-weight:400;color:#eddcc3}
.kt-sheet section strong {color:var(--gold)}
.kt-houses {display:grid;grid-template-columns:repeat(5,1fr);gap:7px}
.kt-houses button {position:relative;justify-content:flex-start;flex-direction:column;overflow:hidden;gap:6px;
  font:600 13px/1.25 system-ui,sans-serif;padding:0 0 8px}
.kt-houses button svg {width:100%;height:auto}
.kt-houses button[aria-pressed=true]::before {content:'✓';color:#181611;background:#f6cf80;
  border-radius:100%;width:22px;height:22px;line-height:22px;position:absolute;top:4px;right:5px}
.kt-sheet .kt-row:not([hidden]) {display:flex;justify-content:space-between;align-items:center;gap:10px;padding:5px 0}
.kt-row select,.kt-row input {max-width:65%;padding:8px;min-height:40px;font:500 14px/1.25 system-ui,sans-serif;
  background:#261913;accent-color:var(--gold)}
.kt-sheet .kt-hint {font-size:13px;color:#dbcbb5}
.kt-sheet .kt-challenge {width:100%;flex-direction:column;align-items:start;text-align:left;padding:12px 16px;margin-bottom:10px;gap:5px}
.kt-challenge span,.kt-challenge small {font:400 14px/1.4 system-ui,sans-serif}
.kt-challenge small {font-size:12px;color:#d5b990}
@media(max-aspect-ratio:97/100){
  .game-shell .title-screen.kt-title {padding:max(16px,env(safe-area-inset-top)) 16px max(24px,env(safe-area-inset-bottom));align-items:safe end;justify-items:center;
    background:linear-gradient(#1a0f0b00 21%,#170e0b22 32%,#130e0ad9 54%,#170f0a 85%)}
  .game-shell .kt-title .title-copy {width:min(100%,510px)}
  .game-shell .kt-title .title-copy h1 {font-size:min(15.4vw,88px)}
  .kt-save {margin:15px auto}
  .kt-options button {font-size:16px}
  .kt-sub {font-size:clamp(9px,2.5vw,12px)}
}
@media(max-width:580px){
  .kt-houses{grid-template-columns:repeat(3,1fr)}
  .kt-houses button {font-size:12px}
  .kt-sheet header,.kt-sheet footer,.kt-sheet section {padding:10px 12px}
  .kt-sheet footer {gap:8px}
  .kt-sheet footer .kt-main {min-width:155px;font-size:16px}
  .kt-options button {padding:7px;font-size:15px}
}
@media(max-height:550px) and (min-aspect-ratio:97/100) {
  .game-shell .title-screen.kt-title {padding:8px 12px 10px max(env(safe-area-inset-left),4vw)}
  .game-shell .kt-title .title-copy{width:min(46vw,420px);min-width:274px}
  .game-shell .kt-title .title-copy h1 {font-size:min(8vw,14dvh)}
  .kt-title .kt-sub {margin:4px 0;font-size:9px}
  .kt-title .kt-save {margin:7px auto 10px;font-size:14px}
  .kt-save small {font-size:11px;margin:0}
  .kt-title .title-copy .primary-action {min-height:43px;font-size:17px;padding:8px}
  .kt-options {margin-top:7px;gap:5px}
  .kt-options button{min-height:38px;font-size:14px;padding:5px}
  .kt-sheet {max-height:96dvh}
  .kt-sheet header,.kt-sheet footer {padding:6px 10px}
  .kt-sheet header h2 {font-size:20px}
}
@media (prefers-reduced-motion:reduce) {.kt-dust {display:none}}
`;
