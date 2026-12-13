// Keep the illustrated journal isolated from the live HUD and other dialogs.
export const atlasStyle = `
.giant-journal.gj-map-open {width:min(900px,96vw);background:linear-gradient(135deg,#1e342e,#182420 70%)}
.giant-journal.gj-map-open header {z-index:2;background:#1d302a}
.giant-journal .gj-atlas:not([hidden]) {grid-template-columns:minmax(0,1fr) minmax(247px,32%);align-items:start}
.gj-atlas svg {height:min(550px,94dvh - 108px);background:radial-gradient(ellipse,#554633,#2e2e25 80%);border:1px dashed #dcb78290}
.gj-atlas g.unseen rect {fill:#473e32;stroke:#cfb99799;stroke-dasharray:.18 .15}
.gj-atlas g[role=button] rect[data-selected]{stroke:#f9c565;stroke-width:.2;stroke-dasharray:none}
.gj-atlas g[role=button] rect[data-selected]:not([data-surface=garden]){fill:#775632}
.gj-atlas aside {max-height:min(550px,94dvh - 108px);overflow:auto;padding:1px 7px 8px 1px;overscroll-behavior:contain}
.gj-atlas aside div.gj-layers {display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px}
.gj-atlas aside div.gj-sources {flex-wrap:wrap;gap:4px;margin:8px 0}
.gj-atlas aside .gj-sources button{flex:1 1 45%;font-size:11px;text-align:left;color:#fae1ac}
.gj-atlas aside button {min-height:35px;font-size:11px;padding:6px 3px;background:#17241e}
.gj-atlas aside button[aria-pressed=true] {color:#251a0f;background:#efc57f}
.gj-atlas aside .gj-route {border-bottom:1px dashed #e7c19270;padding:7px 0 9px;color:#b9ebd2;line-height:1.4}
.gj-atlas aside .gj-layers+div {margin-top:9px}
.gj-atlas aside .gj-intel {display:block}
.gj-atlas aside .gj-intel p {min-height:0;font-size:12px;margin:6px 0;line-height:1.45}
.gj-atlas aside .gj-intel strong {color:#f7ce88}
.gj-atlas aside small {font-size:11px;line-height:1.4;color:#d5d2b7}
.gj-atlas svg .gj-tunnel.gj-built line {display:block;stroke:#f6b954;stroke-width:.16;stroke-dasharray:.22 .14}
.gj-atlas svg .gj-tunnel.gj-built path {fill:#f7c057;stroke:#3b2200}
.gj-atlas svg .gj-tunnel.gj-network line {display:block;stroke:#8ef0df;stroke-width:.14;stroke-dasharray:.18 .14}
@media (max-width:650px) and (orientation:portrait) {
  .giant-journal .gj-atlas:not([hidden]) {grid-template-columns:1fr}
  .gj-atlas aside {max-height:none;overflow:visible;padding:0}
  .gj-atlas svg {height:min(69vw,36dvh)}
  .gj-atlas aside h3 {display:none}
  .gj-atlas aside button {min-height:37px;font-size:12px}
}
@media (max-height:540px) and (orientation:landscape) {
  .giant-journal .gj-atlas:not([hidden]) {grid-template-columns:minmax(0,1fr) minmax(230px,42%)}
  .gj-atlas svg,.gj-atlas aside {height:calc(94dvh - 80px);max-height:none}
  .gj-atlas aside h3 {display:none}
}
`;
