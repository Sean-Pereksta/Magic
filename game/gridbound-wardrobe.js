// Armor sprites are addressed by the existing item id, never synchronized as artwork.
const gridSuits = {
  vanguard: ['leather_suit', 'chain_suit', 'plate_suit', 'mystic_suit', 'shadow_suit', 'blood_suit'],
  elements: ['storm_suit', 'grove_suit', 'void_suit', 'frost_suit', 'sunfire_suit', 'venom_suit'],
  relics: ['ironroot_suit', 'spirit_suit', 'reaper_suit', 'stormguard_suit', 'sand_suit', 'phoenix_suit'],
  celestial: [
    'moon_suit',
    'spirit_shepherd_suit',
    'legionmaster_raiment',
    'windwalker_robe',
    'smith',
    'vendor',
  ],
};
const gridSuitCache = new Map();
function gridArmorSprite(id) {
  return gridSuitCache.get(id);
}
const wardrobeStyle = document.createElement('style');
document.head.append(wardrobeStyle);
wardrobeStyle.textContent = `
.gridSuit{display:inline-block;position:relative;vertical-align:middle;max-width:100%;width:56px;height:56px}
.gridSuit::after{content:'';position:absolute;inset:1px;background:var(--suit) center/contain no-repeat;filter:drop-shadow(0 2px 2px #080d1880)}
.gridSuit.mt-portrait{background-image:none}
#wardrobe .modalCard{width:min(1030px,96vw);background:linear-gradient(135deg,#1d3040,#0b1723);border-color:#576f80}
#wardrobe h2{font-family:Georgia,serif;color:#ffe5b5}
#wardrobe p{color:#bad1dd;font:13px system-ui}
#suitRack{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(141px,41vw),1fr));gap:9px;overflow:auto;max-height:66vh}
#suitRack button{display:flex;flex-direction:column;align-items:center;justify-content:flex-start;padding:8px;gap:4px;color:#fff1ce;border:1px solid #3b5262;border-radius:11px;background:radial-gradient(ellipse at top,#28455b,#0d1825);font:600 12px/1.35 system-ui;cursor:pointer}
#suitRack button:hover,#suitRack button:focus-visible{background:#28506b;border-color:#94cadb}
#suitRack button[aria-pressed=true]{border-color:#efc27b;background:linear-gradient(160deg,#5e4929,#172832)}
#suitRack .gridSuit{width:100%;height:118px}
#suitRack small{font:11px system-ui;color:#aed7ed}
#suitRack em{font:600 11px system-ui;margin-top:auto;color:#9aebcc}
#suitDetail{padding:11px 0;min-height:58px;line-height:1.4;color:#c5dcea;font-size:13px}
@media(max-width:600px){#suitRack .gridSuit{height:88px}#suitRack{max-height:55vh}}
`;
// Trim the transparent gutters once so each pair of boots sits on the same baseline.
async function gridLoadSuits(sheet, ids) {
  const img = new Image();
  img.src = typeof artData !== 'undefined' ? artData[sheet] : './gridbound-' + sheet + '.webp';
  await img.decode();
  const cell = document.createElement('canvas'),
    w = (cell.width = img.width / 3),
    split = ({relics:242,elements:249}[sheet] || img.height / 2);
  const g = cell.getContext('2d', { willReadFrequently: true });
  ids.forEach((id, i) => {
    const h = cell.height = i<3 ? split : img.height - split;
    g.drawImage(img, (i % 3) * w, i<3 ? 0 : split, w, h, 0, 0, w, h);
    const pixels = g.getImageData(0, 0, w, h);
    let l = w,
      r = 0,
      b = 0,
      t = h;
    for (let y = 0; y < h; y++)
      for (let x = 0; x < w; x++) {
        const offset = (y * w + x) * 4 + 3,
          a = pixels.data[offset];
        // Reject semitransparent matte and isolated paint specks in the cell gutter.
        const r0 = pixels.data[offset - 3],
          g0 = pixels.data[offset - 2],
          b0 = pixels.data[offset - 1];
        const matte =
          sheet === 'vanguard' &&
          Math.min(r0, g0, b0) > 205 &&
          Math.max(r0, g0, b0) - Math.min(r0, g0, b0) < 18;
        pixels.data[offset] =
          matte && a < 255
            ? 0
            : Math.max(0, (a - (sheet === 'vanguard' ? 235 : 96)) * (sheet === 'vanguard' ? 32 : 2));
        if (x < 16 || x >= w - 16 || pixels.data[offset] < 80) continue;
        l = Math.min(x, l);
        r = Math.max(x, r);
        t = Math.min(y, t);
        b = Math.max(y, b);
      }
    if (l >= r || t >= b) return;
    const cut = document.createElement('canvas');
    cut.width = r - l + 1;
    cut.height = b - t + 1;
    cut.getContext('2d').putImageData(pixels, -l, -t);
    gridSuitCache.set(id, cut);
    wardrobeStyle.sheet.insertRule(`[data-suit="${id}"]{--suit:url("${cut.toDataURL('image/webp', 0.9)}")}`);
  });
}
const gridLoadWorld = preloadGraphics;
preloadGraphics = async function () {
  await Promise.all([
    gridLoadWorld(),
    ...Object.entries(gridSuits).map(([sheet, ids]) =>
      gridLoadSuits(sheet, ids).catch((error) => console.warn('Armor atlas unavailable', sheet, error)),
    ),
  ]);
};
function gridSuitMarkup(id, cls = '') {
  if (!gridSuitCache.has(id)) return '';
  return `<span class="gridSuit ${cls}" data-suit="${id}" aria-hidden="true"></span>`;
}
const originalItemArt = itemVisualMarkup;
itemVisualMarkup = function (item, cls = 'itemTypeArt') {
  return (item?.kind === 'armor' && gridSuitMarkup(item.baseId, cls)) || originalItemArt(item, cls);
};
const wardrobe = document.createElement('div');
wardrobe.id = 'wardrobe';
wardrobe.className = 'modal';
wardrobe.innerHTML = `<div class="modalCard"><div class="modalHeader"><h2>Armor wardrobe</h2><button class="closeBtn" data-close="wardrobe" aria-label="Close">×</button></div><p>Preview any set. Select an owned outfit to wear it. Manage individual upgrades in Inventory.</p><div id="suitRack"></div><div id="suitDetail" aria-live="polite"></div></div>`;
document.body.append(wardrobe);
modalStateObserver.observe(wardrobe, { attributes: true, attributeFilter: ['class'] });
function openWardrobe() {
  openGameModal(wardrobe);
  const rack = wardrobe.querySelector('#suitRack'),
    detail = wardrobe.querySelector('#suitDetail');
  const equipped = getItem(localPlayer.equipment.armor)?.baseId;
  rack.replaceChildren();
  detail.textContent = '';
  for (const [id, armor] of Object.entries(ARMORS)) {
    const owned = localPlayer.inventory
      .filter((item) => item.kind === 'armor' && item.baseId === id)
      .sort((a, b) => itemStats(b).armor - itemStats(a).armor)[0];
    const tileCount = masteryStride({
      ...localPlayer,
      inventory: [...localPlayer.inventory, { kind: 'armor', id: 'preview', baseId: id }],
      equipment: { ...localPlayer.equipment, armor: 'preview' },
    });
    const btn = document.createElement('button');
    btn.setAttribute('aria-pressed', equipped === id);
    btn.innerHTML =
      gridSuitMarkup(id) +
      `<strong>${escapeHtml(armor.name)}</strong><small>${tileCount} move · ${armor.armor || 0} base armor</small><em>${equipped === id ? 'Equipped' : owned ? 'Equip' : 'Inspect'}</em>`;
    const inspect = () => {
      detail.textContent =
        armor.name +
        ' · ' +
        (armor.specialty || '') +
        (gridWards[id] ? ' · 40% ' + gridName(gridWards[id]) + ' resistance' : '');
    };
    btn.onfocus = btn.onmouseenter = inspect;
    btn.onclick = () => {
      inspect();
      if (!owned || equipped === id) return;
      equipItem(owned.id);
      if (localPlayer.equipment.armor === owned.id) {
        closeGameModal(wardrobe);
        renderActionDock();
        toast(armor.name + ' equipped');
      }
    };
    rack.append(btn);
  }
}
