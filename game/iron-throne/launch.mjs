// This module stays small so the menu artwork appears while the game loads.
const get = id => document.getElementById(id);
export function launchProgress(message, completed, total = 4) {
  get('launch-loading').hidden = false;
  get('launch-menu').hidden = true;
  get('new-game-form').hidden = true;
  get('launch-error').hidden = true;
  get('art-status').textContent = message;
  get('art-progress').max = total;
  get('art-progress').value = completed;
  get('launch-loading').style.setProperty('--progress', `${completed / total * 100}%`);
}
export function launchMenu() {
  get('launch-loading').hidden = true;
  get('launch-error').hidden = true;
  get('new-game-form').hidden = true;
  get('launch-menu').hidden = false;
}
export function launchFailure(error, retry, returnToMenu = launchMenu) {
  get('launch-loading').hidden = true;
  get('launch-menu').hidden = true;
  get('new-game-form').hidden = true;
  get('launch-error').hidden = false;
  get('launch-error-message').textContent = error?.message || 'The campaign could not be loaded.';
  get('launch-retry').onclick = retry;
  get('launch-return').onclick = returnToMenu;
}
export const paintLaunch = () => new Promise(resolve => requestAnimationFrame(() => setTimeout(resolve, 0)));

export async function installCastPreview() {
  const preview = get('cast-preview'), mode = get('cast-mode'), seed = get('seed'), size = get('game-size');
  if (!preview || !mode) return;
  // Keep the launch screen independent of campaign data during boot.
  const [{ seededRuler }, { CAMPAIGN_HOUSES }] = await Promise.all([import('./cast.mjs'), import('./data.mjs')]);
  const update = () => {
    const worldSeed = Number(seed.value) >>> 0 || 8147;
    get('new-cast-seed').hidden=mode.value!=='changing';
    preview.textContent = CAMPAIGN_HOUSES.slice(1, Number(size.value)).map(h => {
      const profile = seededRuler(worldSeed, h.id, mode.value);
      return profile.ruler + ' of ' + h.name.replace(/^House /, '');
    }).join(' · ');
  };
  get('new-cast-seed').addEventListener('click',()=>{
    seed.value=String(crypto.getRandomValues(new Uint32Array(1))[0]||1);
    update();
  });
  seed.addEventListener('input', update);
  mode.addEventListener('change', update);
  size.addEventListener('change', update);
  update();
}
