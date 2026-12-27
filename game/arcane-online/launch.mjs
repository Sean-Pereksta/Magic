const $ = id => document.getElementById(id);
const params = new URLSearchParams(location.search);
const frame = $('courseView');
const online = params.get('online') === '1';
const game = new URL('../arcane-open/index.html', import.meta.url);
// Even with the course already cached, let the welcome shot land once per tab.
let welcome = !matchMedia('(prefers-reduced-motion: reduce)').matches;
try { if(sessionStorage.getItem('arcane.welcome'))welcome=false; } catch { /* Storage is optional in solo play. */ }
const revealAt = performance.now() + (welcome ? 1450 : 0);
let timeout, reveal;
function loading(message, percent) {
  clearTimeout(reveal);
  $('loading').hidden = false;
  $('recovery').hidden = true;
  $('status').textContent = message;
  $('progress').hidden = false;
  if (percent == null) $('progress').removeAttribute('value');
  else $('progress').value = percent;
  clearTimeout(timeout);
  timeout = setTimeout(() => fail('Loading took too long. Check your connection and try again.'), 90000);
}
function ready() {
  clearTimeout(timeout);
  clearTimeout(reveal);
  $('progress').value=100;
  const show=()=>{
    $('loading').hidden = true;
    try { sessionStorage.setItem('arcane.welcome','1'); } catch { /* Private browser */ }
  };
  const delay=revealAt-performance.now();
  if(delay>0)reveal=setTimeout(show,delay);
  else show();
}
function fail(message) {
  clearTimeout(timeout);
  clearTimeout(reveal);
  $('status').textContent = message;
  $('progress').hidden = true;
  $('loading').hidden = $('recovery').hidden = false;
}
$('retry').onclick = () => location.reload();
if (online) {
  $('return').href = './arcane-open.html?online=1';
  $('return').textContent = 'Open lobbies';
  loading('Finding open lobbies…');
  import('./rooms.mjs?v=glade-1').then(m => m.start({ $, frame, game, loading, ready, fail, params }))
    .catch(error => { console.error(error); fail('Could not connect to the clubhouse.'); });
} else {
  // Paint the welcome screen before loading the game and its native title menu.
  $('match').className = 'solo';
  $('match').hidden = false;
  frame.style.visibility = 'hidden';
  loading('Opening the clubhouse…');
  try {
    const [{titlePage}, response] = await Promise.all([
      import('./golf.mjs?v=glade-1'), fetch(game)
    ]);
    if (!response.ok) throw Error('Game not found');
    frame.srcdoc = titlePage(await response.text(), game.href);
  } catch (error) {
    // A future upstream menu change must not prevent access to solo saves.
    console.warn('Opening the original Arcane Open title screen.', error);
    frame.src = game.href;
  }
  const check = setInterval(() => {
    if (!$('recovery').hidden) return clearInterval(check);
    const w = frame.contentWindow;
    const boot = w.arcaneBoot;
    if (boot?.status === 'error' || (!boot && w.location.href !== 'about:blank' && w.document.readyState === 'complete')) {
      clearInterval(check);
      fail('The course could not load. Please try again.');
    } else if (boot?.status === 'ready') {
      clearInterval(check);
      frame.style.visibility = '';
      ready();
      frame.focus();
    } else if (boot?.total) {
      $('status').textContent = w.document.getElementById('progress')?.textContent || 'Setting the tee…';
      $('progress').value = 100 * boot.loaded / boot.total;
    }
  }, 100);
}
