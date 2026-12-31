// One WebGL simulation and one input target. Pilot 1 sees the left image.
// The second window only receives pixels from Pilot 2 during live flight.
export function frameSize(width, height, ratio, paired) {
  const scale = paired ? Math.min(ratio, 1920 / width, 1200 / height) : ratio;
  const w = Math.max(1, Math.floor(width * scale)), h = Math.max(1, Math.floor(height * scale));
  return { width: paired ? 2 * w : w, height: h };
}

export function paintSecond(source, context) {
  const w = source.width / 2, h = source.height;
  if (!Number.isInteger(w) || !w || !h) return;
  const view = context.canvas;
  if (view.width !== w) view.width = w;
  if (view.height !== h) view.height = h;
  context.drawImage(source, w, 0, w, h, 0, 0, w, h);
}

export function localDisplays(canvas, host = window) {
  const originalTitle = host.document.title;
  let paired = false, flying = false, other = null, page = null;
  let ctx = null, standby = null, note = null, failed = false;
  function resize() {
    const { width, height } = frameSize(host.innerWidth, host.innerHeight, host.devicePixelRatio || 1, paired);
    if (canvas.width !== width) canvas.width = width;
    if (canvas.height !== height) canvas.height = height;
    canvas.style.width = paired ? '200vw' : '100vw';
    canvas.style.height = '100vh';
    canvas.style.clipPath = paired ? 'inset(0 50% 0 0)' : '';
  }
  resize();
  host.addEventListener('resize', resize);
  function attached() {
    try { return !!other && !other.closed && page === other.document; }
    catch { return false; }
  }
  const ready = () => attached() && !!ctx && !failed;
  function open(role) {
    if (ready()) return;
    if (attached()) other.close();
    failed = false;
    flying = false;
    ctx = null;
    try {
      other = host.open('about:blank', '_blank', 'popup,width=1152,height=648,resizable=yes');
      if (!other || other.closed) return;
      page = other.document;
      other.opener = null;
      page.title = 'False Wake · Pilot 2';
      host.document.title = 'False Wake · Pilot 1';
      const style = page.createElement('style');
      style.textContent = `
        *{box-sizing:border-box}
        html,body{width:100%;height:100%;margin:0;overflow:hidden;background:#050e1a;color:#f1fafc}
        body,main{display:grid;place-items:center;text-align:center;font:clamp(15px,2vw,24px)/1.5 system-ui,sans-serif}
        [hidden]{display:none!important}
        main{position:absolute;inset:0;align-content:center;gap:.45em;background:radial-gradient(ellipse at 50% 30%,#152d42 0%,transparent 60%)}
        canvas{width:100%;height:100%;position:absolute;inset:0;object-fit:contain}
        strong{font:800 clamp(38px,7vw,96px)/1.1 system-ui;letter-spacing:-.025em}
        b{margin-bottom:1.2em;color:#ffc17b;letter-spacing:.08em;font:600 .81em/1.45 ui-monospace,monospace}
        p{padding:0 5vw;margin:0;max-width:46em;color:#adc4d8}
        i{width:2.3em;height:2.3em;background:#ffc17b;outline:2px solid #ffc17b;outline-offset:.36em;transform:rotate(45deg);margin:1em auto 2.1em}
        button{background:transparent;border:1px solid #486174;border-radius:5px;color:#82f8dd;font:inherit;font-size:.75em;padding:.55em 1.25em;margin-top:1.5em;cursor:pointer}
        button:hover,button:focus-visible{border-color:#82f8dd}`;
      page.head.append(style);
      const add = (tag, text, target) => {
        const e = page.createElement(tag);
        e.textContent = text;
        target.append(e);
        return e;
      };
      const view = add('canvas', '', page.body);
      view.hidden = true;
      view.setAttribute('aria-label', 'False Wake. Pilot 2 cockpit. Use controls in the Pilot 1 window.');
      ctx = view.getContext('2d', {alpha:false});
      if (!ctx) { other.close(); return; }
      standby = add('main', '', page.body);
      add('i', '', standby);
      add('strong', 'PILOT 02', standby);
      add('b', 'FALSE WAKE    /    ' + role, standby);
      note = add('p', 'Move this window to the other monitor, then start from Pilot 1.', standby);
      if (page.fullscreenEnabled) {
        const button = add('button', 'Full screen', standby);
        button.onclick = async () => {
          try {
            if (page.fullscreenElement) await page.exitFullscreen();
            else await page.documentElement.requestFullscreen();
          } catch { button.textContent = 'Maximize this window instead'; }
        };
        page.addEventListener('fullscreenchange', () => { button.textContent = page.fullscreenElement ? 'Exit full screen' : 'Full screen'; });
      }
    } catch {
      failed = true;
      if (attached()) other.close();
    }
  }
  function begin() {
    paired = true;
    // Set the clip before a second cockpit can ever be submitted.
    canvas.style.clipPath = 'inset(0 50% 0 0)';
    resize();
  }
  function cover(message) {
    flying = false;
    if (!ready()) return;
    ctx.canvas.hidden = true;
    note.textContent = message;
    standby.hidden = false;
  }
  function present() {
    if (!paired || !flying || !ready()) return;
    try {
      paintSecond(canvas, ctx);
      if (standby.hidden) return;
      ctx.canvas.hidden = false;
      standby.hidden = true;
    } catch {
      failed = true;
      flying = false;
    }
  }
  function finish() {
    flying = false;
    if (attached()) other.close();
    other = page = ctx = note = standby = null;
    host.document.title = originalTitle;
    if (paired) {
      // Reset the drawing buffer before taking the Pilot 1 clip away.
      canvas.width = 1;
      paired = false;
      resize();
    }
  }
  host.addEventListener('pagehide', finish);
  return Object.freeze({open, ready, begin, present, cover, finish, fly() { flying = paired && ready(); }});
}
