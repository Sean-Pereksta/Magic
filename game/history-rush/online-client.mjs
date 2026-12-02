const root = '/api/history-rush/';
const resumeKey = 'history-rush:managed-seat';
const fatalJoinStatuses = new Set([400, 403, 404, 409, 410]);

function readResume() {
  try { return sessionStorage.getItem(resumeKey) ?? ''; } catch { return ''; }
}

function saveResume(token) {
  try {
    if (token) sessionStorage.setItem(resumeKey, token);
    else sessionStorage.removeItem(resumeKey);
  } catch {}
}

function delay(ms, signal) {
  return new Promise(resolve => {
    if (signal.aborted) return resolve();
    const handle = setTimeout(done, ms);
    signal.addEventListener('abort', done, { once: true });
    function done() {
      clearTimeout(handle);
      signal.removeEventListener('abort', done);
      resolve();
    }
  });
}

export function connectOnline({ name, onSnapshot, onConnection } = {}) {
  const lifetime = new AbortController();
  let token = readResume();
  let current = null;
  let state;
  let completeReady;
  const ready = new Promise(resolve => { completeReady = resolve; });
  let joined = false;
  let attempts = 0;

  function notify(status, reason = '') {
    if (status === state) return;
    state = status;
    onConnection?.(status, reason);
  }

  async function request(path, body) {
    const headers = { Accept: 'application/json' };
    if (token) headers.Authorization = 'Bearer ' + token;
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    const response = await fetch(root + path, {
      method: body === undefined ? 'GET' : 'POST',
      body: body === undefined ? undefined : JSON.stringify(body),
      headers,
      mode: 'same-origin',
      credentials: 'same-origin',
      cache: 'no-store',
      signal: AbortSignal.any([lifetime.signal, AbortSignal.timeout(12_000)])
    });
    let payload;
    try { payload = await response.json(); } catch {}
    if (!response.ok || !payload) {
      throw Object.assign(Error(payload?.error ?? 'The server did not return a valid room response.'), { status: response.status });
    }
    return payload;
  }

  function update(snapshot) {
    current = snapshot;
    notify('connected');
    onSnapshot?.(snapshot);
    completeReady(snapshot);
    attempts = 0;
  }

  function close() {
    if (lifetime.signal.aborted) return;
    lifetime.abort();
    completeReady(null);
    notify('disconnected');
  }

  async function listen() {
    notify('connecting');
    while (!lifetime.signal.aborted) {
      try {
        if (!joined) {
          const result = await request('session', { name });
          if (lifetime.signal.aborted) return;
          token = result.token;
          saveResume(token);
          joined = true;
          update(result.snapshot);
        }
        const snapshot = await request('state?after=' + String(current?.revision ?? -1));
        if (!lifetime.signal.aborted) update(snapshot);
      } catch (failure) {
        if (lifetime.signal.aborted) return;
        if (failure.status === 401) {
          joined = false;
          token = '';
          saveResume('');
        } else if (!joined && fatalJoinStatuses.has(failure.status)) {
          notify('disconnected', failure.message);
          close();
          return;
        }
        notify('reconnecting', failure.message);
        await delay(Math.min(500 + 350 * attempts++, 3500), lifetime.signal);
      }
    }
  }

  async function command(type, payload = {}) {
    if (!(await ready) || lifetime.signal.aborted) return { ok: false, error: 'The room is disconnected.' };
    try {
      return await request('command', { type, payload });
    } catch (failure) {
      return { ok: false, error: failure.message };
    } finally {
      if (type === 'leave') {
        saveResume('');
        close();
      }
    }
  }

  void listen();
  return { ready, command, close };
}
