// Guest progression is isolated from all Firebase profiles, including "Commander".
const key = "warrealms.guest.v1";
let inMemory = null, queue = Promise.resolve();

function applyProfilePatch(data, patch) {
  for (const [key, value] of Object.entries(patch)) {
    const parts = key.split(".");
    if (parts[0] !== "warRealms" || parts.some(p => !p || ["__proto__", "constructor", "prototype"].includes(p))) {
      throw Error("Invalid guest save field.");
    }
    const field = parts.pop();
    let target = data;
    for (const part of parts) {
      if (!Object.hasOwn(target, part)) target[part] = {};
      target = target[part];
    }
    target[field] = value;
  }
}

export function guestProfileTransaction(callback, {read, write}) {
  const next = queue.then(async () => {
    let data;
    try { data = JSON.parse(inMemory || read(key) || '{}'); } catch {}
    if (!data || typeof data !== "object" || Array.isArray(data)) data = {};
    const exists = !!data.warRealms;
    let edited = false;
    function commit(_ref, patch) {
      applyProfilePatch(data, patch);
      edited = true;
    }
    const result = await callback({
      get: async () => ({ exists: () => exists, data: () => structuredClone(data) }),
      set: commit, update: commit
    });
    if (edited) {
      const json = JSON.stringify(data);
      inMemory = write(key, json) ? null : json;
    }
    return result;
  });
  queue = next.catch(() => {});
  return next;
}
