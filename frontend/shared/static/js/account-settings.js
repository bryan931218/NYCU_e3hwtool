// Start from the authenticated HTML so the first paint never waits for a settings GET.
(() => {
  const {scope, values, url} = JSON.parse(document.getElementById("accountSettings").textContent);
  const fixed = new Map([
    ["e3:home:" + scope, "layout"], ["e3:week-size:" + scope, "density"],
    ["e3_workbench_tour_v1:" + scope, "tour"],
  ]);
  const weekly = "e3:weekly:" + scope + ":";
  const shelf = "e3:reading:" + scope + ":";
  function name(key) {
    if (key.startsWith(weekly)) return "weekly:" + key.slice(weekly.length);
    if (key.startsWith(shelf)) return "saved:" + key.slice(shelf.length);
    return fixed.get(key) || key;
  }
  const structured = id => id === "layout" || id.startsWith("weekly:") || id.startsWith("saved:");
  const encode = value => value == null ? null : typeof value === "string" ? value : JSON.stringify(value);
  const pending = new Map();
  let sending = false, warning, timer, channel, failure = "";
  const isolate = new Set();
  try { channel = new BroadcastChannel("e3-settings-" + scope); } catch {}

  function notify(text) {
    if (!document.body) {
      document.addEventListener("DOMContentLoaded", () => notify(text), {once:true});
      return;
    }
    if (!warning) {
      warning = document.createElement("div");
      warning.setAttribute("role", "alert");
      warning.style.cssText = "position:fixed;bottom:5rem;left:50%;transform:translateX(-50%);z-index:99999;background:#91362c;color:white;padding:10px 16px;border-radius:10px";
      document.body.append(warning);
    }
    warning.textContent = text || failure;
    warning.hidden = !warning.textContent;
  }

  function publish(key, value) {
    values[name(key)] = value;
    if (key === "e3_palette") document.documentElement.dataset.palette = value;
    if (key === "e3_theme") {
      document.documentElement.dataset.theme = value;
      document.documentElement.style.colorScheme = value;
    }
    window.dispatchEvent(new StorageEvent("storage", {key, newValue:encode(value)}));
  }
  if (channel) channel.onmessage = ({data}) => {
    if (!pending.has(name(data.key))) publish(data.key, data.value);
  };

  // The HTML serializer sorts object keys. Field order is not a change.
  function same(a, b) {
    if (a === b) return true;
    if (!a || !b || typeof a !== "object" || typeof b !== "object" || Array.isArray(a) !== Array.isArray(b)) return false;
    const keys = Object.keys(a);
    return keys.length === Object.keys(b).length && keys.every(k => Object.hasOwn(b, k) && same(a[k], b[k]));
  }

  function queue(key, value, importing = false) {
    const id = name(key);
    if (same(values[id], value)) return;
    const before = pending.has(id) ? pending.get(id).patch.before : values[id];
    const patch = {before, value, import:importing};
    if (new Blob([JSON.stringify(patch)]).size > 60000) throw Error("設定超過容量");
    values[id] = value;
    pending.set(id, {key, patch});
    queueMicrotask(flush);
  }

  async function flush() {
    if (sending || !pending.size) return;
    sending = true;
    clearTimeout(timer);
    const batch = new Map();
    let size = 0;
    for (const [id, entry] of pending) {
      if (batch.size && isolate.has(id)) break;
      size += new Blob([JSON.stringify(entry.patch)]).size + 100;
      if (size > 62000 || batch.size === 64) break;
      batch.set(id, entry);
      if (isolate.has(id)) break;
    }
    const changes = Object.fromEntries([...batch].map(([id, entry]) => [id, entry.patch]));
    try {
      const response = await fetch(url, {method:"POST", credentials:"same-origin", cache:"no-store",
        headers:{"Content-Type":"application/json"}, body:JSON.stringify({scope, changes}),
        keepalive:true, signal:AbortSignal.timeout?.(12000)});
      if (!response.ok && response.status < 500 && response.status !== 429) {
        // Isolate conflicting or invalid legacy entries so unrelated changes can still sync.
        if (batch.size > 1 && [400, 409, 413].includes(response.status)) {
          for (const id of batch.keys()) isolate.add(id);
        } else {
          for (const [id, entry] of batch) {
            isolate.delete(id);
            if (pending.get(id) === entry) pending.delete(id);
          }
          failure = response.status === 409 ? "課表已在其他裝置修改，請重新整理。" : "部分設定未同步，請重新整理後再試。";
          notify(failure);
        }
        if (pending.size) queueMicrotask(flush);
        return;
      }
      if (!response.ok) throw Error();
      const data = await response.json();
      if (!data.ok) throw Error();
      for (const [id, entry] of batch) {
        isolate.delete(id);
        const saved = data.values[id];
        if (pending.get(id) === entry) {
          pending.delete(id);
          if (!same(values[id], saved)) publish(entry.key, saved);
        } else {
          pending.get(id).patch.before = entry.patch.value;
        }
        if (entry.patch.import) {
          try {
            if (id.startsWith("saved:")) {
              const history = JSON.parse(localStorage.getItem(entry.key));
              delete history.saved;
              delete history.times;
              localStorage.setItem(entry.key, JSON.stringify(history));
            } else localStorage.removeItem(entry.key);
          } catch {}
        }
        channel?.postMessage({key:entry.key, value:saved});
      }
      if (warning) notify("");
      if (pending.size) queueMicrotask(flush);
    } catch {
      notify("設定尚未同步，連線恢復後會重試。");
      timer = setTimeout(flush, 15000);
    } finally {
      sending = false;
    }
  }
  window.addEventListener("online", flush);
  window.addEventListener("pagehide", flush);
  window.e3Preferences = {
    getItem: key => encode(values[name(key)]),
    setItem: (key, raw) => queue(key, structured(name(key)) ? JSON.parse(raw) : raw),
  };

  // Only keys carrying this account's old opaque identifier can be imported.
  // Never attribute a device's unscoped theme, credentials or reading history.
  if (url === "/api/account-settings") {
    let keys = [];
    try { keys = Object.keys(localStorage); } catch {}
    for (const key of keys) {
      const id = name(key);
      if (id === key || Object.hasOwn(values, id)) continue;
      try {
        const raw = localStorage.getItem(key);
        let value = structured(id) ? JSON.parse(raw) : raw;
        if (id.startsWith("saved:")) {
          if (!Array.isArray(value?.saved) || !value.saved.length) continue;
          value = Object.fromEntries(value.saved.filter(ref => /^[a-f0-9]{24}$/.test(ref))
            .map(ref => [ref, [value.times?.[ref] || 0, value.assignments?.[ref] || 0]]));
        }
        if (value != null) queue(key, value, true);
      } catch { /* Ignore unusable legacy entries. */ }
    }
  }
})();
