// Share the existing per-course shelf across the hub, viewer and dashboard.
// Keep names, URLs, private file tickets and file contents out of browser storage.
import { icon } from "./course-resources.js";

const valid = ref => typeof ref === "string" && /^[a-f0-9]{24}$/.test(ref);
export const shelfKey = (account, term, course) => "e3:reading:" + [account, term, course].join(":");
export const historyLimit = 20;

export function readingState(key) {
  let data;
  try { data = JSON.parse(localStorage.getItem(key)); } catch {}
  if (globalThis.e3Preferences) {
    const marks = JSON.parse(globalThis.e3Preferences.getItem(key) || "{}");
    const times = {}, assignments = {...data?.assignments};
    for (const [ref, [at, assignment]] of Object.entries(marks)) {
      times[ref] = at;
      if (assignment) assignments[ref] = assignment;
    }
    data = {...data, saved:Object.keys(marks), times, assignments};
  }
  const saved = new Set(Array.isArray(data?.saved) ? data.saved.filter(valid) : []);
  const recent = new Map();
  for (const pair of Array.isArray(data?.recent) ? data.recent : []) {
    if (Array.isArray(pair) && valid(pair[0]) && Number.isSafeInteger(pair[1]) && pair[1] > 0 && pair[1] <= 8640000000000000)
      recent.set(pair[0], pair[1]);
    if (recent.size === historyLimit) break;
  }
  // Older versions had just one item and no timestamp.
  if (!recent.size && valid(data?.last)) recent.set(data.last, 0);
  const times = new Map();
  for (const ref of saved) {
    const time = data?.times?.[ref];
    if (Number.isSafeInteger(time) && time > 0) times.set(ref, time);
  }
  const assignments = new Map();
  for (const ref of [...saved, ...recent.keys()]) {
    const id = data?.assignments?.[ref];
    if (Number.isSafeInteger(id) && id > 0) assignments.set(ref, id);
  }
  return { saved, recent, times, assignments, last: recent.keys().next().value };
}

function store(key, { saved, recent, times, assignments }, change) {
  const history = [...recent].slice(0, historyLimit);
  const account = globalThis.e3Preferences;
  const keep = new Set([...(account ? [] : saved), ...history.map(([ref]) => ref)]);
  try {
    if (account) {
      const marks = Object.fromEntries([...saved].map(ref => [ref, [times.get(ref) || 0, assignments.get(ref) || 0]]));
      if (saved.size || change === "save") account.setItem(key, JSON.stringify(marks));
    }
  } catch { return false; }
  try {
    localStorage.setItem(key, JSON.stringify({
      ...(account ? {} : {saved:[...saved], times:Object.fromEntries(times)}),
      last: recent.keys().next().value, recent: history,
      assignments: Object.fromEntries([...assignments].filter(([ref]) => keep.has(ref))),
    }));
  } catch { if (!account || change !== "save") return false; }
  window.dispatchEvent(new CustomEvent("e3-reading", {detail: {key, change}}));
  return true;
}

export function clearHistory(keys) {
  let ok = true;
  for (const key of keys) {
    const state = readingState(key);
    if (!state.recent.size) continue;
    state.recent.clear();
    if (!store(key, state, "clear")) ok = false;
  }
  return ok;
}

export function changeReading(key, ref, action, assignment) {
  if (!valid(ref)) return false;
  const state = readingState(key);
  const now = Date.now();
  if (action === "save") {
    if (state.saved.delete(ref)) state.times.delete(ref);
    else { state.saved.add(ref); state.times.set(ref, now); }
  } else if (action === "open") {
    if (Number.isSafeInteger(assignment) && assignment > 0) state.assignments.set(ref, assignment);
    state.recent.delete(ref);
    state.recent = new Map([[ref, now], ...state.recent]);
  } else if (action === "remove") {
    state.recent.delete(ref);
  } else return false;
  return store(key, state, action);
}

export function watchReading(callback, signal) {
  window.addEventListener("e3-reading", e => callback(e.detail.key, e.detail.change), {signal});
  window.addEventListener("storage", e => {
    if (!e.key || e.key.startsWith("e3:reading:")) callback(e.key);
  }, {signal});
  window.addEventListener("pageshow", e => { if (e.persisted) callback(null); }, {signal});
}

export function showMark(button, title, active) {
  button.title = (active ? "取消收藏 " : "收藏 ") + title;
  button.setAttribute("aria-label", button.title);
  button.setAttribute("aria-pressed", String(active));
}

export function bookmark(key, ref, title, onFailure) {
  const toggle = document.createElement("button");
  toggle.type = "button";
  toggle.className = "reading-mark";
  toggle.append(icon("bookmark"));
  showMark(toggle, title, readingState(key).saved.has(ref));
  toggle.onclick = () => {
    if (!changeReading(key, ref, "save")) onFailure("無法儲存收藏，請稍後再試。");
    else showMark(toggle, title, readingState(key).saved.has(ref));
  };
  return toggle;
}
