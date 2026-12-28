import { createUnreadUpdater, renderSidebarCounts } from "./course-message-unread.js";

// Warm only public static files on intent. Private pages are always requested on navigation.
const assets = {
  hub: ["css/course-hub.css", "js/course-hub.js"],
  timetable: ["css/timetable.css", "js/timetable.js"],
  tasks: ["css/workbench.css", "css/overview.css", "js/workbench/index.js"],
  announcements: ["css/course-announcements.css", "js/course-announcements.js"],
  mail: ["css/course-announcements.css", "js/course-announcements.js"],
  files: ["css/course-files.css", "js/course-files.js"],
  notifications: ["css/notifications.css", "js/notifications.js"],
};
const warmed = new Set([...document.querySelectorAll('link[rel="stylesheet"],link[rel="modulepreload"],script[src]')]
  .map(asset => asset.href || asset.src));
const nav = document.querySelector(".workspace-nav");
if (nav?.hasAttribute("data-bundled")) assets.tasks = ["css/instant.css", "js/workbench/instant.js"];
if (nav?.hasAttribute("data-course-bundles")) {
  for (const key of ["announcements", "mail", "files", "timetable", "hub"]) {
    assets[key] = assets[key].map(file => file.replace(/^js\//, "js/instant-"));
  }
}
if (nav?.dataset.badges) {
  const semester = document.querySelector("[data-course-semester]");
  const update = createUnreadUpdater(nav.dataset.badges, () => semester?.value || nav.dataset.semester || "", data => {
    renderSidebarCounts(data);
    nav.dispatchEvent(new CustomEvent("sidebar-counts", { detail:data }));
  });
  document.addEventListener("course-message-read", update);
  document.addEventListener("visibilitychange", () => { if (!document.hidden) update(); });
  semester?.addEventListener("change", () => update());
  window.addEventListener("pageshow", () => update());
}
const rail = document.querySelector(".workspace-rail");
if (rail) {
  const drawer = document.getElementById("navDrawer");
  const toggle = rail.querySelector(".rail-toggle");
  const open = document.querySelector(".rail-open");
  const mobile = matchMedia("(max-width: 860px)");
  const root = document.documentElement;
  function syncToggle() {
    const compact = root.dataset.rail === "compact";
    toggle.setAttribute("aria-expanded", String(!compact));
    toggle.title = compact ? "展開導覽列" : "收合導覽列";
    toggle.setAttribute("aria-label", toggle.title);
  }
  syncToggle();
  toggle.addEventListener("click", () => {
    const compact = root.dataset.rail !== "compact";
    root.dataset.rail = compact ? "compact" : "wide";
    try { (globalThis.e3Preferences || localStorage).setItem("e3_nav_collapsed", compact ? "1" : "0"); } catch {}
    syncToggle();
  });
  function closeDrawer() {
    if (drawer.open) drawer.close();
    if (rail.parentNode === drawer) drawer.after(rail);
    open.setAttribute("aria-expanded", "false");
  }
  open.addEventListener("click", () => {
    drawer.append(rail);
    drawer.showModal();
    open.setAttribute("aria-expanded", "true");
  });
  drawer.addEventListener("close", () => { if (!drawer.open) closeDrawer(); });
  rail.querySelector(".rail-close").addEventListener("click", closeDrawer);
  nav.addEventListener("click", event => {
    if (drawer.open && event.target.closest("a")) closeDrawer();
  });
  // The dock mirrors the real links, including semester changes and unread dots.
  const dock = document.createElement("nav");
  dock.className = "campus-dock";
  dock.setAttribute("aria-label", "常用分頁");
  const shortcuts = new Map();
  for (const [key, label] of [["tasks","作業"],["timetable","課表"],["files","附件"],["hub","課程"],["announcements","公告"]]) {
    const link = nav.querySelector('[data-destination="' + key + '"]');
    if (!link) continue;
    const item = document.createElement("a");
    item.append(link.querySelector("svg").cloneNode(true), label);
    item.addEventListener("pointerdown", () => warm(link), { passive: true });
    item.addEventListener("focus", () => warm(link));
    if (link.hasAttribute("aria-current")) item.setAttribute("aria-current", "page");
    if (key === "tasks" && link.hasAttribute("aria-current")) {
      item.addEventListener("click", event => {
        if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
        event.preventDefault();
        link.click();
      });
    }
    shortcuts.set(link, item);
    dock.append(item);
  }
  const more = document.createElement("button");
  more.type = "button";
  more.setAttribute("aria-haspopup", "dialog");
  more.setAttribute("aria-controls", "navDrawer");
  more.append(open.querySelector("svg").cloneNode(true), "更多");
  more.onclick = () => open.click();
  dock.append(more);
  function syncDock() {
    const unread = link => !!link.querySelector("[data-unread-dot][data-fresh]:not([hidden])");
    for (const [link, item] of shortcuts) {
      item.href = link.href;
      item.toggleAttribute("data-pending", unread(link));
    }
    const others = [...nav.querySelectorAll("a")].filter(link => !shortcuts.has(link));
    more.toggleAttribute("data-pending", others.some(unread));
    more.toggleAttribute("data-current", others.some(link => link.hasAttribute("aria-current")));
  }
  syncDock();
  new MutationObserver(syncDock).observe(nav, { subtree:true, attributes:true, attributeFilter:["href", "hidden", "data-fresh"] });
  document.body.append(dock);
  mobile.addEventListener("change", closeDrawer);
  window.addEventListener("pagehide", closeDrawer);
  window.addEventListener("pageshow", event => {
    if (!event.persisted) return;
    try { root.dataset.rail = (globalThis.e3Preferences || localStorage).getItem("e3_nav_collapsed") === "1" ? "compact" : "wide"; } catch {}
    syncToggle();
  });
  window.addEventListener("storage", event => {
    if (globalThis.e3Preferences && event.storageArea) return;
    if (event.key === "e3_nav_collapsed") {
      root.dataset.rail = event.newValue === "1" ? "compact" : "wide";
      syncToggle();
    }
  });
}
function warm(link) {
  if (navigator.connection?.saveData || link.hasAttribute("aria-current")) return;
  for (const file of assets[link.dataset.destination] || []) {
    const href = new URL("../" + file, import.meta.url).href;
    if (warmed.has(href)) continue;
    warmed.add(href);
    const hint = document.createElement("link");
    hint.href = href;
    hint.rel = "prefetch";
    hint.as = file.endsWith(".css") ? "style" : "script";
    hint.nonce = document.querySelector("script[nonce]")?.nonce || "";
    document.head.append(hint);
  }
}
function clear() { nav?.querySelectorAll("[data-going]").forEach(a => delete a.dataset.going); }
for (const link of nav?.querySelectorAll("a") || []) {
  link.addEventListener("pointerenter", () => warm(link));
  link.addEventListener("focus", () => warm(link));
  link.addEventListener("click", event => {
    if (event.defaultPrevented || event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    if (link.href === location.href || (link.dataset.destination === "tasks" && link.hasAttribute("aria-current"))) {
      event.preventDefault();
      window.scrollTo(0, 0);
      return;
    }
    clear();
    link.dataset.going = "";
    setTimeout(clear, 8000);
  });
}
window.addEventListener("pageshow", clear);
const admin = document.querySelector(".admin-links");
if (admin) {
  document.addEventListener("click", e => { if (!admin.contains(e.target)) admin.open = false; });
  admin.addEventListener("keydown", e => { if (e.key === "Escape") admin.open = false; });
}

const version = document.getElementById("workspaceRelease");
if (version?.dataset.release) {
  let last = Date.now();
  async function checkVersion() {
    if (document.hidden || Date.now() - last < 180000 || version.dataset.updated) return;
    last = Date.now();
    try {
      const response = await fetch("/healthz", {cache:"no-store", signal:AbortSignal.timeout(6000)});
      const {release} = await response.json();
      if (!response.ok || !/^[a-f0-9]{12}$/.test(release) || release === version.dataset.release) return;
      version.dataset.updated = release;
      const notice = document.createElement("button");
      notice.type = "button";
      notice.className = "workspace-update";
      notice.textContent = "新版已上線 · 重新整理";
      notice.onclick = () => location.reload();
      document.body.append(notice);
    } catch { /* Keep the current workspace usable while offline. */ }
  }
  document.addEventListener("visibilitychange", checkVersion);
  window.addEventListener("pageshow", checkVersion);
  setInterval(checkVersion, 300000);
}

document.addEventListener("click", event => {
  if (event.defaultPrevented || event.button || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
  const anchor = event.target.closest("dialog a[href], .course-jumps a[href], #deskInbox a[href], #courseHub a[href]");
  if (!anchor || anchor.target || anchor.hasAttribute("download")) return;
  const url = new URL(anchor.href);
  if (url.origin !== location.origin || url.hash === "#preview") return;
  const panel = /^#course-\d+-(tasks|grades|quizzes|materials)$/.test(url.hash);
  if (!(panel && url.pathname === "/") && !["/courses/messages","/courses/files","/courses/overview","/assignments/plan"].includes(url.pathname)) return;
  event.preventDefault();
  import("./course-reader.js").then(reader => {
    if (!anchor.closest("dialog:not([open])")) reader.openReader(url, anchor);
  }).catch(() => location.assign(url));
});

// Native dialogs receive backdrop events on the dialog itself, just like padding clicks.
// Require both ends of the pointer gesture outside the same topmost dialog.
function backdrop(event) {
  const dialog = event.target;
  if (!(dialog instanceof HTMLDialogElement) || !dialog.open || event.button !== 0) return null;
  const rect = dialog.getBoundingClientRect();
  return event.clientX < rect.left || event.clientX >= rect.right ||
    event.clientY < rect.top || event.clientY >= rect.bottom ? dialog : null;
}
let pressedOutside = null;
document.addEventListener("pointerdown", event => {
  pressedOutside = event.isPrimary ? backdrop(event) : null;
}, true);
document.addEventListener("pointercancel", () => { pressedOutside = null; }, true);
document.addEventListener("click", event => {
  const dialog = pressedOutside;
  pressedOutside = null;
  if (!dialog || !event.detail || backdrop(event) !== dialog || event.defaultPrevented) return;
  if (dialog.id === "workbenchTour") {
    dialog.dispatchEvent(new Event("cancel", {cancelable:true}));
    return;
  }
  if (dialog.querySelector(".send-close:disabled") || dialog.matches("[aria-busy=true]")) return;
  if (dialog.matches("#deskWeekly,.course-reader") && dialog.dataset.edited === "1" &&
      !window.confirm("尚有未儲存的修改，確定要關閉嗎？")) return;
  if (dialog.dispatchEvent(new Event("backdrop-dismiss", {cancelable:true}))) dialog.close();
}, true);
document.addEventListener("input", event => {
  const dialog = event.target.closest("#deskWeekly,.course-reader");
  if (dialog) dialog.dataset.edited = "1";
});
document.addEventListener("close", event => {
  if (event.target instanceof HTMLDialogElement) delete event.target.dataset.edited;
}, true);
