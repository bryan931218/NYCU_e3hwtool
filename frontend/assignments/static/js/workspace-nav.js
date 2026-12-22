import { createUnreadUpdater, updateUnreadIndicator } from "./course-message-unread.js";

// Warm only public static files on intent. Private pages are always requested on navigation.
const assets = {
  timetable: ["css/timetable.css", "js/timetable.js"],
  tasks: ["css/workbench.css", "css/overview.css", "js/workbench/index.js"],
  overview: ["css/course-insights.css", "js/course-insights.js"],
  announcements: ["css/course-announcements.css", "js/course-announcements.js"],
  mail: ["css/course-announcements.css", "js/course-announcements.js"],
  files: ["css/course-files.css", "js/course-files.js"],
  notifications: ["css/notifications.css", "js/notifications.js"],
};
const warmed = new Set([...document.querySelectorAll('link[rel="stylesheet"],link[rel="modulepreload"],script[src]')]
  .map(asset => asset.href || asset.src));
const nav = document.querySelector(".workspace-nav");
if (nav?.dataset.badges) {
  const semester = document.querySelector("[data-course-semester]");
  const update = createUnreadUpdater(nav.dataset.badges, () => semester?.value || nav.dataset.semester || "", data => {
    for (const item of nav.querySelectorAll("[data-message-kind]")) {
      const kind = item.dataset.messageKind;
      updateUnreadIndicator(item, data.unseen?.[kind], kind === "mail" ? "課程信件" : "課程公告");
    }
  });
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
    try { localStorage.setItem("e3_nav_collapsed", compact ? "1" : "0"); } catch {}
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
  drawer.addEventListener("click", event => { if (event.target === drawer) closeDrawer(); });
  rail.querySelector(".rail-close").addEventListener("click", closeDrawer);
  nav.addEventListener("click", event => {
    if (drawer.open && event.target.closest("a")) closeDrawer();
  });
  const find = document.getElementById("deskFind");
  if (find) {
    let module;
    function search() {
      if (drawer.open) closeDrawer();
      const dialog = document.getElementById("deskFindDialog");
      dialog.showModal();
      const semester = document.querySelector("[data-semester-filter]:checked, [data-course-semester]")?.value
        || nav.dataset.semester || "";
      module ||= import("./desk-find.js");
      module.then(lib => lib.openSearch(dialog, semester)).catch(() => {
        module = null;
        document.getElementById("findStatus").textContent = "搜尋暫時無法使用，請重試。";
      });
    }
    document.querySelector(".find-head button").addEventListener("click", () => document.getElementById("deskFindDialog").close());
    find.addEventListener("click", search);
    document.addEventListener("keydown", event => {
      if (event.key.toLowerCase() !== "k" || !(event.ctrlKey || event.metaKey) ||
          document.querySelector("dialog[open]:not(#navDrawer),.modal-root:not(.hidden)")) return;
      event.preventDefault();
      search();
    });
  }
  // The dock mirrors the real links, including semester changes and unread dots.
  const dock = document.createElement("nav");
  dock.className = "campus-dock";
  dock.setAttribute("aria-label", "常用分頁");
  const shortcuts = new Map();
  for (const [key, label] of [["tasks","作業"],["timetable","課表"],["files","附件"],["announcements","公告"]]) {
    const link = nav.querySelector('[data-destination="' + key + '"]');
    if (!link) continue;
    const item = document.createElement("a");
    item.append(link.querySelector("svg").cloneNode(true), label);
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
    const unread = link => !!link.querySelector("[data-unread-dot]:not([hidden])");
    for (const [link, item] of shortcuts) {
      item.href = link.href;
      item.toggleAttribute("data-pending", unread(link));
    }
    const others = [...nav.querySelectorAll("a")].filter(link => !shortcuts.has(link));
    more.toggleAttribute("data-pending", others.some(unread));
    more.toggleAttribute("data-current", others.some(link => link.hasAttribute("aria-current")));
  }
  syncDock();
  new MutationObserver(syncDock).observe(nav, { subtree:true, attributes:true, attributeFilter:["href", "hidden"] });
  document.body.append(dock);
  mobile.addEventListener("change", closeDrawer);
  window.addEventListener("pagehide", closeDrawer);
  window.addEventListener("pageshow", event => {
    if (!event.persisted) return;
    try { root.dataset.rail = localStorage.getItem("e3_nav_collapsed") === "1" ? "compact" : "wide"; } catch {}
    syncToggle();
  });
  window.addEventListener("storage", event => {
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
