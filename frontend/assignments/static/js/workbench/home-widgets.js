import { button, node } from "./student-desk.js";
import { courseName } from "./deadline-calendar.js";
import { icon } from "../course-resources.js";

export function courseProgress(items) {
  const groups = new Map();
  for (const item of items) {
    if (!item.row || item.row.dataset.semester === "custom") continue;
    const key = item.courseKey;
    if (!groups.has(key)) groups.set(key, { key, course: courseName(item.course), done: 0, total: 0 });
    const group = groups.get(key);
    group.total++;
    if (["completed", "graded"].includes(item.status)) group.done++;
  }
  return [...groups.values()].sort((a, b) => b.total - b.done - (a.total - a.done));
}

export function bookmarkUrl(input) {
  const text = String(input || "").trim();
  if (!text || text.startsWith("/") || text.length > 2048 || /[\s\\]/.test(text)) return "";
  try {
    const url = new URL(/^https:\/\//i.test(text) ? text : "https://" + text);
    if (url.protocol !== "https:" || url.username || url.password || !url.hostname.includes(".")) return "";
    return url.href;
  } catch { return ""; }
}

function initBookmarks(container, key) {
  const editor = document.getElementById("deskBookmarks");
  const rows = editor.querySelector("#bookmarkRows");
  const add = editor.querySelector("#newBookmark");
  const alert = editor.querySelector("[role=alert]");
  const close = () => editor.close();
  let links = [];
  try {
    const saved = JSON.parse(localStorage.getItem(key));
    if (Array.isArray(saved)) links = saved.filter(item => typeof item?.name === "string" && bookmarkUrl(item.url)).slice(0, 12);
  } catch {}

  function draw() {
    container.replaceChildren(...links.map(({ name, url }) => {
      const a = node("a");
      a.href = bookmarkUrl(url);
      a.target = "_blank";
      a.rel = "noopener noreferrer";
      const text = node("span", name);
      text.append(node("small", a.hostname));
      a.append(icon("link"), text, icon("external"));
      return a;
    }));
    if (!links.length) container.append(button("＋ 加入第一個連結", open));
  }
  function append({ name = "", url = "" } = {}) {
    const row = node("div");
    const title = node("input");
    title.placeholder = "名稱";
    title.setAttribute("aria-label", "連結名稱");
    title.maxLength = 48;
    title.value = name;
    const address = node("input");
    address.inputMode = "url";
    address.placeholder = "https://";
    address.setAttribute("aria-label", "連結網址");
    address.maxLength = 2048;
    address.value = url;
    const remove = button("×", () => { row.remove(); add.disabled = false; add.focus(); });
    remove.setAttribute("aria-label", "移除連結");
    row.append(title, address, remove);
    rows.append(row);
    add.disabled = rows.childElementCount >= 12;
    return title;
  }
  function open() {
    rows.replaceChildren();
    alert.hidden = true;
    for (const link of links) append(link);
    if (!links.length) append();
    editor.showModal();
    rows.querySelector("input").focus();
  }
  document.getElementById("editBookmarks").onclick = open;
  editor.querySelector("header button").onclick = close;
  editor.querySelector("footer button").onclick = close;
  add.onclick = () => append().focus();
  editor.querySelector("form").onsubmit = event => {
    event.preventDefault();
    const next = [];
    for (const row of rows.children) {
      const [title, address] = row.querySelectorAll("input");
      if (!title.value.trim() && !address.value.trim()) continue;
      const url = bookmarkUrl(address.value);
      if (!url || next.some(item => item.url === url)) {
        alert.hidden = false;
        alert.textContent = url ? "已經有這個連結了。" : "請輸入有效的 HTTPS 網址。";
        address.focus();
        return;
      }
      next.push({ name: title.value.trim() || new URL(url).hostname, url });
    }
    try { localStorage.setItem(key, JSON.stringify(next)); }
    catch {
      alert.hidden = false;
      alert.textContent = "瀏覽器無法儲存，請確認已允許本機儲存。";
      return;
    }
    links = next;
    draw();
    close();
  };
  draw();
}

export function initWidgets(ctx, root, inspect, dateLabel) {
  const target = id => root.querySelector('[data-tile="' + id + '"]:not(.tile-off) .extra-content');
  const bookmarks = root.querySelector('[data-tile="links"] .extra-content');
  if (!bookmarks) return () => {};
  initBookmarks(bookmarks, "e3:bookmarks:" + ctx.config.onboardingKey);

  const task = (item, value) => {
    const row = button("", () => inspect(item));
    const text = node("span", item.title);
    text.append(node("small", courseName(item.course)));
    row.style.setProperty("--accent", ctx.courseAccent(item.courseKey));
    row.append(text, node("b", value), icon("right"));
    return row;
  };
  function populate(box, rows, empty) {
    const expanded = box.dataset.expanded === "true";
    const count = Number(box.dataset.limit || 4);
    box.replaceChildren(...(rows.length ? rows.slice(0, expanded ? rows.length : count) : [node("p", empty)]));
    if (rows.length <= count) return;
    const unit = box.dataset.limit ? " 門課" : " 件";
    const more = button(expanded ? "收合 ↑" : "查看其餘 " + (rows.length - count) + unit + " ↓", () => {
      box.dataset.expanded = String(!expanded);
      populate(box, rows, empty);
      box.lastElementChild.focus({ preventScroll: true });
    }, "widget-more");
    more.setAttribute("aria-expanded", String(expanded));
    box.append(more);
  }

  return (items, today, now) => {
    const exams = target("exams");
    if (exams) {
      const upcoming = items.filter(i => i.status === "quiz" || (i.status === "exam" &&
        (i.deadline.time === "全天" ? i.deadline.day >= today : i.dueTs >= now)));
      populate(exams, upcoming.map(i => task(i, (i.quiz ? "測驗截止" : "考試") + "\n" + dateLabel(i, today))),
        "目前沒有已同步的考試或測驗期限。");
    }
    const scores = target("scores");
    if (scores) {
      const graded = items.filter(i => i.row && i.status === "graded").reverse();
      populate(scores, graded.map(i => task(i,
        i.row.querySelector(".assignment-grade-inline:not(.empty) .assignment-grade-inline-text")?.textContent.trim() || "已評分")),
        "這學期尚無已評分的作業。");
    }
    const progress = target("progress");
    if (progress) {
      const groups = courseProgress(items);
      const total = groups.reduce((n, g) => n + g.total, 0);
      const done = groups.reduce((n, g) => n + g.done, 0);
      const rows = groups.map(g => {
        const row = node("div");
        const bar = node("progress");
        bar.max = g.total;
        bar.value = g.done;
        bar.setAttribute("aria-label", g.course + "作業完成比例");
        bar.style.setProperty("--accent", ctx.courseAccent(g.key));
        row.append(node("span", g.course), node("b", g.done + " / " + g.total), bar);
        return row;
      });
      if (total) {
        const summary = node("div", "", "progress-total");
        const percent = Math.floor(done * 100 / total);
        const ring = node("strong", percent + "%");
        ring.style.setProperty("--completed", percent + "%");
        const info = node("span", "已完成 " + done + " / " + total + " 份作業");
        info.append(node("small", "不含代辦與已忽略項目"));
        summary.append(ring, info);
        rows.unshift(summary);
      }
      progress.dataset.limit = "5";
      populate(progress, rows, "這學期尚無可統計的作業。");
    }
  };
}
