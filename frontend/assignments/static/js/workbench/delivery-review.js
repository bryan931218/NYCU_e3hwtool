import { button, node, readDesk } from "./student-desk.js";
import { adjacentCalendarDay, courseName, taipeiDeadline } from "./deadline-calendar.js";
import { lookup, localAssignment } from "../desk-find.js";
import { icon } from "../course-resources.js";

const batchSize = 6;
const draft = item => /草稿|draft/i.test(item.row.dataset.submission || "");

// Use the same effective deadlines and ignored items as the agenda, independently of its search and tabs.
export function reviewItems(items, term, today, wholeTerm) {
  const start = adjacentCalendarDay(today, -1), end = adjacentCalendarDay(today, 6);
  const result = new Map();
  const now = Date.now()/1000;
  for (const item of items) {
    const data = item.row?.dataset;
    if (!data || !term || data.semester !== term || term === "custom" || item.status === "graded" ||
        !localAssignment(item.url, term) || !(Number(data.courseId) > 0)) continue;
    const date = item.deadline;
    const day = date?.time === "00:00" && item.dueTs % 60 === 0 ? adjacentCalendarDay(date.day, -1) : date?.day;
    if (!wholeTerm && !draft(item) && (!day || day < start || day > end)) continue;
    const module = Number(new URL(item.url).searchParams.get("id"));
    if (!result.has(module)) result.set(module, item);
  }
  return [...result.values()].sort((a, b) => Number(draft(b)) - Number(draft(a)) ||
    Number(a.status === "completed") - Number(b.status === "completed") ||
    Math.abs(a.dueTs - now) - Math.abs(b.dueTs - now));
}

// Never infer a receipt from uploaded files, grade, a cached badge or a group member's submission.
export function reviewOutcome(data) {
  const state = data?.state;
  const label = state ? "" : String(data?.status || "").trim();
  if (data?.requires_confirmation) return ["attention", "小組待你確認"];
  if (state === "draft" || /^(草稿(，尚未送出)?|draft( \(not submitted\))?)$/i.test(label)) return ["attention", "草稿未送出"];
  if (state === "reopened" || /^(重新開放|reopened)$/i.test(label)) return ["attention", "請確認是否重交"];
  if (state === "new" || /^(尚未提交|尚未繳交|未繳交|no submission|not submitted)$/i.test(label)) return ["attention", "尚未送出"];
  if (state === "submitted" || /^(已正式提交|已繳交|已提交|submitted for grading)$/i.test(label)) {
    return ["sent", data.team ? "小組已送出" : "已正式送出"];
  }
  return ["unknown", "未核實"];
}

export function deadlineNotice(context) {
  const evidence = Object.values(context?.groups || {}).flat().filter(entry => entry.evidence);
  if (evidence.some(entry => entry.conditional)) return "期限可能因班別或組別而異";
  return evidence.length ? "期限可能異動，請核對原文" : "";
}

function stamp(seconds) {
  const date = taipeiDeadline(seconds);
  return date ? date.day.slice(5).replace("-", "/") + " " + date.time : "";
}

export function initReview(root, snapshot, inspect) {
  const open = root.querySelector("#openReview");
  if (!open || !root.dataset.studentApi) return () => {};
  const dialog = document.getElementById("deliveryReview");
  const list = dialog.querySelector(".review-list");
  const progress = dialog.querySelector("[role=status]");
  const run = dialog.querySelector(".review-run");
  const scopes = dialog.querySelectorAll("[data-scope]");
  const filters = dialog.querySelectorAll("[data-filter]");
  const cache = new Map();
  let entries, term, filter, controller, problem;
  open.prepend(icon("quiz"));
  dialog.querySelector("h2").prepend(icon("quiz"));

  function paint() {
    const done = entries.filter(entry => entry.result);
    const waiting = entries.length - done.length;
    const failed = done.filter(entry => entry.result.kind === "unknown");
    for (const tab of filters) {
      const count = done.filter(entry => entry.result.kind === tab.dataset.filter).length;
      tab.querySelector("strong").textContent = count;
      tab.setAttribute("aria-pressed", String(filter === tab.dataset.filter));
      tab.disabled = !count && filter !== tab.dataset.filter;
    }
    let visible = 0;
    for (const { row, result } of entries) {
      row.hidden = !!filter && filter !== result?.kind;
      if (!row.hidden) visible++;
    }
    list.querySelector("p").hidden = visible > 0;
    const last = Math.max(0, ...done.map(entry => entry.result.time));
    progress.textContent = problem || (controller ? "正在核對 " + (done.length + 1) + " / " + entries.length :
      !entries.length ? "僅檢查未評分、未忽略的 E3 作業" :
      "已查 " + done.length + " / " + entries.length + (last ? " · " + stamp(last) : ""));
    run.hidden = !entries.length;
    run.textContent = controller ? "停止" : waiting ? "檢查下 " + Math.min(waiting, batchSize) + " 份" :
      failed.length ? "重試未核實" : "重新檢查";
  }

  function show(entry, result) {
    entry.result = result;
    const { row, item } = entry;
    const text = node("span");
    text.append(node("small", courseName(item.course)), node("strong", item.title));
    const due = item.deadline ? (item.row.dataset.personalDue === "1" ? "個人期限 " : "截止 ") : "";
    text.append(node("small", [due + snapshot().date(item), result?.detail].filter(Boolean).join(" · ")));
    if (result?.note) text.append(node("span", result.note, "review-note"));
    row.dataset.kind = result?.kind || "waiting";
    row.replaceChildren(text, node("b", result?.label || "待檢查"), icon("right"));
  }

  function stop() {
    controller?.abort();
    controller = null;
  }

  async function check(resume = true) {
    if (controller) {
      stop();
      for (const entry of entries) if (!entry.result) show(entry, null);
      paint();
      return;
    }
    let queue = entries.filter(e => !e.result);
    const waitingForNext = resume && queue.length > 0 && queue.length < entries.length;
    if (!queue.length) queue = entries.filter(e => e.result.kind === "unknown");
    if (!queue.length) queue = entries;
    const batch = queue.slice(0, batchSize);
    if (!batch.length) return;
    filter = problem = "";
    const session = new AbortController();
    controller = session;
    for (const entry of queue) {
      cache.delete(entry.item.uid);
      show(entry, null);
    }
    paint();
    list.scrollTop = waitingForNext ? batch[0].row.offsetTop : 0;
    for (const entry of batch) {
      entry.row.querySelector("b").textContent = "核對中…";
      const { item } = entry;
      const ids = { course: Number(item.row.dataset.courseId), module: Number(new URL(item.url).searchParams.get("id")) };
      const request = new AbortController();
      const cancel = () => request.abort();
      session.signal.addEventListener("abort", cancel, { once: true });
      const timer = setTimeout(cancel, 18000);
      const [live, context] = await Promise.allSettled([
        readDesk(root.dataset.studentApi, term, { panel: "receipt", ...ids }, request.signal),
        lookup(root.dataset.taskContext, { ...ids, semester: term }, request.signal),
      ]);
      clearTimeout(timer);
      session.signal.removeEventListener("abort", cancel);
      if (session.signal.aborted || !dialog.open || snapshot().term !== term) return;
      const data = live.value;
      const [kind, label] = reviewOutcome(data);
      const note = [data?.due && data.due !== item.dueTs && stamp(data.due) && "E3 期限 " + stamp(data.due),
        context.value ? deadlineNotice(context.value) : "相關訊息未能核對"].filter(Boolean).join(" · ");
      const modified = stamp(data?.modified);
      const detail = [modified && "修改 " + modified, data?.file_count && data.file_count + " 個檔案"].filter(Boolean).join(" · ");
      const result = { kind, label, note, detail, dueTs: item.dueTs, time: Date.now()/1000 };
      if (data && context.value && kind !== "unknown") cache.set(item.uid, result);
      show(entry, result);
      if (entry !== batch.at(-1)) paint();
      if ([401, 403, 409, 429, 503].includes(live.reason?.status)) {
        problem = live.reason.message;
        break;
      }
    }
    stop();
    paint();
  }

  function start(scope) {
    stop();
    const current = snapshot();
    const all = scope === "term";
    if (term !== current.term) cache.clear();
    term = current.term;
    filter = problem = "";
    for (const tab of scopes) tab.setAttribute("aria-pressed", String(tab.dataset.scope === scope));
    dialog.querySelector("#reviewHint").textContent = all ? "所選學期未評分的作業" : "昨天至 " + adjacentCalendarDay(current.today, 6).slice(5).replace("-", "/") + "，另含草稿";
    entries = reviewItems(current.items, term, current.today, all).map(item => {
      const row = button("", () => {
        stop();
        dialog.close();
        inspect(item);
      });
      const entry = { item, row };
      const cached = cache.get(item.uid);
      show(entry, cached && cached.dueTs === item.dueTs && Date.now()/1000 - cached.time < 60 ? cached : null);
      return entry;
    });
    list.replaceChildren(...entries.map(e => e.row), node("p", all ? "這學期沒有需要檢查的作業。" : "近期沒有需要檢查的作業，可切換到整學期。"));
    list.scrollTop = 0;
    paint();
    if (entries.some(e => !e.result)) void check(false);
  }

  open.addEventListener("click", () => {
    dialog.showModal();
    start("recent");
  });
  for (const tab of scopes) tab.addEventListener("click", () => {
    if (tab.getAttribute("aria-pressed") !== "true") start(tab.dataset.scope);
  });
  for (const tab of filters) tab.addEventListener("click", () => {
    filter = filter === tab.dataset.filter ? "" : tab.dataset.filter;
    list.scrollTop = 0;
    paint();
  });
  run.addEventListener("click", () => check());
  dialog.querySelector("header button").addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => { if (!dialog.open) stop(); });
  return uid => cache.delete(uid);
}
