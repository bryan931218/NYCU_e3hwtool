import { safeCalendarUrl, taipeiDeadline } from "./deadline-calendar.js";

export function node(tag, text = "", cls = "") {
  const el = document.createElement(tag);
  el.textContent = text;
  if (cls) el.className = cls;
  return el;
}

export function button(text, action, cls = "") {
  const el = node("button", text, cls);
  el.type = "button";
  el.addEventListener("click", action);
  return el;
}

export function link(label, url, external = false) {
  const href = safeCalendarUrl(url, location.href);
  if (!href) return node("span");
  const el = node("a", label);
  el.href = href;
  if (external) { el.target = "_blank"; el.rel = "noopener noreferrer"; }
  return el;
}

const byId = id => document.getElementById(id);
const stamp = ts => {
  const value = taipeiDeadline(ts);
  return value ? value.day.slice(5).replace("-", "/") + " " + value.time : "";
};

export function initStudentDesk(ctx, root) {
  const dialog = byId("deskCourse");
  const api = root.dataset.studentApi;
  const mobileApi = root.dataset.mobileApi === "1";
  const term = () => ctx.currentSemesterFilters[0];
  const requests = new Map();
  let selected;
  let quizData = null;
  let quizPending;
  let quizController;
  let quizGeneration = 0;
  let semester;
  const quizStatus = byId("deskQuizStatus");

  async function request(payload, signal) {
    const result = await fetch(api, { method: "POST", signal, cache: "no-store",
      headers: { "Content-Type": "application/json" }, body: JSON.stringify({ ...payload, semester: term() }) });
    if (result.redirected) throw new Error("請重新登入後再試。");
    const data = await result.json();
    if (!result.ok || !data.ok) throw new Error(data.error || "暫時無法讀取。");
    return data;
  }

  function loadQuizzes(force = false) {
    if (quizPending) return quizPending;
    if (!force && quizData) return Promise.resolve(quizData);
    const generation = ++quizGeneration;
    quizController = new AbortController();
    quizPending = request({ panel: "quizzes" }, quizController.signal).then(data => {
      if (generation !== quizGeneration || semester !== term()) return;
      quizData = data;
      quizStatus.hidden = !data.partial;
      quizStatus.textContent = data.partial ? "部分課程未提供測驗資料。" : "";
      if (ctx.currentViewMode === "calendar") ctx.syncDeadlineCalendar();
      else ctx.syncOverview();
      return data;
    }).catch(error => {
      if (generation !== quizGeneration || semester !== term()) return;
      quizStatus.hidden = false;
      quizStatus.replaceChildren("測驗時間未同步 · ", button("重試", () => loadQuizzes(true)));
      return { error: error.message };
    }).finally(() => { if (generation === quizGeneration) quizPending = null; });
    return quizPending;
  }

  ctx.syncDeskSemester = () => {
    if (semester !== term()) {
      semester = term();
      quizController?.abort();
      quizGeneration++;
      quizData = quizPending = null;
      quizStatus.hidden = true;
      if (dialog.open) dialog.close();
      if (byId("deskDetail").open) byId("deskDetail").close();
    }
  };

  function quizzes() {
    if (api && mobileApi && semester && !quizData && !quizPending && quizStatus.hidden) void loadQuizzes();
    return quizData?.quizzes || [];
  }

  function shortcuts(container, id) {
    if (!api) return;
    for (const [selector, text] of [["[data-desk-files]", "附件"], [".workspace-messages", "公告"], [".workspace-messages", "信件"], ["#courseOverviewLink", "課綱"]]) {
      const entry = document.querySelector(selector);
      if (!entry) continue;
      const target = new URL(entry.href);
      target.searchParams.set("semester", term());
      target.searchParams.set("course", id);
      if (text === "信件") target.searchParams.set("tab", "mail");
      container.append(link(text, target));
    }
  }

  async function fill(container, payload, render) {
    requests.get(container)?.abort();
    const controller = new AbortController();
    requests.set(container, controller);
    container.hidden = false;
    container.replaceChildren(node("small", "正在向 E3 查詢…"));
    try {
      const result = payload.panel === "quizzes" ? await loadQuizzes() : await request(payload, controller.signal);
      if (controller.signal.aborted || !result) return;
      if (result.error) throw new Error(result.error);
      container.replaceChildren();
      render(result);
      if (!container.children.length) container.append(node("p", "E3 目前沒有提供這項資料。"));
    } catch (error) {
      if (controller.signal.aborted) return;
      const message = error instanceof TypeError || error instanceof SyntaxError ? "無法連線至 E3。" : error.message;
      container.replaceChildren(node("p", message), button("重試", () => fill(container, payload, render)));
    }
  }

  function assignment(item) {
    const box = byId("detailLive");
    box.hidden = true;
    box.replaceChildren();
    const url = safeCalendarUrl(item.url, location.href);
    if (!api || !url || item.status === "quiz") return;
    const parsed = new URL(url);
    const module = Number(parsed.searchParams.get("id"));
    if (parsed.pathname !== "/mod/assign/view.php" || !Number.isInteger(module) || module < 1) return;
    fill(box, { panel: "assignment", course: Number(item.row.dataset.courseId), module }, data => {
      box.append(node("strong", "E3 · " + data.status + (data.submitted ? "　" + stamp(data.submitted) : "")));
      if (data.files.length) box.append(node("p", "繳交檔案　" + data.files.join("、")));
      if (data.grade && data.grade !== "-") box.append(node("p", "成績　" + data.grade));
      if (data.feedback) box.append(node("p", "評語　" + data.feedback));
      if (data.content) {
        const intro = node("details");
        intro.open = data.content.length <= 180;
        intro.append(node("summary", "作業說明"), node("p", data.content));
        box.append(intro);
      }
      for (const entry of data.links) box.append(link(entry.title + " ↗", entry.url, true));
      if (data.status && (data.grade || !item.row.dataset.feedback)) byId("detailGrade").hidden = true;
    });
  }

  const courseData = byId("courseDeskData");
  const tabs = dialog.querySelectorAll("[data-panel]");
  function showPanel(panel) {
    for (const entry of tabs) entry.setAttribute("aria-pressed", String(entry.dataset.panel === panel));
    if (!mobileApi) {
      courseData.replaceChildren(node("h3", "已同步的作業成績"));
      for (const row of document.querySelectorAll("#flatTable tbody tr[data-uid]")) {
        if (row.dataset.courseId !== selected.dataset.courseId || row.dataset.semester !== term()) continue;
        const grade = row.querySelector(".assignment-grade-inline:not(.empty) .assignment-grade-inline-text");
        if (!grade) continue;
        const line = node("div");
        line.append(node("strong", row.dataset.title), node("b", grade.textContent));
        courseData.append(line);
      }
      if (courseData.children.length === 1) courseData.append(node("p", "目前沒有已同步的成績。"));
      courseData.append(node("small", "Session 登入可從上方「前往 E3」查看完整成績、測驗及教材。"));
      return;
    }
    const course = Number(selected.dataset.courseId);
    fill(courseData, { panel, course }, data => {
      if (data.grades) {
        for (const item of data.grades) {
          const line = node("div", "", item.total ? "course-total" : "");
          line.append(node("strong", item.title), node("b", item.grade));
          if (item.range) line.append(node("small", "範圍 " + item.range));
          if (item.feedback) line.append(node("p", item.feedback));
          courseData.append(line);
        }
      }
      if (data.quizzes) {
        for (const quiz of data.quizzes.filter(q => q.course_id === course)) {
          const line = node("div");
          line.append(link(quiz.title + " ↗", quiz.url, true));
          const notes = [quiz.timeopen && stamp(quiz.timeopen) + " 開放", quiz.timeclose && stamp(quiz.timeclose) + " 關閉",
            quiz.timelimit && "限時 " + Math.ceil(quiz.timelimit / 60) + " 分", quiz.attempts && "可作答 " + quiz.attempts + " 次"];
          line.append(node("small", notes.filter(Boolean).join(" · ") || "未提供時間限制"));
          courseData.append(line);
        }
        if (data.partial) courseData.append(node("p", "部分測驗可能未列出，請至 E3 確認。"));
      }
      if (data.materials) {
        let heading;
        for (const item of data.materials) {
          if (item.section && item.section !== heading) courseData.append(node("h3", item.section));
          heading = item.section;
          const line = node("div");
          line.append(link(item.title + " ↗", item.url, true), node("small", item.type));
          courseData.append(line);
        }
      }
    });
  }

  function openCourse(card) {
    selected = card;
    byId("courseDeskName").textContent = card.dataset.courseTitle;
    const bar = byId("deskShortcuts");
    bar.replaceChildren();
    shortcuts(bar, card.dataset.courseId);
    const url = card.querySelector("a")?.href;
    if (url) bar.append(link("前往 E3 ↗", url, true));
    dialog.showModal();
    showPanel("grades");
  }

  dialog.querySelector("button").addEventListener("click", () => dialog.close());
  for (const entry of tabs) entry.addEventListener("click", () => showPanel(entry.dataset.panel));
  for (const [modal, container] of [[dialog, courseData], [byId("deskDetail"), byId("detailLive")]]) {
    modal.addEventListener("close", () => { requests.get(container)?.abort(); container.replaceChildren(); });
  }
  byId("manualRefreshBtn")?.addEventListener("click", () => {
    if (mobileApi && api && semester && semester === term()) void loadQuizzes(true);
  });
  return { quizzes, openCourse, assignment, shortcuts };
}
