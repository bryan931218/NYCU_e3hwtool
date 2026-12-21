import { lookup, resultLink, localAssignment } from "../desk-find.js";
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

export function link(label, url, external = false, preview = null) {
  if (preview) {
    const el = node("a", label.replace(/ ↗$/, ""));
    el.dataset.filePreview = preview;
    el.href = "#preview";
    el.setAttribute("aria-haspopup", "dialog");
    return el;
  }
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

export async function readDesk(api, semester, payload, signal) {
  const result = await fetch(api, { method: "POST", signal, cache: "no-store",
    headers: { "Content-Type": "application/json" }, body: JSON.stringify({ ...payload, semester }) });
  if (result.redirected) throw new Error("請重新登入後再試。");
  const data = await result.json();
  if (!result.ok || !data.ok) throw new Error(data.error || "暫時無法讀取。");
  return data;
}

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

  const request = (payload, signal, semester = term()) => readDesk(api, semester, payload, signal);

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

  let inspection, relatedRequest, returnCheck, quickRequest;
  const related = byId("detailRelated");
  const recheck = byId("detailRecheck");
  const detail = byId("deskDetail");
  const state = byId("detailState");
  const status = byId("detailStatus");
  const checked = byId("detailChecked");
  const sync = byId("detailSync");
  const detailTime = value => {
    const when = taipeiDeadline(value);
    return when ? when.day + " " + when.time : "";
  };
  async function evidence(payload) {
    const controller = new AbortController();
    relatedRequest = controller;
    try {
      const data = await lookup(root.dataset.taskContext, { ...payload, semester: term() }, controller.signal);
      if (controller.signal.aborted || !detail.open) return;
      const alerts = [], references = [];
      for (const kind of ["announcements", "mail", "files"]) {
        for (const entry of data.groups[kind]) {
          const row = resultLink(kind, entry, true);
          if (entry.evidence) {
            row.classList.add("deadline-note");
            const warning = entry.conditional ? "請核對適用班別或組別" :
              entry.mentioned ? "提及 " + detailTime(entry.mentioned) + "，請核對適用對象" : "期限可能異動，請核對原文";
            row.prepend(node("b", warning));
            alerts.push({ row, updated: entry.updated || 0 });
          } else references.push(row);
        }
      }
      const [latest, ...others] = alerts.sort((a, b) => b.updated - a.updated).map(item => item.row);
      related.replaceChildren();
      if (latest) related.append(latest);
      for (const time of data.reminders) related.append(node("strong", "已排提醒　" + detailTime(time)));
      if (others.length || references.length) {
        const group = node("details", "", "detail-references");
        const label = [others.length && "其他期限提醒 " + others.length, references.length && "相關訊息與附件 " + references.length];
        group.open = !others.length && references.length <= 2;
        group.append(node("summary", label.filter(Boolean).join(" · ")), ...others, ...references);
        related.append(group);
      }
      related.hidden = !related.childElementCount;
    } catch {
      if (!controller.signal.aborted) {
        related.hidden = false;
        related.replaceChildren(button("重新讀取相關訊息", () => evidence(payload)));
      }
    }
  }
  const checker = byId("detailZip");
  function offerCheck(content) {
    const panel = byId("zipTemplate").content.firstElementChild.cloneNode(true);
    checker.replaceChildren(panel);
    panel.addEventListener("toggle", async () => {
      if (!panel.open || panel.dataset.ready) return;
      panel.dataset.ready = "1";
      try {
        const { setupZip } = await import("./zip-check.js");
        setupZip(panel, content || "");
      } catch {
        panel.replaceChildren(node("p", "無法載入 ZIP 檢查工具，請重新開啟作業。"));
      }
    });
  }

  function resourceLink(entry) {
    const task = localAssignment(entry.url, term());
    return task ? link(entry.title, task) : link(entry.title + " ↗", entry.url, true, entry.preview);
  }

  function renderActivity(box, data) {
    if (data.content) box.append(node("p", data.content));
    for (const entry of data.links) box.append(resourceLink(entry));
    if (data.attempts) {
      const states = { finished: "已交卷", inprogress: "作答中", overdue: "逾時", abandoned: "已結束，未交卷" };
      box.append(node("h3", "作答紀錄"));
      if (!data.attempts.length) box.append(node("p", "尚未作答"));
      for (const row of data.attempts) {
        const time = row.timefinish ? "交卷 " + stamp(row.timefinish) : "開始 " + stamp(row.timestart);
        box.append(node("p", ["第 " + row.attempt + " 次", states[row.state] || "待確認", time].join(" · ")));
      }
    }
  }

  function activity(item, course, panel, title) {
    const details = node("details", "", "desk-activity");
    const box = node("div");
    const open = link(panel === "quiz" ? "到 E3 作答 ↗" : "E3 原始頁面 ↗", item.url, true);
    details.append(node("summary", title), box, open);
    details.ontoggle = () => {
      if (details.open && !box.childElementCount)
        fill(box, { panel, course, module: item.module || item.id }, data => renderActivity(box, data));
    };
    return details;
  }

  async function assignment(item, refresh = false) {
    if (!refresh) {
      inspection = null;
      checker.replaceChildren();
      relatedRequest?.abort();
      related.replaceChildren();
      related.hidden = sync.hidden = true;
    }
    const box = byId("detailLive");
    byId("detailLinks").querySelectorAll(".submit-task").forEach(el => el.remove());
    box.hidden = true;
    box.replaceChildren();
    const url = safeCalendarUrl(item.url, location.href);
    requests.get(box)?.abort();
    if (api && item.quiz) {
      return fill(box, { panel: "quiz", course: item.quiz.course_id, module: item.quiz.id }, data => renderActivity(box, data));
    }
    if (!api || !url || !item.row) return;
    const parsed = new URL(url);
    const module = Number(parsed.searchParams.get("id"));
    if (parsed.pathname !== "/mod/assign/view.php" || !Number.isInteger(module) || module < 1) return;
    inspection = item;
    const course = Number(item.row.dataset.courseId);
    const checkable = ["pending", "overdue"].includes(item.status);
    if (!refresh) {
      if (checkable) offerCheck("");
      void evidence({ course, module });
    }
    requests.get(box)?.abort();
    const controller = new AbortController();
    requests.set(box, controller);
    byId("detailGrade").hidden = true;
    state.hidden = sync.hidden = false;
    recheck.disabled = true;
    checked.textContent = "正在向 E3 核對…";
    byId("detailStateLabel").textContent = "繳交狀態";
    status.textContent = "查詢中…";
    status.className = "";
    try {
      const data = await request({ panel: "assignment", course, module }, controller.signal, item.row.dataset.semester);
      if (controller.signal.aborted) return;
      if (checkable && data.state !== "submitted") {
        if (!checker.querySelector("[data-ready]")) offerCheck(data.content);
      } else checker.replaceChildren();

      const team = !!data.personal;
      const groupStatus = data.status.replace(/^小組\s*·\s*/, "");
      byId("detailStateLabel").textContent = team ? "個人繳交" : "繳交狀態";
      const labels = { draft: "草稿未送出", reopened: "已重新開放" };
      if (team) {
        status.textContent = data.requires_confirmation ? "待你確認" : data.personal;
        if (data.requires_confirmation) status.className = "review-needed";
        const report = node("section", "", "detail-team");
        report.append(node("p", "小組　" + groupStatus), node("p", "個人　" + data.personal));
        if (data.requires_confirmation && !data.submission?.finalize) report.append(node("b", "請到 E3 確認送出這份小組作業。", "review-needed"));
        box.append(report);
      } else {
        status.textContent = labels[data.state] || groupStatus;
        if (data.state === "submitted") status.className = "confirmed";
        if (["draft", "reopened"].includes(data.state)) status.className = "review-needed";
      }
      const reminder = detail.querySelector(".detail-reminder");
      if (reminder) reminder.hidden = data.state === "submitted" && !team;
      checked.textContent = "E3 核對時間 " + stamp(Date.now() / 1000);
      if (data.state === "reopened" && !data.submission) box.append(node("p", "請到 E3 確認是否需要重新繳交。", "review-needed"));

      const grade = data.grade && data.grade !== "-" ? data.grade : "";
      if (grade) box.append(node("h3", "成績　" + grade));
      else {
        const cached = item.row.querySelector(".assignment-grade-inline:not(.empty)")?.title;
        if (cached) box.append(node("p", "上次同步" + cached));
      }
      if (data.feedback) box.append(node("p", "評語　" + data.feedback));
      else if (item.row.dataset.feedback) box.append(node("p", "上次同步評語　" + item.row.dataset.feedback));
      if (data.submission?.due && data.submission.due !== item.dueTs) {
        box.append(node("p", "E3 繳交期限　" + detailTime(data.submission.due), "review-needed"));
      }
      if (data.content || data.links.length) {
        const intro = node("details", "", "detail-intro");
        intro.open = true;
        intro.append(node("summary", "作業說明"));
        if (data.content) intro.append(node("p", data.content));
        for (const entry of data.links) intro.append(resourceLink(entry));
        box.append(intro);
      }
      if (data.files.length) {
        const block = node("section", "", "detail-files");
        const heading = node("h3", data.state === "draft" ? "草稿檔案" : "繳交檔案");
        if (data.modified) heading.append(node("small", "最後修改 " + stamp(data.modified)));
        block.append(heading);
        for (const [index, name] of data.files.entries()) {
          const ticket = data.submission_previews?.[index];
          const file = ticket ? link(name, "", false, ticket) : node("span", name);
          file.prepend(byId("detailFileIcon").content.cloneNode(true));
          block.append(file);
        }
        box.append(block);
      } else if (data.modified) box.append(node("small", "最後修改 " + stamp(data.modified)));
      if (data.answer) {
        const answer = node("details", "", "detail-intro");
        answer.append(node("summary", "已儲存的線上文字"), node("p", data.answer));
        box.append(answer);
      }
      const options = data.submission;
      if (options && root.dataset.submitApi) {
        const actions = byId("detailLinks");
        const add = (label, action, primary) => {
          const trigger = button(label, async () => {
            const semester = item.row.dataset.semester;
            try {
              const { composeSubmission } = await import("./submission.js");
              if (controller.signal.aborted || !detail.open || inspection !== item || document.querySelector(".send-dialog")) return;
              composeSubmission({ api: root.dataset.submitApi, semester, course, module, item, data, action,
                done: result => {
                  const message = action === "submit" && options.team ? "已核對小組作業 · " + result.status :
                    result.state === "draft" ? "草稿已儲存，尚未正式繳交。" : "已核對繳交結果 · " + result.status;
                  ctx.showToast(message, "success", 6000);
                  if (inspection === item && detail.open) verify();
                  void ctx.refreshAssignments(true, [semester]);
                },
              });
            } catch { ctx.showToast("無法開啟繳交視窗，請重新載入。", "warning"); }
          }, "submit-task" + (primary ? " detail-primary" : ""));
          trigger.setAttribute("aria-haspopup", "dialog");
          actions.append(trigger);
        };
        if (options.edit) add(options.replace ? (options.draft ? "修改草稿" : "重新繳交") : "繳交作業", "save", !options.finalize);
        if (options.finalize) add("正式繳交", "submit", true);
        actions.parentElement.hidden = false;
      } else if (["pending", "overdue"].includes(item.status) && data.state !== "submitted") {
        box.append(node("small", mobileApi ? "目前無法在本站繳交，可從「更多操作」開啟 E3 原始頁面。"
          : "Session 登入僅供查看。使用帳號密碼登入後，可繳交支援的作業。"));
      }
      box.hidden = !box.childElementCount;
    } catch (error) {
      if (controller.signal.aborted) return;
      status.textContent = "尚未確認";
      checked.textContent = error instanceof TypeError || error instanceof SyntaxError ? "無法連線至 E3。" : error.message;
      const snapshot = byId("detailGrade");
      snapshot.hidden = !snapshot.textContent;
    } finally {
      if (!controller.signal.aborted) recheck.disabled = false;
    }
  }

  function verify() {
    if (detail.open && inspection) assignment(inspection, true);
  }
  recheck.addEventListener("click", verify);
  detail.addEventListener("close", () => {
    inspection = null;
    checker.replaceChildren();
    returnCheck = null;
    relatedRequest?.abort();
  });
  document.addEventListener("click", event => {
    const jump = event.target.closest("a[data-e3-assignment]");
    if (!jump || !api || jump.pathname !== "/mod/assign/view.php") return;
    quickRequest?.abort();
    returnCheck = null;
    const module = Number(new URL(jump.href).searchParams.get("id"));
    if (!Number.isInteger(module) || module < 1) return;
    if (detail.contains(jump)) {
      returnCheck = { detail: true, semester: term() };
      return;
    }
    const match = [...document.querySelectorAll("#flatTable tbody tr[data-uid]")]
      .find(row => row.dataset.semester === term() && row.querySelector("a[data-e3-assignment]")?.href === jump.href);
    if (match) returnCheck = { semester: term(), module, course: Number(match.dataset.courseId), title: match.dataset.title };
  });
  const resume = async () => {
    if (!returnCheck || document.hidden || !document.hasFocus()) return;
    const check = returnCheck;
    returnCheck = null;
    if (check.semester !== term()) return;
    if (check.detail) return verify();
    const controller = new AbortController();
    quickRequest = controller;
    try {
      const data = await request({ panel: "assignment", course: check.course, module: check.module }, controller.signal);
      if (controller.signal.aborted || term() !== check.semester || detail.open) return;
      const personal = data.requires_confirmation ? "個人尚待確認" : data.personal && "個人 " + data.personal;
      ctx.showToast([check.title, "E3 " + data.status, personal].filter(Boolean).join(" · "), "info", 7000);
    } catch {
      if (!controller.signal.aborted && term() === check.semester)
        ctx.showToast("暫時無法確認繳交狀態，可點作業名稱重新核對。", "warning");
    }
  };
  document.addEventListener("visibilitychange", resume);
  window.addEventListener("focus", resume);

  const courseData = byId("courseDeskData");
  const tabs = dialog.querySelectorAll("[data-panel]");
  function showPanel(panel) {
    for (const entry of tabs) entry.setAttribute("aria-pressed", String(entry.dataset.panel === panel));
    if (panel === "tasks") {
      requests.get(courseData)?.abort();
      courseData.replaceChildren();
      for (const row of document.querySelectorAll("#flatTable tbody tr[data-uid]")) {
        if (row.dataset.courseId !== selected.dataset.courseId || row.dataset.semester !== term()) continue;
        const line = node("div");
        const open = button(row.dataset.title, () => {
          dialog.close();
          row.querySelector("[data-open-task]")?.click();
        }, "course-task");
        line.append(open, node("small", [row.dataset.submission, row.dataset.due].filter(Boolean).join(" · ")));
        courseData.append(line);
      }
      if (!courseData.childElementCount) courseData.append(node("p", "目前沒有已同步的作業。"));
      return;
    }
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
          line.append(activity(quiz, course, "quiz", quiz.title));
          const notes = [quiz.timeopen && stamp(quiz.timeopen) + " 開放", quiz.timeclose && stamp(quiz.timeclose) + " 關閉",
            quiz.timelimit && "限時 " + Math.ceil(quiz.timelimit / 60) + " 分", quiz.attempts && "可作答 " + quiz.attempts + " 次"];
          line.append(node("small", notes.filter(Boolean).join(" · ") || "未提供時間限制"));
          courseData.append(line);
        }
        if (data.partial) courseData.append(node("p", "部分測驗可能未列出，請至 E3 確認。"));
      }
      if (data.materials) {
        if (!data.materials.length) return;
        const recent = data.materials.filter(item => item.modified).sort((a, b) => b.modified - a.modified);
        const list = node("section");
        const input = node("input");
        function material(item, prefix = "") {
          const title = prefix + item.title;
          return item.type === "網頁" && item.module ? activity(item, course, "page", title)
            : link(title + " ↗", item.url, true, item.preview);
        }
        function update() {
          const query = input.value.normalize("NFKC").trim().toLowerCase();
          const match = item => [item.title, item.section, item.type].join(" ").normalize("NFKC").toLowerCase().includes(query);
          list.replaceChildren();
          let heading;
          for (const item of data.materials.filter(match)) {
            if (item.section && item.section !== heading) list.append(node("h3", item.section));
            heading = item.section;
            const row = material(item);
            row.append(node("small", [item.type, stamp(item.modified)].filter(Boolean).join(" · ")));
            list.append(row);
          }
          if (!list.children.length) list.append(node("p", "沒有符合條件的教材。"));
        }
        input.type = "search";
        input.placeholder = "找週次、講義或活動";
        input.setAttribute("aria-label", input.placeholder);
        input.autocomplete = "off";
        input.addEventListener("input", update);
        if (recent.length && data.materials.length > 3) {
          const latest = material(recent[0], "最近更新　");
          latest.classList.add("latest-material");
          courseData.append(latest);
        }
        if (data.materials.length > 3) courseData.append(input);
        courseData.append(list);
        update();
      }
    });
  }

  function openCourse(card, panel = "grades") {
    selected = card;
    byId("courseDeskName").textContent = card.dataset.courseTitle;
    const bar = byId("deskShortcuts");
    bar.replaceChildren();
    shortcuts(bar, card.dataset.courseId);
    const url = card.querySelector("a")?.href;
    if (url) bar.append(link("前往 E3 ↗", url, true));
    dialog.showModal();
    showPanel(panel);
  }

  dialog.querySelector("button").addEventListener("click", () => dialog.close());
  for (const entry of tabs) entry.addEventListener("click", () => showPanel(entry.dataset.panel));
  for (const [modal, container] of [[dialog, courseData], [byId("deskDetail"), byId("detailLive")]]) {
    modal.addEventListener("close", () => { requests.get(container)?.abort(); container.replaceChildren(); });
  }
  byId("manualRefreshBtn")?.addEventListener("click", () => {
    if (mobileApi && api && semester && semester === term()) void loadQuizzes(true);
  });
  return { quizzes, openCourse, assignment, shortcuts, weekly: signal => request({ panel: "weekly" }, signal) };
}
