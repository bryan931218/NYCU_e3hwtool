import { shelfKey, changeReading, readingState, showMark, watchReading, bookmark } from "../reading-store.js";
import { formattedText } from "../rich-text.js";
import { decorateResource, icon, materialGroups, recentlyUpdated } from "../course-resources.js";
import { lookup, resultLink, localAssignment } from "../desk-find.js";
import { courseName, safeCalendarUrl, taipeiDeadline } from "./deadline-calendar.js";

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
  if (result.redirected) throw Object.assign(new Error("請重新登入後再試。"), { status: 401 });
  const data = await result.json();
  if (!result.ok || !data.ok) throw Object.assign(new Error(data.error || "暫時無法讀取。"), { status: result.status });
  return data;
}

export function initStudentDesk(ctx, root) {
  const dialog = byId("deskCourse");
  const api = root.dataset.studentApi;
  const mobileApi = root.dataset.mobileApi === "1";
  const term = () => ctx.currentSemesterFilters[0];
  const requests = new WeakMap();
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
      else ctx.syncOverview({ agendaOnly: true });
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
    for (const [selector, text] of [["[data-desk-files]", "附件"], [".workspace-messages", "公告"], [".workspace-messages", "信件"]]) {
      const entry = document.querySelector(selector);
      if (!entry) continue;
      const target = new URL(entry.href);
      target.searchParams.set("semester", term());
      target.searchParams.set("course", id);
      if (text === "信件") target.searchParams.set("tab", "mail");
      const shortcut = link(text, target);
      shortcut.prepend(icon({ 附件:"clip", 公告:"news", 信件:"mail", 課綱:"book" }[text]));
      container.append(shortcut);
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
  const references = byId("detailReferences");
  let relatedItems = {}, attached = new Set();
  function renderReferences() {
    const rows = [];
    for (const [kind, label, glyph] of [["files", "相關附件", "clip"], ["announcements", "相關公告", "news"], ["mail", "相關信件", "mail"]]) {
      const items = (relatedItems[kind] || []).filter(entry => kind !== "files" || !attached.has(entry.url));
      if (!items.length) continue;
      const group = node("details", "", "detail-references");
      const summary = node("summary");
      summary.append(icon(glyph), label, node("span", items.length, "reference-count"));
      group.open = references.querySelector('[data-kind="' + kind + '"]')?.open || false;
      group.dataset.kind = kind;
      group.append(summary);
      for (const item of items) {
        const entry = resultLink(kind, item, true);
        entry.className = "";
        const info = [!item.direct && "可能相關", stamp(item.updated), item.snippet].filter(Boolean).join(" · ");
        group.append(decorateResource(entry, kind === "files" ? item : { ...item, type: label.slice(2) }, info));
      }
      rows.push(group);
    }
    references.replaceChildren(...rows);
  }

  async function evidence(payload) {
    const controller = new AbortController();
    relatedRequest = controller;
    try {
      const data = await lookup(root.dataset.taskContext, { ...payload, semester: term() }, controller.signal);
      if (controller.signal.aborted || !detail.open) return;
      const alerts = [];
      relatedItems = {};
      for (const kind of ["announcements", "mail", "files"]) {
        for (const entry of data.groups[kind]) {
          if (entry.evidence) {
            const row = resultLink(kind, entry, true);
            row.classList.add("deadline-note");
            const warning = entry.conditional ? "請核對適用班別或組別" :
              entry.mentioned ? "提及 " + detailTime(entry.mentioned) + "，請核對適用對象" : "期限可能異動，請核對原文";
            row.prepend(node("b", warning));
            alerts.push({ row, updated: entry.updated || 0 });
          } else (relatedItems[kind] ||= []).push(entry);
        }
      }
      const [latest, ...others] = alerts.sort((a, b) => b.updated - a.updated).map(item => item.row);
      related.replaceChildren();
      if (latest) related.append(latest);
      for (const time of data.reminders) {
        const reminder = node("strong");
        reminder.append(icon("bell"), "已設定提醒", node("span", detailTime(time)));
        related.append(reminder);
      }
      if (others.length) {
        const group = node("details", "", "detail-references");
        group.append(node("summary", "其他期限提醒 " + others.length), ...others);
        related.append(group);
      }
      renderReferences();
      related.hidden = !related.childElementCount;
    } catch {
      if (!controller.signal.aborted) {
        related.hidden = false;
        related.replaceChildren(button("重新讀取相關訊息", () => evidence(payload)));
      }
    }
  }
  function instructionText(content) {
    const paragraph = node("p");
    // Retain the original wording and line breaks. Never insert teacher-supplied HTML.
    const pattern = /(?:[a-z0-9_.-]+\/)*[a-z0-9_-]+\.(?:py|zip|rar|pdf|docx?|pptx?|xlsx?|md|txt|ipynb|cpp|java|csv)\b|(?:[01]?\d|2[0-3]):[0-5]\d(?:\s?[AP]M)?|\d{1,3}(?:\.\d+)?%/gi;
    let cursor = 0;
    for (const hit of content.matchAll(pattern)) {
      paragraph.append(content.slice(cursor, hit.index), node(/[:%]/.test(hit[0]) ? "mark" : "code", hit[0]));
      cursor = hit.index + hit[0].length;
    }
    paragraph.append(content.slice(cursor));
    return paragraph;
  }

  function resourceLink(entry) {
    const task = localAssignment(entry.url, term());
    const row = task ? link(entry.title, task) : link(entry.title, entry.url, true, entry.preview);
    return decorateResource(row, task ? { ...entry, type: "作業" } : entry);
  }

  function renderActivity(box, data) {
    if (data.content) box.append(formattedText(data.rich_content, data.links, term()) || node("p", data.content));
    for (const entry of data.links || []) box.append(resourceLink(entry));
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

  function rememberMaterial(course, item) {
    if (item.ref) changeReading(shelfKey(ctx.config.onboardingKey, term(), course), item.ref, "open");
  }

  function activity(item, course, panel, meta) {
    const details = node("details", "", "desk-activity");
    const box = node("div");
    const open = link(panel === "quiz" ? "到 E3 作答 ↗" : "E3 原始頁面 ↗", item.url, true);
    const summary = decorateResource(node("summary"), panel === "quiz" ? { ...item, type: "測驗" } : item, meta);
    details.append(summary, box, open);
    details.ontoggle = () => {
      if (details.open && !box.childElementCount)
        fill(box, { panel, course, module: item.module || item.id }, data => {
          renderActivity(box, data);
          if (panel === "page") rememberMaterial(course, item);
        });
    };
    return details;
  }

  async function assignment(item, refresh = false) {
    if (!refresh) {
      inspection = null;
      relatedRequest?.abort();
      related.replaceChildren();
      references.replaceChildren();
      relatedItems = {};
      attached.clear();
      related.hidden = sync.hidden = true;
    }
    const box = byId("detailLive");
    delete box.dataset.readingAssignment;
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
    if (!refresh) {
      void evidence({ course, module });
    }
    requests.get(box)?.abort();
    const controller = new AbortController();
    requests.set(box, controller);
    // Keep the labelled last sync visible until a fresh E3 response replaces it.
    const snapshot = byId("detailGrade");
    snapshot.hidden = !snapshot.textContent;
    state.hidden = sync.hidden = false;
    recheck.disabled = true;
    checked.textContent = "正在向 E3 核對…";
    byId("detailStateLabel").textContent = "繳交狀態";
    status.textContent = "查詢中…";
    status.className = "";
    try {
      const data = await request({ panel: "assignment", course, module }, controller.signal, item.row.dataset.semester);
      if (controller.signal.aborted) return;
      box.dataset.readingAssignment = module;
      snapshot.hidden = true;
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
      const cachedGrade = item.row.querySelector(".assignment-grade-inline:not(.empty) .assignment-grade-inline-text")?.textContent;
      const score = grade || cachedGrade;
      const feedback = data.feedback || item.row.dataset.feedback;
      if (score || feedback) {
        const report = node("section", "", "detail-result");
        if (score) {
          const mark = node("div", "", "result-grade");
          const label = node("small", grade ? "作業成績" : "上次同步成績");
          const value = node("strong");
          const match = score.trim().match(/^(\d+(?:\.\d+)?)\s*[/／]\s*(\d+(?:\.\d+)?)$/);
          if (match) {
            value.append(match[1], node("span", " / " + match[2]));
            if (+match[1] === +match[2] && +match[2] > 0) {
              report.classList.add("full-marks");
              label.replaceChildren(icon("award"), "滿分");
            }
          } else value.textContent = score;
          mark.append(label, value);
          report.append(mark);
        }
        if (feedback) {
          const note = node("div", "", "result-note");
          note.append(node("small", data.feedback ? "老師評語" : "上次同步評語"), formattedText(data.rich_feedback) || node("p", feedback));
          report.append(note);
        }
        box.append(report);
      }
      const due = data.due || data.submission?.due;
      if (due && due !== item.dueTs) {
        box.append(node("p", "E3 繳交期限　" + detailTime(due), "review-needed"));
      }
      if (data.content) {
        const intro = node("details", "", "detail-intro");
        intro.open = true;
        const heading = node("summary");
        heading.append(icon("book"), "作業說明");
        intro.append(heading, formattedText(data.rich_content, data.links, term()) || instructionText(data.content));
        box.append(intro);
      }
      attached = new Set(data.links.map(entry => entry.url));
      renderReferences();
      if (data.links.length) {
        const files = node("section", "", "detail-files");
        const heading = node("h3");
        heading.append(icon("clip"), "作業附件與連結", node("span", data.links.length, "reference-count"));
        files.append(heading, ...data.links.map(resourceLink));
        box.append(files);
      }
      if (data.files.length) {
        const block = node("section", "", "detail-files");
        const heading = node("h3");
        heading.append(icon("folder"), data.state === "draft" ? "草稿檔案" : team ? "小組繳交檔案" : "我的繳交檔案");
        if (data.modified) heading.append(node("small", "最後修改 " + stamp(data.modified)));
        block.append(heading);
        for (const [index, name] of data.files.entries()) {
          const ticket = data.submission_previews?.[index];
          const file = ticket ? link(name, "", false, ticket) : node("span", name);
          decorateResource(file, { title: name, preview: ticket });
          block.append(file);
        }
        box.append(block);
      } else if (data.modified) box.append(node("small", "最後修改 " + stamp(data.modified)));
      if (data.answer) {
        const answer = node("details", "", "detail-intro");
        answer.append(node("summary", "已儲存的線上文字"), formattedText(data.rich_answer) || node("p", data.answer));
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
        actions.closest(".detail-footer").hidden = false;
      } else if (["pending", "overdue"].includes(item.status) && data.state !== "submitted") {
        box.append(node("small", mobileApi ? "目前無法在本站繳交，可從下方開啟 E3 原始頁面。"
          : "Session 登入僅供查看。使用帳號密碼登入後，可繳交支援的作業。"));
      }
      box.hidden = !box.childElementCount;
    } catch (error) {
      if (controller.signal.aborted) return;
      status.textContent = "尚未確認";
      checked.textContent = error instanceof TypeError || error instanceof SyntaxError ? "無法連線至 E3。" : error.message;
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
  watchReading((updated, action) => {
    if (!dialog.open || !selected || action === "open") return;
    const key = shelfKey(ctx.config.onboardingKey, term(), selected.dataset.courseId);
    if (updated && updated !== key) return;
    const {saved} = readingState(key);
    for (const toggle of courseData.querySelectorAll("[data-material-ref]"))
      showMark(toggle,toggle.dataset.materialName,saved.has(toggle.dataset.materialRef));
  });
  function showMaterials(items, course) {
    const key = shelfKey(ctx.config.onboardingKey, term(), course);
    const tools = node("section", "", "materials-tools");
    const input = node("input");
    input.type = "search";
    input.placeholder = "搜尋週次、檔名或活動";
    input.setAttribute("aria-label", input.placeholder);
    input.autocomplete = "off";
    const search = node("label");
    search.append(icon("search"), input);
    const list = node("section", "", "material-groups");
    const recent = items.filter(item => recentlyUpdated(item.modified)).sort((a,b) => b.modified - a.modified);
    let onlyRecent = false;
    const filter = button("近 7 天 · " + recent.length, () => {
      onlyRecent = !onlyRecent;
      filter.setAttribute("aria-pressed", String(onlyRecent));
      update();
    }, "recent-toggle");
    filter.setAttribute("aria-pressed", "false");
    const collapsed = new Set();
    const toggle = button("", () => {
      const open = !list.querySelector(".material-section[open]");
      for (const section of list.children) section.open = open;
      syncToggle();
    });
    function syncToggle() {
      toggle.textContent = list.querySelector(".material-section[open]") ? "全部收合" : "全部展開";
    }
    function update() {
      const groups = materialGroups(onlyRecent ? recent : items, input.value);
      const filtered = onlyRecent || !!input.value.trim();
      list.replaceChildren();
      toggle.hidden = groups.length < 2;
      for (const group of groups) {
        const section = node("details", "", "material-section");
        const heading = node("summary");
        heading.append(icon("folder"), node("strong", group.title), node("span", group.items.length + " 項"), icon("right"));
        section.append(heading);
        section.open = filtered || !collapsed.has(group.key);
        section.ontoggle = () => {
          if (!section.isConnected) return;
          if (!filtered) section.open ? collapsed.delete(group.key) : collapsed.add(group.key);
          syncToggle();
        };
        for (const item of group.items) {
          const meta = [item.folder, item.filename !== item.title && item.filename,
            item.type !== "檔案" && item.type, item.modified && stamp(item.modified) + " 更新"].filter(Boolean).join(" · ");
          const page = item.type === "網頁" && item.module;
          const entry = page ? activity(item, course, "page", meta)
            : decorateResource(link(item.title, item.url, true, item.preview), item, meta);
          if (!item.ref || !["檔案","資料夾","網頁","書籍","連結","課程"].includes(item.type)) {
            section.append(entry);
            continue;
          }
          if (!item.preview && entry.href)
            entry.addEventListener("click", () => rememberMaterial(course, item));
          const line = node("div","","material-line");
          const toggle = bookmark(key, item.ref, item.title, message => ctx.showToast(message,"warning"));
          toggle.dataset.materialRef = item.ref;
          toggle.dataset.materialName = item.title;
          line.append(entry, toggle);
          section.append(line);
        }
        list.append(section);
      }
      if (!groups.length) list.append(node("p", "沒有符合條件的教材。"));
      syncToggle();
    }
    input.addEventListener("input", update);
    tools.append(search);
    if (recent.length) tools.append(filter);
    tools.append(toggle);
    if (items.length > 3 || materialGroups(items).length > 1) courseData.append(tools);
    courseData.append(list);
    update();
  }

  function showPanel(panel) {
    courseData.scrollTop = 0;
    for (const entry of tabs) entry.setAttribute("aria-pressed", String(entry.dataset.panel === panel));
    if (panel === "tasks") {
      requests.get(courseData)?.abort();
      courseData.replaceChildren();
      for (const row of document.querySelectorAll("#flatTable tbody tr[data-uid]")) {
        if (row.dataset.courseId !== selected.dataset.courseId || row.dataset.semester !== term()) continue;
        const open = button("", () => {
          row.querySelector("[data-open-task]")?.click();
        }, "course-task");
        const state = row.dataset.primaryStatus;
        const meta = row.dataset.due === "無截止" ? "無截止" : row.dataset.due + " 截止";
        decorateResource(open, { title: row.dataset.title, type: "作業" }, meta);
        const label = { pending:"未完成", overdue:"已逾期", graded:"已評分", completed:"已繳交" }[state];
        const badge = node("span", label || row.dataset.submission, "task-state");
        badge.dataset.state = state;
        if (badge.textContent) open.lastElementChild.before(badge);
        courseData.append(open);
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
      courseData.append(node("small", "Session 登入可從下方「E3 課程」查看完整成績、測驗及教材。"));
      return;
    }
    const course = Number(selected.dataset.courseId);
    fill(courseData, { panel, course }, data => {
      if (data.grades) {
        for (const item of data.grades) {
          const line = node("div", "", item.total ? "course-total" : "");
          line.append(node("strong", item.title), node("b", item.grade));
          if (item.range) line.append(node("small", "範圍 " + item.range));
          if (item.feedback) line.append(formattedText(item.rich_feedback) || node("p", item.feedback));
          courseData.append(line);
        }
      }
      if (data.quizzes) {
        for (const quiz of data.quizzes.filter(q => q.course_id === course)) {
          const notes = [quiz.timeopen && stamp(quiz.timeopen) + " 開放", quiz.timeclose && stamp(quiz.timeclose) + " 關閉",
            quiz.timelimit && "限時 " + Math.ceil(quiz.timelimit / 60) + " 分", quiz.attempts && "可作答 " + quiz.attempts + " 次"];
          courseData.append(activity(quiz, course, "quiz", notes.filter(Boolean).join(" · ") || "未提供時間限制"));
        }
        if (data.partial) courseData.append(node("p", "部分測驗可能未列出，請至 E3 確認。"));
      }
      if (data.materials?.length) showMaterials(data.materials, course);
    });
  }

  function openCourse(card, panel = "grades", page) {
    selected = card;
    byId("courseDeskName").textContent = courseName(card.dataset.courseTitle);
    byId("courseDeskName").title = card.dataset.courseTitle;
    dialog.style.setProperty("--accent", ctx.courseAccent("e3:" + card.dataset.courseId));
    dialog.querySelector(".course-emblem").replaceChildren(icon("book"));
    const bar = byId("deskShortcuts");
    bar.replaceChildren();
    shortcuts(bar, card.dataset.courseId);
    const url = card.querySelector("a")?.href;
    if (url) {
      const original = link("E3 課程", url, true);
      original.prepend(icon("external"));
      bar.append(original);
    }
    dialog.showModal();
    if (!page) return showPanel(panel);
    for (const entry of tabs) entry.setAttribute("aria-pressed", String(entry.dataset.panel === panel));
    const course = Number(card.dataset.courseId);
    courseData.scrollTop = 0;
    fill(courseData, {panel:"page", course, module:page.module}, data => {
      courseData.append(node("h3",page.title));
      renderActivity(courseData,data);
      rememberMaterial(course, page);
    });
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
