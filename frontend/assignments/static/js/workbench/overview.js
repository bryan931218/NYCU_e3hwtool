import { adjacentCalendarDay, calendarAssignments, courseName, quizDeadlines, taipeiDeadline, withCourseSchedule } from "./deadline-calendar.js";
import { initStudentDesk, node, button, link } from "./student-desk.js";
import { icon } from "../course-resources.js";
import { initWidgets } from "./home-widgets.js";
import { initReview } from "./delivery-review.js";
import { initLayout } from "./home-layout.js";
import { courseShortcuts } from "./course-shortcuts.js";
const byId = id => document.getElementById(id);
const weekdays = "日一二三四五六";
const weekday = day => weekdays[new Date(day + "T12:00:00Z").getUTCDay()];
const shortDate = day => Number(day.slice(5, 7)) + "/" + Number(day.slice(-2));

export { courseName };

export function dateLabel(item, today) {
  if (!item.deadline) return "無期限";
  let { day, time } = item.deadline;
  if (time === "00:00" && !["quiz", "exam"].includes(item.status) && item.dueTs % 60 === 0) {
    day = adjacentCalendarDay(day, -1);
    time = "24:00";
  }
  const label = day === today ? "今天" : day === adjacentCalendarDay(today, 1) ? "明天" : shortDate(day) + " 週" + weekday(day);
  return label + " " + time;
}

export function deskItems(rows, semesters, ignored, events, quizzes, now) {
  const scoped = Array.from(rows).filter(({ dataset: d }) =>
    (d.semester === "custom" || semesters.includes(d.semester || "other")) && !ignored.has(d.uid));
  const items = withCourseSchedule(calendarAssignments(scoped, { includeHidden: true }), events, "");
  for (const item of items) {
    if (["pending", "overdue"].includes(item.status)) item.status = item.dueTs <= now ? "overdue" : "pending";
  }
  items.push(...quizDeadlines(quizzes, now));
  return items.sort((a, b) => a.dueTs - b.dueTs);
}

export function register(ctx) {
  const inbox = byId("deskInbox");
  if (!inbox) return;
  let kind = "announcements", summary = {};
  const tabs = inbox.querySelectorAll("[data-inbox]");
  const go = inbox.querySelector("a");
  ctx.renderDeskInbox = (counts = summary) => {
    summary = counts;
    const url = new URL(go.href);
    url.searchParams.set("semester", ctx.currentSemesterFilters[0] || "");
    url.searchParams.set("tab", kind);
    go.href = url.href;
    for (const tab of tabs) {
      const key = tab.dataset.inbox;
      tab.setAttribute("aria-pressed", String(kind === key));
      tab.querySelector("span").textContent = counts[key] ? counts[key] + " 未讀" : "";
    }
    const rows = (counts.preview?.[kind] || []).map(item => {
      url.searchParams.set("item", item.key);
      const entry = link("", url);
      const updated = taipeiDeadline(item.updated_ts);
      const course = node("small", courseName(item.course_title || ""));
      course.title = item.course_title || "";
      entry.append(node("strong", item.title || "無主旨"), course, node("time", updated ? shortDate(updated.day) : ""));
      if (!item.read_at) entry.dataset.unread = "";
      return entry;
    });
    byId("deskRecent").replaceChildren(...(rows.length ? rows : [node("p",
      counts.preview ? "目前沒有已同步的訊息，點「查看全部」更新。" : "點「查看全部」讀取課程訊息。")]));
  };
  for (const tab of tabs) tab.addEventListener("click", () => {
    kind = tab.dataset.inbox;
    ctx.renderDeskInbox();
  });
}

export function initialize(ctx) {
  const root = byId("viewOverview");
  if (!root) return;
  initLayout(ctx, root);
  const live = initStudentDesk(ctx, root);
  ctx.getDeskQuizzes = live.quizzes;
  const detail = byId("deskDetail");
  const pageSize = 5;
  let items = [], shown = [], today, now, group = "next", day = "", offset = 0, limit = pageSize, term, active;
  const renderWidgets = initWidgets(ctx, root, inspect, dateLabel);
  const forgetReview = initReview(root, () => ({ term, items, today, date: item => dateLabel(item, today) }), inspect);
  const search = byId("deskSearch");
  const week = byId("deskWeek");
  const reset = byId("deskReset");
  const calendar = byId("agendaCalendar");
  const dates = byId("agendaDates");
  calendar.addEventListener("click", () => {
    dates.hidden = !dates.hidden;
    calendar.setAttribute("aria-expanded", String(!dates.hidden));
    updateReset();
  });

  function updateReset() {
    reset.hidden = !day && (!offset || dates.hidden);
    reset.textContent = day ? shortDate(day) + " ×" : "回今天";
  }

  function deadlineDay(item) {
    const when = item.deadline;
    if (!when) return "";
    return when.time === "00:00" && !["quiz", "exam"].includes(item.status) && item.dueTs % 60 === 0
      ? adjacentCalendarDay(when.day, -1) : when.day;
  }

  function inspect(item) {
    forgetReview(item.uid);
    active = item;
    const row = item.row;
    const data = row?.dataset || {};
    const todo = data.semester === "custom";
    const available = !!row && ["pending", "overdue"].includes(item.status);
    detail.style.setProperty("--accent", ctx.courseAccent(item.courseKey));
    byId("detailCourse").textContent = courseName(item.course);
    byId("detailTitle").textContent = item.title;
    byId("detailWhen").textContent = item.schedule || (data.personalDue === "1" ? "個人期限" : "截止時間");
    byId("detailDue").textContent = dateLabel(item, today);
    const timing = byId("detailTiming");
    timing.textContent = (data.personalDue === "1" || item.schedule) && data.originalDue ? "E3 原期限　" + data.originalDue : "";
    if (item.quiz) {
      const q = item.quiz;
      const start = taipeiDeadline(q.timeopen);
      timing.textContent = [start && start.day + " " + start.time + " 開放", q.timelimit && "限時 " + Math.ceil(q.timelimit / 60) + " 分鐘",
        q.attempts && "可作答 " + q.attempts + " 次"].filter(Boolean).join(" · ");
    }
    timing.hidden = !timing.textContent;
    const totals = row?.querySelector(".submission-pill-count")?.closest(".submission-pill");
    byId("detailCount").hidden = !totals;
    if (totals) {
      const count = byId("detailRatio");
      count.replaceChildren(totals.querySelector(".submission-pill-count").textContent,
        node("span", " / " + totals.querySelector(".submission-pill-total").textContent + " 人"));
      count.title = totals.title;
    }
    byId("detailState").hidden = true;
    const snapshot = byId("detailGrade");
    snapshot.textContent = [data.submission, data.submittedAt, row?.querySelector(".assignment-grade-inline:not(.empty)")?.title, data.feedback].filter(Boolean).join("　");
    snapshot.hidden = !snapshot.textContent;
    if (!snapshot.hidden && root.dataset.studentApi) snapshot.prepend("上次同步　");
    const bar = byId("detailLinks");
    bar.replaceChildren();
    if (item.lineReminderUrl && item.status === "pending") {
      const reminder = link("設定 LINE 提醒", item.lineReminderUrl);
      reminder.className = "detail-reminder";
      bar.append(reminder);
    }
    if (item.sourceUrl) bar.append(link("查看來源 ↗", item.sourceUrl, true, item.sourcePreview));
    const shortcuts = byId("detailShortcuts");
    shortcuts.replaceChildren();
    if (data.courseId && !todo) live.shortcuts(shortcuts, data.courseId);
    if (item.quiz) live.shortcuts(shortcuts, item.quiz.course_id);
    if (item.url) {
      const native = root.dataset.studentApi && row && new URL(item.url, location.href).pathname === "/mod/assign/view.php";
      const e3 = link(native ? "E3 原始頁面" : item.quiz ? "到 E3 作答 ↗" : "前往 E3", item.url, true);
      if (row) e3.dataset.e3Assignment = "";
      if (native) { e3.prepend(icon("external")); shortcuts.append(e3); }
      else { e3.className = "detail-primary"; bar.append(e3); }
    }
    live.assignment(item);
    if (!ctx.IS_READONLY_VIEW) {
      byId("detailDueEdit").hidden = !available;
      byId("detailIgnore").hidden = !available;
      byId("detailIgnore").replaceChildren(icon(todo ? "delete" : "ignore"), todo ? "刪除代辦" : "忽略作業");
    }
    bar.closest(".detail-footer").hidden = !shortcuts.childElementCount &&
      (ctx.IS_READONLY_VIEW || !available) && !bar.childElementCount;
    detail.showModal();
    detail.querySelector(".detail-body").scrollTop = 0;
  }

  byId("detailDueEdit")?.prepend(icon("edit"));
  document.addEventListener("click", event => {
    const course = event.target.closest("[data-open-course]");
    if (course) return live.openCourse(course.closest(".course-card"), "tasks");
    const target = event.target.closest("[data-open-task]");
    if (!target) return;
    const row = target.closest("tr") || target.closest("[data-calendar-uid]");
    if (!row) return;
    if (row.dataset.calendarUid?.startsWith("quiz:")) {
      const quiz = quizDeadlines(live.quizzes()).find(q => q.uid === row.dataset.calendarUid);
      if (quiz) inspect(quiz);
      return;
    }
    const source = [...document.querySelectorAll("#flatTable tbody tr[data-uid]")].find(r => r.dataset.uid === (row.dataset.uid || row.dataset.calendarUid));
    if (!source) return;
    today = taipeiDeadline(Date.now() / 1000).day;
    inspect(calendarAssignments([source], { includeHidden: true })[0]);
  });
  function openLinkedAssignment(hash = location.hash) {
    const course = hash.match(/^#course-([1-9]\d{0,9})-(tasks|grades|quizzes|materials)$/);
    if (course && root.dataset.studentApi) {
      const card = [...document.querySelectorAll("#viewCourse .course-card[data-course-id]")]
        .find(el => el.dataset.courseId === course[1] && el.dataset.semester === ctx.currentSemesterFilters[0]);
      if (hash === location.hash) history.replaceState(history.state, "", location.pathname + location.search);
      if (!card) return ctx.showToast("找不到這門課，請先更新學期。", "info");
      const panel = course[2];
      const available = document.querySelector('#deskCourse [data-panel="' + panel + '"]');
      return live.openCourse(card, available ? panel : "tasks");
    }
    const match = hash.match(/^#assignment-([1-9]\d{0,9})$/);
    if (!match || !root.dataset.studentApi) return;
    const task = calendarAssignments(document.querySelectorAll("#flatTable tbody tr[data-uid]"), { includeHidden: true })
      .find(item => {
        if (!item.url || item.row.dataset.semester !== ctx.currentSemesterFilters[0]) return false;
        const url = new URL(item.url, location.href);
        return url.pathname === "/mod/assign/view.php" && url.searchParams.get("id") === match[1];
      });
    if (hash === location.hash) history.replaceState(history.state, "", location.pathname + location.search);
    if (!task) return ctx.showToast("找不到作業，請先更新。", "info");
    today = taipeiDeadline(Date.now() / 1000).day;
    inspect(task);
  }
  byId("deskCourse").addEventListener("click", event => {
    const anchor = event.target.closest('a[href*="#assignment-"]');
    if (!anchor || event.defaultPrevented || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    const url = new URL(anchor.href);
    if (url.origin !== location.origin || !/^#assignment-\d+$/.test(url.hash)) return;
    event.preventDefault();
    openLinkedAssignment(url.hash);
  });
  window.addEventListener("hashchange", () => openLinkedAssignment());
  queueMicrotask(openLinkedAssignment);
  byId("detailClose").addEventListener("click", () => detail.close());
  byId("detailDueEdit")?.addEventListener("click", () => { detail.close(); ctx.openDueEditModal(active.uid); });
  byId("detailIgnore")?.addEventListener("click", () => {
    detail.close();
    if (active.row.dataset.semester === "custom") ctx.deleteCustomAssignment(active.uid);
    else {
      ctx.ignoreAssignment(active.uid);
      ctx.showToast("已忽略，可在到期日的「篩選」中復原。", "info");
    }
  });

  function rowFor(item) {
    const row = node("div", "", "agenda-row");
    row.style.setProperty("--accent", ctx.courseAccent(item.courseKey));
    const open = button("", () => inspect(item), "agenda-open");
    const text = node("span", "", "agenda-name");
    const course = node("small", courseName(item.course));
    course.title = item.course;
    text.append(course, node("strong", item.title));
    const meta = node("span", "", "agenda-meta");
    const date = node("strong", dateLabel(item, today));
    if (item.dueTs < now + 86400 && group === "next") date.className = "soon";
    const data = item.row?.dataset;
    const personal = data?.personalDue === "1";
    let status = item.schedule || (personal ? "個人期限" : "");
    if (item.status === "quiz") status = "測驗關閉";
    else if (item.status === "graded") status = item.row.querySelector(".assignment-grade-inline")?.title || "已評分";
    else if (item.status === "completed") status = "已繳交";
    else if (item.status === "overdue") status = "已逾期";
    else if (data?.submission?.match(/草稿|draft/i)) status = "草稿未送出";
    else if (!status && item.deadline) status = "剩 " + ctx.formatDuration(item.dueTs - now);
    meta.append(date, node("small", status, status === "草稿未送出" ? "draft-note" : ""));
    open.append(text, meta);
    row.append(open);
    if (item.lineReminderUrl && item.status === "pending") {
      const reminder = link("", item.lineReminderUrl);
      reminder.className = "agenda-alarm";
      reminder.title = "設定 LINE 提醒";
      reminder.setAttribute("aria-label", item.title + " 設定 LINE 提醒");
      row.append(reminder);
    }
    if (item.quiz || (root.dataset.studentApi && item.row && item.url && new URL(item.url, location.href).pathname === "/mod/assign/view.php")) {
      const openDetail = button("›", () => inspect(item), "agenda-detail");
      openDetail.setAttribute("aria-label", (item.quiz ? "查看測驗 · " : "開啟作業 · ") + item.title);
      row.append(openDetail);
    } else if (item.url) {
      const go = link("↗", item.url, true);
      go.title = "前往 E3";
      go.setAttribute("aria-label", "前往 E3 · " + item.title);
      if (item.row) go.dataset.e3Assignment = "";
      row.append(go);
    } else row.append(button("›", () => inspect(item), "agenda-detail"));
    return row;
  }

  function renderAgenda() {
    const groups = {
      next: items.filter(i => i.status === "pending" || i.status === "quiz" ||
        (i.status === "exam" && (i.deadline.time === "全天" ? i.deadline.day >= today : i.dueTs >= now))),
      late: items.filter(i => i.status === "overdue").reverse(),
      done: items.filter(i => ["graded", "completed"].includes(i.status)).reverse(),
    };
    const upcoming = groups.next.filter(i => deadlineDay(i) === today);
    const count = groups.next.filter(i => i.status === "pending" && deadlineDay(i) >= today && deadlineDay(i) <= adjacentCalendarDay(today, 6)).length;
    const exams = upcoming.filter(i => i.status === "exam").length;
    const quizzes = upcoming.filter(i => i.status === "quiz").length;
    const homework = upcoming.length - exams - quizzes;
    byId("deskHeadline").textContent = upcoming.length
      ? [homework && homework + " 件作業到期", exams && exams + " 場考試", quizzes && quizzes + " 場測驗截止"].filter(Boolean).join("，")
      : "今天沒有到期的作業";
    byId("deskSummary").textContent = "未來 7 天有 " + count + " 件作業" + (groups.late.length ? "　·　" + groups.late.length + " 件逾期" : "");
    byId("deskDate").textContent = Number(today.slice(5, 7)) + " 月 " + Number(today.slice(-2)) + " 日　星期" + weekday(today);
    byId("deskDate").dateTime = today;
    for (const tab of root.querySelectorAll("[data-agenda]")) {
      tab.setAttribute("aria-pressed", String(tab.dataset.agenda === group));
      tab.querySelector("span").textContent = groups[tab.dataset.agenda].length;
    }
    const query = search.value.trim().toLocaleLowerCase();
    const eligible = groups[group].filter(i => (i.title + " " + i.course).toLocaleLowerCase().includes(query));
    const first = adjacentCalendarDay(today, offset);
    const activeDay = document.activeElement?.dataset?.day;
    week.replaceChildren();
    for (let index = 0; index < 7; index++) {
      const value = adjacentCalendarDay(first, index);
      const events = eligible.filter(item => deadlineDay(item) === value);
      const cell = button("", () => {
        day = day === value ? "" : value;
        limit = pageSize;
        renderAgenda();
      });
      cell.dataset.day = value;
      cell.setAttribute("aria-pressed", String(value === day));
      cell.setAttribute("aria-label", shortDate(value) + " 週" + weekday(value) + "，" + events.length + " 件");
      if (value === today) cell.setAttribute("aria-current", "date");
      const dots = node("span");
      for (const item of events.slice(0, 3)) {
        const dot = node("i");
        dot.style.background = ctx.courseAccent(item.courseKey);
        dots.append(dot);
      }
      if (events.length > 3) dots.append("+");
      cell.append(node("small", value === today ? "今天" : "週" + weekday(value)),
        node("strong", !index || value.endsWith("-01") ? shortDate(value) : Number(value.slice(-2))), dots);
      week.append(cell);
    }
    if (activeDay) week.querySelector('[data-day="' + activeDay + '"]')?.focus({ preventScroll: true });
    shown = eligible.filter(item => !day || deadlineDay(item) === day);
    updateReset();
    const list = byId("deskItems");
    list.replaceChildren(...shown.slice(0, limit).map(rowFor));
    if (!shown.length) {
      const empty = { next: "目前沒有待處理的作業或考試", late: "沒有逾期作業", done: "尚無已完成的作業" };
      list.append(node("p", query ? "找不到符合的項目" : day ? "這天沒有符合條件的項目" : empty[group]));
    }
    const more = byId("deskMore");
    more.hidden = shown.length <= pageSize;
    more.textContent = limit < shown.length ? "查看其餘 " + (shown.length - limit) + " 件 ↓" : "收合 ↑";
    more.setAttribute("aria-expanded", String(limit > pageSize));
  }

  const renderCourses = courseShortcuts(ctx, root, live);

  function chooseGroup(value) {
    group = value;
    day = "";
    offset = value === "next" ? 0 : -6;
    limit = pageSize;
    renderAgenda();
  }
  for (const tab of root.querySelectorAll("[data-agenda]")) tab.addEventListener("click", () => chooseGroup(tab.dataset.agenda));
  for (const arrow of root.querySelectorAll("[data-week]")) arrow.addEventListener("click", () => {
    offset += Number(arrow.dataset.week);
    limit = pageSize;
    day = "";
    renderAgenda();
  });
  reset.addEventListener("click", () => { day = ""; offset = 0; renderAgenda(); });
  search.addEventListener("input", () => { limit = pageSize; renderAgenda(); });
  byId("deskMore").addEventListener("click", () => {
    limit = limit < shown.length ? shown.length : pageSize;
    renderAgenda();
    if (limit === pageSize) byId("agendaHeading").scrollIntoView({ block: "nearest" });
  });
  document.addEventListener("keydown", event => {
    if (event.key !== "/" || event.metaKey || event.ctrlKey || event.altKey ||
      event.target.closest("input,textarea,select,[contenteditable]") ||
      document.querySelector("dialog[open],.modal-root:not(.hidden)")) return;
    event.preventDefault();
    (ctx.currentViewMode === "overview" ? search : ctx.assignmentSearch)?.focus();
  });
  ctx.overviewForSync = () => shown.filter(i => i.row && i.deadline).map(i => ({
    uid: i.uid, course: i.course, title: i.title, due: i.row.dataset.due, status: ctx.STATUS_FILTER_LABELS[i.status],
  }));
  ctx.syncOverview = () => {
    if (ctx.currentViewMode !== "overview") return;
    if (term !== ctx.currentSemesterFilters[0]) {
      term = ctx.currentSemesterFilters[0];
      group = "next"; offset = 0; day = ""; limit = pageSize; search.value = "";
    }
    now = Math.floor(Date.now() / 1000);
    today = taipeiDeadline(now).day;
    const schedule = byId("courseInsightHome")?.dataset;
    const events = schedule && schedule.semester === term ? JSON.parse(schedule.events || "[]") : [];
    items = deskItems(document.querySelectorAll("#flatTable tbody tr[data-uid]"), ctx.currentSemesterFilters,
      ctx.getIgnoredAssignmentUidSet(), events, live.quizzes(), now);
    renderAgenda();
    renderCourses(term);
    renderWidgets(items, today, now);
  };
}
