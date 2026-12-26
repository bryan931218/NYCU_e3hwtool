import { courseColorKey, courseName } from "./course-colors.js";
export { courseName };

const TAIPEI = "Asia/Taipei";
const titleCollator = new Intl.Collator('zh-Hant');
const partsFormatter = new Intl.DateTimeFormat("en-CA", {
  timeZone: TAIPEI, year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});

let libraryRequest;
export function loadCalendarLibrary(url) {
  if (window.FullCalendar) return Promise.resolve(window.FullCalendar);
  if (!libraryRequest) {
    libraryRequest = new Promise((resolve, reject) => {
      const script = document.createElement('script');
      script.src = url;
      script.async = true;
      script.nonce = document.getElementById('workbench-script')?.nonce || '';
      const fail = () => { clearTimeout(timeout); script.remove(); reject(new Error('Calendar library unavailable')); };
      const timeout = setTimeout(fail, 15000);
      script.onload = () => {
        if (!window.FullCalendar) { fail(); return; }
        clearTimeout(timeout);
        resolve(window.FullCalendar);
      };
      script.onerror = fail;
      document.head.append(script);
    }).catch(error => { libraryRequest = null; throw error; });
  }
  return libraryRequest;
}

export function taipeiDeadline(ts) {
  const seconds = Number(ts);
  if (!Number.isFinite(seconds) || seconds <= 0 || seconds >= 9999999999) return null;
  const date = new Date(seconds * 1000);
  if (Number.isNaN(date.getTime())) return null;
  const parts = Object.fromEntries(partsFormatter.formatToParts(date).map((part) => [part.type, part.value]));
  const day = `${parts.year}-${parts.month}-${parts.day}`;
  const time = `${parts.hour}:${parts.minute}`;
  return { day, time, iso: `${day}T${time}:${parts.second}+08:00` };
}

export function calendarAssignments(rows, { includeHidden = false } = {}) {
  const seen = new Set();
  return Array.from(rows).filter((row) => {
    const uid = row.dataset.uid;
    if (!uid || seen.has(uid) || (!includeHidden && row.classList.contains("hidden"))) return false;
    seen.add(uid);
    return true;
  }).map((row) => {
    const deadline = row.dataset.hasDue === "1" ? taipeiDeadline(row.dataset.dueTs) : null;
    return {
      uid: row.dataset.uid,
      title: row.dataset.title || "未命名作業",
      course: row.dataset.course || "個人代辦",
      courseKey: courseColorKey(row.dataset),
      status: row.dataset.primaryStatus || "pending",
      deadline,
      dueTs: deadline ? Number(row.dataset.dueTs) : Infinity,
      url: row.querySelector("[data-e3-assignment]")?.getAttribute("href") || "",
      lineReminderUrl: row.querySelector("[data-assignment-line-reminder]")?.getAttribute("href") || "",
      row,
    };
  }).sort((a, b) => a.dueTs - b.dueTs || titleCollator.compare(a.title, b.title));
}

export function quizDeadlines(quizzes, now = Date.now() / 1000) {
  const items = [];
  for (const quiz of quizzes) {
    const deadline = taipeiDeadline(quiz.timeclose);
    if (!deadline || quiz.timeclose <= now) continue;
    items.push({ uid: "quiz:" + quiz.id, status: "quiz", schedule: "測驗關閉",
      title: quiz.title, course: quiz.course, courseKey: "e3:" + quiz.course_id,
      deadline, dueTs: quiz.timeclose, url: quiz.url, quiz });
  }
  return items;
}

export function withCourseSchedule(items, events, courseFilter) {
  const updated = [...items];
  const changed = new Map(events.filter(event => event.kind === "deadline")
    .map(event => [`${event.course_id}:${event.id.split(":")[1]}`, event]));
  for (let index = 0; index < updated.length; index += 1) {
    const item = updated[index];
    if (!item.url || item.row.dataset.personalDue === "1" || ["completed", "graded"].includes(item.status)) continue;
    const url = safeCalendarUrl(item.url, "https://localhost");
    const ref = url ? new URL(url).searchParams.get("id") : null;
    const event = changed.get(`${item.row.dataset.courseId}:${ref}`);
    if (event) updated[index] = { ...item, ...scheduleDate(event.date), schedule: "課程期限", sourceUrl: event.origin.url, sourcePreview: event.origin.preview };
  }
  for (const event of events) {
    if (event.kind === "deadline" || (courseFilter && courseFilter !== event.course)) continue;
    updated.push({
      uid: `course-event:${event.course_id}:${event.id}`,
      title: event.title, course: event.course,
      courseKey: courseColorKey({ courseId: event.course_id, course: event.course }),
      status: "exam", schedule: "考試", sourceUrl: event.origin.url, sourcePreview: event.origin.preview,
      ...scheduleDate(event.date),
    });
  }
  return updated.sort((a, b) => a.dueTs - b.dueTs || titleCollator.compare(a.title, b.title));
}

function scheduleDate(value) {
  const day = value.slice(0, 10);
  const allDay = value.length === 10;
  const iso = allDay ? day : value;
  return { deadline: { day, time: allDay ? "全天" : value.slice(11, 16), iso },
    dueTs: Date.parse(allDay ? day + "T00:00:00+08:00" : iso) / 1000 };
}

export function calendarEventsInRange(items, start, end) {
  return items.filter(item => item.deadline && item.deadline.day >= start && item.deadline.day < end).map(item => ({
    id: item.uid, title: item.title, start: item.deadline.day, allDay: true,
    classNames: [`calendar-event-${item.status}`],
    extendedProps: { course: item.course, courseKey: item.courseKey, day: item.deadline.day, time: item.deadline.time, status: item.status, deadlineTs: item.dueTs, schedule: item.schedule },
  }));
}

export function calendarPreviewEvents(items, start, end) {
  const byDay = new Map();
  for (const event of calendarEventsInRange(items, start, end)) {
    if (!byDay.has(event.start)) byDay.set(event.start, []);
    byDay.get(event.start).push(event);
  }
  return [...byDay].flatMap(([day, events]) => {
    const preview = events.slice(0, 2);
    if (events.length > 2) preview.push({
      id: `overflow:${day}`, title: `+${events.length - 2} 件`, start: day, allDay: true,
      classNames: ['calendar-event-more'],
      extendedProps: { day, overflow: true, deadlineTs: Infinity },
    });
    return preview;
  });
}

// The filtered deadlines are already chronological. If the semester has ended,
// offer the most recent dates instead of jumping to another semester.
export function adjacentDeadlines(items, day) {
  const upcoming = items.filter(item => item.deadline?.day > day).slice(0, 4);
  if (upcoming.length) return upcoming;
  return items.filter(item => item.deadline?.day < day).slice(-4).reverse();
}

export function safeCalendarUrl(value, base) {
  if (!value || value === "#") return "";
  try {
    const url = new URL(value, base);
    return ["https:", "http:"].includes(url.protocol) ? url.href : "";
  } catch { return ""; }
}

export function nextActionableAssignment(items, now = Date.now() / 1000) {
  return items.filter((item) => item.deadline && item.status === "pending" && item.dueTs >= now)
    .sort((a, b) => a.dueTs - b.dueTs || a.title.localeCompare(b.title, "zh-Hant"))[0] || null;
}

export function adjacentCalendarDay(day, offset) {
  const date = new Date(`${day}T12:00:00Z`);
  date.setUTCDate(date.getUTCDate() + offset);
  return date.toISOString().slice(0, 10);
}

function element(tag, className, text) {
  const node = document.createElement(tag);
  node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function icon(name) {
  const node = element("span", "calendar-icon");
  node.dataset.icon = name;
  node.setAttribute("aria-hidden", "true");
  return node;
}

function action(name, label, attribute, uid) {
  const button = element("button", "calendar-icon-button");
  button.type = "button";
  button.title = label;
  button.setAttribute("aria-label", label);
  button.setAttribute(attribute, uid);
  button.append(icon(name));
  return button;
}

export function register(ctx) {
  ctx.calendarSelectedDay = taipeiDeadline(Date.now() / 1000).day;
  ctx.deadlineAssignments = [];
  ctx.calendarShowUndated = false;
  ctx.calendarHeight = () => window.innerWidth <= 600 ? 350 : Math.min(660, Math.max(520, (document.getElementById("assignmentCalendar")?.clientWidth || 800) * .72));
  ctx.resizeDeadlineCalendar = () => {
    if (!ctx.deadlineCalendar || ctx.currentViewMode !== 'calendar') return;
    const height = ctx.calendarHeight();
    if (ctx.deadlineCalendar.getOption('height') !== height) ctx.deadlineCalendar.setOption('height', height);
    else ctx.deadlineCalendar.updateSize();
  };

  ctx.paintCalendarDays = function paintCalendarDays() {
    const counts = new Map();
    const coursesByDay = new Map();
    ctx.deadlineAssignments.forEach((item) => {
      if (!item.deadline) return;
      const day = item.deadline.day;
      counts.set(day, (counts.get(day) || 0) + 1);
      if (!coursesByDay.has(day)) coursesByDay.set(day, new Map());
      coursesByDay.get(day).set(item.courseKey, item.course);
    });
    document.querySelectorAll("#assignmentCalendar [data-date]").forEach((cell) => {
      const day = cell.dataset.date;
      const count = counts.get(day) || 0;
      cell.classList.toggle("calendar-selected-day", !ctx.calendarShowUndated && day === ctx.calendarSelectedDay);
      const number = cell.querySelector(".fc-daygrid-day-number");
      number?.setAttribute("aria-pressed", String(!ctx.calendarShowUndated && day === ctx.calendarSelectedDay));
      number?.setAttribute("aria-label", `${day}，${count} 筆到期項目`);
      cell.querySelector(".calendar-mobile-load")?.remove();
      if (count) {
        const marker = element("span", "calendar-mobile-load", String(count));
        marker.setAttribute("aria-hidden", "true");
        const courses = element("span", "calendar-mobile-courses");
        [...coursesByDay.get(day)].slice(0, 4).forEach(([key, title]) => {
          const dot = element("span", "calendar-course-dot");
          dot.title = title;
          dot.style.setProperty("--course-accent", ctx.courseAccent(key));
          courses.append(dot);
        });
        marker.prepend(courses);
        cell.querySelector(".fc-daygrid-day-frame")?.append(marker);
      }
    });
  };

  ctx.selectCalendarDay = function selectCalendarDay(day, uid = "") {
    ctx.calendarSelectedDay = day;
    ctx.calendarShowUndated = false;
    ctx.calendarSelectedUid = uid;
    if (ctx.deadlineCalendar && !day.startsWith(ctx.deadlineCalendar.getDate().toISOString().slice(0, 7))) {
      ctx.deadlineCalendar.gotoDate(day);
    }
    ctx.paintCalendarDays();
    ctx.renderCalendarAgenda();
  };

  ctx.renderCalendarAgenda = function renderCalendarAgenda() {
    const list = document.getElementById("calendarDayList");
    if (!list) return;
    const day = ctx.calendarSelectedDay;
    const undated = ctx.calendarShowUndated;
    const items = ctx.deadlineAssignments.filter((item) => undated ? !item.deadline : item.deadline?.day === day);
    const date = new Date(`${day}T12:00:00+08:00`);
    document.getElementById("calendarDayLabel").textContent = undated ? "無截止日期" : new Intl.DateTimeFormat("zh-TW", { timeZone: TAIPEI, month: "long", day: "numeric" }).format(date);
    document.getElementById("calendarDayWeekday").textContent = undated ? "作業清單" : new Intl.DateTimeFormat("zh-TW", { timeZone: TAIPEI, weekday: "long" }).format(date);
    const exams = items.filter(item => item.status === "exam").length;
    const quizzes = items.filter(item => item.status === "quiz").length;
    document.getElementById("calendarDaySummary").textContent = [
      `${items.length - exams - quizzes} 件作業`, exams && `${exams} 場考試`, quizzes && `${quizzes} 場測驗`,
    ].filter(Boolean).join(" · ");
    document.getElementById("calendarUndated")?.setAttribute("aria-pressed", String(undated));
    const addButton = document.getElementById("calendarAddTask");
    if (addButton) addButton.hidden = undated;
    list.replaceChildren();
    if (!items.length && !undated) {
      const nearby = adjacentDeadlines(ctx.deadlineAssignments, day);
      if (nearby.length) {
        document.getElementById("calendarDaySummary").textContent = "當天沒有符合篩選的項目";
        list.append(element("h4", "calendar-nearby-title", nearby[0].deadline.day > day ? "接下來的日程" : "最近的日程"));
        for (const item of nearby) {
          const button = element("button", "calendar-jump");
          button.type = "button";
          button.style.setProperty("--course-accent", ctx.courseAccent(item.courseKey));
          const stamp = item.deadline;
          const when = element("time", "", stamp.day.slice(5).replace("-", "/"));
          when.dateTime = stamp.iso || stamp.day;
          when.append(element("small", "", stamp.time));
          const text = element("span", "calendar-jump-body");
          text.append(element("small", "", courseName(item.course)), element("strong", "", item.title));
          button.append(when, text, icon("chevron-right"));
          button.addEventListener("click", () => {
            ctx.selectCalendarDay(stamp.day, item.uid);
            list.querySelector(".calendar-task-selected")?.focus({ preventScroll: true });
          });
          list.append(button);
        }
        return;
      }
    }
    if (!items.length) {
      const empty = element("div", "calendar-agenda-empty");
      empty.append(icon("calendar-days"), element("p", "", "沒有符合篩選的作業"));
      list.append(empty);
      return;
    }
    items.forEach((item) => {
      const article = element("article", "calendar-task");
      article.dataset.calendarUid = item.uid;
      article.tabIndex = -1;
      article.dataset.status = item.status;
      article.style.setProperty("--course-accent", ctx.courseAccent(item.courseKey));
      article.classList.toggle("calendar-task-selected", ctx.calendarSelectedUid === item.uid);
      const top = element("div", "calendar-task-top");
      const course = element("span", "calendar-task-course", courseName(item.course));
      course.title = item.course;
      top.append(course, element("span", `calendar-task-status calendar-status-${item.status}`, item.schedule || ctx.STATUS_FILTER_LABELS[item.status] || "待處理"));
      const title = element("h4", "calendar-task-title", item.title);
      const bottom = element("div", "calendar-task-bottom");
      const time = element("time", "calendar-task-time", item.deadline?.time || "無截止日期");
      if (item.deadline) time.dateTime = item.deadline.iso;
      const actions = element("div", "calendar-task-actions");
      if (!ctx.IS_READONLY_VIEW && item.lineReminderUrl) {
        const reminder = element("a", "assignment-line-reminder", "設定 LINE 提醒");
        reminder.href = item.lineReminderUrl;
        actions.append(reminder);
      }
      if (!ctx.IS_READONLY_VIEW && item.row) {
        actions.append(action("pencil", "修改繳交期限", "data-edit-due", item.uid));
        if (item.uid.startsWith("custom|")) {
          actions.append(action("trash-2", "刪除代辦", "data-delete-custom", item.uid));
        } else if (["pending", "overdue"].includes(item.status)) {
          const ignore = element("button", "calendar-ignore", "忽略");
          ignore.type = "button";
          ignore.dataset.ignoreAssignment = item.uid;
          actions.append(ignore);
        }
      }
      const url = safeCalendarUrl(item.url, window.location.href);
      if (url && (item.quiz || (item.row?.querySelector(".task-open") && new URL(url).pathname === "/mod/assign/view.php"))) {
        const open = element("button", "calendar-task-open", item.quiz ? "查看測驗" : "開啟作業");
        open.type = "button";
        open.dataset.openTask = "";
        open.setAttribute("aria-haspopup", "dialog");
        actions.append(open);
      } else if (url) {
        const link = element("a", "calendar-task-open", "前往 E3");
        link.href = url;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        if (item.row) link.setAttribute("data-e3-assignment", "");
        link.append(icon("arrow-up-right"));
        actions.append(link);
      }
      const source = safeCalendarUrl(item.sourceUrl, window.location.href);
      if (source) {
        const link = element("a", "calendar-task-open", "查看來源");
        if (item.sourcePreview) {
          link.dataset.filePreview = item.sourcePreview;
          link.href = "#preview";
          link.setAttribute("aria-haspopup", "dialog");
        } else {
          link.href = source;
          link.target = "_blank";
          link.rel = "noopener noreferrer";
        }
        actions.append(link);
      }
      bottom.append(time, actions);
      article.append(top, title, bottom);
      list.append(article);
    });
    if (ctx.calendarSelectedUid) {
      Array.from(list.children).find((item) => item.dataset.calendarUid === ctx.calendarSelectedUid)?.scrollIntoView({ block: "nearest", behavior: "instant" });
    }
  };

  ctx.renderCalendarMonthSummary = function renderCalendarMonthSummary() {
    const calendar = ctx.deadlineCalendar;
    if (!calendar) return;
    const month = calendar.getDate().toISOString().slice(0, 7);
    const count = ctx.deadlineAssignments.filter((item) => item.deadline?.day.startsWith(month)).length;
    document.getElementById("viewCalendar").dataset.month = month.slice(5);
    document.getElementById("calendarMonthLabel").textContent = `${Number(month.slice(0, 4))} 年 ${Number(month.slice(5))} 月`;
    document.getElementById("calendarMonthCount").textContent = `${count} 件到期`;
    document.getElementById("calendarMonthPicker").value = month;
    const legend = document.getElementById("calendarCourseLegend");
    const courses = new Map();
    ctx.deadlineAssignments.filter((item) => item.deadline?.day.startsWith(month)).forEach((item) => {
      if (!courses.has(item.courseKey)) courses.set(item.courseKey, { title: item.course, count: 0 });
      courses.get(item.courseKey).count += 1;
    });
    legend.replaceChildren(...[...courses].map(([key, course]) => {
      const label = element("span", "calendar-legend-course");
      label.style.setProperty("--course-accent", ctx.courseAccent(key));
      label.title = `${course.title}｜${course.count} 件到期`;
      label.append(element("span", "calendar-course-dot"), element("span", "calendar-legend-title", courseName(course.title)));
      return label;
    }));
    legend.hidden = courses.size === 0;
    const next = nextActionableAssignment(ctx.deadlineAssignments);
    const nextButton = document.getElementById("calendarNextDeadline");
    nextButton.hidden = !next;
    if (next) {
      nextButton.title = `${next.title}｜${next.course}`;
      const time = document.getElementById("calendarNextDeadlineDate");
      time.textContent = `${Number(next.deadline.day.slice(5, 7))}/${Number(next.deadline.day.slice(8))} ${next.deadline.time}`;
      time.dateTime = next.deadline.iso;
    }
  };

  ctx.syncDeadlineCalendar = function syncDeadlineCalendar() {
    if (ctx.currentViewMode !== "calendar") return;
    const root = document.getElementById("assignmentCalendar");
    if (!root) return;
    if (!window.FullCalendar) {
      if (ctx.calendarLoading) return;
      ctx.calendarLoading = true;
      root.setAttribute('aria-busy', 'true');
      document.getElementById('calendarUnavailable').hidden = true;
      const controls = ['calendarPrevious', 'calendarNext', 'calendarToday', 'calendarMonthPicker'];
      const setLoading = loading => controls.forEach(id => { const control = document.getElementById(id); if (control) control.disabled = loading; });
      setLoading(true);
      loadCalendarLibrary(ctx.config.calendarScriptUrl).then(() => {
        ctx.calendarLoading = false;
        root.removeAttribute('aria-busy');
        setLoading(false);
        ctx.syncDeadlineCalendar();
      }, () => {
        ctx.calendarLoading = false;
        root.removeAttribute('aria-busy');
        setLoading(false);
        if (ctx.currentViewMode === 'calendar') document.getElementById('calendarUnavailable').hidden = false;
      });
      return;
    }
    ctx.deadlineAssignments = calendarAssignments(document.querySelectorAll("#flatTable tbody tr[data-uid]"));
    const schedule = document.getElementById("courseInsightHome");
    if (schedule?.dataset.events && schedule.dataset.semester === ctx.currentSemesterFilters?.[0]) {
      ctx.deadlineAssignments = withCourseSchedule(ctx.deadlineAssignments,
        JSON.parse(schedule.dataset.events), document.getElementById("courseFilter")?.value || "");
    }
    const quizzes = ctx.currentStatusFilters?.includes("pending") ? quizDeadlines(ctx.getDeskQuizzes?.() || []) : [];
    const matches = item => (!ctx.currentCourseFilter || ctx.currentCourseFilter === item.course)
      && (!ctx.currentAssignmentQuery || (item.title + " " + item.course).toLocaleLowerCase("zh-Hant").includes(ctx.currentAssignmentQuery));
    ctx.deadlineAssignments = ctx.deadlineAssignments.filter(item => item.row || matches(item));
    if (quizzes.length) {
      ctx.deadlineAssignments.push(...quizzes.filter(matches));
      ctx.deadlineAssignments.sort((a, b) => a.dueTs - b.dueTs);
    }
    if (ctx.totalCountEl) ctx.totalCountEl.textContent = ctx.deadlineAssignments.length;
    const signature = JSON.stringify(ctx.deadlineAssignments.map(({row, ...item}) => item));
    if (ctx.deadlineCalendar && signature === ctx.calendarDataSignature) {
      ctx.renderCalendarAgenda();
      return;
    }
    ctx.calendarDataSignature = signature;
    if (!ctx.deadlineCalendar) {
      ctx.deadlineCalendar = new window.FullCalendar.Calendar(root, {
        // Let the library request only the visible date range, not years of history.
        events: (range, success) => success(calendarPreviewEvents(ctx.deadlineAssignments, range.startStr.slice(0, 10), range.endStr.slice(0, 10))),
        initialView: "dayGridMonth",
        initialDate: ctx.calendarSelectedDay,
        now: () => taipeiDeadline(Date.now() / 1000).iso,
        timeZone: TAIPEI,
        locale: "zh-tw",
        firstDay: 1,
        headerToolbar: false,
        height: ctx.calendarHeight(),
        handleWindowResize: false,
        fixedWeekCount: false,
        expandRows: true,
        // Prepare the visible preview directly, avoiding layout of hidden events.
        dayMaxEvents: false,
        eventOrder: "deadlineTs,title",
        eventTimeFormat: { hour: "2-digit", minute: "2-digit", hour12: false },
        dayHeaderContent: (arg) => ["日", "一", "二", "三", "四", "五", "六"][arg.date.getUTCDay()],
        dayCellContent: (arg) => String(arg.date.getUTCDate()),
        moreLinkContent: (arg) => `+${arg.num} 件`,
        moreLinkClick: (arg) => {
          ctx.selectCalendarDay(arg.date.toISOString().slice(0, 10));
          // Keep the complete list in the agenda instead of a second popover.
          return true;
        },
        dateClick: (arg) => ctx.selectCalendarDay(arg.dateStr.slice(0, 10)),
        eventClick: (arg) => ctx.selectCalendarDay(arg.event.extendedProps.day, arg.event.extendedProps.overflow ? "" : arg.event.id),
        eventContent: (arg) => {
          if (arg.event.extendedProps.overflow) return { domNodes: [element("span", "calendar-more-label", arg.event.title)] };
          const wrapper = element("span", "calendar-event-content");
          wrapper.append(element("span", "calendar-event-time", arg.event.extendedProps.time));
          wrapper.append(element("span", "calendar-event-title", arg.event.title));
          if (["overdue", "completed", "graded"].includes(arg.event.extendedProps.status)) {
            const status = element("span", `calendar-event-status calendar-status-${arg.event.extendedProps.status}`);
            status.setAttribute("aria-hidden", "true");
            wrapper.append(status);
          }
          return { domNodes: [wrapper] };
        },
        eventDidMount: (arg) => {
          const { course, courseKey, time, status, schedule } = arg.event.extendedProps;
          arg.el.title = arg.event.extendedProps.overflow ? `${arg.event.extendedProps.day} ${arg.event.title}，查看全部事件` : `${time} ${arg.event.title}｜${course}｜${schedule || ctx.STATUS_FILTER_LABELS[status] || "待處理"}`;
          if (!arg.event.extendedProps.overflow) arg.el.style.setProperty("--course-accent", ctx.courseAccent(courseKey));
          arg.el.setAttribute("role", "button");
          arg.el.setAttribute("tabindex", "0");
          arg.el.setAttribute("aria-label", arg.el.title);
          arg.el.addEventListener("keydown", (event) => {
            if (event.key === "Enter" || event.key === " ") {
              event.preventDefault();
              ctx.selectCalendarDay(arg.event.extendedProps.day, arg.event.extendedProps.overflow ? "" : arg.event.id);
            }
          });
        },
        dayCellDidMount: (arg) => {
          const number = arg.el.querySelector(".fc-daygrid-day-number");
          number?.setAttribute("role", "button");
          number?.setAttribute("tabindex", "0");
          number?.addEventListener("keydown", (event) => {
            if (event.key === "Enter" || event.key === " ") {
              event.preventDefault();
              ctx.selectCalendarDay(arg.el.dataset.date);
            }
            const offset = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -7, ArrowDown: 7 }[event.key];
            if (offset) {
              event.preventDefault();
              const day = adjacentCalendarDay(arg.el.dataset.date, offset);
              ctx.selectCalendarDay(day);
              root.querySelector(`[data-date="${day}"] .fc-daygrid-day-number`)?.focus({ preventScroll: true });
            }
          });
        },
        datesSet: () => {
          const month = ctx.deadlineCalendar?.getDate().toISOString().slice(0, 7);
          if (month && !ctx.calendarSelectedDay.startsWith(month)) {
            ctx.calendarSelectedDay = ctx.deadlineAssignments.find((item) => item.deadline?.day.startsWith(month))?.deadline.day || `${month}-01`;
            ctx.calendarSelectedUid = "";
            ctx.calendarShowUndated = false;
            ctx.renderCalendarAgenda();
          }
          ctx.renderCalendarMonthSummary();
          ctx.paintCalendarDays();
        },
      });
      ctx.deadlineCalendar.render();
    } else {
      ctx.deadlineCalendar.refetchEvents();
    }
    const undatedCount = ctx.deadlineAssignments.filter(item => !item.deadline).length;
    document.getElementById("calendarUndated").hidden = undatedCount === 0;
    document.getElementById("calendarUndatedCount").textContent = String(undatedCount);
    ctx.renderCalendarMonthSummary();
    ctx.paintCalendarDays();
    ctx.renderCalendarAgenda();
  };
}

export function initialize(ctx) {
  document.getElementById("calendarMonthPicker")?.addEventListener("change", (event) => {
    const month = event.target.value;
    if (!/^(19|20)\d{2}-(0[1-9]|1[0-2])$|^2100-(0[1-9]|1[0-2])$/.test(month)) return;
    ctx.selectCalendarDay(`${month}-01`);
  });
  document.getElementById("calendarNextDeadline")?.addEventListener("click", () => {
    const next = nextActionableAssignment(ctx.deadlineAssignments);
    if (next) ctx.selectCalendarDay(next.deadline.day, next.uid);
  });
  document.getElementById("calendarPrevious")?.addEventListener("click", () => ctx.deadlineCalendar?.prev());
  document.getElementById("calendarNext")?.addEventListener("click", () => ctx.deadlineCalendar?.next());
  document.getElementById("calendarToday")?.addEventListener("click", () => {
    const today = taipeiDeadline(Date.now() / 1000).day;
    ctx.deadlineCalendar?.gotoDate(today);
    ctx.selectCalendarDay(today);
  });
  document.getElementById("calendarUndated")?.addEventListener("click", () => {
    ctx.calendarShowUndated = !ctx.calendarShowUndated;
    ctx.calendarSelectedUid = "";
    ctx.paintCalendarDays();
    ctx.renderCalendarAgenda();
  });
  document.getElementById("calendarAddTask")?.addEventListener("click", () => {
    if (ctx.IS_READONLY_VIEW || !ctx.customAssignmentForm) return;
    ctx.customAssignmentForm.reset();
    ctx.customCourseInput.value = "自訂代辦";
    ctx.customDueInput.value = ctx.formatDatetimeLocalFromTs(Date.parse(`${ctx.calendarSelectedDay}T23:59:00+08:00`) / 1000);
    ctx.openModalRoot(ctx.customAssignmentModal);
    ctx.customTitleInput?.focus();
  });
  // Collapsing the side navigation changes the available width without a window resize.
  const calendarBox = document.getElementById("assignmentCalendar");
  if (calendarBox && typeof ResizeObserver !== "undefined") {
    let lastWidth, resizeTimer;
    new ResizeObserver(([entry]) => {
      const width = Math.round(entry.contentRect.width);
      if (width === lastWidth) return;
      lastWidth = width;
      clearTimeout(resizeTimer);
      // Resizing FullCalendar on every animation frame rebuilds the month repeatedly.
      if (width) resizeTimer = setTimeout(ctx.resizeDeadlineCalendar, 70);
    }).observe(calendarBox);
  } else {
    window.addEventListener("resize", ctx.resizeDeadlineCalendar);
  }
}
