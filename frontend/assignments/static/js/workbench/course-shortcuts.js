import { button, link, node } from "./student-desk.js";
import { weekDays, schoolDay, validSlot, classCountdown } from "./week-grid.js";
export { validSlot } from "./week-grid.js";
import { courseName, taipeiDeadline } from "./deadline-calendar.js";

const byId = id => document.getElementById(id);
const days = "日一二三四五六";
const identity = slot => [slot.course, slot.day, slot.start, slot.end].join("|");
const overlaps = (a, b) => a.course === b.course && a.day === b.day && a.start < b.end && a.end > b.start;

// A failed or incomplete refresh never clears another course. User changes win.
export function mergeMeetings(slots, meetings, hidden) {
  const keep = slots.filter(slot => !slot.automatic || !meetings.has(slot.course));
  for (const [course, times] of meetings) {
    for (const time of times) {
      const slot = { ...time, course, automatic: true };
      if (validSlot(slot) && !hidden.includes(identity(slot)) && !keep.some(s => overlaps(s, slot))) keep.push(slot);
    }
  }
  return keep;
}

function clock(ts) {
  const { day, time } = taipeiDeadline(ts);
  return { day: new Date(day + "T12:00:00Z").getUTCDay(), time };
}

// Update just the time label so keyboard focus and open panels stay in place.
export function watchLessons(container) {
  let timer;
  const update = () => {
    clearTimeout(timer);
    if (document.hidden || !container.getClientRects().length) return;
    const now = clock(Date.now() / 1000);
    const labels = container.querySelectorAll("[data-class-start]");
    for (const label of labels) {
      const { classStart, classEnd, classDay } = label.dataset;
      const text = classCountdown({ day: Number(classDay), start: classStart, end: classEnd }, now);
      label.hidden = !text;
      label.textContent = text;
    }
    if (labels.length) timer = setTimeout(update, 60050 - Date.now() % 60000);
  };
  document.addEventListener("visibilitychange", update);
  window.addEventListener("pageshow", update);
  return update;
}

export function lessonLabel(slot) {
  const label = node("small", "", "lesson-countdown");
  Object.assign(label.dataset, { classStart:slot.start, classEnd:slot.end, classDay:slot.day });
  label.hidden = true;
  return label;
}

export function courseOrder(ids, pins, slots, ts) {
  const now = clock(ts);
  const upcoming = slots.filter(s => weekDays.includes(s.day) && s.day === now.day && s.end > now.time)
    .sort((a, b) => a.start.localeCompare(b.start));
  return ids.map(id => {
    const slot = upcoming.find(s => s.course === id);
    const active = slot && slot.start <= now.time;
    return { id, slot, active, pinned: pins.includes(id) };
  }).sort((a, b) => {
    if (a.slot && b.slot) return a.slot.start.localeCompare(b.slot.start);
    if (a.slot || b.slot) return a.slot ? -1 : 1;
    return Number(b.pinned) - Number(a.pinned);
  });
}

export function courseShortcuts(ctx, root, live) {
  const list = byId("deskCourses");
  const refreshLabels = watchLessons(root);
  const dialog = byId("deskWeekly");
  const form = byId("editSlot");
  const mobileApi = root.dataset.mobileApi === "1";
  const local = root.dataset.studentApi && ctx.config.onboardingKey;
  const cards = new Map();
  const title = id => courseName(cards.get(id).dataset.courseTitle);
  const mainPanel = mobileApi ? "materials" : "grades";
  let expanded = false, currentTerm = false;
  let pins = [], slots = [], hidden = [], key, selectedDay, editing, timer;
  let sync, retry, lastCatalog, semester, refreshAfter = 0;
  const status = byId("weekStatus");
  const syncButton = byId("syncWeek");
  function restore() {
    pins = []; slots = []; hidden = [];
    try {
      const data = JSON.parse(localStorage.getItem(key));
      if (Array.isArray(data?.hidden)) hidden = data.hidden.filter(id => typeof id === "string");
      if (Array.isArray(data?.pins)) pins = data.pins.filter(id => typeof id === "string");
      if (Array.isArray(data?.slots)) slots = data.slots.filter(validSlot);
    } catch {}
  }
  function save(changes) {
    try {
      localStorage.setItem(key, JSON.stringify({ pins, slots, hidden, ...changes }));
      restore();
      render();
      ctx.packHome?.();
      return true;
    } catch {
      const error = "此裝置無法儲存，請允許瀏覽器使用本機儲存空間。";
      if (dialog?.open) warn(error);
      else ctx.showToast(error, "warning");
      return false;
    }
  }

  function saveEdit(next) {
    const removed = editing?.automatic ? [...new Set([...hidden, identity(editing)])] : hidden;
    return save({ slots: next, hidden: removed });
  }

  async function refreshWeek(attempt = 0) {
    if (!local || !cards.size || !root.dataset.studentApi || ctx.currentSemesterFilters[0] !== semester) return;
    clearTimeout(retry);
    refreshAfter = 0;
    sync?.abort();
    const controller = new AbortController();
    sync = controller;
    const current = key;
    if (syncButton) syncButton.disabled = true;
    status.textContent = "正在同步校方課表…";
    try {
      const data = await live.weekly(controller.signal);
      if (controller !== sync || current !== key || ctx.currentSemesterFilters[0] !== semester) return;
      const meetings = new Map(Object.entries(data.meetings).filter(([id, times]) => cards.has(id) && times.length));
      const scheduled = [...meetings.values()].filter(times => times.some(t => weekDays.includes(t.day))).length;
      if (meetings.size) {
        restore();
        const merged = mergeMeetings(slots, meetings, hidden);
        if (JSON.stringify(merged) !== JSON.stringify(slots) && !save({ slots: merged })) {
          status.textContent = "無法儲存課表，請允許瀏覽器儲存資料。";
          return;
        }
        if (dialog?.open && form.hidden) view(selectedDay);
      }
      if (data.pending && attempt < 9) {
        retry = setTimeout(() => refreshWeek(attempt + 1), Math.min(5500, 1200 * (attempt + 1)));
        return;
      }
      refreshAfter = Date.now() + (data.pending ? 60000 : 6 * 3600000);
      status.textContent = data.pending ? "部分時段仍在同步，稍後可重試。" :
        scheduled ? "已同步 " + scheduled + " / " + cards.size + " 門課的平日時段" : "未取得平日時段，可手動新增。";
    } catch {
      if (controller === sync) {
        status.textContent = "課表同步失敗，已保留原有時段。";
        refreshAfter = Date.now() + 60000;
      }
    } finally {
      if (controller === sync && syncButton) syncButton.disabled = false;
    }
  }

  function courseRow({ id, slot, active, pinned }) {
    const card = cards.get(id);
    const row = node("div", "", "course-access");
    row.style.setProperty("--accent", ctx.courseAccent("e3:" + id));
    const name = title(id);
    const hub = document.querySelector('#workspaceNav [data-destination="hub"]');
    const anchor = root.dataset.studentApi && hub ? link(name, "/courses?" + new URLSearchParams({semester:card.dataset.semester, course:id}))
      : root.dataset.studentApi ? button(name, () => live.openCourse(card, mainPanel))
      : link(name, card.querySelector("a")?.href, true);
    anchor.className = "course-name";
    anchor.title = card.dataset.courseTitle;
    row.append(anchor);
    if (local) {
      const star = button(pinned ? "★" : "☆", () => {
        restore();
        const next = pins.includes(id) ? pins.filter(value => value !== id) : [...pins, id];
        if (save({ pins: next })) list.querySelector('[data-pin="' + CSS.escape(id) + '"]')?.focus();
      }, "course-pin");
      star.dataset.pin = id;
      star.title = (pinned ? "取消釘選 " : "釘選 ") + name;
      star.setAttribute("aria-label", star.title);
      star.setAttribute("aria-pressed", String(pinned));
      row.append(star);
    }
    if (slot) {
      const note = node("small", [active ? "上課中" : "今天", slot.start + "–" + slot.end, slot.room].filter(Boolean).join(" · "));
      if (active) note.className = "in-class";
      row.append(note);
    }
    if (root.dataset.studentApi) {
      const tools = node("div");
      if (mobileApi) {
        for (const [label, panel] of [["教材", "materials"], ["成績", "grades"], ["測驗", "quizzes"]]) {
          const action = button(label, () => live.openCourse(card, panel));
          action.setAttribute("aria-label", name + " " + label);
          tools.append(action);
        }
      } else {
        const files = document.querySelector("[data-desk-files]");
        if (files) {
          const url = new URL(files.href);
          url.searchParams.set("semester", card.dataset.semester);
          url.searchParams.set("course", id);
          tools.append(link("附件", url));
        }
        tools.append(button("作業成績", () => live.openCourse(card)), link("E3 ↗", card.querySelector("a")?.href, true));
      }
      row.append(tools);
    }
    return row;
  }

  function render() {
    clearTimeout(timer);
    const ts = Date.now() / 1000;
    const now = clock(ts);
    // Only filter the view. Keep weekend entries intact when editing or syncing.
    const meetings = slots.filter(s => weekDays.includes(s.day) && cards.has(s.course)).sort((a, b) => a.start.localeCompare(b.start));
    if (live.drawTable) {
      live.drawTable({ cards, meetings, now: currentTerm ? now : {}, title, openEditor });
    } else {
      const daily = byId("dailySlots");
      if (daily) {
        const weekday = currentTerm ? now.day : schoolDay(now.day);
        byId("dailyTitle").textContent = currentTerm ? "今日課表" : "週" + days[weekday] + "課表";
        const today = meetings.filter(s => s.day === weekday);
        const lessons = today.map(slot => {
          const row = button("", () => live.openCourse(cards.get(slot.course), mainPanel));
          row.style.setProperty("--accent", ctx.courseAccent("e3:" + slot.course));
          const active = currentTerm && slot.start <= now.time && slot.end > now.time;
          const time = node("span", "", "lesson-time");
          time.append(node("time", slot.start), node("time", slot.end));
          const info = node("span", "", "lesson-info");
          info.append(node("strong", title(slot.course)));
          const note = [active ? "上課中" : "", slot.room].filter(Boolean).join(" · ");
          if (note) info.append(node("small", note));
          if (currentTerm) info.append(lessonLabel(slot));
          row.append(time, info);
          if (active) row.className = "is-active";
          return row;
        });
        daily.replaceChildren(...(lessons.length ? lessons : [node("p", meetings.length
          ? (currentTerm ? "今天沒有排課。" : "這天沒有排課。") : "尚無時段，可到週課表確認。")]));
      }
      renderCourses(ts);
    }
    refreshLabels();
    if (!meetings.length || document.hidden || ctx.currentViewMode !== "overview") return;
    // Update only at the next class boundary or Taipei midnight.
    const next = meetings.filter(s => s.day === now.day).flatMap(s => [s.start, s.end])
      .filter(time => time > now.time).sort()[0] || "24:00";
    const date = taipeiDeadline(ts).day;
    timer = setTimeout(render, Date.parse(date + "T" + next + ":00+08:00") - Date.now() + 100);
  }

  function renderCourses(ts) {
    const rows = courseOrder([...cards.keys()], pins, currentTerm ? slots : [], ts);
    const count = Math.max(3, rows.filter(row => row.slot || row.pinned).length);
    // Measure up to four more courses for spare desktop space. Keep at least
    // one behind the expand action so it always has something to reveal.
    const limit = expanded ? rows.length : Math.max(count, Math.min(count + 4, rows.length - 1));
    list.replaceChildren(...rows.slice(0, limit).map((item, i) => {
      const row = courseRow(item);
      if (!expanded && i >= count) row.classList.add("course-spare");
      return row;
    }));
    if (!rows.length) list.append(node("p", "這學期尚未同步到課程。"));
    if (rows.length > count) {
      const more = button(expanded ? "收合課程 ↑" : "查看全部 " + rows.length + " 門課程 ↓", () => {
        expanded = !expanded;
        render();
        list.querySelector(".all-courses")?.focus({ preventScroll: true });
        if (!expanded) byId("deskResources").scrollIntoView({ block: "nearest" });
      }, "all-courses");
      more.setAttribute("aria-expanded", String(expanded));
      list.append(more);
    }
  }

  function warn(message) {
    const alert = form.querySelector("p");
    alert.hidden = !message;
    alert.textContent = message;
  }
  function edit(slot) {
    editing = slot;
    form.hidden = false;
    byId("classSlots").hidden = true;
    byId("addSlot").hidden = true;
    byId("removeSlot").hidden = !slot;
    form.elements.course.value = slot?.course || cards.keys().next().value;
    form.elements.start.value = slot?.start || "";
    form.elements.end.value = slot?.end || "";
    form.elements.room.value = slot?.room || "";
    warn("");
    form.elements.course.focus();
  }
  function view(day) {
    form.hidden = true;
    byId("classSlots").hidden = false;
    editing = null;
    byId("addSlot").hidden = false;
    selectDay(day);
  }
  function selectDay(day) {
    selectedDay = day;
    for (const item of dialog.querySelectorAll("[data-weekday]")) {
      const n = slots.filter(s => s.day === Number(item.dataset.weekday) && cards.has(s.course)).length;
      item.classList.toggle("has-classes", n > 0);
      item.setAttribute("aria-label", "週" + days[Number(item.dataset.weekday)] + "，" + n + " 個時段");
      item.setAttribute("aria-pressed", String(Number(item.dataset.weekday) === day));
    }
    const rows = slots.filter(s => s.day === day && cards.has(s.course))
      .sort((a, b) => a.start.localeCompare(b.start)).map(slot => {
        const row = node("div");
        row.style.setProperty("--accent", ctx.courseAccent("e3:" + slot.course));
        const label = button(title(slot.course), () => edit(slot));
        if (slot.automatic) label.append(node("span", "校方", "slot-origin"));
        label.append(node("small", slot.start + "–" + slot.end + (slot.room ? " · " + slot.room : "")));
        row.append(label, button("編輯", () => edit(slot)));
        return row;
      });
    byId("classSlots").replaceChildren(...(rows.length ? rows : [node("p", "週" + days[day] + " 尚未加入課程")]));
  }
  function openEditor(day, slot, course, period) {
    form.elements.course.replaceChildren(...Array.from(cards.keys(), id => new Option(title(id), id)));
    const today = clock(Date.now() / 1000).day;
    const start = weekDays.indexOf(schoolDay(today));
    const activeDay = [...weekDays.slice(start), ...weekDays.slice(0, start)]
      .find(d => slots.some(s => s.day === d && cards.has(s.course)));
    view(schoolDay(day ?? activeDay ?? today));
    dialog.showModal();
    if (slot || course || period) edit(slot);
    if (period) {
      form.elements.start.value = period.start;
      form.elements.end.value = period.end;
    }
    if (course) form.elements.course.value = course;
  }

  if (local && dialog) {
    for (const day of weekDays) {
      const pick = button(days[day], () => selectDay(day));
      pick.dataset.weekday = day;
      pick.setAttribute("aria-label", "週" + days[day]);
      dialog.querySelector(".week-days").append(pick);
    }
    syncButton.addEventListener("click", () => refreshWeek());
    byId("openWeekly").addEventListener("click", () => openEditor());
    dialog.querySelector(".desk-heading button").addEventListener("click", () => dialog.close());
    byId("addSlot").addEventListener("click", () => edit(null));
    byId("cancelSlot").addEventListener("click", () => view(selectedDay));
    byId("removeSlot").addEventListener("click", () => {
      if (editing && saveEdit(slots.filter(s => identity(s) !== identity(editing)))) view(selectedDay);
    });
    form.addEventListener("submit", event => {
      event.preventDefault();
      const slot = { ...Object.fromEntries(new FormData(form)), day: selectedDay };
      slot.room = slot.room.trim();
      if (!validSlot(slot)) return warn("結束時間必須晚於開始時間。");
      const other = slots.filter(s => !editing || identity(s) !== identity(editing));
      if (other.some(s => overlaps(s, slot)))
        return warn("這門課已有重疊的上課時段。");
      if (saveEdit([...other, slot])) view(selectedDay);
    });
  }
  if (local) {
    window.addEventListener("storage", event => {
      if (event.key === key && !dialog?.open) {
        restore();
        render();
      }
    });
    document.addEventListener("visibilitychange", () => {
      if (!document.hidden && ctx.currentViewMode === "overview" && !dialog?.open) {
        restore(); render();
        if (Date.now() >= refreshAfter && !syncButton?.disabled) refreshWeek();
      }
    });
  }

  return term => {
    currentTerm = term === root.dataset.currentSemester;
    cards.clear();
    for (const card of document.querySelectorAll(live.drawTable ? "#weeklyPage [data-course-id]" : "#viewCourse .course-card[data-course-id]")) {
      if (card.dataset.semester === term && card.dataset.courseId !== "custom") cards.set(card.dataset.courseId, card);
    }
    if (list) {
      byId("deskResources").hidden = byId("courseJump").hidden = false;
      byId("courseJump").textContent = "我的課程";
      byId("deskCourseCount").textContent = cards.size + " 門";
    }
    if (local && key !== "e3:weekly:" + local + ":" + term) {
      expanded = false;
      if (dialog?.open) dialog.close();
      key = "e3:weekly:" + local + ":" + term;
      if (dialog) byId("slotScope").textContent = term + " · 每週重複，台北時間 · 僅儲存在此瀏覽器";
      restore();
    }
    render();
    const catalog = JSON.stringify([term, ...cards.keys()]);
    if (local && (lastCatalog !== catalog || (refreshAfter && Date.now() >= refreshAfter && !syncButton?.disabled))) {
      lastCatalog = catalog;
      semester = term;
      clearTimeout(retry);
      sync?.abort();
      refreshWeek();
    }
  };
}
