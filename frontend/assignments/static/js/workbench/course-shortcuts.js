import { button, link, node } from "./student-desk.js";
import { courseName, taipeiDeadline } from "./deadline-calendar.js";

const byId = id => document.getElementById(id);
const days = "日一二三四五六";
const validTime = s => typeof s === "string" && /^(?:[01]\d|2[0-3]):[0-5]\d$/.test(s);
export function validSlot(slot) {
  return !!slot && typeof slot.course === "string" && /^\d+$/.test(slot.course)
    && Number.isInteger(slot.day) && slot.day >= 0 && slot.day <= 6
    && validTime(slot.start) && validTime(slot.end) && slot.end > slot.start
    && typeof slot.room === "string" && slot.room.length <= 40;
}
function clock(ts) {
  const { day, time } = taipeiDeadline(ts);
  return { day: new Date(day + "T12:00:00Z").getUTCDay(), time };
}

export function courseOrder(ids, pins, slots, ts) {
  const now = clock(ts);
  const upcoming = slots.filter(s => s.day === now.day && s.end > now.time)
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
  const dialog = byId("deskWeekly");
  const form = byId("editSlot");
  const mobileApi = root.dataset.mobileApi === "1";
  const local = dialog && ctx.config.onboardingKey;
  const cards = new Map();
  const title = id => courseName(cards.get(id).dataset.courseTitle);
  const mainPanel = mobileApi ? "materials" : "grades";
  let expanded = false;
  let pins = [], slots = [], key, selectedDay, editing, timer;
  function restore() {
    pins = []; slots = [];
    try {
      const data = JSON.parse(localStorage.getItem(key));
      if (Array.isArray(data?.pins)) pins = data.pins.filter(id => typeof id === "string");
      if (Array.isArray(data?.slots)) slots = data.slots.filter(validSlot);
    } catch {}
  }
  function save(changes) {
    try {
      localStorage.setItem(key, JSON.stringify({ pins, slots, ...changes }));
      restore();
      render();
      return true;
    } catch {
      const error = "此裝置無法儲存，請允許瀏覽器使用本機儲存空間。";
      if (dialog.open) warn(error);
      else ctx.showToast(error, "warning");
      return false;
    }
  }

  function courseRow({ id, slot, active, pinned }) {
    const card = cards.get(id);
    const row = node("div", "", "course-access");
    row.style.setProperty("--accent", ctx.courseAccent("e3:" + id));
    const name = title(id);
    const anchor = root.dataset.studentApi ? button(name, () => live.openCourse(card, mainPanel))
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
    const rows = courseOrder([...cards.keys()], pins, slots, ts);
    const count = Math.max(3, rows.filter(row => row.slot || row.pinned).length);
    list.replaceChildren(...(expanded ? rows : rows.slice(0, count)).map(courseRow));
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
    if (!slots.length || document.hidden || ctx.currentViewMode !== "overview") return;
    // Update only at the next class boundary or Taipei midnight.
    const now = clock(ts);
    const next = slots.filter(s => s.day === now.day).flatMap(s => [s.start, s.end])
      .filter(time => time > now.time).sort()[0] || "24:00";
    const date = taipeiDeadline(ts).day;
    timer = setTimeout(render, Date.parse(date + "T" + next + ":00+08:00") - Date.now() + 100);
  }

  function warn(message) {
    const alert = form.querySelector("p");
    alert.hidden = !message;
    alert.textContent = message;
  }
  function edit(slot) {
    editing = slot;
    form.hidden = false;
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
    selectedDay = day;
    form.hidden = true;
    byId("addSlot").hidden = false;
    for (const item of dialog.querySelectorAll("[data-weekday]")) {
      item.setAttribute("aria-pressed", String(Number(item.dataset.weekday) === day));
    }
    const rows = slots.filter(s => s.day === day && cards.has(s.course))
      .sort((a, b) => a.start.localeCompare(b.start)).map(slot => {
        const row = node("div");
        row.style.setProperty("--accent", ctx.courseAccent("e3:" + slot.course));
        const label = button(title(slot.course), () => live.openCourse(cards.get(slot.course), mainPanel));
        label.append(node("small", slot.start + "–" + slot.end + (slot.room ? " · " + slot.room : "")));
        row.append(label, button("編輯", () => edit(slot)));
        return row;
      });
    byId("classSlots").replaceChildren(...(rows.length ? rows : [node("p", "週" + days[day] + " 尚未加入課程")]));
  }
  if (local) {
    for (const day of [1, 2, 3, 4, 5, 6, 0]) {
      const pick = button(days[day], () => view(day));
      pick.dataset.weekday = day;
      pick.setAttribute("aria-label", "週" + days[day]);
      dialog.querySelector(".week-days").append(pick);
    }
    byId("openWeekly").addEventListener("click", () => {
      form.elements.course.replaceChildren(...Array.from(cards.keys(), id => new Option(title(id), id)));
      view(clock(Date.now() / 1000).day);
      dialog.showModal();
    });
    dialog.querySelector(".desk-heading button").addEventListener("click", () => dialog.close());
    byId("addSlot").addEventListener("click", () => edit(null));
    byId("cancelSlot").addEventListener("click", () => view(selectedDay));
    byId("removeSlot").addEventListener("click", () => {
      if (editing && save({ slots: slots.filter(s => s !== editing) })) view(selectedDay);
    });
    form.addEventListener("submit", event => {
      event.preventDefault();
      const slot = { ...Object.fromEntries(new FormData(form)), day: selectedDay };
      slot.room = slot.room.trim();
      if (!validSlot(slot)) return warn("結束時間必須晚於開始時間。");
      const other = slots.filter(s => s !== editing);
      if (other.some(s => s.day === slot.day && s.course === slot.course && s.start < slot.end && s.end > slot.start))
        return warn("這門課已有重疊的上課時段。");
      if (save({ slots: [...other, slot] })) view(selectedDay);
    });
    document.addEventListener("visibilitychange", () => {
      if (!document.hidden && ctx.currentViewMode === "overview" && !dialog.open) { restore(); render(); }
    });
  } else if (byId("openWeekly")) byId("openWeekly").hidden = true;

  return term => {
    cards.clear();
    for (const card of document.querySelectorAll("#viewCourse .course-card[data-course-id]")) {
      if (card.dataset.semester === term && card.dataset.courseId !== "custom") cards.set(card.dataset.courseId, card);
    }
    byId("deskResources").hidden = byId("courseJump").hidden = !cards.size;
    byId("courseJump").textContent = "我的課程";
    byId("deskCourseCount").textContent = cards.size + " 門";
    if (local && key !== "e3:weekly:" + local + ":" + term) {
      expanded = false;
      if (dialog.open) dialog.close();
      key = "e3:weekly:" + local + ":" + term;
      byId("slotScope").textContent = term + " · 每週重複，台北時間 · 僅儲存在此瀏覽器";
      restore();
    }
    render();
  };
}
