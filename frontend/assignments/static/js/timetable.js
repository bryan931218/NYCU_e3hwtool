import { courseLinks } from "./course-links.js";
import { courseShortcuts, lessonLabel } from "./workbench/course-shortcuts.js";
import { createCourseColorRegistry } from "./workbench/course-colors.js";
import { button, node, readDesk } from "./workbench/student-desk.js";
import { dayCells, shortTitle, weekDays, weekRows } from "./workbench/week-grid.js";

const root = document.getElementById("weeklyPage");
const grid = document.getElementById("weekGrid");
const weekdays = "日一二三四五六";
const colors = createCourseColorRegistry();
const dayLabel = day => "週" + weekdays[day];
const timeRange = item => item.start + "–" + item.end;

const sheet = document.getElementById("lessonSheet");
sheet.querySelector("button").onclick = () => sheet.close();
function showLesson(slot, name, openEditor) {
  document.getElementById("lessonTitle").textContent = name;
  document.getElementById("lessonTime").textContent = [dayLabel(slot.day), timeRange(slot), slot.room].filter(Boolean).join(" · ");
  document.getElementById("lessonActions").replaceChildren(courseLinks(slot.course, select.value, root.dataset.mobileApi === "1"));
  document.getElementById("lessonEdit").onclick = () => {
    sheet.close();
    openEditor(slot.day, slot);
  };
  sheet.showModal();
}

function lessonCard(slot, cell, rows, { title, openEditor, now }) {
  const name = title(slot.course);
  const entry = button("", () => showLesson(slot, name, openEditor), "timetable-entry");
  entry.style.setProperty("--accent", colors.colorFor("e3:" + slot.course));
  const label = [name, dayLabel(slot.day), timeRange(slot), slot.room].filter(Boolean);
  entry.append(node("strong", shortTitle(name)));
  const exact = rows[cell.first].start === slot.start && rows[cell.last].end === slot.end;
  if (cell.lessons.length > 1 || !exact) entry.append(node("time", timeRange(slot)));
  if (slot.room) {
    const room = node("span", "", "lesson-room");
    // Keep campus suffixes such as [GF] together on a narrow phone.
    const location = node("span", "");
    const parts = slot.room.split(/(?=\[)/);
    for (const [i, part] of parts.entries()) {
      if (i) location.append(document.createElement("wbr"));
      location.append(part);
    }
    room.append(location);
    room.prepend(document.getElementById("roomIcon").content.cloneNode(true));
    entry.append(room);
  }
  const conflict = cell.lessons.some(s => s !== slot && s.start < slot.end && s.end > slot.start);
  const active = slot.day === now.day && slot.start <= now.time && now.time < slot.end;
  if (!conflict && slot.day === now.day) entry.append(lessonLabel(slot));
  if (conflict || active) {
    const state = conflict ? "時間重疊" : "上課中";
    if (conflict) entry.append(node("small", state, "conflict"));
    label.push(state);
  }
  entry.title = label.join(" · ");
  entry.setAttribute("aria-haspopup", "dialog");
  entry.setAttribute("aria-label", entry.title);
  return entry;
}

function drawTable(data) {
  const { cards, meetings, now, title, openEditor } = data;
  const rows = weekRows(JSON.parse(root.dataset.periods), meetings);
  const columns = weekDays.map(day => dayCells(rows, meetings.filter(s => s.day === day)));
  colors.ensure([...cards.keys()].map(id => "e3:" + id));
  const head = node("thead");
  const header = head.insertRow();
  const corner = node("th", "節次", "period-heading");
  corner.scope = "col";
  header.append(corner);
  for (const day of weekDays) {
    const th = node("th");
    th.scope = "col";
    const heading = cards.size ? button(dayLabel(day), () => openEditor(day), "day-heading")
      : node("span", dayLabel(day), "day-heading");
    if (cards.size) heading.setAttribute("aria-label", "編輯" + dayLabel(day) + "的課程");
    if (day === now.day) heading.setAttribute("aria-current", "date");
    th.append(heading);
    header.append(th);
  }
  const body = node("tbody");
  for (const [index, row] of rows.entries()) {
    const tr = body.insertRow();
    tr.dataset.period = row.code;
    const label = node("th", "", "time-label");
    label.scope = "row";
    label.append(node("b", row.code || "·"), node("time", row.start), node("time", row.end));
    tr.append(label);
    for (const [col, day] of weekDays.entries()) {
      const cell = columns[col][index];
      if (cell.first !== index) continue;
      const td = tr.insertCell();
      td.dataset.day = day;
      if (day === now.day) td.classList.add("today");
      if (cell.lessons.length) {
        td.rowSpan = cell.last - index + 1;
        td.classList.add("occupied");
        td.append(...cell.lessons.map(slot => lessonCard(slot, cell, rows, data)));
      } else if (cards.size) {
        const add = button("", () => openEditor(day, null, null, row), "empty-slot");
        add.title = "新增 " + dayLabel(day) + " " + timeRange(row) + " 的課程";
        add.setAttribute("aria-label", add.title);
        // Keyboard users can add any time through the day headings and the editor.
        add.tabIndex = -1;
        td.append(add);
      }
    }
  }
  grid.replaceChildren(head, body);
  const missing = root.querySelector("#unscheduled");
  const ids = [...cards.keys()].filter(id => !meetings.some(m => m.course === id));
  missing.hidden = !ids.length;
  missing.querySelector("div").replaceChildren(...ids.map(id => {
    const add = button("＋ " + title(id), () => openEditor(now.day, null, id));
    add.style.setProperty("--accent", colors.colorFor("e3:" + id));
    return add;
  }));
}

function initDensity() {
  const key = "e3:week-size:" + root.dataset.key;
  const switches = root.querySelectorAll("[data-density]");
  function apply(value) {
    root.classList.toggle("compact-week", value === "compact");
    for (const el of switches) el.setAttribute("aria-pressed", String(el.dataset.density === value));
  }
  let mode;
  try { mode = (globalThis.e3Preferences || localStorage).getItem(key); } catch {}
  // Fit the week across a phone even after rotating or collapsing the sidebar.
  // A student's explicit density choice always takes precedence.
  let sizing;
  if (mode === "compact" || mode === "normal") apply(mode);
  else {
    const fit = () => apply(root.clientWidth <= 680 ? "compact" : "normal");
    fit();
    sizing = new ResizeObserver(fit);
    sizing.observe(root);
  }
  for (const el of switches) el.addEventListener("click", () => {
    sizing?.disconnect();
    apply(el.dataset.density);
    try { (globalThis.e3Preferences || localStorage).setItem(key, el.dataset.density); } catch {}
  });
}

initDensity();
const select = root.querySelector("[data-course-semester]");
if (select) {
  const term = select.value;
  select.addEventListener("change", () => {
    const url = new URL(location.href);
    url.searchParams.set("semester", select.value);
    location.assign(url);
  });
  const ctx = {
    config: { onboardingKey: root.dataset.key }, currentSemesterFilters: [term], currentViewMode: "overview",
    courseAccent: colors.colorFor, showToast: message => { root.querySelector("#weekStatus").textContent = message; },
  };
  const sync = courseShortcuts(ctx, root, {
    drawTable, weekly: signal => readDesk(root.dataset.studentApi, term, { panel: "weekly" }, signal),
  });
  sync(term);
} else {
  drawTable({ cards: new Map(), meetings: [], now: {} });
}
