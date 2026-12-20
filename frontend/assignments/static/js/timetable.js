import { courseShortcuts } from "./workbench/course-shortcuts.js";
import { createCourseColorRegistry } from "./workbench/course-colors.js";
import { button, node, readDesk } from "./workbench/student-desk.js";

const root = document.getElementById("weeklyPage");
const weekdays = "日一二三四五六";
const colors = createCourseColorRegistry();

function drawTable({ cards, meetings, now, title, openEditor }) {
  const grid = root.querySelector("#weekGrid");
  const days = [1, 2, 3, 4, 5, 6, 0].filter(day => (day > 0 && day < 6) || meetings.some(m => m.day === day));
  const starts = [...new Set(meetings.map(m => m.start))];
  colors.ensure([...cards.keys()].map(id => "e3:" + id));
  grid.style.setProperty("--days", days.length);
  grid.style.setProperty("--rows", Math.max(1, starts.length));
  grid.replaceChildren();
  for (const [index, time] of starts.entries()) {
    const label = node("time", time, "time-label");
    label.style.gridRow = index + 2;
    grid.append(label);
  }
  for (const [column, day] of days.entries()) {
    const slots = meetings.filter(m => m.day === day);
    const heading = button("週" + weekdays[day] + (slots.length ? "" : " ＋"), () => openEditor(day), "day-heading");
    heading.setAttribute("aria-label", "編輯週" + weekdays[day] + "的課程");
    if (day === now.day) heading.setAttribute("aria-current", "date");
    heading.style.gridColumn = column + 2;
    grid.append(heading);

    for (const start of new Set(slots.map(s => s.start))) {
      const cell = node("div", "", "time-cell");
      cell.style.gridColumn = column + 2;
      cell.style.gridRow = starts.indexOf(start) + 2;
      for (const slot of slots.filter(s => s.start === start)) {
        const entry = button("", () => openEditor(day, slot), "timetable-entry");
        entry.style.setProperty("--accent", colors.colorFor("e3:" + slot.course));
        entry.append(node("time", slot.start + " – " + slot.end), node("strong", title(slot.course)));
        if (slot.room) entry.append(node("span", slot.room));
        if (slots.some(s => s !== slot && s.start < slot.end && s.end > slot.start)) {
          entry.append(node("small", "時間重疊"));
        } else if (day === now.day && slot.start <= now.time && now.time < slot.end) {
          entry.append(node("small", "上課中", "in-session"));
        }
        cell.append(entry);
      }
      grid.append(cell);
    }
  }
  const missing = root.querySelector("#unscheduled");
  const ids = [...cards.keys()].filter(id => !meetings.some(m => m.course === id));
  missing.hidden = !ids.length;
  missing.querySelector("div").replaceChildren(...ids.map(id => {
    const add = button("＋ " + title(id), () => openEditor(now.day, null, id));
    add.style.setProperty("--accent", colors.colorFor("e3:" + id));
    return add;
  }));
}

if (root) {
  const select = root.querySelector("[data-course-semester]");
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
}
