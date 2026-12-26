import { button, node } from "./student-desk.js";
import { adjacentCalendarDay, courseName } from "./deadline-calendar.js";
import { icon } from "../course-resources.js";

export function deadlineDay(item) {
  const when = item.deadline;
  if (!when) return "";
  return when.time === "00:00" && !["quiz", "exam"].includes(item.status) && item.dueTs % 60 === 0
    ? adjacentCalendarDay(when.day, -1) : when.day;
}

export function initWidgets(ctx, root, inspect, dateLabel) {
  const target = id => root.querySelector('[data-tile="' + id + '"]:not(.tile-off) .extra-content');
  let selected, scope;
  for (const b of root.querySelectorAll("[data-full-view]")) {
    b.addEventListener("click", () => {
      if (b.dataset.fullView === "calendar" && selected) {
        ctx.calendarSelectedDay = selected;
        ctx.calendarSelectedUid = "";
        ctx.calendarShowUndated = false;
      }
      ctx.setView(b.dataset.fullView);
      if (b.dataset.fullView === "calendar" && selected && ctx.deadlineCalendar) ctx.selectCalendarDay(selected);
      document.querySelector(".workspace-bar")?.scrollIntoView({ block: "start" });
    });
  }

  const task = (item, value) => {
    const row = button("", () => inspect(item));
    const text = node("span", item.title);
    text.append(node("small", courseName(item.course)));
    row.style.setProperty("--accent", ctx.courseAccent(item.courseKey));
    row.append(text, node("b", value), icon("right"));
    return row;
  };
  function populate(box, rows, empty) {
    const expanded = box.dataset.expanded === "true";
    const count = box.closest("[data-tile=deadlines]") ? 5 : 4;
    box.replaceChildren(...(rows.length ? rows.slice(0, expanded ? rows.length : count) : [node("p", empty)]));
    if (rows.length <= count) return;
    const unit = " 件";
    const more = button(expanded ? "收合 ↑" : "查看其餘 " + (rows.length - count) + unit + " ↓", () => {
      box.dataset.expanded = String(!expanded);
      populate(box, rows, empty);
      box.lastElementChild.focus({ preventScroll: true });
    }, "widget-more");
    more.setAttribute("aria-expanded", String(expanded));
    box.append(more);
  }

  return (items, today, now) => {
    const exams = target("exams");
    if (exams) {
      const upcoming = items.filter(i => i.status === "quiz" || (i.status === "exam" &&
        (i.deadline.time === "全天" ? i.deadline.day >= today : i.dueTs >= now)));
      populate(exams, upcoming.map(i => task(i, (i.quiz ? "測驗截止" : "考試") + "\n" + dateLabel(i, today))),
        "目前沒有已同步的考試或測驗期限。");
    }
    const scores = target("scores");
    if (scores) {
      const graded = items.filter(i => i.row && i.status === "graded").reverse();
      populate(scores, graded.map(i => task(i,
        i.row.querySelector(".assignment-grade-inline:not(.empty) .assignment-grade-inline-text")?.textContent.trim() || "已評分")),
        "這學期尚無已評分的作業。");
    }
    const deadlines = target("deadlines");
    if (deadlines) {
      const pending = items.filter(i => i.row && i.status === "pending" && i.deadline);
      const rows = pending.map((item, index) => {
        const day = deadlineDay(item);
        const label = dateLabel(item, today);
        const row = task(item, label.split(" ").at(-1));
        row.classList.add("deadline-entry");
        if (!index || deadlineDay(pending[index - 1]) !== day) {
          const heading = node("time");
          const weekday = new Date(day+"T12:00Z").getUTCDay();
          const relative = day === today ? "今天" : day === adjacentCalendarDay(today,1) ? "明天" : "週"+"日一二三四五六"[weekday];
          heading.append(node("strong",Number(day.slice(5,7))+"/"+Number(day.slice(-2))),node("em",relative));
          heading.dateTime = day;
          row.prepend(heading);
        }
        if (day <= today) row.classList.add("due-now");
        return row;
      });
      populate(deadlines, rows, "目前沒有已設定期限的待交項目。");
    }
    const month = target("month");
    if (!month) return;
    const semester = ctx.currentSemesterFilters.join(",");
    const byDay = new Map();
    for (const item of items) {
      const day = deadlineDay(item);
      if (!day) continue;
      if (!byDay.has(day)) byDay.set(day, []);
      byDay.get(day).push(item);
    }
    if (scope !== semester) {
      scope = semester;
      const dates = [...byDay.keys()];
      selected = dates.some(d => d.startsWith(today.slice(0, 7))) ? today :
        dates.find(d => d >= today) || dates.at(-1) || today;
    }
    function display(day, focus) {
      selected = day;
      const panel = node("section", "", "mini-calendar");
      panel.dataset.month = day.slice(5,7);
      const bar = node("div","","mini-toolbar");
      const label = node("strong");
      const artwork = document.querySelector("#viewCalendar .calendar-landscape");
      if (artwork) label.append(artwork.cloneNode(true));
      label.append(node("small",day.slice(0,4)+" 年"),node("span",Number(day.slice(5,7))+" 月"));
      const control = (name, text, action) => {
        const b = button(text, () => display(action(), name));
        b.setAttribute("aria-label", name);
        b.dataset.move = name;
        return b;
      };
      bar.append(label, control("今天", "今天", () => today),
        control("上個月", "‹", () => changeMonth(day, -1)), control("下個月", "›", () => changeMonth(day, 1)));
      const grid = node("div", "", "mini-days");
      for (const name of "一二三四五六日") grid.append(node("span", name));
      const first = day.slice(0, 8) + "01";
      const offset = (new Date(first + "T12:00Z").getUTCDay() + 6) % 7;
      for (let i = 0; i < 42; i++) {
        const key = adjacentCalendarDay(first, i - offset);
        const entries = byDay.get(key) || [];
        const cell = button(String(Number(key.slice(-2))), () => display(key, "date"));
        cell.classList.toggle("has-items",!!entries.length);
        cell.classList.toggle("outside", key.slice(0,7) !== day.slice(0,7));
        cell.setAttribute("aria-label", key + "，" + entries.length + " 件");
        cell.setAttribute("aria-pressed", String(day === key));
        if (key === today) cell.setAttribute("aria-current","date");
        const dots = node("i");
        for (const item of entries.slice(0,3)) {
          const dot = node("i");
          dot.style.background = ctx.courseAccent(item.courseKey);
          dots.append(dot);
        }
        cell.append(dots);
        grid.append(cell);
      }
      const daily = byDay.get(day) || [];
      const note = node("p", Number(day.slice(5,7)) + " 月 " + Number(day.slice(-2)) + " 日　" +
        (daily.length ? daily.length + " 件" : "沒有到期項目"));
      note.setAttribute("aria-live", "polite");
      panel.append(bar, grid, note);
      const events = node("div", "", "mini-events");
      for (const item of daily) {
        const status = { exam:"考試", quiz:"測驗", graded:"已評分", completed:"已完成", overdue:"逾期" }[item.status];
        const time = dateLabel(item, today).split(" ").at(-1);
        events.append(task(item, [status, time].filter(Boolean).join(" · ")));
      }
      if (daily.length) panel.append(events);
      month.replaceChildren(panel);
      if (focus) panel.querySelector(focus === "date" ? '[aria-pressed="true"]' : '[data-move="' + focus + '"]').focus({preventScroll:true});
    }
    display(selected);
  };
}

export function changeMonth(day, delta) {
  const date = new Date(day.slice(0, 8) + "01T12:00Z");
  date.setUTCMonth(date.getUTCMonth() + delta + 1, 0);
  date.setUTCDate(Math.min(date.getUTCDate(), Number(day.slice(-2))));
  return date.toISOString().slice(0,10);
}
