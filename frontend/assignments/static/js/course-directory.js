import { icon } from "./course-resources.js";
import { weekDays, validSlot, classCountdown } from "./workbench/week-grid.js";

export function slotText(slots, now, current) {
  const today = current && slots.find(s => s.day === now.day && s.end > now.time);
  if (today) return [classCountdown(today, now) || "今天", today.start + "–" + today.end, today.room].filter(Boolean).join(" · ");
  return slots.map(s => "週" + "日一二三四五六"[s.day] + " " + s.start).join("　");
}

// Use the same account/semester-scoped data as the timetable. No extra E3 request.
export function mountDirectory(page, directory) {
  if (!page.dataset.key || !page.dataset.semester) return;
  const key = "e3:weekly:" + page.dataset.key + ":" + page.dataset.semester;
  const entries = [...directory.children];
  const message = document.createElement("p");
  message.setAttribute("role", "status");
  message.hidden = true;
  directory.before(message);
  let timer;
  function read() {
    const data = JSON.parse((globalThis.e3Preferences || localStorage).getItem(key) || "{}");
    if (!data || typeof data !== "object" || Array.isArray(data)) throw Error();
    return data;
  }
  function refresh() {
    clearTimeout(timer);
    if (document.hidden) return;
    let data;
    try { data = read(); } catch { return; }
    const pins = new Set(Array.isArray(data.pins) ? data.pins : []);
    const slots = (Array.isArray(data.slots) ? data.slots : []).filter(s => validSlot(s) && weekDays.includes(s.day))
      .sort((a,b) => a.day - b.day || a.start.localeCompare(b.start));
    const date = new Date(Date.now() + 8 * 3600000);
    const now = { day:date.getUTCDay(), time:date.toISOString().slice(11,16) };
    const current = page.dataset.currentTerm === "1";
    for (const card of entries) {
      const id = card.dataset.directoryId;
      const pinned = pins.has(id);
      const button = card.querySelector(".directory-pin");
      button.setAttribute("aria-pressed", String(pinned));
      button.title = (pinned ? "取消釘選 " : "釘選到首頁 ") + card.querySelector("strong").textContent;
      button.setAttribute("aria-label", button.title);
      const lessons = slots.filter(s => s.course === id);
      const note = card.querySelector(".directory-slot");
      note.textContent = slotText(lessons, now, current);
      note.hidden = !note.textContent;
      card.toggleAttribute("data-live", current && lessons.some(s => s.day === now.day && s.start <= now.time && s.end > now.time));
    }
    const sorted = [...entries].sort((a,b) => Number(pins.has(b.dataset.directoryId)) - Number(pins.has(a.dataset.directoryId)));
    if (sorted.some((el,i) => el !== directory.children[i])) {
      const focused = directory.contains(document.activeElement) && document.activeElement;
      directory.replaceChildren(...sorted);
      if (focused) focused.focus({ preventScroll:true });
    }
    if (slots.length && current) timer = setTimeout(refresh, 60050 - Date.now() % 60000);
  }
  for (const card of entries) {
    const pin = document.createElement("button");
    pin.type = "button";
    pin.className = "directory-pin";
    pin.append(icon("star"));
    pin.addEventListener("click", () => {
      try {
        const data = read();
        const id = card.dataset.directoryId;
        const pins = new Set(Array.isArray(data.pins) ? data.pins : []);
        if (pins.has(id)) pins.delete(id); else pins.add(id);
        (globalThis.e3Preferences || localStorage).setItem(key, JSON.stringify({ ...data, pins:[...pins] }));
        message.hidden = true;
        refresh();
        pin.scrollIntoView({ block:"nearest" });
      } catch {
        message.hidden = false;
        message.textContent = "無法儲存釘選，請稍後再試。";
      }
    });
    const note = document.createElement("small");
    note.className = "directory-slot";
    note.hidden = true;
    card.querySelector(".directory-title").after(pin, note);
  }
  window.addEventListener("storage", e => { if (e.key === key || !e.key) refresh(); });
  window.addEventListener("pageshow", refresh);
  document.addEventListener("visibilitychange", refresh);
  refresh();
}
