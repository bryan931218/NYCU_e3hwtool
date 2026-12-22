export const weekDays = [1, 2, 3, 4, 5];
export const schoolDay = day => weekDays.includes(day) ? day : weekDays[0];
const overlaps = (a, b) => a.start < b.end && a.end > b.start;

export function weekRows(periods, meetings) {
  const rows = periods.map(([code, start, end]) => ({ code, start, end }));
  // Keep custom classes entirely outside campus periods visible, including short breaks.
  const extra = [];
  for (const m of meetings) {
    if (rows.some(row => overlaps(row, m))) continue;
    const previous = extra.at(-1);
    if (previous && overlaps(previous, m)) {
      previous.end = previous.end > m.end ? previous.end : m.end;
    } else extra.push({ code: "", start: m.start, end: m.end });
  }
  return rows.concat(extra).sort((a, b) => a.start.localeCompare(b.start));
}

// A single table cell spans consecutive periods. Stack meetings sharing a cell
// and distinguish an actual conflict from two short meetings in one period.
export function dayCells(rows, meetings) {
  const cells = rows.map((_, i) => ({ first: i, last: i, lessons: [] }));
  for (const meeting of meetings) {
    const first = rows.findIndex(row => overlaps(row, meeting));
    const last = rows.findLastIndex(row => overlaps(row, meeting));
    if (first === -1) continue;
    const cell = cells[first];
    cell.lessons.push(meeting);
    cell.last = Math.max(last, cell.last);
    for (let i = first + 1; i <= last; i++) cells[i] = cell;
  }
  return cells;
}

export function shortTitle(name) {
  const parts = name.match(/^(.+[\p{Script=Han}）)]|[\p{Script=Han}])\s+[A-Za-z][A-Za-z ]{2,}/u);
  return parts && /\p{Script=Han}/u.test(parts[1]) ? parts[1] : name;
}

const validTime = s => typeof s === "string" && /^(?:[01]\d|2[0-3]):[0-5]\d$/.test(s);
export function validSlot(slot) {
  return !!slot && typeof slot.course === "string" && /^\d+$/.test(slot.course)
    && Number.isInteger(slot.day) && slot.day >= 0 && slot.day <= 6
    && validTime(slot.start) && validTime(slot.end) && slot.end > slot.start
    && typeof slot.room === "string" && slot.room.length <= 40;
}

const minutes = value => Number(value.slice(0, 2)) * 60 + Number(value.slice(3));
export function classCountdown(slot, current) {
  if (slot.day !== current.day || slot.end <= current.time) return "";
  const active = slot.start <= current.time;
  const left = minutes(active ? slot.end : slot.start) - minutes(current.time);
  if (!active && left > 60) return "";
  return active ? "還有 " + left + " 分鐘下課" : left + " 分鐘後上課";
}
