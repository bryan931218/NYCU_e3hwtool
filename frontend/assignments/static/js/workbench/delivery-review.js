import { adjacentCalendarDay } from "./deadline-calendar.js";
import { localAssignment } from "../desk-find.js";

const draft = item => /草稿|draft/i.test(item.row.dataset.submission || "");

// Use the same effective deadlines and ignored items as the agenda, independently of its search and tabs.
export function reviewItems(items, term, today, wholeTerm) {
  const start = adjacentCalendarDay(today, -1), end = adjacentCalendarDay(today, 6);
  const result = new Map();
  const now = Date.now()/1000;
  for (const item of items) {
    const data = item.row?.dataset;
    if (!data || !term || data.semester !== term || term === "custom" || item.status === "graded" ||
        !localAssignment(item.url, term) || !(Number(data.courseId) > 0)) continue;
    const date = item.deadline;
    const day = date?.time === "00:00" && item.dueTs % 60 === 0 ? adjacentCalendarDay(date.day, -1) : date?.day;
    if (!wholeTerm && !draft(item) && (!day || day < start || day > end)) continue;
    const module = Number(new URL(item.url).searchParams.get("id"));
    if (!result.has(module)) result.set(module, item);
  }
  return [...result.values()].sort((a, b) => Number(draft(b)) - Number(draft(a)) ||
    Number(a.status === "completed") - Number(b.status === "completed") ||
    Math.abs(a.dueTs - now) - Math.abs(b.dueTs - now));
}

// Never infer a receipt from uploaded files, grade, a cached badge or a group member's submission.
export function reviewOutcome(data) {
  const state = data?.state;
  const label = state ? "" : String(data?.status || "").trim();
  if (data?.requires_confirmation) return ["attention", "小組待你確認"];
  if (state === "draft" || /^(草稿(，尚未送出)?|draft( \(not submitted\))?)$/i.test(label)) return ["attention", "草稿未送出"];
  if (state === "reopened" || /^(重新開放|reopened)$/i.test(label)) return ["attention", "請確認是否重交"];
  if (state === "new" || /^(尚未提交|尚未繳交|未繳交|no submission|not submitted)$/i.test(label)) return ["attention", "尚未送出"];
  if (state === "submitted" || /^(已正式提交|已繳交|已提交|submitted for grading)$/i.test(label)) {
    return ["sent", data.team ? "小組已送出" : "已正式送出"];
  }
  return ["unknown", "未核實"];
}

export function deadlineNotice(context) {
  const evidence = Object.values(context?.groups || {}).flat().filter(entry => entry.evidence);
  if (evidence.some(entry => entry.conditional)) return "期限可能因班別或組別而異";
  return evidence.length ? "期限可能異動，請核對原文" : "";
}
