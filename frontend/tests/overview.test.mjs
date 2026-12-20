import assert from "node:assert/strict";
import { test } from "node:test";
import { courseName, deskItems, dateLabel } from "../assignments/static/js/workbench/overview.js";
import { createUnreadUpdater } from "../assignments/static/js/course-message-unread.js";

const now = Date.parse("2026-10-05T12:00:00+08:00") / 1000;
const midnight = now + 12 * 3600;
const row = (uid, attrs = {}) => ({
  dataset: { semester: "115-1", courseId: "42", course: "A", title: "HW", uid, hasDue: "1", dueTs: midnight, ...attrs },
  classList: { contains: () => true },
  querySelector: key => key.includes("e3-assignment") ?
    { getAttribute: () => "https://example.test/mod/assign/view.php?id=101" } : null,
});
const event = { id: "deadline:101", kind: "deadline", date: "2026-10-06T17:00:00+08:00",
  course_id: 42, course: "A", origin: { url: "https://example.test/new" } };

test("overview honors term, personal tasks and ignore regardless of the hidden list filter", () => {
  const data = deskItems([row("past", {semester: "114-2"}), row("mine", {semester: "custom", hasDue: "0"}),
    row("ignored"), row("late", {dueTs: now - 60}), row("late")], ["115-1"], new Set(["ignored"]), [], [], now);
  assert.deepEqual(data.map(i => i.uid), ["late", "mine"]);
  assert.equal(data[0].status, "overdue");
  assert.equal(dateLabel(data[1], "2026-10-05"), "無期限");
  assert.equal(courseName("【115上】 535650視訊壓縮 Video Compression"), "視訊壓縮 Video Compression");
});

test("Taipei midnight belongs to the previous task day but quizzes keep their actual close time", () => {
  const quiz = {id: 123, course_id: 42, course: "A", title: "Quiz", timeclose: midnight};
  const data = deskItems([row("1")], ["115-1"], new Set(), [], [quiz, {...quiz, id: 124, timeclose: now - 20}], now);
  assert.deepEqual(data.map(i => dateLabel(i, "2026-10-05")), ["今天 24:00", "明天 00:00"]);
  assert.equal(data[1].uid, "quiz:123");
});

test("course updates can reopen a deadline without replacing personal or completed work", () => {
  const data = deskItems([row("normal", {primaryStatus: "overdue", dueTs: now - 60}),
    row("personal", {personalDue: "1"}), row("done", {primaryStatus: "graded"})],
    ["115-1"], new Set(), [event, {...event, kind: "exam", id: "quiz:1", title: "期中考"}], [], now);
  assert.equal(data.find(item => item.uid === "normal").status, "pending");
  assert.equal(data.find(item => item.uid === "normal").deadline.time, "17:00");
  assert.equal(data.find(item => item.uid === "personal").dueTs, midnight);
  assert.equal(data.find(item => item.uid === "done").status, "graded");
  assert.equal(data.filter(i => i.status === "exam").length, 1);
});

test("inbox preview reuses the semester-scoped unread request", async () => {
  let url;
  const update = createUnreadUpdater("/unread?preview=1", () => "115-1", () => {},
    async endpoint => { url = endpoint; return {ok: true, json: async () => ({ok: true})}; });
  await update();
  assert.equal(url, "/unread?preview=1&semester=115-1");
});
