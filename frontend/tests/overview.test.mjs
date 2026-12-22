import { fileKind, materialGroups } from "../assignments/static/js/course-resources.js";
import assert from "node:assert/strict";
import { test } from "node:test";
import { courseName, deskItems, dateLabel } from "../assignments/static/js/workbench/overview.js";
import { createUnreadUpdater } from "../assignments/static/js/course-message-unread.js";

import { validSlot, courseOrder, mergeMeetings } from "../assignments/static/js/workbench/course-shortcuts.js";
import { courseTarget } from "../assignments/static/js/course-links.js";
import { slotText } from "../assignments/static/js/course-directory.js";
import { classCountdown, schoolDay, weekDays, weekRows, dayCells, shortTitle } from "../assignments/static/js/workbench/week-grid.js";
import { isStandardLayout, readLayout } from "../assignments/static/js/workbench/home-layout.js";
import { localAssignment } from "../assignments/static/js/desk-find.js";
import { selectionError } from "../assignments/static/js/workbench/submission.js";
import { compareNames, zipDirectory, submissionReview } from "../assignments/static/js/workbench/zip-check.js";

test("layout restores the chosen order and width, adding new sections and rejecting invalid entries", () => {
  const ids = ["banner", "agenda", "today", "courses", "messages"];
  const result = readLayout(ids, [{id:"today", span:3}, {id:"agenda", span:8, off:true}, null,
    {id:"today", span:6}, {id:"unknown"}, {id:"banner", span:4, off:"false"}]);
  assert.deepEqual(result.map(t => t.id), ["today", "agenda", "banner", "courses", "messages"]);
  assert.deepEqual(result.map(t => t.span), [3,4,4,2,4]);
  assert.deepEqual(result.map(t => t.off), [false,true,false,false,false]);
  assert.deepEqual(readLayout(ids, {}), readLayout(ids, ids.map(id => ({ id, off:true }))));
  assert.deepEqual(readLayout(["agenda"], result), [{id:"agenda", span:4, off:false}]);
});

test("default home places announcements at task width and preserves customized layouts", () => {
  const layout = readLayout(["banner", "agenda", "today", "courses", "messages"]);
  assert.equal(isStandardLayout(layout), true);
  assert.equal(layout.at(-1).span, layout[1].span);
  layout.at(-1).span = 2;
  assert.equal(isStandardLayout(layout, 2), true);
  layout[1].off = true;
  assert.equal(isStandardLayout(layout, 2), false);
  layout[1].off = false;
  assert.equal(isStandardLayout(layout.reverse(), 2), false);
});

test("weekday grid keeps empty periods, merged classes, nonstandard meetings and collisions", () => {
  const periods = [["1","08:00","08:50"], ["2","09:00","09:50"], ["3","10:10","11:00"]];
  const meetings = [{start:"08:00",end:"09:50"}, {start:"09:00",end:"09:30"}, {start:"09:50",end:"10:10"}];
  assert.deepEqual(weekDays, [1,2,3,4,5]);
  assert.deepEqual([0,1,2,3,4,5,6].map(schoolDay), [1,1,2,3,4,5,1]);
  assert.equal(weekRows(periods, []).length, 3);
  const cells = dayCells(weekRows(periods, meetings), meetings);
  assert.equal(cells.length, 4);
  assert.equal(cells[0], cells[1]);
  assert.equal(cells[0].lessons.length, 2);
  assert.equal(cells[2].lessons[0].start, "09:50");
  assert.equal(cells[3].lessons.length, 0);
  assert.equal(shortTitle("視訊壓縮 Video Compression"), "視訊壓縮");
  assert.equal(shortTitle("Data Structures"), "Data Structures");
});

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

test("timetable updates preserve local overrides, deletions and missing courses", () => {
  const old = { course: "11", day: 1, start: "09:00", end: "09:50", room: "EC", automatic: true };
  const local = { ...old, day: 4, room: "Online", automatic: false };
  const other = { ...old, course: "12" };
  const changed = { ...old, start: "08:00", room: "Lab" };
  const updates = new Map([["11", [changed, changed, { ...old, day: 4 }, { ...old, day: 3 }, { ...old, day: 9 }]]]);
  const next = mergeMeetings([old, local, other], updates, ["11|3|09:00|09:50"]);
  assert.deepEqual(next, [local, other, changed]);
  assert.deepEqual(mergeMeetings(next, updates, ["11|3|09:00|09:50"]), next);
});

test("weekly classes keep current and upcoming lessons before pins using Taipei boundaries", () => {
  const slot = { course: "12", day: 1, start: "12:00", end: "13:00", room: "A" };
  assert.ok(validSlot(slot));
  const saturday = Date.parse("2026-12-26T12:15:00+08:00") / 1000;
  assert.equal(courseOrder(["12"], [], [{ ...slot, day: 6 }], saturday)[0].slot, undefined);
  for (const invalid of [null, { day: 7 }, { start: "1:00" }, { end: "24:00" }, { end: "12:00" }, { room: 1 }])
    assert.equal(validSlot(invalid && { ...slot, ...invalid }), false);
  const slots = [slot, { ...slot, course: "11", start: "14:00", end: "15:00" },
    { ...slot, course: "14", day: 2 }];
  const order = when => courseOrder(["14", "11", "12", "13"], ["13"], slots, when);
  assert.deepEqual(order(now).map(r => r.id), ["12", "11", "13", "14"]);
  assert.ok(order(now)[0].active);
  assert.deepEqual(order(now+3600).map(r => r.id), ["11", "13", "14", "12"]);
  assert.equal(order(now+3600)[0].active, false);
  assert.equal(order(midnight)[0].id, "14");
});

test("local ZIP check distinguishes nested paths, missing files, capitalization and empty files", () => {
  const names = new Map([["HW4/main.py", 22], ["test.txt", 0], ["hello.txt", 1]]);
  assert.deepEqual(compareNames(names, "main.py, README.md, Hello.txt"), [
    "路徑不同　HW4/main.py → main.py", "未找到　README.md", "大小寫不同　hello.txt → Hello.txt", "空檔案　test.txt",
  ]);
  assert.deepEqual(compareNames(new Map([["main.py", 22]]), "main.py"), []);
  assert.match(compareNames(new Map([["a/b", 10]]), "")[0], /資料夾/);
});

test("reads the ZIP directory without unpacking any contents, rejects invalid or unsupported formats", async () => {
  const name = Buffer.from("作業.py");
  const entry = Buffer.alloc(46);
  entry.writeUInt32LE(0x02014b50);
  entry.writeUInt16LE(name.length, 28);
  entry.writeUInt32LE(5, 24);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50);
  end.writeUInt16LE(1, 8);
  end.writeUInt16LE(1, 10);
  end.writeUInt32LE(entry.length + name.length, 12);
  end.writeUInt32LE(80, 16);
  const archive = () => new Blob([Buffer.alloc(80), entry, name, end]);
  assert.equal((await zipDirectory(archive())).get("作業.py"), 5);
  const zip = Object.assign(archive(), { name: "homework.ZIP" });
  const result = await submissionReview([zip], "交 main.py、README.md");
  assert.deepEqual(result.archives[0].paths, ["作業.py"]);
  assert.ok(result.notes.some(note => note.includes("main.py")));
  const invalid = Object.assign(new Blob(["invalid"]), { name: "broken.zip" });
  assert.match((await submissionReview([invalid])).notes[0], /無法讀取/);
  await assert.rejects(zipDirectory(new Blob(["invalid"])), /ZIP/);
  entry.writeUInt16LE(1, 8);
  await assert.rejects(zipDirectory(archive()), /ZIP/);
  entry.writeUInt16LE(0, 8);
  entry.writeUInt16LE(1500, 28);
  await assert.rejects(zipDirectory(archive()), /ZIP/);
});

test("announcement links and file origins keep the assignment on site", () => {
  const url = "https://e3p.nycu.edu.tw/mod/assign/view.php?id=259048";
  assert.equal(localAssignment(url + "&sesskey=private", "115-1"), "/?semester=115-1#assignment-259048");
  assert.equal(localAssignment(url + "&id=2", "115-1"), "");
  assert.equal(localAssignment(url.replace("e3p.nycu.edu.tw", "example.org"), "115-1"), "");
  assert.equal(localAssignment(url.replace("assign", "quiz"), "115-1"), "");
});

test("submission selection checks file and text before upload", () => {
  const rules = { count: 2, size: 10, total: 15, types: ".pdf, .zip" };
  const file = { name: "Report.PDF", size: 9 };
  assert.equal(selectionError(rules, [file], ""), "");
  assert.equal(selectionError(rules, [], "心得"), "");
  assert.ok(selectionError(rules, [], " "));
  assert.ok(selectionError(rules, [file, { ...file, name: "report.pdf", size: 1 }], ""));
  assert.ok(selectionError(rules, [file, { ...file, name: "other.zip" }], ""));
  assert.ok(selectionError(rules, [{ ...file, name: "file.exe" }], ""));
  assert.ok(selectionError({ ...rules, existing_files: true }, [], "需補檔案"));
});

test("Course materials retain source order and search across folder, title and filename", () => {
  const slides = { section: "教材", section_index: 1, title: "導論", filename: "Week1.PPTX" };
  const guide = { section: "教材", section_index: 2, folder: "Lab", title: "Guide.pdf" };
  const items = [slides, guide];
  assert.deepEqual(materialGroups(items).map(g => g.items), [[slides], [guide]]);
  assert.deepEqual(materialGroups(items, "導論 week１")[0].items, [slides]);
  assert.deepEqual(materialGroups(items, "LAB pdf")[0].items, [guide]);
  assert.deepEqual(materialGroups(items, "Lab pptx"), []);
  assert.deepEqual(fileKind(slides), { kind: "slides", label: "PPTX" });
  assert.equal(fileKind({ title: "test.zip" }).kind, "archive");
  assert.equal(fileKind({ type: "公告", title: "test.zip" }).kind, "news");
  assert.equal(fileKind({ url: "https://example.com/" }).kind, "link");
  assert.equal(fileKind({ type: "link", title: "video.pdf" }).kind, "link");
});

test("direct course links preserve workspace filters and use the selected semester", () => {
  const base = "https://example.com/?semester=115-1";
  assert.equal(courseTarget("tasks", "102", "114-2", base), "https://example.com/?semester=114-2#course-102-tasks");
  const mail = new URL(courseTarget("mail", 102, "114-2", base + "&tab=mail"));
  assert.equal(mail.searchParams.get("course"), "102");
  assert.equal(mail.searchParams.get("tab"), "mail");
  assert.equal(mail.searchParams.get("semester"), "114-2");
  for (const invalid of ["custom", "0", "13-tasks", "-2"]) assert.equal(courseTarget("grades", invalid, "115-1", base), null);
  assert.equal(courseTarget("constructor", 102, "115-1", base), null);
  assert.equal(courseTarget("materials", 102, "", base), null);
});

test("class countdown respects start, end, weekday, and semester boundaries", () => {
  const lesson = { day: 2, start:"09:00", end:"10:50", room:"EC122" };
  const label = (time, day = 2) => classCountdown(lesson, { time, day });
  assert.equal(label("07:59"), "");
  assert.equal(label("08:00"), "60 分鐘後上課");
  assert.equal(label("09:00"), "還有 110 分鐘下課");
  assert.equal(label("10:49"), "還有 1 分鐘下課");
  assert.equal(label("10:50"), "");
  assert.equal(label("10:20", 3), "");
  const now = { day:2, time:"09:10" };
  assert.equal(slotText([lesson], now, true), "還有 100 分鐘下課 · 09:00–10:50 · EC122");
  assert.equal(slotText([lesson], now, false), "週二 09:00");
});
