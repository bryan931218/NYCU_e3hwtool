import assert from "node:assert/strict";
import { test } from "node:test";
import { reviewItems, reviewOutcome, deadlineNotice } from "../assignments/static/js/workbench/delivery-review.js";
import { courseProgress, bookmarkUrl } from "../assignments/static/js/workbench/home-widgets.js";
import { isStandardLayout, readLayout } from "../assignments/static/js/workbench/home-layout.js";
import { deskItems } from "../assignments/static/js/workbench/overview.js";

test("new modules stay opt-in and retain customized positions and widths", () => {
  const ids = ["banner","agenda","today","courses","messages","links","scores","progress","exams"];
  const layout = readLayout(ids, readLayout(ids.slice(0, 5)));
  assert.ok(isStandardLayout(layout));
  assert.deepEqual(layout.filter(t => !t.off).map(t => t.id), ids.slice(0,5));
  const custom = readLayout(ids, [{ id:"scores", span:4 }, { id:"banner", span:2, off:true }]);
  assert.equal(custom[0].span, 4);
  assert.equal(custom[1].off, true);
  assert.ok(!isStandardLayout(custom));
  assert.deepEqual(readLayout(ids, custom), custom);
});

test("bookmark URLs support plain hostnames without accepting active schemes or credentials", () => {
  assert.equal(bookmarkUrl(" hackmd.io/notes "), "https://hackmd.io/notes");
  assert.equal(bookmarkUrl("https://drive.google.com/folder?a=b#id"), "https://drive.google.com/folder?a=b#id");
  for (const input of ["", "javascript:alert(1)", "data:text/html,hello", "http://example.org", "bad url",
    "https://account:secret@example.com", "file:///secret", "//example.com", "/foo", "a".repeat(2049)])
    assert.equal(bookmarkUrl(input), "", input);
});

test("live checks require explicit submission, with draft, group, session and unknown cases", () => {
  assert.deepEqual(reviewOutcome({ state:"submitted", team:true, requires_confirmation:true }), ["attention","小組待你確認"]);
  assert.deepEqual(reviewOutcome({ state:"submitted", team:true }), ["sent","小組已送出"]);
  assert.deepEqual(reviewOutcome({ state:"draft", file_count:1 }), ["attention","草稿未送出"]);
  for (const state of ["new","reopened"]) assert.equal(reviewOutcome({state})[0],"attention");
  for (const status of ["已繳交","Submitted for grading"]) assert.equal(reviewOutcome({status})[0],"sent");
  for (const status of ["尚未繳交","Draft (not submitted)"]) assert.equal(reviewOutcome({status})[0],"attention");
  for (const data of [null, {}, {file_count:1}, {status:"非本人已提交"}, {state:"other",status:"已繳交"}])
    assert.equal(reviewOutcome(data)[0],"unknown");
  assert.equal(deadlineNotice({groups:{mail:[{conditional:true}]}}), "");
  assert.match(deadlineNotice({groups:{announcements:[{evidence:true}]}}),/可能異動/);
  assert.match(deadlineNotice({groups:{mail:[{evidence:true,conditional:true}]}}),/班別/);
});

test("review and progress honor the agenda's semester, ignored rows, midnight, missing deadlines and drafts", () => {
  const term = "115-1", today = "2026-12-21";
  const row = (id, due, status, changes={}) => ({
    dataset:{uid:String(id),course:"資料結構",courseId:"101",semester:term,primaryStatus:status,hasDue:due?"1":"0",
      dueTs:Date.parse("2026-12-"+due+"+08:00")/1000,...changes},
    querySelector:()=>({getAttribute:()=>"https://e3p.nycu.edu.tw/mod/assign/view.php?id="+id}),
  });
  const rows = [row(1,"21T12:00","completed"),row(2,"21T18:00","graded"),row(3,"28T00:00","pending"),
    row(4,"28T00:01","pending"),row(5,null,"pending",{submission:"草稿"}),row(6,null,"pending"),
    row(7,"21T00:00","pending",{semester:"custom"}),row(8,"21T00:00","pending",{semester:"114-2"}),
    row(9,"21T00:00","pending"),row(10,"19T22:00","overdue")];
  const items = deskItems(rows,[term],new Set(["9"]),[],[],Date.parse(today)/1000);
  assert.deepEqual(reviewItems(items,term,today,false).map(i=>i.uid),["5","3","1"]);
  assert.equal(reviewItems(items,term,today,true).length,6);
  assert.deepEqual(courseProgress(items),[{key:"e3:101",course:"資料結構",total:7,done:2}]);
});
