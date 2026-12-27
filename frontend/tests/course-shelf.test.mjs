import assert from "node:assert/strict";
import test from "node:test";
import { taskGroups, nextLabel, selectCourses, readingGroups } from "../assignments/static/js/course-shelf.js";

test("course cards use effective deadlines, excluding ignored, late and graded work from pending", () => {
  const tasks = [
    {due_ts:0}, {due_ts:99}, {due_ts:101,ignored:true}, {due_ts:105},
    {due_ts:100}, {due_ts:110,grade_text:"0 / 100"}, {due_ts:101,personal_due:true}, {due_ts:99,completed:true},
  ];
  const groups = taskGroups(tasks,100);
  assert.deepEqual(groups.pending,[tasks[6],tasks[3],tasks[0]]);
  assert.deepEqual(groups.late,[tasks[4],tasks[1]]);
  assert.deepEqual(groups.done,[tasks[5],tasks[7]]);
  assert.deepEqual(groups.ignored,[tasks[2]]);
});

test("course deadlines use Taipei midnight, including across year boundaries", () => {
  const now = Date.parse("2026-12-31T15:59:00Z")/1000;
  assert.equal(nextLabel(now,now),"今天 23:59");
  assert.equal(nextLabel(now+60,now),"明天 00:00");
  assert.equal(nextLabel(now+86460,now),"1/2 00:00");
  assert.equal(nextLabel(null,now),"無截止日期");
});

test("course filters compose with bilingual search and pin order without changing the source", () => {
  const courses = [
    {id:1,code:"123456",title:"資料結構 Data Structures",unread:2,groups:taskGroups([])},
    {id:2,code:"000001",title:"資料庫 Database",unread:0,groups:taskGroups([{}])},
  ];
  const ids = (filter,q="")=>selectCourses(courses,filter,q,new Set(["2"])).map(c=>c.id);
  assert.deepEqual(ids("all","資料"),[2,1]);
  assert.deepEqual(ids("all","dataStR"),[1]);
  assert.deepEqual(ids("pending","０００００１"),[2]);
  assert.deepEqual(ids("pins"),[2]);
  assert.deepEqual(ids("unread"),[1]);
  assert.deepEqual(ids("unread","資料庫"),[]);
  assert.equal(courses[0].id,1);
});

test("course overview gives the last opened file priority, then bookmarks, then recent files", () => {
  const items = [1,2,3,4,5].map(ref => ({ref,modified:ref}));
  const all = {last:3,saved:new Set([1,2,3,4,5])};
  assert.deepEqual(readingGroups(items,all,true), {
    previous:items[2],pinned:[items[0],items[1]],recent:[],
  });
  assert.deepEqual(readingGroups(items,all,false).pinned,[items[0],items[1],items[3],items[4]]);
  assert.deepEqual(readingGroups(items,{last:3,saved:new Set([3])},true).recent,[items[4],items[3]]);
  assert.deepEqual(readingGroups(items,{last:6,saved:new Set()},true).recent,[items[4],items[3],items[2]]);
  assert.equal(items[0].ref,1);
});
