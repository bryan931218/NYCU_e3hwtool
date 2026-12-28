import { test, beforeEach } from "node:test";
import assert from "node:assert/strict";
import { readingState, shelfKey, changeReading, clearHistory, historyLimit } from "../assignments/static/js/reading-store.js";
import { shelves } from "../assignments/static/js/workbench/home-reading.js";

const first = shelfKey("a", "115-1", 10);
const second = shelfKey("a", "115-1", 11);
const courses = [{course:10,key:first}, {course:11,key:second}];
const ref = id => String(id).padStart(24,"0");

beforeEach(() => {
  const store = new Map();
  globalThis.localStorage = {getItem:key=>store.get(key), setItem:(key,value)=>store.set(key,value)};
  globalThis.window = new EventTarget();
});

test("account bookmarks sync without sending history or requiring local storage", t => {
  const account = new Map();
  globalThis.e3Preferences = {getItem:key=>account.get(key), setItem:(key,value)=>account.set(key,value)};
  t.after(() => { delete globalThis.e3Preferences; });
  changeReading(first, ref(8), "open", 42);
  changeReading(first, ref(1), "save");
  assert.deepEqual(Object.keys(JSON.parse(account.get(first))), [ref(1)]);
  assert.equal(JSON.parse(localStorage.getItem(first)).saved, undefined);
  globalThis.localStorage = null;
  assert.deepEqual([...readingState(first).saved], [ref(1)]);
  assert.equal(readingState(first).recent.size, 0);
  assert.equal(changeReading(first, ref(1), "save"), true);
  assert.equal(account.get(first), "{}");
});

test("old outline bookmark and last opened are retained without inventing a date", () => {
  localStorage.setItem(first, JSON.stringify({saved:[ref(1),ref(2)],last:ref(1)}));
  assert.equal(shelves(courses).recent[0].at,0);
  assert.equal(changeReading(first,ref(2),"save"),true);
  assert.deepEqual([...readingState(first).saved],[ref(1)]);
  assert.equal(readingState(first).last,ref(1));
});

test("recent items deduplicate by course and reference, independently of bookmarks", () => {
  const writes = [];
  window.addEventListener("e3-reading", e => writes.push(e.detail.key));
  changeReading(first,ref(1),"save");
  assert.equal(shelves(courses).recent.length,0);
  changeReading(first,ref(1),"open",12);
  changeReading(first,ref(2),"open");
  changeReading(first,ref(1),"open");
  changeReading(second,ref(1),"open");
  assert.deepEqual(writes,[first,first,first,first,second]);
  assert.equal(readingState(first).last,ref(1));
  assert.equal(shelves(courses).recent.length,3);
  assert.equal(readingState(first).assignments.get(ref(1)),12);
  const other = shelfKey("b","115-1",10);
  const old = shelfKey("a","114-2",10);
  for (const key of [other, old]) changeReading(key,ref(8),"open");
  clearHistory([first,second]);
  assert.equal(shelves(courses).recent.length,0);
  assert.equal(shelves(courses).saved.length,1);
  assert.equal(readingState(other).last,ref(8));
  assert.equal(readingState(old).last,ref(8));
  assert.equal(readingState(first).assignments.get(ref(1)),12);
});

test("bounded history never loses an older bookmark and only stores validated references", () => {
  changeReading(first,ref(0),"save");
  for(let i=0;i<40;i++) changeReading(first,ref(i),"open",i+1);
  assert.equal(readingState(first).recent.size,historyLimit);
  assert.equal(readingState(first).assignments.size,historyLimit+1);
  assert.equal(shelves(courses).saved[0].ref,ref(0));
  assert.equal(changeReading(first,"https://example.invalid/?token=secret","save"),false);
  assert.doesNotMatch(localStorage.getItem(first), /secret|token|https/);
  localStorage.setItem(second, '{"last":[],"saved":["bad"],"recent":[null,{},["bad",1]]}');
  assert.equal(shelves(courses).recent.length,historyLimit);
  localStorage.setItem(first,"broken");
  assert.deepEqual(shelves(courses),{recent:[],saved:[]});
  localStorage.setItem = () => {throw Error("quota");};
  assert.equal(changeReading(first,ref(1),"save"),false);
});
