import test from 'node:test';
import assert from 'node:assert/strict';
import {filterFiles, groupFiles, safeLibraryLink} from '../assignments/static/js/course-files.js';

const items = [
  {id: '1', title: 'HW 2', filename: 'format.pdf', course_id: 42, course_title: '作業系統', type: 'pdf', origins: [{kind: 'assignment', title: 'HW2 規格'}, {kind: 'announcements', title: '報告格式更新'}]},
  {id: '2', title: 'HW 10', filename: 'slides.pptx', course_id: 42, course_title: '作業系統', type: 'slides', origins: [{kind: 'course', title: '教材'}]},
  {id: '3', title: '參考資料', filename: '', course_id: 43, course_title: '計算機網路', type: 'link', origins: [{kind: 'mail', title: '期末參考連結'}]},
];

test('course, source, type and multi-word search combine without mutating data', () => {
  assert.deepEqual(filterFiles(items, {course: '42', source: 'announcements', type: 'pdf', query: '報告 FORMAT'}).map(item => item.id), ['1']);
  assert.deepEqual(filterFiles(items, {source: 'mail'}).map(item => item.id), ['3']);
  assert.equal(filterFiles(items, {course: '43', type: 'pdf'}).length, 0);
  assert.equal(items[0].id, '1');
});
test('numeric-aware filename sorting and whitespace-only search', () => {
  assert.deepEqual(filterFiles(items.slice(0, 2), {sort: 'name', query: '  '}).map(item => item.title), ['HW 2', 'HW 10']);
});
test('full-width homework numbers and separators search consistently', () => {
  assert.deepEqual(filterFiles(items, {query: 'ＨＷ－２'}).map(item => item.id), ['1']);
  assert.deepEqual(filterFiles(items, {query: '期末 參考'}).map(item => item.id), ['3']);
});
test('course groups retain catalog order and never merge equal course names', () => {
  const courses = [{id: 43, title: 'Same'}, {id: 42, title: 'Same'}, {id: 44, title: 'Empty'}];
  const groups = groupFiles(items, courses);
  assert.deepEqual(groups.map(group => group.id), [43, 42]);
  assert.deepEqual(groups.map(group => group.items.length), [1, 2]);
});
test('safe links reject active protocols, credential URLs and session-token queries', () => {
  for (const url of ['javascript:alert(1)', 'http://example.test/a', '//example.test/a', 'https://user:pass@example.test', 'https://[invalid', 'https://example.test/a?MoodleSession=x', 'https://example.test/a?token=']) {
    assert.equal(safeLibraryLink(url), '');
  }
  assert.equal(safeLibraryLink('https://example.test/a.pdf'), 'https://example.test/a.pdf');
});
test('only same-site course message deep links are allowed as relative source URLs', () => {
  assert.equal(safeLibraryLink('/courses/messages?semester=115-1&item=42:7', {origin: true}), '/courses/messages?semester=115-1&item=42:7');
  for (const url of ['/admin/traffic', '//evil.test/courses/messages?', '/courses/messages/../login?', '/courses/messages\\?evil']) {
    assert.equal(safeLibraryLink(url, {origin: true}), '');
  }
});

test('recent files use a rolling week and combine with course, source and text filters', () => {
  const now = 1800000000;
  const week = 7 * 86400;
  const updated = [now, now-week+1, now-1, now-week, now+1, undefined].map((updated_ts, i) =>
    ({...items[i%3], updated_ts, id: String(i)}));
  const options = {now, recent:true};
  assert.deepEqual(filterFiles(updated, options).map(x => x.id).sort(), ['0', '1', '2']);
  assert.deepEqual(filterFiles(updated, {...options, course:'42', source:'course', query:'slides'}).map(x => x.id), ['1']);
  assert.equal(filterFiles(updated).length, 6);
});
