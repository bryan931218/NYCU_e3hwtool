import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import vm from 'node:vm';
import { semesterCourseTitles, register as registerCourses, initialize as initializeCoursePicker } from '../assignments/static/js/workbench/course-filter.js';
import { register as registerFilters, initialize as initializeFilters } from '../assignments/static/js/workbench/filter-state.js';
import { register as registerAssignments } from '../assignments/static/js/workbench/local-assignments.js';
import { register as registerProfile } from '../assignments/static/js/workbench/profile.js';
import { calendarAssignments, calendarEventsInRange, calendarPreviewEvents, register as registerDeadlineCalendar, taipeiDeadline, safeCalendarUrl, nextActionableAssignment, adjacentCalendarDay, withCourseSchedule } from '../assignments/static/js/workbench/deadline-calendar.js';
import { register as registerGoogleCalendar } from '../assignments/static/js/workbench/calendar.js';
import { register as registerInteractions, initializeMoreMenu } from '../assignments/static/js/workbench/interactions.js';
import { assignmentDeadlineFilter, register as registerWorkspaceFilters } from '../assignments/static/js/workbench/filters.js';
import { initialize as initializeAssignments } from '../assignments/static/js/workbench/local-assignments.js';
import { initialize as initializeSearch, isBrowserAutofilled } from '../assignments/static/js/workbench/search.js';
import { courseColorKey, createCourseColorRegistry, register as registerCourseColors } from '../assignments/static/js/workbench/course-colors.js';
import { initialize as initializeUsageEvents } from '../assignments/static/js/workbench/usage-events.js';
import { initialize as initializeCacheEvents } from '../assignments/static/js/workbench/cache-events.js';
import { register as registerCustomTodos } from '../assignments/static/js/workbench/custom-todo-notifications.js';
import { showScheduleEntry } from '../assignments/static/js/course-insights.js';

test('deadline shortcuts include Taipei calendar days and respect personal deadlines', () => {
  const seconds = value => Date.parse(value) / 1000;
  const deadline = value => ({ hasDue: '1', dueTs: seconds(value), originalDueTs: 0 });
  const now = seconds('2026-12-09T17:00:00Z');
  const today = assignmentDeadlineFilter('today', now);
  const week = assignmentDeadlineFilter('week', now);
  const undated = { hasDue: '0', dueTs: '9999999999' };
  assert.equal(today(deadline('2026-12-09T23:59:59+08:00')), false);
  assert.equal(today(deadline('2026-12-10T00:00:00+08:00')), true);
  assert.equal(today(deadline('2026-12-11T00:00:00+08:00')), false);
  assert.equal(week(deadline('2026-12-16T23:59:59+08:00')), true);
  assert.equal(week(deadline('2026-12-17T00:00:00+08:00')), false);
  assert.equal(week(undated), false);
  assert.equal(assignmentDeadlineFilter('undated', now)(undated), true);
});

test('more operations close on actions, outside click and Escape while keeping inner headings usable', () => {
  const handlers = {};
  let focus = 0;
  const menu = {open: true, contains: target => target.inside, querySelector: () => ({focus: () => focus++})};
  initializeMoreMenu({getElementById: () => menu, addEventListener: (name, handler) => handlers[name] = handler});
  handlers.click({target: {inside: true, closest: () => null}});
  assert.equal(menu.open, true);
  handlers.click({target: {inside: true, closest: () => ({})}});
  assert.equal(menu.open, false);
  menu.open = true;
  handlers.click({target: {inside: false}});
  assert.equal(menu.open, false);
  menu.open = true;
  handlers.keydown({key: 'Tab'});
  assert.equal(menu.open, true);
  handlers.keydown({key: 'Escape'});
  assert.equal(menu.open, false);
  assert.equal(focus, 1);
  handlers.keydown({key: 'Escape'});
  assert.equal(focus, 1);
  initializeMoreMenu({getElementById: () => null});
});

test('course center keeps same-day events in the upcoming list and reserves past or canceled dates for all dates', () => {
  const today = '2026-11-27';
  assert.equal(showScheduleEntry({ range: 'upcoming', day: today, cancelled: false, today }), true);
  assert.equal(showScheduleEntry({ range: 'upcoming', day: '2026-11-26', cancelled: false, today }), false);
  assert.equal(showScheduleEntry({ range: 'upcoming', day: '2026-11-28', cancelled: true, today }), false);
  assert.equal(showScheduleEntry({ range: 'all', day: '', cancelled: true, today }), true);
  assert.equal(showScheduleEntry({ range: 'all', day: today, cancelled: false, today, course: '42', selectedCourse: '43' }), false);
  assert.equal(showScheduleEntry({ range: 'upcoming', day: today, cancelled: false, today, course: '42', selectedCourse: '42' }), true);
});

test('calendar uses the course deadline once, preserves a manually chosen deadline, and adds exams', () => {
  const old = { uid: 'assignment', title: 'HW4', course: '資料結構', url: '/mod/assign/view.php?id=31', status: 'pending',
    deadline: { day: '2026-12-07' }, dueTs: 1, row: { dataset: { courseId: '42', personalDue: '0' } } };
  const exam = { id: 'final', kind: 'final', course: '資料結構', course_id: 42, origin: { url: 'https://example.test' },
    date: '2026-12-03', title: '期末考' };
  const change = { ...exam, id: 'deadline:31', kind: 'deadline', date: '2026-12-10T23:59:00+08:00' };
  const scheduled = withCourseSchedule([old], [exam, change], '');
  assert.deepEqual(scheduled.map(item => [item.uid, item.deadline.day, item.deadline.time]),
    [['course-event:42:final', '2026-12-03', '全天'], ['assignment', '2026-12-10', '23:59']]);
  old.row.dataset.personalDue = '1';
  assert.equal(withCourseSchedule([old], [change], '')[0].deadline.day, '2026-12-07');
  assert.deepEqual(withCourseSchedule([], [exam], '其他課程'), []);
});

test('calendar event source processes only visible days, including adjacent month cells, with an exclusive end', () => {
  const items = ['2025-10-01','2026-09-28','2026-10-05','2026-11-01','2026-11-02'].map((day,index) => ({
    uid:String(index), title:'task', course:'course', courseKey:'e3:1', status:'pending', dueTs:100,
    deadline:{day,time:'23:59'},
  }));
  items.push({uid:'undated',deadline:null});
  const events = calendarEventsInRange(items,'2026-09-28','2026-11-02');
  assert.deepEqual(events.map(event=>event.id),['1','2','3']);
  assert.equal(events.every(event=>event.allDay),true);
});

test('month previews bound rendered events without dropping the complete day agenda data', () => {
  const items = Array.from({length: 12}, (_, index) => ({uid:String(index), title:`Task ${index}`, status:'pending', dueTs:index,
    deadline:{day:'2026-10-15', time:'23:59'}}));
  items.push({uid:'next',deadline:{day:'2026-10-16',time:'23:59'}});
  const preview = calendarPreviewEvents(items, '2026-10-01', '2026-11-01');
  assert.equal(preview.length, 4);
  assert.deepEqual(preview.slice(0, 2).map(event => event.id), ['0', '1']);
  assert.equal(preview[2].title, '+10 件');
  assert.equal(preview[2].extendedProps.overflow, true);
  assert.equal(items.length, 13);
  assert.deepEqual(calendarPreviewEvents(items, '2026-11-01', '2026-12-01'), []);
});

test('unchanged remaining-time refreshes do not rewrite DOM status attributes', () => {
  const ctx = {}; registerAssignments(ctx);
  let writes = 0;
  const data = {completed:'0', graded:'0', primaryStatus:'pending', overdue:'0', hasDue:'1', dueTs:String(Date.now() / 1000 + 1000)};
  const row = {dataset:new Proxy(data, {set(target, key, value) { writes++; target[key]=value; return true; }})};
  ctx.renderStatusBadges = ctx.updateRemainingForRow = () => {};
  withDocument({querySelectorAll:()=>[row]}, () => {
    ctx.refreshRemainingTimes({skipApply:true});
    assert.equal(writes, 0);
    data.dueTs = '1';
    ctx.refreshRemainingTimes({skipApply:true});
    assert.equal(writes, 2);
    assert.equal(data.primaryStatus, 'overdue');
    ctx.refreshRemainingTimes({skipApply:true});
    assert.equal(writes, 2);
  });
});

test('unchanged calendar data never rebuilds its event source and replaced table rows stay current', () => {
  const previousWindow = globalThis.window;
  let rows = [{dataset:{uid:'1|task|url',courseId:'1',title:'task',course:'course',primaryStatus:'pending',hasDue:'1',dueTs:'1791160200'},
    classList:{contains:()=>false},querySelector:()=>null}];
  let renders=0, refetches=0;
  let options;
  globalThis.window = {innerWidth:1440,FullCalendar:{Calendar:class {
    constructor(root,config){options=config;}
    render(){renders++;}
    refetchEvents(){refetches++;}
  }}};
  const nodes={assignmentCalendar:{clientWidth:800},calendarUndated:{},calendarUndatedCount:{}};
  try {
    withDocument({getElementById:id=>nodes[id],querySelectorAll:()=>rows},()=>{
      const ctx={currentViewMode:'calendar'};
      registerDeadlineCalendar(ctx);
      ctx.renderCalendarAgenda=ctx.renderCalendarMonthSummary=ctx.paintCalendarDays=()=>{};
      ctx.syncDeadlineCalendar();
      ctx.syncDeadlineCalendar();
      assert.equal(renders,1);assert.equal(refetches,0);
      const replacement={...rows[0],dataset:{...rows[0].dataset}};
      rows=[replacement];ctx.syncDeadlineCalendar();
      assert.equal(ctx.deadlineAssignments[0].row,replacement);
      assert.equal(refetches,0);
      replacement.dataset.title='changed';ctx.syncDeadlineCalendar();
      assert.equal(refetches,1);
      options.events({startStr:'2026-10-01',endStr:'2026-11-01'},events=>assert.equal(events[0].title,'changed'));
    });
  } finally { if(previousWindow===undefined)delete globalThis.window;else globalThis.window=previousWindow; }
});

test('the calendar filters quiz closings and rejects schedules from a previous semester', () => {
  const previousWindow = globalThis.window;
  globalThis.window = { FullCalendar: {} };
  const exam = {kind:'exam', course_id:7, course:'Numerics', id:'exam:1', title:'Final', date:'2030-11-01', origin:{url:'https://example.test'}};
  const nodes = {assignmentCalendar:{}, calendarUndated:{}, calendarUndatedCount:{},
    courseInsightHome:{dataset:{semester:'114-2',events:JSON.stringify([exam])}}};
  try {
    withDocument({ getElementById:id=>nodes[id], querySelectorAll:()=>[] }, () => {
      const ctx = {currentViewMode:'calendar', currentStatusFilters:['pending'], currentSemesterFilters:['115-1'],
        deadlineCalendar:{refetchEvents(){}}, getDeskQuizzes:()=>[
          {id:5,title:'Lab quiz',course:'Networks',course_id:7,timeclose:Math.floor(Date.now()/1000)+3600},
          {id:6,title:'Closed',course:'Networks',course_id:7,timeclose:1},
        ]};
      registerDeadlineCalendar(ctx);
      ctx.renderCalendarAgenda=ctx.renderCalendarMonthSummary=ctx.paintCalendarDays=()=>{};
      ctx.syncDeadlineCalendar();
      assert.deepEqual(ctx.deadlineAssignments.map(i=>i.uid), ['quiz:5']);
      ctx.currentCourseFilter='Numerics';
      ctx.syncDeadlineCalendar();
      assert.equal(ctx.deadlineAssignments.length,0);
      nodes.courseInsightHome.dataset.semester='115-1';
      ctx.currentCourseFilter='';
      ctx.currentAssignmentQuery='final';
      ctx.syncDeadlineCalendar();
      assert.deepEqual(ctx.deadlineAssignments.map(i=>i.status), ['exam']);
    });
  } finally { if(previousWindow===undefined) delete globalThis.window; else globalThis.window=previousWindow; }
});

test('hydration defers filtering to the caller but the minute refresh still applies updated statuses', () => {
  const ctx={};registerAssignments(ctx);
  let filters=0;
  ctx.renderCustomAssignments=ctx.applyDueOverrides=()=>{};
  ctx.applyFilters=()=>filters++;
  withDocument({querySelectorAll:()=>[]},()=>{
    ctx.hydrateLocalAssignments();assert.equal(filters,0);
    ctx.refreshRemainingTimes();assert.equal(filters,1);
  });
});

test('server-rendered badges stay untouched until a real status change', () => {
  const ctx={};registerAssignments(ctx);
  const wrap={dataset:{renderedStatus:'pending'}};
  let writes=0;
  Object.defineProperty(wrap,'innerHTML',{set:()=>writes++});
  const row={dataset:{primaryStatus:'pending'},querySelector:selector=>selector==='.row-status-badges'?wrap:null};
  ctx.renderStatusBadges(row);assert.equal(writes,0);
  row.dataset.primaryStatus='completed';ctx.renderStatusBadges(row);assert.equal(writes,2);
  ctx.renderStatusBadges(row);assert.equal(writes,2);
});

test('identical remote custom todos do not rebuild rows or trigger another calendar sync', async () => {
  const previousFetch=globalThis.fetch;
  let items=[];let renders=0;
  globalThis.fetch=async()=>({ok:true,json:async()=>({ok:true,items})});
  try {
    const ctx={customAssignments:[],renderCustomAssignments:()=>renders++,applyFilters:()=>renders++};
    registerCustomTodos(ctx);
    await ctx.loadRemoteCustomTodos();assert.equal(renders,0);
    items=[{uid:'custom|one',course:'todo',title:'task',due_ts:100}];
    await ctx.loadRemoteCustomTodos();assert.equal(renders,2);
    await ctx.loadRemoteCustomTodos();assert.equal(renders,2);
    items=[];await ctx.loadRemoteCustomTodos();assert.equal(renders,4);
  } finally { globalThis.fetch=previousFetch; }
});

test('identical server preferences do not rebuild the calendar or disturb a local search', () => {
  const ctx = filterContext({ view_mode: 'calendar', status_filter: ['pending'], semester_filter: ['115-1'], ignored_assignment_uids: ['task'] });
  registerWorkspaceFilters(ctx);
  ctx.currentAssignmentQuery = 'my query';
  ctx.applyFilters = () => assert.fail('unchanged preferences must not render');
  ctx.setView = () => assert.fail('unchanged view must not switch');
  assert.equal(ctx.applyServerPreferenceState({ ...ctx.USER_PREFERENCES, ignored_assignment_uids: [' task ', 'task'] }), false);
  assert.equal(ctx.currentAssignmentQuery, 'my query');
});

test('changed preferences render once, preserve local search and synchronize semester and ignored state', () => {
  const ctx = filterContext({ view_mode: 'due', status_filter: ['pending'], semester_filter: ['115-1'], ignored_assignment_uids: [] });
  registerWorkspaceFilters(ctx);
  const semester = { value: '114-2', checked: false };
  let renders = 0;
  ctx.currentAssignmentQuery = 'local';
  ctx.applyFilters = () => { renders++; };
  ctx.setView = (mode, options) => {
    assert.equal(mode, 'calendar');
    assert.deepEqual(options, { skipPersist: true, skipApply: true });
    ctx.currentViewMode = mode;
  };
  withDocument({ querySelectorAll: () => [semester], querySelector: () => semester, getElementById: () => null }, () => {
    assert.equal(ctx.applyServerPreferenceState({ view_mode: 'calendar', status_filter: ['overdue'], semester_filter: ['114-2'], ignored_assignment_uids: ['task'] }), true);
    assert.equal(ctx.applyServerPreferenceState(ctx.USER_PREFERENCES), false);
  });
  assert.equal(renders, 1);
  assert.equal(semester.checked, true);
  assert.equal(ctx.currentAssignmentQuery, 'local');
  assert.deepEqual(ctx.USER_PREFERENCES.ignored_assignment_uids, ['task']);
});

test('table sorting preserves status priority without moving already sorted rows', () => {
  const ctx = { currentStatusFilters: ['pending', 'graded'] };
  registerFilters(ctx);
  const rows = [
    { dataset: { dueTs: '200', primaryStatus: 'pending' } },
    { dataset: { dueTs: '100', primaryStatus: 'graded' } },
  ];
  let writes = 0;
  const body = { querySelectorAll: () => rows, appendChild: row => { writes++; rows.splice(rows.indexOf(row), 1); rows.push(row); } };
  ctx.sortAssignmentTable(body);
  assert.equal(writes, 0);
  rows[1].dataset.primaryStatus = 'pending';
  ctx.sortAssignmentTable(body);
  assert.equal(rows[0].dataset.dueTs, '100');
  assert.equal(writes, 2);
  ctx.sortAssignmentTable(body);
  withDocument({ querySelector: () => body }, () => ctx.sortFlatTableAsc());
  assert.equal(writes, 2);
});

test('unchanged course colors never rewrite inline styles during repeated filtering', () => {
  let writes = 0;
  const node = { dataset: { courseId: '1' }, style: { setProperty: () => { writes++; } } };
  const ctx = {};
  registerCourseColors(ctx);
  withDocument({ querySelectorAll: () => [node] }, () => {
    ctx.syncCourseColors();
    ctx.syncCourseColors();
    ctx.syncCourseColors();
    assert.equal(writes, 1);
    node.dataset.courseId = '2';
    ctx.syncCourseColors();
    assert.equal(writes, 2);
  });
});

test('search batches fast typing, flushes on change and avoids rendering identical text', async () => {
  const previousWindow = globalThis.window;
  const handlers = {};
  const input = { value: '', matches: () => false, addEventListener: (key, fn) => { handlers[key] = fn; } };
  const queries = [];
  const ctx = { assignmentSearch: input, currentAssignmentQuery: '', applyFilters: () => queries.push(ctx.currentAssignmentQuery) };
  globalThis.window = { addEventListener() {} };
  try {
    initializeSearch(ctx);
    for (const text of ['a', 'ab', 'abc']) { input.value = text; handlers.input(); }
    await new Promise(resolve => setTimeout(resolve, 150));
    assert.deepEqual(queries, ['abc']);
    input.value = 'abcd';
    handlers.input();
    handlers.change();
    assert.deepEqual(queries, ['abc', 'abcd']);
    handlers.input();
    await new Promise(resolve => setTimeout(resolve, 150));
    assert.deepEqual(queries, ['abc', 'abcd']);
  } finally { globalThis.window = previousWindow; }
});

test('cache polling pauses in background, rejects overlap and recovers after failure', async () => {
  const previous = Object.fromEntries(['document', 'window', 'localStorage', 'fetch', 'setInterval', 'setTimeout'].map(key => [key, globalThis[key]]));
  const handlers = {};
  let poll;
  let calls = 0;
  let resolve;
  let fail = false;
  let preferenceUpdates = 0;
  try {
    globalThis.document = { hidden: true, querySelectorAll: () => [], addEventListener: (key, fn) => { handlers[key] = fn; } };
    globalThis.window = { addEventListener() {} };
    globalThis.localStorage = { getItem: () => '', setItem() {} };
    globalThis.setInterval = fn => { poll = fn; };
    globalThis.setTimeout = () => {};
    globalThis.fetch = () => { calls++; return fail ? Promise.reject(Error('offline')) : new Promise(done => { resolve = done; }); };
    const ctx = { IS_GUEST: true, CACHE_SYNC_ENDPOINT: '/cache', CACHE_SYNC_INTERVAL: 120000, currentCacheTs: 1,
      applyServerPreferenceState: () => { preferenceUpdates++; } };
    initializeCacheEvents(ctx);
    await poll();
    assert.equal(calls, 0);
    document.hidden = false;
    handlers.visibilitychange();
    await poll();
    assert.equal(calls, 1);
    resolve({ ok: true, json: async () => ({ ok: true, ts: 1, preferences: {} }) });
    await new Promise(done => setImmediate(done));
    assert.equal(preferenceUpdates, 1);
    ctx.refreshInFlight = true;
    await poll();
    assert.equal(calls, 1);
    ctx.refreshInFlight = false;
    fail = true;
    await poll();
    await poll();
    assert.equal(calls, 3, 'a failed request must release the polling lock');
    fail = false;
    const stale = poll();
    ctx.preferenceRevision = 1;
    resolve({ok:true,json:async()=>({ok:true,ts:1,preferences:{semester_filter:['114-2']}})});
    await stale;
    assert.equal(preferenceUpdates, 1, 'a local switch wins over an outstanding preferences poll');
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete globalThis[key]; else globalThis[key] = value;
    }
  }
});

function trafficHarness(fetch, hidden = false, extraNodes = {}) {
  const nodes = { online: { textContent: '1' }, total: { textContent: '20' }, ...extraNodes };
  const handlers = {};
  let interval;
  const document = { hidden, body: { dataset: { trafficStatsUrl: '/traffic/stats' } },
    addEventListener: (name, handler) => { handlers[name] = handler; },
    querySelectorAll: selector => { const node = nodes[selector.match(/"([^"]+)"/)[1]]; return node ? [node] : []; } };
  const context = { document, fetch,
    setInterval: (callback, delay) => { assert.equal(delay, 45000); interval = callback; },
    window: { location: { reload: () => assert.fail('traffic must not reload the page') } } };
  vm.runInNewContext(readFileSync(new URL('../shared/static/js/traffic-stats.js', import.meta.url), 'utf8'), context);
  return { nodes, document, handlers, poll: () => interval() };
}

test('traffic versions update only count nodes without reloading or touching user input', async () => {
  const response = { ok: true, json: async () => ({ version: 999999, online: 8, total: 120 }) };
  const harness = trafficHarness(async (_url, options) => {
    assert.equal(options.cache, 'no-store');
    assert.equal(options.credentials, 'same-origin');
    return response;
  });
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(harness.nodes, { online: { textContent: '8' }, total: { textContent: '120' } });
  await harness.poll();
  assert.equal(harness.nodes.online.textContent, '8');
});

test('traffic polling pauses in background, avoids overlap and retains counts on network errors', async () => {
  let calls = 0;
  let resolve;
  const harness = trafficHarness(() => { calls++; return new Promise(done => { resolve = done; }); }, true);
  await harness.poll();
  assert.equal(calls, 0);
  harness.document.hidden = false;
  const pending = harness.handlers.visibilitychange();
  await harness.poll();
  assert.equal(calls, 1);
  resolve({ ok: false });
  await pending;
  assert.equal(harness.nodes.total.textContent, '20');
  const failing = trafficHarness(async () => { throw Error('offline'); });
  await new Promise(done => setImmediate(done));
  await failing.poll();
  assert.equal(failing.nodes.online.textContent, '1');
});

test('public home counts update in place and reset daily usage at midnight', async () => {
  let daily = 12;
  const harness = trafficHarness(async () => ({ ok: true, json: async () => ({
    daily_users: daily, total_users: 67, online: 1, total: 3920,
  }) }), false, { daily_users: { textContent: '2' }, total_users: { textContent: '60' } });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(harness.nodes.daily_users.textContent, '12');
  assert.equal(harness.nodes.total_users.textContent, '67');
  daily = 0;
  await harness.poll();
  assert.equal(harness.nodes.daily_users.textContent, '0');
  assert.equal(harness.nodes.total.textContent, '3920');
});

test('invalid traffic counts cannot replace the displayed values with markup or negative numbers', async () => {
  const harness = trafficHarness(async () => ({ ok: true, json: async () => ({ online: '<img>', total: -1 }) }));
  await new Promise(done => setImmediate(done));
  assert.deepEqual(harness.nodes, { online: { textContent: '1' }, total: { textContent: '20' } });
});

test('feature telemetry records view and controls without sending search text or assignment details', () => {
  const handlers = {};
  const calls = [];
  const ctx = { currentViewMode: 'calendar', logUiEvent: (...args) => calls.push(args) };
  withDocument({ addEventListener: (type, handler) => { handlers[type] = handler; } }, () => initializeUsageEvents(ctx));
  assert.deepEqual(calls, [['usage_calendar']]);
  handlers.click({ target: { closest: selector => selector.includes('[data-e3-assignment]') } });
  handlers.click({ target: { closest: selector => selector.includes('[data-restore-assignment]') } });
  handlers.input({ target: { matches: selector => selector === '#assignmentSearch', value: 'PRIVATE_QUERY' } });
  handlers.input({ target: { matches: selector => selector === '#assignmentSearch', value: 'PRIVATE_QUERY_NEXT_LETTER' } });
  handlers.input({ target: { matches: selector => selector === '#assignmentSearch', value: ' ' } });
  handlers.submit({ target: { id: 'customAssignmentForm' } });
  assert.deepEqual(calls.slice(1), [['usage_open_e3'], ['usage_ignore'], ['usage_search'], ['usage_custom_todo']]);
  assert.ok(!JSON.stringify(calls).includes('PRIVATE_QUERY'));
});

test('guests and admin readonly inspection do not create feature-use records', () => {
  for (const flags of [{ IS_GUEST: true }, { IS_READONLY_VIEW: true }]) {
    withDocument({ addEventListener: () => assert.fail('unexpected listener') }, () => {
      initializeUsageEvents({ ...flags, logUiEvent: () => assert.fail('unexpected telemetry') });
    });
  }
});

test('course colors stay unique beyond the base palette and deterministic across catalog order', () => {
  const keys = Array.from({ length: 80 }, (_, index) => `e3:${index + 1}`);
  const first = createCourseColorRegistry();
  const second = createCourseColorRegistry();
  first.ensure([...keys, ...keys]);
  second.ensure([...keys].reverse());
  const colors = keys.map(first.colorFor);
  assert.equal(new Set(colors).size, keys.length);
  assert.deepEqual(keys.map(second.colorFor), colors);
  first.ensure(['e3:new', ...keys.slice(10)]);
  assert.deepEqual(keys.map(first.colorFor), colors, 'a refresh or added course cannot recolor existing courses');
  assert.ok(!colors.includes(first.colorFor('e3:new')));
});

test('course IDs distinguish same-titled courses and custom labels use a separate namespace', () => {
  const row = { courseId: '1', course: 'Same course', uid: '1|Task|url', semester: '115-1' };
  assert.equal(courseColorKey(row), courseColorKey({ courseId: '1', courseTitle: 'Same course', semester: '115-1' }));
  assert.notEqual(courseColorKey(row), courseColorKey({ ...row, courseId: '2' }));
  assert.notEqual(courseColorKey(row), courseColorKey({ ...row, semester: 'custom', uid: 'custom|todo' }));
  assert.equal(courseColorKey({ ...row, courseId: undefined }), courseColorKey(row));
});

test('both assignment copies and empty courses are colored from the full catalog before filtering', () => {
  const entry = (courseId, course) => ({ dataset: { courseId, course },
    style: { value: '', setProperty(_name, value) { this.value = value; } } });
  const flat = entry('1', 'One');
  const grouped = entry('1', 'One');
  const other = entry('2', 'Two');
  const empty = entry('3', 'Empty');
  let elements = [flat, grouped, other, empty];
  const ctx = {};
  registerCourseColors(ctx);
  withDocument({ querySelectorAll: () => elements }, () => {
    ctx.syncCourseColors();
    assert.equal(flat.style.value, grouped.style.value);
    assert.equal(new Set([flat, other, empty].map(el => el.style.value)).size, 3);
    const initial = [flat, other, empty].map(el => el.style.value);
    elements = [other, empty, grouped, flat];
    ctx.syncCourseColors();
    assert.deepEqual([flat, other, empty].map(el => el.style.value), initial);
  });
});

test('search discards native autofill but preserves typing, paste and Enter without submitting', async () => {
  const previousWindow = globalThis.window;
  const events = new Map();
  const windowEvents = new Map();
  const formEvents = new Map();
  let autofilled = true;
  const input = { value: '112550101', matches: () => autofilled,
    addEventListener: (name, fn) => events.set(name, fn),
    form: { addEventListener: (name, fn) => formEvents.set(name, fn) } };
  const queries = [];
  const ctx = { assignmentSearch: input, applyFilters: () => queries.push(ctx.currentAssignmentQuery) };
  globalThis.window = { addEventListener: (name, fn) => windowEvents.set(name, fn) };
  try {
    initializeSearch(ctx);
    assert.equal(input.value, '');
    assert.equal(ctx.currentAssignmentQuery, '');
    autofilled = false;
    input.value = ' Homework ABC ';
    events.get('input')();
    await new Promise(resolve => setTimeout(resolve, 150));
    assert.equal(ctx.currentAssignmentQuery, 'homework abc');
    input.value = '貼上的作業名稱';
    events.get('input')();
    let prevented = false;
    formEvents.get('submit')({ preventDefault() { prevented = true; } });
    assert.equal(prevented, true);
    assert.equal(input.value, '貼上的作業名稱');
    windowEvents.get('pageshow')();
    assert.equal(input.value, '貼上的作業名稱');
    autofilled = true;
    input.value = '112550101';
    events.get('animationstart')({ animationName: 'assignment-search-autofill' });
    assert.equal(input.value, '');
    assert.ok(!queries.includes('112550101'));
    autofilled = false;
    input.value = '112550101';
    events.get('input')();
    assert.equal(input.value, '112550101', 'a deliberately typed number is a valid search');
    await new Promise(resolve => setTimeout(resolve, 150));
    assert.equal(ctx.currentAssignmentQuery, '112550101');
  } finally { globalThis.window = previousWindow; }
});

test('autofill detection tolerates unsupported selectors and an absent search field', () => {
  assert.equal(isBrowserAutofilled({ matches: selector => {
    if (selector === ':autofill') throw new SyntaxError('Unsupported selector');
    return true;
  } }), true);
  assert.equal(isBrowserAutofilled({ matches() { throw new SyntaxError('Unsupported'); } }), false);
  initializeSearch({});
});

test('pending ignore applies to both lists, survives becoming overdue and can be restored', async () => {
  const makeRow = (uid, primaryStatus) => {
    const classes = new Set();
    return { dataset: { uid, primaryStatus, semester: '115-1' }, style: { setProperty() {} },
      classList: { toggle: (key, on) => on ? classes.add(key) : classes.delete(key), contains: key => classes.has(key) } };
  };
  const flat = [makeRow('future', 'pending'), makeRow('past', 'overdue')];
  const course = [makeRow('future', 'pending'), makeRow('past', 'overdue')];
  const ctx = { USER_PREFERENCES: { ignored_assignment_uids: [] }, PREFERENCES_ENDPOINT: '/preferences',
    currentStatusFilters: ['pending', 'overdue'], currentSemesterFilters: ['115-1'],
    sortAssignmentTable() {}, pendingSummaryCount: {}, overdueSummaryCount: {} };
  registerWorkspaceFilters(ctx);
  ctx.updateCounts = () => ctx.updateDashboardOverview();
  ctx.renderIgnoredAssignmentsList = () => {};
  const payloads = [];
  const previousFetch = globalThis.fetch;
  globalThis.fetch = async (_url, options) => { payloads.push(JSON.parse(options.body)); };
  try {
    withDocument({
      querySelectorAll: selector => selector === '#flatTable tbody tr[data-uid]' ? flat
        : selector === '.courseTable tbody tr[data-uid]' ? course : [],
      querySelector: () => null, getElementById: () => null,
    }, () => {
      ctx.ignoreAssignment('future');
      for (const row of [flat[0], course[0]]) assert.equal(row.classList.contains('hidden'), true);
      assert.equal(ctx.pendingSummaryCount.textContent, '1');
      assert.equal(ctx.overdueSummaryCount.textContent, '1');
      assert.deepEqual(payloads[0], { ignoredAssignmentUids: ['future'] });
      flat[0].dataset.primaryStatus = course[0].dataset.primaryStatus = 'overdue';
      ctx.applyFilters();
      for (const row of [flat[0], course[0]]) assert.equal(row.classList.contains('hidden'), true);
      ctx.restoreIgnoredAssignment('future');
      for (const row of [flat[0], course[0]]) assert.equal(row.classList.contains('hidden'), false);
      ctx.ignoreAssignment('past');
      ctx.restoreAllIgnoredAssignments();
      assert.deepEqual(ctx.USER_PREFERENCES.ignored_assignment_uids, []);
      ctx.IS_READONLY_VIEW = true;
      ctx.ignoreAssignment('future');
      assert.deepEqual(ctx.USER_PREFERENCES.ignored_assignment_uids, []);
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(payloads.at(-1), { ignoredAssignmentUids: [] });
  } finally { globalThis.fetch = previousFetch; }
});

test('ignored list, count and bulk restore follow the selected semester', () => {
  const rows = [
    { dataset: { uid: 'recent', semester: '115-1', title: 'Current work' } },
    { dataset: { uid: 'archive', semester: '114-2', title: 'Archived work' } },
  ];
  const list = {
    children: [],
    set innerHTML(value) { this.children = []; this.emptyText = value; },
    appendChild(chip) { this.children.push(chip); },
  };
  const ctx = {
    USER_PREFERENCES: { ignored_assignment_uids: ['recent', 'archive', 'not-in-cache'] },
    currentSemesterFilters: ['115-1'],
    ignoredAssignmentsList: list, ignoredCountEl: {}, restoreIgnoredAssignmentsAll: {},
    escapeHtml: String,
  };
  registerWorkspaceFilters(ctx);
  ctx.persistPreferences = ({ ignoredAssignmentUids }) => ctx.setIgnoredAssignmentUids(ignoredAssignmentUids);
  ctx.applyFilters = ctx.renderIgnoredAssignmentsList;
  withDocument({ querySelectorAll: () => rows, createElement: () => ({}) }, () => {
    ctx.applyFilters();
    assert.equal(ctx.ignoredCountEl.textContent, '1');
    assert.equal(list.children.length, 1);
    assert.match(list.children[0].innerHTML, /Current work/);
    ctx.restoreAllIgnoredAssignments();
    assert.deepEqual(ctx.USER_PREFERENCES.ignored_assignment_uids, ['archive', 'not-in-cache']);
    assert.equal(ctx.ignoredCountEl.textContent, '0');
    assert.equal(ctx.restoreIgnoredAssignmentsAll.hidden, true);
    ctx.currentSemesterFilters = ['114-2'];
    ctx.applyFilters();
    assert.equal(ctx.ignoredCountEl.textContent, '1');
    assert.equal(list.children.length, 1);
    assert.match(list.children[0].innerHTML, /Archived work/);
    assert.equal(ctx.restoreIgnoredAssignmentsAll.hidden, false);
  });
});

test('legacy ignored preferences initialize under the generalized name without losing records', () => {
  const ctx = { USER_PREFERENCES: { ignored_overdue_uids: ['legacy'] }, loadJsonMap: () => ({}), loadJsonArray: () => [] };
  withDocument({ body: { dataset: {} } }, () => initializeAssignments(ctx));
  assert.deepEqual(ctx.USER_PREFERENCES.ignored_assignment_uids, ['legacy']);
  ctx.USER_PREFERENCES.ignored_assignment_uids = [];
  withDocument({ body: { dataset: {} } }, () => initializeAssignments(ctx));
  assert.deepEqual(ctx.USER_PREFERENCES.ignored_assignment_uids, []);
});

test('Session labels update safely after enrichment even without a surname', async () => {
  const previous = { document: globalThis.document, window: globalThis.window, fetch: globalThis.fetch };
  const avatar = { dataset: { profileUrl: '/api/profile' }, textContent: 'S' };
  const label = { textContent: 'Session-demo' };
  try {
    globalThis.document = { getElementById: id => ({ userAvatar: avatar, userAccountLabel: label })[id] };
    globalThis.window = { location: { href: 'https://e3.example/' } };
    globalThis.fetch = async () => ({ ok: true, json: async () => ({ ok: true, surname: '', account_label: '112550101（session登入）' }) });
    const ctx = {};
    registerProfile(ctx);
    await ctx.refreshUserAvatar();
    assert.equal(label.textContent, '112550101（session登入）');
    assert.equal(label.innerHTML, undefined);
    assert.equal(avatar.textContent, 'S');
    globalThis.fetch = async () => ({ ok: true, json: async () => ({ ok: true, surname: '王' }) });
    await ctx.refreshUserAvatar();
    assert.equal(label.textContent, '112550101（session登入）');
    assert.equal(avatar.textContent, '王');
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete globalThis[key];
      else globalThis[key] = value;
    }
  }
});

function withDocument(document, callback) {
  const previous = globalThis.document;
  globalThis.document = document;
  try { return callback(); }
  finally {
    if (previous === undefined) delete globalThis.document;
    else globalThis.document = previous;
  }
}

function filterContext(preferences = {}) {
  const ctx = { USER_PREFERENCES: { ...preferences } };
  registerFilters(ctx);
  withDocument({ querySelectorAll: () => [] }, () => initializeFilters(ctx));
  return ctx;
}

test('course options only include the selected semester, including empty courses', () => {
  const courses = [
    { semester: '115-1', courseTitle: 'Current course' },
    { semester: '114-2', courseTitle: 'Old course' },
    { semester: '115-1', courseTitle: 'Current course' },
    { semester: '115-1', courseTitle: ' Empty current course ' },
    { semester: '115-1', courseTitle: '' },
  ];
  assert.deepEqual(semesterCourseTitles(courses, ['115-1']), ['Current course', 'Empty current course']);
  assert.deepEqual(semesterCourseTitles(courses, []), []);
});

test('unsupported popovers retain the native course select without showing an empty menu', () => {
  const select = { hidden: false };
  const toggle = { hidden: true };
  const list = { hidden: true };
  withDocument({ getElementById: id => ({ courseFilterToggle: toggle, courseFilterOptions: list })[id] }, () => {
    initializeCoursePicker({ courseFilter: select });
  });
  assert.equal(select.hidden, false);
  assert.equal(toggle.hidden, true);
  assert.equal(list.hidden, true);
});

test('course picker retains keyboard focus when background updates replace its options', () => {
  const previousWindow = globalThis.window;
  const document = { activeElement: null, addEventListener() {}, querySelectorAll: () => [] };
  const makeNode = () => ({ dataset: {}, style: {}, children: [], attributes: {},
    setAttribute(key, value) { this.attributes[key] = value; }, addEventListener() {},
    append(...nodes) { this.children.push(...nodes); },
    focus() { document.activeElement = this; } });
  const select = Object.assign(makeNode(), { options: [{value:'',textContent:'All'}, {value:'one',textContent:'One'}], value:'' });
  const toggle = makeNode();
  const label = makeNode();
  const list = Object.assign(makeNode(), { showPopover() {}, matches: () => true,
    contains(node) { return this.children.includes(node); },
    replaceChildren(...nodes) { this.children = nodes; }, querySelectorAll() { return this.children; } });
  document.getElementById = id => ({courseFilterToggle:toggle,courseFilterOptions:list,courseFilterLabel:label})[id];
  document.createElement = makeNode;
  globalThis.window = { addEventListener() {} };
  try {
    withDocument(document, () => {
      const ctx = { courseFilter: select };
      initializeCoursePicker(ctx);
      list.children[1].focus();
      select.options.push({value:'two',textContent:'Two'});
      ctx.syncCoursePicker();
      assert.equal(document.activeElement.dataset.value, 'one');
      assert.ok(list.children.includes(document.activeElement));
    });
  } finally { globalThis.window = previousWindow; }
});

test('changing semesters clears stale course selection and safely inserts option text', () => {
  const title = '<img src=x onerror=alert(1)>';
  const select = { options: [], replaceChildren(...options) { this.options = options; } };
  const ctx = { courseFilter: select, currentCourseFilter: 'Old course', currentSemesterFilters: ['115-1'] };
  registerCourses(ctx);
  withDocument({
    querySelectorAll: () => [
      { dataset: { semester: '114-2', courseTitle: 'Old course' } },
      { dataset: { semester: '115-1', courseTitle: title } },
      { dataset: { semester: 'custom', courseTitle: 'Personal' } },
    ],
    createElement: () => ({}),
  }, () => ctx.syncCourseFilter());
  assert.equal(ctx.currentCourseFilter, '');
  assert.deepEqual(select.options.map(option => option.value), ['', title, 'custom']);
  assert.equal(select.options[1].textContent, title);
  assert.equal(select.options[1].innerHTML, undefined);
});

test('semester preferences accept one valid semester and reject malformed values', () => {
  const ctx = filterContext({ semester_filter: ['115-1', '114-2'] });
  assert.deepEqual(ctx.currentSemesterFilters, ['115-1']);
  assert.deepEqual(ctx.normalizeSemesterFilters(['bad', '114-SUMMER', 'other']), ['114-summer']);
  assert.deepEqual(ctx.normalizeSemesterFilters(null), []);
});

test('calendar preference survives initialization and view switching without exposing both lists', () => {
  assert.equal(filterContext({ view_mode: 'calendar' }).currentViewMode, 'calendar');
  const visible = new Set();
  const pressed = new Map();
  const view = key => ({ classList: { toggle: (_cls, hidden) => hidden ? visible.delete(key) : visible.add(key) } });
  const button = key => ({ classList: { toggle() {} }, setAttribute: (_key, value) => pressed.set(key, value) });
  let persisted;
  let filtered = 0;
  const ctx = {
    viewDue: view('due'), viewDueBtn: button('due'), viewCourse: view('course'), viewCourseBtn: button('course'),
    persistPreferences: value => { persisted = value; }, applyFilters: () => { filtered += 1; },
  };
  registerInteractions(ctx);
  withDocument({ getElementById: id => ({ viewCalendar: view('calendar'), viewCalendarBtn: button('calendar') })[id] }, () => {
    ctx.setView('calendar');
    assert.deepEqual([...visible], ['calendar']);
    assert.equal(pressed.get('calendar'), 'true');
    assert.equal(pressed.get('due'), 'false');
    assert.deepEqual(persisted, { viewMode: 'calendar' });
    ctx.setView('due', { skipPersist: true });
    assert.deepEqual([...visible], ['due']);
    assert.equal(filtered, 2);
  });
});

test('calendar deadlines consistently use Taipei including UTC day boundaries', () => {
  const seconds = Date.parse('2026-10-02T16:30:00Z') / 1000;
  assert.deepEqual(taipeiDeadline(seconds), { day: '2026-10-03', time: '00:30', iso: '2026-10-03T00:30:00+08:00' });
  assert.equal(taipeiDeadline(9999999999), null);
  assert.equal(taipeiDeadline('invalid'), null);
  assert.equal(taipeiDeadline(0), null);
});

test('calendar uses filtered rows once, preserves undated items and changed deadlines', () => {
  const row = (uid, dueTs, hidden = false, extra = {}) => ({
    dataset: { uid, dueTs, hasDue: '1', title: '<img onerror=alert(1)>', course: 'Course', ...extra },
    classList: { contains: () => hidden },
    querySelector: () => ({ getAttribute: () => 'https://e3p.nycu.edu.tw/mod/assign/view.php?id=1' }),
  });
  const later = Date.parse('2026-10-04T23:59:00+08:00') / 1000;
  const earlier = Date.parse('2026-10-03T23:59:00+08:00') / 1000;
  const rows = [row('later', later), row('earlier', earlier), row('later', later), row('hidden', earlier, true), row('undated', 9999999999, false, { hasDue: '0' })];
  const items = calendarAssignments(rows);
  assert.deepEqual(items.map(item => item.uid), ['earlier', 'later', 'undated']);
  assert.equal(items[0].deadline.day, '2026-10-03');
  assert.equal(items[2].deadline, null);
  assert.equal(items[0].title, '<img onerror=alert(1)>');
  assert.equal(items[0].courseKey, courseColorKey(rows[1].dataset));
  rows[0].dataset.dueTs = String(earlier);
  assert.equal(calendarAssignments(rows).find(item => item.uid === 'later').deadline.day, '2026-10-03');
});

test('calendar links reject script/data protocols and incomplete destinations', () => {
  const base = 'https://tracker.example/';
  for (const value of ['javascript:alert(1)', 'data:text/html,test', '#', '', 'https://[']) {
    assert.equal(safeCalendarUrl(value, base), '');
  }
  assert.equal(safeCalendarUrl('/assignments/1', base), 'https://tracker.example/assignments/1');
});

test('next deadline skips expired, completed, graded and undated tasks without reordering the source', () => {
  const item = (uid, dueTs, status = 'pending', deadline = { day: '2026-10-04' }) => ({ uid, dueTs, status, deadline, title: uid });
  const items = [item('later', 300), item('expired', 99), item('completed', 101, 'completed'),
    item('graded', 102, 'graded'), item('overdue', 103, 'overdue'), item('undated', Infinity, 'pending', null), item('next', 100)];
  assert.equal(nextActionableAssignment(items, 100).uid, 'next');
  assert.equal(items[0].uid, 'later');
  assert.equal(nextActionableAssignment(items, 301), null);
  assert.equal(nextActionableAssignment([], 100), null);
});

test('calendar keyboard navigation crosses month, year and leap-day boundaries', () => {
  assert.equal(adjacentCalendarDay('2026-10-01', -1), '2026-09-30');
  assert.equal(adjacentCalendarDay('2026-12-31', 1), '2027-01-01');
  assert.equal(adjacentCalendarDay('2028-03-01', -1), '2028-02-29');
  assert.equal(adjacentCalendarDay('2026-10-04', 7), '2026-10-11');
});

test('Google sync remains available when filtered table rows are hidden behind calendar', () => {
  const ctx = { currentViewMode: 'calendar', STATUS_FILTER_LABELS: { pending: '待處理' } };
  registerGoogleCalendar(ctx);
  const rows = [{ dataset: { uid: 'task', hasDue: '1', title: 'Task', due: '2026-10-03', primaryStatus: 'pending' }, classList: { contains: () => false }, offsetParent: null }];
  withDocument({ querySelectorAll: () => rows }, () => assert.equal(ctx.collectVisibleAssignments().length, 1));
});

test('status preferences handle defaults, old JSON values, and all-status selection', () => {
  const ctx = filterContext();
  assert.deepEqual(ctx.currentStatusFilters, ['pending']);
  assert.deepEqual(ctx.normalizeStatusFilters('["graded","graded","invalid"]'), ['graded']);
  assert.deepEqual(ctx.normalizeStatusFilters('all'), ctx.STATUS_FILTER_KEYS);
  assert.equal(ctx.isAllStatusFiltersSelected(ctx.normalizeStatusFilters('all')), true);
  assert.deepEqual(ctx.normalizeStatusFilters([]), []);
});

test('assignment sorting keeps pending work first and sorts each status by deadline', () => {
  const ctx = filterContext({ status_filter: ['pending', 'graded', 'completed'] });
  const rows = [
    { id: 'completed', dataset: { primaryStatus: 'completed', dueTs: '1' } },
    { id: 'later', dataset: { primaryStatus: 'pending', dueTs: '30' } },
    { id: 'graded', dataset: { primaryStatus: 'graded', dueTs: '2' } },
    { id: 'earlier', dataset: { primaryStatus: 'overdue', dueTs: '10' } },
  ];
  const ordered = [];
  ctx.sortAssignmentTable({ querySelectorAll: () => rows, appendChild: row => ordered.push(row.id) });
  assert.deepEqual(ordered, ['earlier', 'later', 'graded', 'completed']);
});

test('local assignments escape markup, preserve final status, and round-trip deadlines', () => {
  const ctx = {};
  registerAssignments(ctx);
  assert.equal(ctx.escapeHtml('<script>"&\'</script>'), '&lt;script&gt;&quot;&amp;&#39;&lt;/script&gt;');
  assert.equal(ctx.computePrimaryStatus({ dataset: { graded: '1', completed: '1' } }, 1), 'graded');
  assert.equal(ctx.computePrimaryStatus({ dataset: { completed: '1' } }, 1), 'completed');
  assert.equal(ctx.computePrimaryStatus({ dataset: {} }, 1), 'overdue');
  const deadline = ctx.parseDatetimeLocalToTs('2026-09-27T14:30');
  assert.equal(ctx.formatDatetimeLocalFromTs(deadline), '2026-09-27T14:30');
  assert.equal(ctx.parseDatetimeLocalToTs('invalid'), null);
});

function securityContext() {
  const handlers = {};
  const requests = [];
  const values = new Map([
    ['e3_remember', JSON.stringify({ username: 'student', password: 'old-password' })],
    ['e3_remember_session', 'old-moodle-session'],
  ]);
  class Form { submit() { this.submitted = true; } }
  const context = {
    URL, Request, Headers, HTMLFormElement: Form,
    location: { href: 'https://example.test/', origin: 'https://example.test' },
    localStorage: {
      getItem: key => values.get(key) ?? null,
      setItem: (key, value) => values.set(key, value),
      removeItem: key => values.delete(key),
    },
    document: {
      querySelector: () => ({ content: 'session-csrf' }),
      querySelectorAll: () => [],
      addEventListener: (name, handler) => { handlers[name] = handler; },
      createElement: () => ({}),
    },
    window: { fetch: (...args) => { requests.push(args); return Promise.resolve(); }, confirm: () => false },
  };
  vm.runInNewContext(readFileSync(new URL('../shared/static/js/security.js', import.meta.url), 'utf8'), context);
  return { context, handlers, requests, values, Form };
}

test('CSRF wrapper protects same-origin writes without sending tokens to other sites', async () => {
  const { context, requests } = securityContext();
  await context.window.fetch('/preferences', { method: 'POST' });
  assert.equal(requests[0][1].headers.get('X-CSRFToken'), 'session-csrf');
  await context.window.fetch('https://third-party.test/endpoint', { method: 'POST' });
  assert.equal(requests[1][1].headers, undefined);
  await context.window.fetch('/api/cache');
  assert.equal(requests[2][1].headers, undefined);
  await context.window.fetch(new Request('https://example.test/preferences', { method: 'PUT' }));
    assert.equal(requests[3][1].headers.get('X-CSRFToken'), 'session-csrf');
    await context.window.fetch('/admin/study-plan/video-progress', { method: 'POST', headers: { 'X-CSRFToken': 'refreshed-study-csrf' } });
    assert.equal(requests[4][1].headers.get('X-CSRFToken'), 'refreshed-study-csrf');
});

test('old remembered passwords and Moodle sessions are removed while retaining the account', () => {
  const { values } = securityContext();
  assert.deepEqual(JSON.parse(values.get('e3_remember')), { username: 'student' });
  assert.equal(values.has('e3_remember_session'), false);
});

test('dynamic form submission receives CSRF protection and button confirmation can cancel', () => {
  const { handlers, Form } = securityContext();
  const form = new Form();
  form.method = 'post';
  form.action = 'https://example.test/preferences';
  form.dataset = {};
  form.querySelector = () => null;
  form.append = field => { form.field = field; };
  form.submit();
  assert.equal(form.field.name, 'csrf_token');
  assert.equal(form.field.value, 'session-csrf');
  assert.equal(form.submitted, true);
  let cancelled = false;
  handlers.submit({ target: form, submitter: { dataset: { confirm: 'Confirm removal?' } },
    preventDefault: () => { cancelled = true; }, stopImmediatePropagation() {} });
  assert.equal(cancelled, true);
});
