import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { adjacentDeadlines, loadCalendarLibrary } from '../assignments/static/js/workbench/deadline-calendar.js';

test('empty days suggest matching deadlines across months, then fall back to recent dates', () => {
  const events = ['2026-12-01', '2026-12-02', '2027-01-03', '2027-01-04', '2027-01-05', '2027-01-06'].map(day => ({ deadline:{ day } }));
  const items = [...events, { deadline:null }];
  assert.deepEqual(adjacentDeadlines(items, '2026-12-15'), events.slice(2));
  assert.deepEqual(adjacentDeadlines(items, '2027-01-07'), events.slice(2).reverse());
  assert.deepEqual(adjacentDeadlines(items, '2026-11-30'), events.slice(0,4));
  assert.deepEqual(adjacentDeadlines([{deadline:null}], '2026-12-01'), []);
});

test('calendar library is loaded once on demand, copies the CSP nonce and can retry after a failure', async () => {
  const originals = { window:globalThis.window, document:globalThis.document };
  const scripts = [];
  globalThis.window = {};
  globalThis.document = {
    createElement: () => ({remove() { this.removed = true; }}),
    getElementById: () => ({nonce:'fixture-nonce'}),
    head: {append:script=>scripts.push(script)},
  };
  try {
    const pending = loadCalendarLibrary('/calendar.js');
    assert.equal(loadCalendarLibrary('/calendar.js'), pending);
    assert.equal(scripts.length, 1);
    assert.equal(scripts[0].nonce, 'fixture-nonce');
    assert.equal(scripts[0].async, true);
    scripts[0].onerror();
    await assert.rejects(pending, /unavailable/);
    assert.equal(scripts[0].removed, true);
    const retry = loadCalendarLibrary('/calendar.js');
    assert.equal(scripts.length, 2);
    window.FullCalendar = {Calendar:class {}};
    scripts[1].onload();
    assert.equal(await retry, window.FullCalendar);
    assert.equal(await loadCalendarLibrary('/calendar.js'), window.FullCalendar);
    assert.equal(scripts.length, 2);
  } finally {
    for(const key of ['window','document']) {
      if(originals[key]===undefined) delete globalThis[key]; else globalThis[key]=originals[key];
    }
  }
});

test('workbench starts its module in the head without a blocking calendar script and renders only the preferred view', () => {
  const read=path=>readFileSync(new URL(path,import.meta.url),'utf8');
  const template=read('../assignments/templates/web.html');
  assert.match(template.split('</head>')[0], /id="workbench-script"[^>]*type="module"/);
  assert.doesNotMatch(template, /<script[^>]*fullcalendar/);
  assert.match(read('../assignments/templates/pages/web/config.html'), /calendarScriptUrl/);
  assert.match(template, /include 'assignments\/pages\/web\/tables\.html'/);
  const tables = read('../assignments/templates/pages/web/tables.html');
  for(const mode of ['due','course']) assert.match(tables,new RegExp(`initial_view != '${mode}'`));
  assert.match(read('../assignments/templates/components/deadline-calendar.html'), /initial_view != 'calendar'/);
});

test('workbench module preloads cover its direct dependencies and preserve CSP nonces', () => {
  const read = path => readFileSync(new URL(path, import.meta.url), 'utf8');
  const head = read('../assignments/templates/web.html').split('</head>')[0];
  const entry = read('../assignments/static/js/workbench/index.js');
  assert.match(head, /rel="modulepreload" nonce="/);
  for (const [, name] of entry.matchAll(/from "\.\/(.+)\.js"/g)) {
    assert.ok(head.includes(`'workbench/${name}'`), `Preload ${name} without an import waterfall`);
  }
  for (const name of ['content-motion', 'course-message-unread']) assert.ok(head.includes(`'${name}'`));
});
