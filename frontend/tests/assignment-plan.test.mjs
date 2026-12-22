import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';

async function setupPlan({due_ts, customDays = false} = {}) {
  const calls = [];
  const handlers = {};
  const element = () => ({children: [], disabled: false, dataset: {}, textContent: '', listeners: {}, attributes: {},
    append(...children) {this.children.push(...children);},
    replaceChildren() {this.children = [];},
    addEventListener(name, handler) {this.listeners[name] = handler;},
    setAttribute(name, value) {this.attributes[name] = value;}});
  const button = element();
  const presets = [1, 2, 3].map(day => ({...element(), dataset: {planOffset: String(day)}}));
  const form = {...element(), querySelector: () => button, querySelectorAll: () => presets,
    addEventListener: (name, handler) => {handlers[name] = handler;}};
  const config = {uid: 'a'.repeat(64), request_id: 'b'.repeat(32), google_linked: false, due_ts};
  const nodes = {
    'assignment-plan-config': {textContent: JSON.stringify(config)}, assignmentPlanForm: form,
    planStart: {...element(), value: ''}, planMessage: element(),
    planGoogle: {...element(), checked: false}, assignmentPlans: element(),
    planCustomDays: customDays ? {...element(), value: ''} : null,
    planApplyDays: customDays ? element() : null,
  };
  const items = [{uid_hash: config.uid, start_ts: 1800000000, minutes: 120},
    {uid_hash: config.uid, start_ts: 1800003600}];
  const source = readFileSync(new URL('../assignments/static/js/assignment-plan.js', import.meta.url), 'utf8');
  class TestDate extends Date { static now() { return Date.parse('2026-10-06T12:34:25+08:00'); } }
  const context = vm.createContext({Intl, Date: TestDate, AbortSignal, crypto: {randomUUID: () => 'c'.repeat(32)},
    announcementDate: value => `date:${value}`,
    document: {getElementById(id) {assert.ok(id in nodes, `Unexpected field: ${id}`); return nodes[id];},
      createElement: element},
    fetch: async (url, options) => {
      calls.push({url, ...options});
      return {ok: true, json: async () => options.method === 'GET' ? {ok: true, items} : {ok: true, message: 'saved'}};
    },
  });
  vm.runInContext(source.replace('export function', 'function').replace(/^import[^\n]+\n/, ''), context);
  await new Promise(resolve => setImmediate(resolve));
  return {calls, handlers, nodes, button, presets};
}

test('reminders submit only a time and display legacy plans without duration', async () => {
  const {calls, handlers, nodes, button} = await setupPlan();
  assert.deepEqual(nodes.assignmentPlans.children.map(row => row.children[0].textContent),
    ['date:1800000000', 'date:1800003600']);
  nodes.planStart.value = '2026-10-06T20:00';
  await handlers.submit({preventDefault() {}});
  const sent = JSON.parse(calls.find(call => call.method === 'POST').body);
  assert.equal(sent.start_ts, Date.parse('2026-10-06T20:00:00+08:00') / 1000);
  assert.equal(sent.google, false);
  assert.equal('minutes' in sent, false);
  assert.equal(button.disabled, false);
  assert.equal(nodes.planGoogle.disabled, true);
});

test('deadline shortcuts disable elapsed options and fill the Taipei date without saving', async () => {
  const due_ts = Date.parse('2026-10-08T17:30:00+08:00') / 1000;
  const {calls, presets, nodes, handlers} = await setupPlan({due_ts});
  assert.deepEqual(presets.map(preset => preset.disabled), [false, false, true]);
  presets[1].listeners.click();
  assert.equal(nodes.planStart.value, '2026-10-06T17:30');
  assert.equal(presets[1].attributes['aria-pressed'], 'true');
  assert.equal(calls.some(call => call.method === 'POST'), false);
  nodes.planStart.value = '2026-10-06T18:15';
  nodes.planStart.listeners.input();
  assert.equal(presets[1].attributes['aria-pressed'], 'false');
  await handlers.submit({preventDefault() {}});
  assert.equal(JSON.parse(calls.find(call => call.method === 'POST').body).start_ts,
    Date.parse('2026-10-06T18:15:00+08:00') / 1000);
});

test('shortcuts for assignments without a deadline count forward from the current time', async () => {
  const {presets, nodes} = await setupPlan();
  assert.deepEqual(presets.map(preset => preset.disabled), [false, false, false]);
  presets[2].listeners.click();
  assert.equal(nodes.planStart.value, '2026-10-09T12:34');
});

test('custom days support full-width digits and Enter without submitting the reminder', async () => {
  const due_ts = Date.parse('2026-10-14T19:45:00+08:00') / 1000;
  const {calls, nodes} = await setupPlan({due_ts, customDays: true});
  nodes.planCustomDays.value = '５';
  let prevented = false;
  nodes.planCustomDays.listeners.keydown({key: 'Enter', preventDefault() {prevented = true;}});
  assert.equal(prevented, true);
  assert.equal(nodes.planStart.value, '2026-10-09T19:45');
  assert.equal(nodes.planCustomDays.attributes['aria-invalid'], 'false');
  assert.equal(calls.some(call => call.method === 'POST'), false);

  for (const invalid of ['0', '1.5', '20']) {
    nodes.planCustomDays.value = invalid;
    nodes.planApplyDays.listeners.click();
    assert.equal(nodes.planCustomDays.attributes['aria-invalid'], 'true');
    assert.equal(nodes.planStart.value, '2026-10-09T19:45');
  }
});

test('custom days count forward when there is no deadline', async () => {
  const {nodes} = await setupPlan({customDays: true});
  nodes.planCustomDays.value = '5';
  nodes.planApplyDays.listeners.click();
  assert.equal(nodes.planStart.value, '2026-10-11T12:34');

  nodes.planCustomDays.value = '371';
  nodes.planApplyDays.listeners.click();
  assert.equal(nodes.planCustomDays.attributes['aria-invalid'], 'true');
  assert.equal(nodes.planStart.value, '2026-10-11T12:34');
});
