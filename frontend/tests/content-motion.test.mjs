import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
import { test } from 'node:test';
import { animateContentChange } from '../assignments/static/js/content-motion.js';
import { register } from '../assignments/static/js/workbench/interactions.js';

function motionFixture() {
  const listeners = new Set();
  const preference = { matches: false, addEventListener: (_, cb) => listeners.add(cb), removeEventListener: (_, cb) => listeners.delete(cb) };
  const animations = [];
  const element = { animate(frames, options) {
    let resolve;
    let reject;
    const animation = { frames, options, cancelled: false, finished: new Promise((yes, no) => { resolve = yes; reject = no; }),
      finish: () => resolve(), cancel() { this.cancelled = true; reject(new Error('cancelled')); } };
    animations.push(animation);
    return animation;
  } };
  return { preference, element, animations, listeners };
}

async function withPreference(preference, run) {
  const original = globalThis.matchMedia;
  globalThis.matchMedia = query => {
    assert.equal(query, '(prefers-reduced-motion: reduce)');
    return preference;
  };
  try { await run(); } finally {
    if (original === undefined) delete globalThis.matchMedia; else globalThis.matchMedia = original;
  }
}

test('content changes use a short, non-persistent animation and clean up listeners', async () => {
  const fixture = motionFixture();
  await withPreference(fixture.preference, async () => {
    animateContentChange(fixture.element);
    const animation = fixture.animations[0];
    assert.equal(animation.options.duration, 170);
    assert.equal(animation.options.fill, undefined);
    assert.deepEqual(animation.frames.at(-1), { opacity: 1, transform: 'none' });
    assert.equal(fixture.listeners.size, 1);
    animation.finish();
    await animation.finished;
    assert.equal(fixture.listeners.size, 0);
  });
});

test('rapid switching cancels the previous animation without stale cleanup cancelling the next', async () => {
  const fixture = motionFixture();
  await withPreference(fixture.preference, async () => {
    animateContentChange(fixture.element);
    animateContentChange(fixture.element);
    assert.equal(fixture.animations[0].cancelled, true);
    await Promise.resolve();
    assert.equal(fixture.listeners.size, 1);
    animateContentChange(fixture.element);
    assert.equal(fixture.animations[1].cancelled, true);
    fixture.animations[2].finish();
    await Promise.resolve();
    assert.equal(fixture.listeners.size, 0);
  });
});

test('reduced motion skips animation and changing the preference cancels an active animation', async () => {
  const fixture = motionFixture();
  await withPreference(fixture.preference, async () => {
    fixture.preference.matches = true;
    animateContentChange(fixture.element);
    assert.equal(fixture.animations.length, 0);
    fixture.preference.matches = false;
    animateContentChange(fixture.element);
    fixture.preference.matches = true;
    for (const callback of fixture.listeners) callback();
    await Promise.resolve();
    assert.equal(fixture.animations[0].cancelled, true);
    assert.equal(fixture.listeners.size, 0);
  });
  animateContentChange(null);
  animateContentChange({});
  animateContentChange({ hidden: true, animate: () => assert.fail('hidden content must not animate') });
});

test('workbench animates actual view changes only and still applies filters synchronously', async () => {
  const fixture = motionFixture();
  const original = globalThis.document;
  globalThis.document = { getElementById: () => null };
  const ctx = { currentViewMode: 'due', viewCourse: { ...fixture.element, classList: { toggle() {} } },
    persistPreferences() {}, applyFilters() { this.filtered = true; } };
  try {
    register(ctx);
    await withPreference(fixture.preference, async () => {
      ctx.setView('due', { skipPersist: true });
      assert.equal(fixture.animations.length, 0);
      ctx.setView('course');
      assert.equal(ctx.currentViewMode, 'course');
      assert.equal(ctx.filtered, true);
      assert.equal(fixture.animations.length, 1);
      ctx.setView('course');
      assert.equal(fixture.animations.length, 1);
      fixture.animations[0].finish();
      await Promise.resolve();
    });
  } finally {
    if (original === undefined) delete globalThis.document; else globalThis.document = original;
  }
});

test('page transitions are opted in by E3 templates, not study templates, and respect reduced motion', () => {
  const read = path => readFileSync(new URL(path, import.meta.url), 'utf8');
  const css = read('../shared/static/css/page-transitions.css');
  assert.match(css, /@view-transition\s*\{\s*navigation: none;/);
  assert.doesNotMatch(css, /navigation: auto/);
  assert.match(css, /body\s*\{\s*animation: e3-page-arrive 120ms/);
  assert.match(css, /prefers-reduced-motion: reduce[\s\S]*body\s*\{\s*animation: none;/);
  for (const path of ['web.html', 'home.html', 'login.html', 'settings/notifications.html', 'pages/course_workspace.html']) {
    assert.match(read(`../assignments/templates/${path}`), /include 'shared\/components\/page-transitions.html'/);
  }
  assert.doesNotMatch(read('../study/templates/admin_study_home.html'), /page-transitions/);
});

const homeSource = readFileSync(new URL('../assignments/static/js/home.js', import.meta.url), 'utf8');
const sceneNames = ['tasks', 'calendar', 'reminder'];

test('the homepage pauses all motion, respects reduced motion, and keeps art out of the interaction layer', () => {
  const css = readFileSync(new URL('../assignments/static/css/home.css', import.meta.url), 'utf8');
  const template = readFileSync(new URL('../assignments/templates/home.html', import.meta.url), 'utf8');
  const art = readFileSync(new URL('../assignments/templates/components/home-motion.html', import.meta.url), 'utf8');
  assert.match(css, /html\.motion-paused \.home-hero \*,\s*html\.motion-paused \.home-hero \*::after \{ animation-play-state: paused/);
  assert.match(css, /prefers-reduced-motion: reduce[\s\S]*\.home-page \*, \.home-page \*::after \{ animation: none/);
  assert.doesNotMatch(css, /(?:stat-shimmer|stat-pulse|perspective\(|ambient-drift|preview-float)/);
  assert.match(art, /<svg class="motion-art"[^>]*aria-hidden="true"/);
  assert.match(css, /\.motion-art\s*\{[^}]*pointer-events: none/);
  assert.deepEqual([...template.matchAll(/data-animation="([^"]+)"/g)].map(match => match[1]), sceneNames);
  for (const name of sceneNames) {
    assert.ok(art.includes('class="scene scene-' + name + '"'));
    assert.ok(css.includes('[data-scene="' + name + '"] .scene-' + name));
  }
  for (const [frames] of css.matchAll(/@keyframes [^{]+\{(?:[^{}]|\{[^{}]*\})*\}/g)) {
    assert.doesNotMatch(frames, /\b(?:width|height|top|left|margin|padding|filter|box-shadow)\s*:/);
  }
});

function homeFixture(storage = new Map()) {
  const listeners = {};
  const classes = new Map();
  const root = { dataset: { theme: 'dark' }, classList: { toggle: (name, value) => classes.set(name, value) } };
  const button = animation => ({
    dataset: { animation }, hidden: true,
    setAttribute(key, value) { this[key] = value; },
    addEventListener(name, callback) { this[name] = callback; },
  });
  const buttons = sceneNames.map(button);
  const homeThemeToggle = button();
  const pauseScene = button();
  const controls = { hidden: true, querySelectorAll: () => buttons };
  const addEventListener = (name, callback) => { listeners[name] = callback; };
  const document = {
    hidden: true, documentElement: root, addEventListener,
    getElementById: id => ({ homeThemeToggle, pauseScene })[id],
    querySelector: selector => selector === '.scene-controls' ? controls : null,
  };
  const localStorage = storage
    ? { getItem: key => storage.get(key), setItem: (key, value) => storage.set(key, value) }
    : { getItem() { throw Error('blocked'); }, setItem() { throw Error('blocked'); } };
  runInNewContext(homeSource, { document, window: { addEventListener }, localStorage });
  return { document, root, classes, listeners, controls, buttons, homeThemeToggle, pauseScene };
}

test('homepage rotates through all three illustrations before repeating, including cached visits', () => {
  const storage = new Map();
  const seen = [];
  for (let i = 0; i < 12; i++) {
    const { root, listeners, controls, buttons } = homeFixture(storage);
    const scene = root.dataset.scene;
    assert.equal(controls.hidden, false);
    assert.deepEqual(buttons.filter(b => b['aria-pressed'] === 'true').map(b => b.dataset.animation), [scene]);
    listeners.pageshow({ persisted: false });
    assert.equal(root.dataset.scene, scene);
    assert.notEqual(scene, seen.at(-1));
    seen.push(scene);
    if (seen.length % 3 === 0) assert.deepEqual(seen.slice(-3).sort(), [...sceneNames].sort());
    if (i === 11) {
      listeners.pageshow({ persisted: true });
      assert.notEqual(root.dataset.scene, scene);
    }
  }
});

test('homepage auto-pauses in a hidden tab and keeps manual pause and theme preferences', () => {
  const storage = new Map();
  const f = homeFixture(storage);
  assert.equal(f.classes.get('motion-paused'), true);
  f.document.hidden = false;
  f.listeners.visibilitychange();
  assert.equal(f.classes.get('motion-paused'), false);
  f.pauseScene.click();
  f.homeThemeToggle.click();
  const g = homeFixture(storage);
  assert.equal(g.homeThemeToggle.hidden, false);
  assert.equal(g.root.dataset.theme, 'light');
  g.document.hidden = false;
  g.listeners.visibilitychange();
  assert.equal(g.classes.get('motion-paused'), true);
  g.pauseScene.click();
  assert.equal(g.classes.get('motion-paused'), false);
});

test('manual selection determines the next visit and remains usable without browser storage', () => {
  for (const storage of [new Map(), null]) {
    const f = homeFixture(storage);
    for (const button of f.buttons) {
      button.click();
      assert.equal(f.root.dataset.scene, button.dataset.animation);
      assert.equal(button['aria-pressed'], 'true');
    }
    f.homeThemeToggle.click();
    f.pauseScene.click();
    f.listeners.pageshow({ persisted: true });
    assert.notEqual(f.root.dataset.scene, 'reminder');
    if (storage) {
      f.buttons[0].click();
      assert.notEqual(homeFixture(storage).root.dataset.scene, 'tasks');
    }
  }
});
