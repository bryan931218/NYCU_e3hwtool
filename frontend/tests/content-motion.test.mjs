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
const sceneNames = ['delivery', 'deadline', 'finish', 'mail', 'notify', 'export', 'files'];

test('cover illustrations stay decorative and respect reduced motion and hidden tabs', () => {
  const css = readFileSync(new URL('../assignments/static/css/home.css', import.meta.url), 'utf8');
  const template = readFileSync(new URL('../assignments/templates/home.html', import.meta.url), 'utf8');
  const art = readFileSync(new URL('../assignments/templates/components/home-motion.html', import.meta.url), 'utf8');
  assert.match(css, /html\.motion-paused \.home-hero \* \{ animation-play-state: paused/);
  assert.match(css, /prefers-reduced-motion: reduce[\s\S]*\.home-page \* \{ animation: none/);
  assert.doesNotMatch(css, /background-image|stat-shimmer|stat-pulse/);
  assert.doesNotMatch(template, /scene-controls|data-animation|hero-description/);
  assert.match(art, /<svg class="motion-art"[^>]*aria-hidden="true"/);
  assert.match(css, /\.motion-art\s*\{[^}]*pointer-events: none/);
  assert.deepEqual([...art.matchAll(/data-story="([^"]+)"/g)].map(match => match[1]), sceneNames);
  for (const name of sceneNames) {
    assert.ok(css.includes(':not([data-scene="' + name + '"]) [data-story="' + name + '"]'));
  }
  for (const [frames] of css.matchAll(/@keyframes [^{]+\{(?:[^{}]|\{[^{}]*\})*\}/g)) {
    assert.doesNotMatch(frames, /\b(?:width|height|top|left|margin|padding|filter|box-shadow)\s*:/);
  }
});

test('only small details keep moving after the cover entrance in every scene', () => {
  const css = readFileSync(new URL('../assignments/static/css/home.css', import.meta.url), 'utf8');
  const loops = [...css.matchAll(/animation:\s*([^;]+infinite);/g)].map(match => match[1].split(',').at(-1).trim());
  const idleNames = new Set(loops.map(loop => loop.split(' ')[0]));
  assert.deepEqual(idleNames, new Set([
    'balance', 'blink', 'glance', 'glide', 'glimmer', 'sway', 'tick',
    'wave', 'bell-sway', 'typing', 'more-rows', 'scan', 'hover-craft', 'transfer',
  ]));
  for (const loop of loops) assert.ok(loop.includes('var(--idle-start)'), loop);
  assert.match(css, /\.fly \{ animation: fly var\(--idle-start\)/);
  assert.doesNotMatch(homeSource, /setInterval|requestAnimationFrame|setTimeout/);
});

function homeFixture(storage = new Map()) {
  const listeners = {};
  const classes = new Map();
  const root = { dataset: { theme: 'dark' }, classList: { toggle: (name, value) => classes.set(name, value) } };
  const homeThemeToggle = {
    hidden: true,
    setAttribute(key, value) { this[key] = value; },
    addEventListener(name, callback) { this[name] = callback; },
  };
  const coverDate = { parentElement: { hidden: true } };
  const addEventListener = (name, callback) => { listeners[name] = callback; };
  const document = {
    hidden: true, documentElement: root, addEventListener,
    getElementById: id => ({ homeThemeToggle, coverDate })[id],
    querySelectorAll: selector => selector === '[data-story]' ? sceneNames.map(story => ({ dataset: { story } })) : [],
  };
  const localStorage = storage
    ? { getItem: key => storage.get(key), setItem: (key, value) => storage.set(key, value) }
    : { getItem() { throw Error('blocked'); }, setItem() { throw Error('blocked'); } };
  runInNewContext(homeSource, { document, window: { addEventListener }, localStorage });
  return { document, root, classes, listeners, homeThemeToggle, coverDate };
}

test('homepage rotates through all illustrations before repeating, including cached visits', () => {
  const storage = new Map([['e3_home_scenes', 'tasks,calendar,reminder']]);
  const seen = [];
  const count = sceneNames.length;
  for (let i = 0; i < count * 4; i++) {
    const { root, listeners } = homeFixture(storage);
    const scene = root.dataset.scene;
    listeners.pageshow({ persisted: false });
    assert.equal(root.dataset.scene, scene);
    assert.notEqual(scene, seen.at(-1));
    seen.push(scene);
    if (seen.length % count === 0) assert.deepEqual(seen.slice(-count).sort(), [...sceneNames].sort());
    if (i === count * 4 - 1) {
      listeners.pageshow({ persisted: true });
      assert.notEqual(root.dataset.scene, scene);
    }
  }
});

test('returning visitors who saw the previous three scenes get all four new stories next', () => {
  const storage = new Map([['e3_home_scenes', 'delivery,finish,deadline']]);
  const seen = Array.from({ length: 4 }, () => homeFixture(storage).root.dataset.scene);
  assert.deepEqual(seen.sort(), ['export', 'files', 'mail', 'notify']);
});

test('homepage pauses in a hidden tab and shows the date and preferred theme on return', () => {
  const storage = new Map();
  const f = homeFixture(storage);
  assert.equal(f.classes.get('motion-paused'), true);
  f.document.hidden = false;
  f.listeners.visibilitychange();
  assert.equal(f.classes.get('motion-paused'), false);
  assert.equal(f.coverDate.parentElement.hidden, false);
  assert.match(f.coverDate.dateTime, /^\d{4}-\d{2}-\d{2}$/);
  f.homeThemeToggle.click();
  const g = homeFixture(storage);
  assert.equal(g.homeThemeToggle.hidden, false);
  assert.equal(g.root.dataset.theme, 'light');
});

test('homepage can choose a different scene on a history restore even when storage is blocked', () => {
  const f = homeFixture(null);
  const scene = f.root.dataset.scene;
  assert.ok(sceneNames.includes(scene));
  f.homeThemeToggle.click();
  f.listeners.pageshow({ persisted: true });
  assert.notEqual(f.root.dataset.scene, scene);
});
