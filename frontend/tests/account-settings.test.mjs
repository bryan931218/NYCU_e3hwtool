import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";

const script = readFileSync(new URL("../shared/static/js/account-settings.js", import.meta.url), "utf8");
const tick = () => new Promise(resolve => setImmediate(resolve));

function page(legacy, server, values = {}) {
  const localStorage = Object.assign(Object.create({
    getItem(key) { return this[key]; },
    removeItem(key) { delete this[key]; },
    setItem(key, value) { this[key] = value; },
  }), legacy);
  const window = { addEventListener() {} };
  const textContent = JSON.stringify({ scope:"account", values, url:"/api/account-settings" });
  const alert = { setAttribute() {}, style:{} };
  const document = { getElementById:()=>({textContent}), body:{append(){}}, createElement:()=>alert };
  runInNewContext(script, {
    window, document, localStorage, Blob, AbortSignal, setTimeout, clearTimeout, queueMicrotask,
    fetch:async (url, {body}) => {
      const {scope, changes} = JSON.parse(body);
      const status = await server(changes, scope, url);
      const values = Object.fromEntries(Object.entries(changes).map(([id, patch])=>[id, patch.value]));
      return {ok:status===200, status, json:async()=>({ok:true, values})};
    },
  });
  return { settings:window.e3Preferences, localStorage, alert };
}

test("only this account's missing settings migrate, isolating invalid entries", async () => {
  const saved = "e3:reading:account:115-1:123";
  const ref = "b".repeat(24);
  const calls = [];
  const {localStorage, settings, alert} = page({
    e3_theme:"dark", "e3:home:other":"[]", "e3:week-size:account":"normal",
    "e3:home:account":"{}", [saved]:JSON.stringify({saved:[ref], recent:[[ref, 12]]}),
  }, changes => {
    calls.push(changes);
    return changes.layout ? 400 : 200;
  }, {density:"compact"});
  await tick();
  assert.deepEqual(Object.keys(calls[0]), ["layout", "saved:115-1:123"]);
  assert.equal(calls.length, 3);
  assert.deepEqual(calls.at(-1)["saved:115-1:123"], {value:{[ref]:[0,0]}, import:true});
  assert.deepEqual(JSON.parse(localStorage[saved]), {recent:[[ref,12]]});
  assert.equal(settings.getItem("e3:week-size:account"), "compact");
  assert.equal(settings.getItem("e3_theme"), null);
  assert.equal(alert.hidden, false);
  settings.setItem("e3_theme", "light");
  await tick();
  assert.deepEqual(Object.keys(calls.at(-1)), ["e3_theme"]);
});

test("changes during a pending save preserve the previous edit as their base", async () => {
  let finish;
  const wait = new Promise(resolve => { finish = resolve; });
  const calls = [];
  const {settings} = page({}, changes => { calls.push(changes); return wait; });
  const key = "e3:weekly:account:115-1";
  settings.setItem(key, '{"pins":["9"]}');
  await tick();
  settings.setItem(key, '{"pins":["12"]}');
  finish(200);
  await tick();
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[1]["weekly:115-1"].before, {pins:["9"]});
  assert.deepEqual(calls[1]["weekly:115-1"].value, {pins:["12"]});
});
