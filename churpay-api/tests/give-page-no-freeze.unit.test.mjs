import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

// 2026-11-11: the give page froze for every church with a welcome line. A watcher on #subtitle re-runs the church
// header, and the header wrote the welcome line into #subtitle every time, which set the watcher off again, without
// end. The header now writes the title and the subtitle only when their words change.
const js = fs.readFileSync(new URL("../public/assets/brand/give-sunset.js", import.meta.url), "utf8");

test("the give page header never rewrites the subtitle it is watching with the same words", () => {
  assert.match(js, /new MutationObserver\(function \(\) \{ renderHeader\(\); \}\)\.observe\(sub,/);
  assert.match(js, /if \(sub\.textContent !== c\.welcomeLine\) sub\.textContent = c\.welcomeLine;/);
  assert.doesNotMatch(js, /\{ sub\.textContent = c\.welcomeLine;/);
  assert.match(js, /if \(title\.textContent !== 'Give to ' \+ c\.name\) title\.textContent = 'Give to ' \+ c\.name;/);
});
