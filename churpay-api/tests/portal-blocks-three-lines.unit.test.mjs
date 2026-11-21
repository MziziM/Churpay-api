// Founder 2026-11-21, on Finance › Transactions: "can these block show only 3 lines instead of be long".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const sunset = read("public/admin/beta-sunset.js");
const fn = sunset.slice(sunset.indexOf("function capRows()"), sunset.indexOf("function renderAll()"));

test("a block shows three lines; the rest are one press away, so no line or button is lost", () => {
  assert.match(sunset, /var ROWS_SHOWN = 3, rowsOpen = \{\};/);
  assert.match(fn, /setClass\(el, 'is-extra', i >= ROWS_SHOWN\)/);
  assert.match(fn, /var label = open \? 'Show less' : 'Show all ' \+ lines\.length;/);
  assert.match(fn, /btn\.className = 'btn ghost rows-more'/);
  assert.match(read("public/admin/beta-sunset.css"), /\.rows\.is-capped>div\.is-extra\{display:none\}/);
  // three or fewer: nothing is folded and no button is shown
  assert.match(fn, /if \(lines\.length <= ROWS_SHOWN\) \{ if \(old\) old\.parentNode\.removeChild\(old\);/);
});

test("it runs with every redraw, for blocks that fill in later too, and only in the church portal", () => {
  assert.match(sunset, /markFailures\(\); dressTables\(\); capRows\(\); \}/);
  assert.match(sunset, /function scheduleCap\(\) \{ if \(capPending\) return;/);
  assert.match(fn, /if \(!IS_ADMIN\) return;/);
  assert.match(fn, /if \(rows\.closest\('\.cal-month'\)\) return;/); // the calendar's day list is not a block
});

test("it never keeps the page busy: a class is touched only when it really changes", () => {
  // classList.add/remove/toggle rewrite the class attribute even when nothing changes, which the page's watcher
  // would take as a change and redraw for ever
  assert.match(fn, /var setClass = function \(el, name, on\) \{ if \(el\.classList\.contains\(name\) !== !!on\) el\.classList\[on \? 'add' : 'remove'\]\(name\); \};/);
  assert.doesNotMatch(fn, /classList\.(toggle|add|remove)\(/);
  assert.match(sunset, /try \{ capRows\(\); \} catch \(_e\) \{\} if \(mo\) mo\.takeRecords\(\);/);
});

test("a block with two lists gives each its own button", () => {
  assert.match(fn, /var next = rows\.nextElementSibling; var old = next && next\.classList\.contains\('rows-more'\) \? next : null;/);
});
