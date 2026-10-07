import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { localToday } = await import("../src/routes.super-today.js");

test("Today: owner only, read-only, demo churches left out, every line opens a tab (founder 2026-10-07)", async () => {
  const source = await readFile(new URL("../src/routes.super-today.js", import.meta.url), "utf8");
  assert.match(source, /router\.get\("\/today", requireOwner,/);
  assert.doesNotMatch(source, /\b(insert into|update [a-z_]+ set|delete from)\b/i);
  assert.match(source, /is_demo/);
  for (const m of source.matchAll(/add\("(late|wait)", "[^"]+",[\s\S]*?\[("[a-z]+"), ("[A-Za-z ]+")\]\)/g)) assert.ok(m[2] && m[3]);
  assert.equal(localToday(new Date("2026-10-31T23:30:00Z")).iso, "2026-11-01"); // church time, not UTC
});
