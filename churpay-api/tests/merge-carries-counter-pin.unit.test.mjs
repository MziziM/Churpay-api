// Founder 2026-11-23: "for counters why we removed lesedi as witness only shows thabiso and elvis?" Her PIN was on a
// record that a merge closed on 6 October; the record kept had none, so the kiosk stopped offering her.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");

test("a merge carries the usher's or counter's PIN to the person kept, and never replaces a PIN they have", () => {
  const src = read("src/member-merge.js");
  assert.match(src, /counter_pin_hash = coalesce\(k\.counter_pin_hash, \$25\),/);
  assert.match(src, /fullName, keptEmail, dup\.counter_pin_hash \|\| null\]/);
  // undoing the merge takes it back off
  const fields = src.slice(src.indexOf("const MEMBER_RESTORE_FIELDS = ["), src.indexOf("async function setMemberFrom"));
  assert.match(fields, /"counter_pin_hash"\]/);
  // and the PIN is still never written into the merge's readable record
  assert.match(src, /for \(const secret of \[[^\]]*"counter_pin_hash"/);
});

test("the catch-up for past merges is a dry run unless told, touches nobody who has a PIN and prints no PIN", () => {
  const script = read("scripts/ops/carry-counter-pins.mjs");
  assert.match(script, /const apply = process\.argv\.includes\("--apply"\);/);
  assert.match(script, /where mm\.undone_at is null and d\.deleted_at is not null and d\.counter_pin_hash is not null/);
  assert.match(script, /if \(person\.has_pin \|\| done\.has\(person\.id\)\) continue;/);
  assert.match(script, /where id = \$1 and deleted_at is null and counter_pin_hash is null/);
  assert.doesNotMatch(script, /console\.log\([^)]*g\.pin/);
});
