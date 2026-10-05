import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://localhost/unused";
const { money, sastParts, runOpsReport, opsRecipients } = await import("../src/ops-reports.js");

// Founder 2026-10-05: the three ops reports run on Churpay's own servers and email the owner.
test("money is South African: space for thousands, comma for cents", () => {
  assert.equal(money(1234.5), "R1 234,50");
  assert.equal(money(0), "R0,00");
});

test("Johannesburg day and hour decide the slot", () => {
  const p = sastParts(new Date("2026-10-04T07:30:00Z")); // 09:30 SAST, a Sunday
  assert.deepEqual([p.date, p.hour, p.day], ["2026-10-04", 9, 0]);
});

test("off production nothing is sent unless asked", async () => {
  const prev = process.env.NODE_ENV; process.env.NODE_ENV = "test";
  const r = await runOpsReport("daily");
  process.env.NODE_ENV = prev;
  assert.equal(r.skipped, true);
});

test("reports go to the owner's alert addresses; the workers schedule all three, read-only", async () => {
  process.env.OPS_REPORT_EMAILS = "a@x.test, b@x.test";
  assert.deepEqual(opsRecipients(), ["a@x.test", "b@x.test"]);
  delete process.env.OPS_REPORT_EMAILS;
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /scheduleDailySast\(run\("daily"\), 7, 0\);/);
  assert.match(index, /for \(const hour of \[7, 9, 11, 13\]\) scheduleDailySast\(run\("sunday", 0\), hour, 2\);/);
  assert.match(index, /scheduleDailySast\(run\("weekly", 1\), 8, 0\);/);
  const src = await readFile(new URL("../src/ops-reports.js", import.meta.url), "utf8");
  assert.doesNotMatch(src, /\b(update|delete from|insert into) (church|members|payment_intents|transactions|sales_)/i);
});
