import test from "node:test";
import assert from "node:assert/strict";
import { churchVolumes, freeLevels, rateBand, recentMonths } from "../src/card-giving-volume.js";

// Founder 2026-11-07: card giving per church per month in Owner › Growth › Card giving (WAPPoint price sheet 2026-11-06).
test("WAPPoint's rate band follows the month's card giving", () => {
  assert.deepEqual([rateBand(0).credit, rateBand(25000).credit, rateBand(25000.01).credit], [2.75, 2.75, 2.65]);
  assert.deepEqual(rateBand(150000), { credit: 2.45, debit: 1.95, upTo: 250000 });
  assert.deepEqual(rateBand(2000000), { credit: 2.25, debit: 1.55, upTo: null });
});

test("free rental levels: Tap on Phone above R5 000, SquarePOS above R15 000, PrintPOS above R45 000", () => {
  const at = (v) => freeLevels(v).filter((f) => f.free).map((f) => f.key);
  assert.deepEqual(at(5000), []);
  assert.deepEqual(at(5001), ["TAP_ON_PHONE"]);
  assert.deepEqual(at(20000), ["TAP_ON_PHONE", "SQUAREPOS"]);
  assert.deepEqual(at(50000), ["TAP_ON_PHONE", "SQUAREPOS", "MINIPOS", "PRINTPOS"]);
});

test("months are counted in South African time, newest first, across the year end", () => {
  assert.deepEqual(recentMonths(new Date("2026-11-30T23:30:00Z"), 2), ["2026-12", "2026-11"], "01:30 SAST on 1 December");
  assert.deepEqual(recentMonths(new Date("2027-01-10T08:00:00Z"), 3), ["2027-01", "2026-12", "2026-11"]);
});

test("each church is judged on last month, or this month until it has a full month", () => {
  const months = ["2026-11", "2026-10"];
  const v = churchVolumes([
    { churchId: "a", month: "2026-11", gifts: 3, total: "1900.00" },
    { churchId: "a", month: "2026-10", gifts: 40, total: "30000.00" },
    { churchId: "b", month: "2026-11", gifts: 2, total: "6000" },
  ], months);
  assert.equal(v.a.judgedOn, "lastMonth");
  assert.equal(v.a.band.credit, 2.65);
  assert.deepEqual(v.a.thisMonth, { gifts: 3, total: 1900 });
  assert.equal(v.b.judgedOn, "thisMonth");
  assert.deepEqual(v.b.free.filter((f) => f.free).map((f) => f.key), ["TAP_ON_PHONE"]);
});
