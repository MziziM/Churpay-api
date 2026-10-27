import test from "node:test";
import assert from "node:assert/strict";
import { needsCouncil, canGiveYes, sortForChurch, checkCondition, valueLeft, gearRef, COUNCIL_FROM } from "../src/pass-it-on-rules.js";

test("the council's minute from R5 000 left on the register, and always for vehicles", () => {
  assert.equal(needsCouncil({ valueLeft: COUNCIL_FROM - 1, kind: "SOUND" }), false);
  assert.equal(needsCouncil({ valueLeft: COUNCIL_FROM, kind: "SOUND" }), true);
  assert.equal(needsCouncil({ valueLeft: 0, kind: "TRANSPORT" }), true);
});

test("the person who listed it does not give the yes, unless no one else can", () => {
  assert.equal(canGiveYes({ role: "pastor", memberId: "a", listedBy: "a", otherApprovers: 1 }).ok, false);
  assert.equal(canGiveYes({ role: "pastor", memberId: "a", listedBy: "a", otherApprovers: 0 }).ok, true);
  assert.equal(canGiveYes({ role: "finance", memberId: "b", listedBy: "a", otherApprovers: 1 }).ok, true);
  assert.equal(canGiveYes({ role: "comms", memberId: "b", listedBy: "a", otherApprovers: 1 }).ok, false);
});

test("the church's own province comes first, newest first inside it", () => {
  const out = sortForChurch([
    { id: 1, province: "KwaZulu-Natal", createdAt: "2026-10-27" },
    { id: 2, province: "Gauteng", createdAt: "2026-10-01" },
    { id: 3, province: "gauteng ", createdAt: "2026-10-20" },
  ], "Gauteng");
  assert.deepEqual(out.map((x) => x.id), [3, 2, 1]);
});

test("needs a fix must say what", () => {
  assert.ok(checkCondition("NEEDS_FIX", ""));
  assert.equal(checkCondition("NEEDS_FIX", "one channel crackles"), null);
  assert.ok(checkCondition("BROKEN", "x"));
});

test("value left is cost less straight-line depreciation, not below salvage", () => {
  const asset = { unit_cost: 9800, quantity: 1, salvage_value: 0, depreciation_method: "STRAIGHT_LINE", useful_life_months: 60, purchase_date: "2019-10-01" };
  assert.equal(valueLeft(asset, new Date("2026-10-27")), 0);
  assert.equal(valueLeft({ ...asset, purchase_date: "2024-10-01" }, new Date("2026-10-27")), 5880);
  assert.equal(valueLeft({ ...asset, depreciation_method: "NONE" }), 9800);
});

test("gear order numbers", () => {
  assert.equal(gearRef(2026, 7), "GEAR-2026-0007");
});
