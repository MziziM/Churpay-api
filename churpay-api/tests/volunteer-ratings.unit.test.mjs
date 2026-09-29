import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const readiness = fs.readFileSync(new URL("../src/routes.readiness.js", import.meta.url), "utf8");
const payments = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("leaders and pastors rate volunteers through their own routes", () => {
  assert.match(readiness, /admin\("post", "\/admin\/serving\/terms\/:termId\/ratings"/);
  assert.match(readiness, /member\("post", "\/church-life\/my-teams\/terms\/:termId\/ratings"/);
  assert.match(readiness, /You cannot rate yourself\./);
});

test("a volunteer's own terms never carry the leaders' score or comments", () => {
  assert.match(payments, /normalizeVolunteerTermRow\)\.map\(\(row\) => \(\{ \.\.\.row, manualReviewScore: null, performanceNotes: null \}\)\)/);
});
