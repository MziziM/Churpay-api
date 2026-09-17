import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const betaSource = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));

test("beta transaction displays prefer the donation amount over the amount charged", () => {
  const helper = betaSource.match(/function txAmount\(tx\)\s*\{([\s\S]*?)\n\s*\}/)?.[1] || "";

  assert.match(
    helper,
    /firstNumber\(\[tx && tx\.amount,\s*tx && tx\.donationAmount,\s*tx && tx\.donation_amount,\s*tx && tx\.amountGross,\s*tx && tx\.amount_gross\]/
  );
  assert.doesNotMatch(helper, /firstNumber\(\[tx && tx\.amountGross/);
});

test("beta giving surfaces consistently use the donation amount helper", () => {
  [
    "renderRecentGiving",
    "methodBreakdown",
    "renderTopGivers",
    "renderFinanceOverviewPage",
    "renderGivingPage",
    "buildCommandItems",
  ].forEach((functionName) => {
    const start = betaSource.indexOf(`function ${functionName}(`);
    const end = betaSource.indexOf("\n    function ", start + 1);
    const functionSource = start >= 0 ? betaSource.slice(start, end >= 0 ? end : undefined) : "";
    assert.match(functionSource, /txAmount\(/, `${functionName} should use txAmount()`);
  });
});
