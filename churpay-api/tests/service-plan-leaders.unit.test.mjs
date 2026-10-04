import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Founder 2026-10-04, from a printed plan: leaders already chosen on the service's teams must not be picked again,
// and the printout should read like a running order (clock times, church on top, no type labels).
const plans = await readFile(new URL("../public/admin/beta-plans.js", import.meta.url), "utf8");
const css = await readFile(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");
const server = await readFile(new URL("../src/routes.readiness.js", import.meta.url), "utf8");

test("an item takes its leader from the matching team on the service, and follows it", () => {
  assert.match(plans, /function teamLeaderFor\(item\)/);
  assert.match(plans, /x\.team === t\.ministry_name && x\.name === p\.full_name/); // the team's leader on Serving
  assert.match(plans, /if \(applyTeamLeaders\(\)\) savePlan\(\)/); // a team change moves the leaders
  assert.match(plans, /leaderFromTeam: !!autoLeader && form\.leader\.value\.trim\(\) === autoLeader/);
  assert.match(server, /leaderFromTeam: item\.leaderFromTeam === true/);
});

test("times are the service's clock, not minutes in", () => {
  assert.match(plans, /function startClock\(elapsed\)/);
  assert.doesNotMatch(plans, /var start = clock\(elapsed\)/);
});

test("the printout: church on top, leader once, no kind chips, no browser margins", () => {
  const print = plans.slice(plans.indexOf("function openPrint()"), plans.indexOf("/* ---------- events ---------- */"));
  assert.match(print, /plan-print-head/);
  assert.match(print, /Serving on this service/);
  assert.doesNotMatch(print, /stw\(k\[3\], k\[1\]\)/);
  assert.match(css, /@page\{size:A4;margin:0\}/);
});
