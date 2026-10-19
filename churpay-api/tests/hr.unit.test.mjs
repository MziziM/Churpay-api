import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { workingDays, nextDue, deadlineState } = await import("../src/routes.super-hr.js");

test("HR: leave counts working days only; a deadline moves on a month or a year (founder 2026-10-07)", () => {
  assert.equal(workingDays("2026-10-12", "2026-10-16"), 5);
  assert.equal(workingDays("2026-10-10", "2026-10-11"), 0); // a weekend
  assert.equal(workingDays("2026-10-09", "2026-10-13"), 3); // Fri, Mon, Tue
  assert.equal(nextDue("2026-10-07", "MONTHLY"), "2026-11-07");
  assert.equal(nextDue("2026-01-31", "MONTHLY"), "2026-02-28");
  assert.equal(nextDue("2026-12-07", "MONTHLY"), "2027-01-07");
  assert.equal(nextDue("2026-03-15", "YEARLY"), "2027-03-15");
  assert.equal(deadlineState({ due_on: "2026-10-01", remind_days: 7 }, "2026-10-07"), "late");
  assert.equal(deadlineState({ due_on: "2026-10-10", remind_days: 7 }, "2026-10-07"), "soon");
  assert.equal(deadlineState({ due_on: "2026-12-10", remind_days: 7 }, "2026-10-07"), "later");
});

test("HR: a rep reaches only their own claims and leave; everything else is the owner's", async () => {
  const source = await readFile(new URL("../src/routes.super-hr.js", import.meta.url), "utf8");
  const routes = [...source.matchAll(/router\.(get|post|patch|delete)\("([^"]+)", (requireOwner|requireTeam)(, requireActiveRep)?,/g)];
  assert.ok(routes.length >= 18);
  const team = routes.filter((r) => r[3] === "requireTeam").map((r) => `${r[1]} ${r[2]}`).sort();
  // the rep's own clock and extra-hours requests (2026-10-19) join their claims and leave
  assert.deepEqual(team, ["get /hr/claims/:id/receipt", "get /hr/clock", "get /hr/me", "post /hr/claims", "post /hr/clock/in", "post /hr/clock/out", "post /hr/extra-hours", "post /hr/leave"]);
  // a rep's clock and requests are always their own: another person's id is honoured only for the owner
  assert.match(source, /if \(!isRep\(req\) && uuidOrNull\(b\.employeeId\)\) emp = /);
  assert.match(source, /owner \? "APPROVED" : "REQUESTED"/);
  for (const r of routes.filter((x) => x[3] === "requireTeam")) assert.ok(r[4], `${r[2]} checks the rep is still active`);
  // a rep's claim and leave are always their own, and wait for the owner; a receipt is only the claimant's
  assert.match(source, /isRep\(req\) \? "SUBMITTED" : "APPROVED"/);
  assert.match(source, /isRep\(req\) \? "REQUESTED" : "APPROVED"/);
  assert.match(source, /isRep\(req\) && row\.claimedBy !== actor\(req\)/);
  // approved claims are refunded untaxed in the pay run and marked paid with it
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(sales, /\+ cents\(item\.reimbursementCents\)/);
  assert.match(sales, /update team_expense_claims set status = 'PAID', paid_run_id = \$2/);
});
