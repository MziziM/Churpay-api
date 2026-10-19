import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { scheduleOf, hourlyCents, timesheetWeek, timesheetDay, overtimeCents, publicHolidays, holidayName, weekStart } from "../src/team-hours.js";

// founder 2026-10-19: clock in for sales reps; Mon–Fri 08:00–17:00 with a 1-hour lunch; extra hours approved beforehand,
// paid at 1.5× (2× Sunday or public holiday) or taken as time off; a Sunday swapped for a weekday off
const at = (day, hhmm) => new Date(`${day}T${hhmm}:00+02:00`).toISOString();
const entry = (day, a, b) => ({ in: at(day, a), out: b ? at(day, b) : null });
const s = scheduleOf({});

test("the default week is 8 hours a day, 40 a week; the hourly rate comes from the salary", () => {
  assert.equal(s.dayMinutes, 480);
  assert.equal(s.weekMinutes, 2400);
  assert.equal(hourlyCents(1500000, s), 8654); // R15 000 a month over 173.3 hours
});

test("South African public holidays, with a Sunday holiday moved to Monday", () => {
  const h = publicHolidays(2026);
  assert.equal(h.get("2026-04-03"), "Good Friday");
  assert.equal(h.get("2026-04-06"), "Family Day");
  assert.match(h.get("2026-08-10"), /moved to Monday/);
  assert.equal(holidayName("2026-09-24"), "Heritage Day");
  assert.equal(weekStart("2026-10-18"), "2026-10-12");
});

test("lunch, late starts, short days, missed clock-outs and extra time not approved are flagged", () => {
  const now = new Date("2026-10-21T13:00:00Z");
  const w = timesheetWeek({ monday: "2026-10-12", schedule: s, now, requests: [], entries: [
    entry("2026-10-12", "08:05", "17:10"), entry("2026-10-13", "08:40", "16:00"), entry("2026-10-14", "08:00", null), entry("2026-10-16", "07:55", "19:30")] });
  const d = Object.fromEntries(w.days.map((x) => [x.day, x]));
  assert.equal(d["2026-10-12"].workedMinutes, 485, "9 h 05 at work less the lunch hour");
  assert.deepEqual(d["2026-10-13"].flags, ["LATE", "SHORT"]);
  assert.deepEqual(d["2026-10-14"].flags, ["NO_CLOCK_OUT"]);
  assert.deepEqual(d["2026-10-15"].flags, ["NOT_CLOCKED"]);
  assert.equal(d["2026-10-16"].extraMinutes, 155);
  assert.deepEqual(d["2026-10-16"].flags, ["UNAPPROVED_EXTRA"]);
});

test("approved extra time is paid up to what was approved, at 1.5× on a Saturday and 2× on a Sunday", () => {
  const requests = [{ kind: "EXTRA", status: "APPROVED", workDate: "2026-10-17", minutes: 240, payout: "PAY" },
    { kind: "EXTRA", status: "APPROVED", workDate: "2026-10-25", minutes: 120, payout: "PAY" }];
  const sat = timesheetDay({ day: "2026-10-17", schedule: s, requests, entries: [entry("2026-10-17", "08:00", "13:30")] });
  assert.equal(sat.extraMinutes, 300); assert.equal(sat.paidExtraMinutes, 240); assert.equal(sat.multiplier, 1.5);
  const sun = timesheetDay({ day: "2026-10-25", schedule: s, requests, entries: [entry("2026-10-25", "09:00", "11:00")] });
  assert.equal(sun.paidExtraMinutes, 120); assert.equal(sun.multiplier, 2);
  assert.equal(overtimeCents([sat, sun], 8654), Math.round(4 * 8654 * 1.5 + 2 * 8654 * 2));
});

test("a Sunday swapped for a weekday off is an ordinary day, and the weekday is off", () => {
  const requests = [{ kind: "SUNDAY_SWAP", status: "APPROVED", workDate: "2026-10-18", offDate: "2026-10-19" }];
  const sun = timesheetDay({ day: "2026-10-18", schedule: s, requests, entries: [entry("2026-10-18", "08:00", "17:00")] });
  assert.equal(sun.scheduled, true); assert.equal(sun.expectedMinutes, 480); assert.equal(sun.extraMinutes, 0);
  const mon = timesheetDay({ day: "2026-10-19", schedule: s, requests, entries: [], today: "2026-10-20" });
  assert.equal(mon.scheduled, false); assert.deepEqual(mon.flags, []);
});

test("the clock is wired: routes, the pay run, the rep's page and the owner's HR tab", async () => {
  const hr = await readFile(new URL("../src/routes.super-hr.js", import.meta.url), "utf8");
  for (const r of ['"/hr/clock"', '"/hr/clock/in"', '"/hr/clock/out"', '"/hr/extra-hours"', '"/hr/hours"', '"/hr/time-entries/:id"']) assert.ok(hr.includes(r), r);
  assert.match(hr, /router\.post\("\/hr\/extra-hours\/:id\/:decision\(approve\|decline\)", requireOwner/, "only the owner decides");
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(sales, /cents\(item\.otherEarningsCents\) \+ cents\(item\.overtimeCents\)/, "overtime is part of gross pay");
  assert.match(sales, /update team_extra_hours set paid_run_id = \$2/, "paid with the run");
  const rep = await readFile(new URL("../public/super/sales-beta.html", import.meta.url), "utf8");
  assert.match(rep, /data-tab="hours"/); assert.match(rep, /ChurpayClock\.card\(\$\('slClock'\)\)/);
  const own = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(own, /qa-label">Hours</); assert.match(own, /ChurpayClock\.owner\(\$\('suHrHours'\)\)/);
});
