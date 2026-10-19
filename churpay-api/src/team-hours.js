// The team's hours (founder 2026-10-19: 'clock in system for sales rep and if the work extra hours we able to tell').
// Pure rules, shared by the HR routes, the pay run and the tests:
//   - a working day is the person's schedule (Mon–Fri 08:00–17:00, 1-hour lunch: 8 hours of work); a public holiday is off
//   - the lunch hour comes off a day once more than 5 hours were worked (Basic Conditions of Employment Act, s14)
//   - extra time is anything past the day's hours, or any time on a day off; it is paid only when the owner approved it
//     beforehand, up to the time approved, at 1.5× (2× on a Sunday or public holiday), or banked as time off
//   - a Sunday swapped for a weekday off is an ordinary working day, and the weekday becomes the day off
const TZ = "Africa/Johannesburg";

const pad = (n) => String(n).padStart(2, "0");
export const ymd = (d) => `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
const at = (s) => new Date(`${s}T12:00:00Z`);
export const addDays = (s, n) => { const d = at(s); d.setUTCDate(d.getUTCDate() + n); return ymd(d); };
/** 1 = Monday … 7 = Sunday */
export const isoDow = (s) => { const w = at(s).getUTCDay(); return w === 0 ? 7 : w; };
/** the Monday of the week a date falls in */
export const weekStart = (s) => addDays(s, 1 - isoDow(s));
export function localDate(value) {
  const d = new Date(new Date(value).toLocaleString("en-US", { timeZone: TZ }));
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}
export function localTime(value) {
  return new Date(value).toLocaleTimeString("en-ZA", { timeZone: TZ, hour: "2-digit", minute: "2-digit", hour12: false });
}
const minutesOf = (hhmm) => { const [h, m] = String(hhmm || "00:00").split(":").map(Number); return (h || 0) * 60 + (m || 0); };

// South Africa's public holidays (Public Holidays Act): fixed days, Good Friday and Family Day from Easter, and a
// holiday on a Sunday moves to the Monday
function easter(y) {
  const a = y % 19, b = Math.floor(y / 100), c = y % 100, d = Math.floor(b / 4), e = b % 4, f = Math.floor((b + 8) / 25), g = Math.floor((b - f + 1) / 3);
  const h = (19 * a + b - d - g + 15) % 30, i = Math.floor(c / 4), k = c % 4, l = (32 + 2 * e + 2 * i - h - k) % 7, m = Math.floor((a + 11 * h + 22 * l) / 451);
  const month = Math.floor((h + l - 7 * m + 114) / 31), day = ((h + l - 7 * m + 114) % 31) + 1;
  return `${y}-${pad(month)}-${pad(day)}`;
}
const FIXED = [["01-01", "New Year's Day"], ["03-21", "Human Rights Day"], ["04-27", "Freedom Day"], ["05-01", "Workers' Day"], ["06-16", "Youth Day"],
  ["08-09", "National Women's Day"], ["09-24", "Heritage Day"], ["12-16", "Day of Reconciliation"], ["12-25", "Christmas Day"], ["12-26", "Day of Goodwill"]];
const holidayCache = new Map();
export function publicHolidays(year) {
  if (holidayCache.has(year)) return holidayCache.get(year);
  const out = new Map();
  for (const [md, name] of FIXED) {
    const day = `${year}-${md}`;
    out.set(day, name);
    if (isoDow(day) === 7) out.set(addDays(day, 1), `${name} (moved to Monday)`);
  }
  const e = easter(year);
  out.set(addDays(e, -2), "Good Friday");
  out.set(addDays(e, 1), "Family Day");
  holidayCache.set(year, out);
  return out;
}
export const holidayName = (day) => publicHolidays(Number(day.slice(0, 4))).get(day) || null;

export function scheduleOf(emp = {}) {
  const days = Array.isArray(emp.workDays) && emp.workDays.length ? emp.workDays.map(Number) : [1, 2, 3, 4, 5];
  const start = String(emp.workStart || "08:00").slice(0, 5), end = String(emp.workEnd || "17:00").slice(0, 5);
  const lunch = Number.isFinite(Number(emp.lunchMinutes)) ? Number(emp.lunchMinutes) : 60;
  const dayMinutes = Math.max(0, minutesOf(end) - minutesOf(start) - lunch);
  // a set lunch time, e.g. 11:00 (founder 2026-10-19: 'sine takes break at 11 -12'); null = no set time
  const lunchStart = emp.lunchStart ? String(emp.lunchStart).slice(0, 5) : null;
  const lunchEnd = lunchStart ? `${pad(Math.floor((minutesOf(lunchStart) + lunch) / 60) % 24)}:${pad((minutesOf(lunchStart) + lunch) % 60)}` : null;
  return { days, start, end, lunch, lunchStart, lunchEnd, dayMinutes, weekMinutes: dayMinutes * days.length };
}
/** the hourly rate behind overtime: a monthly salary over the ordinary hours of an average month (52 weeks / 12) */
export function hourlyCents(baseSalaryCents, schedule) {
  const monthHours = (schedule.weekMinutes / 60) * (52 / 12);
  return monthHours > 0 ? Math.round(Number(baseSalaryCents || 0) / monthHours) : 0;
}

/**
 * One day of a timesheet.
 * entries: [{ in, out }] ISO times whose clock-in falls on this day; requests: the person's extra-hours requests;
 * leave: approved leave covering the day ({ kind }); now: for an entry still open today.
 */
export function timesheetDay({ day, schedule, entries = [], requests = [], leave = null, now = new Date(), today = localDate(now) }) {
  const dow = isoDow(day);
  const holiday = holidayName(day);
  const swapIn = requests.find((r) => r.kind === "SUNDAY_SWAP" && r.status === "APPROVED" && r.workDate === day);
  const swapOff = requests.find((r) => r.kind === "SUNDAY_SWAP" && r.status === "APPROVED" && r.offDate === day);
  const scheduled = Boolean(swapIn) || (schedule.days.includes(dow) && !holiday && !swapOff);
  const onLeave = Boolean(leave) && scheduled;
  let worked = 0; let open = false;
  for (const e of entries) {
    const end = e.out ? new Date(e.out) : day === today ? now : null;
    if (!e.out) open = true;
    if (end) worked += Math.max(0, Math.round((end - new Date(e.in)) / 60000));
  }
  // lunch comes off once: not when they clocked out for it themselves (a gap of most of the lunch hour between two
  // clock-ins); otherwise when they worked over 5 hours, or were in for the whole of a set lunch time
  const sorted = entries.filter((e) => e.out).slice().sort((x, y) => String(x.in).localeCompare(String(y.in)));
  let gapTaken = false;
  for (let i = 1; i < sorted.length; i += 1) if ((new Date(sorted[i].in) - new Date(sorted[i - 1].out)) / 60000 >= Math.max(15, schedule.lunch - 15)) gapTaken = true;
  const span = (x) => minutesOf(localTime(x));
  const coversSetLunch = Boolean(schedule.lunchStart) && entries.some((e) => (e.out || (day === today ? now.toISOString() : null))
    && span(e.in) <= minutesOf(schedule.lunchStart) && span(e.out || now.toISOString()) >= minutesOf(schedule.lunchEnd) && localDate(e.in) === day);
  const lunch = gapTaken ? 0 : coversSetLunch ? Math.min(schedule.lunch, worked) : worked > 300 ? Math.min(schedule.lunch, Math.max(0, worked - 300)) : 0;
  const net = worked - lunch;
  const expected = scheduled && !onLeave ? schedule.dayMinutes : 0;
  const extra = scheduled && !onLeave ? Math.max(0, net - schedule.dayMinutes) : net;
  const approved = requests.filter((r) => r.kind === "EXTRA" && r.status === "APPROVED" && r.workDate === day);
  const approvedMinutes = approved.reduce((n, r) => n + Number(r.minutes || 0), 0);
  const paidExtra = Math.min(extra, approvedMinutes);
  const firstIn = entries.length ? entries.map((e) => e.in).sort()[0] : null;
  const lastOut = entries.length && !open ? entries.map((e) => e.out).sort().slice(-1)[0] : null;
  const flags = [];
  if (open && day < today) flags.push("NO_CLOCK_OUT");
  if (scheduled && !onLeave && !entries.length && day <= today && dow <= 7) flags.push(day < today ? "NOT_CLOCKED" : "NOT_YET");
  if (scheduled && !onLeave && firstIn && minutesOf(localTime(firstIn)) > minutesOf(schedule.start) + 15) flags.push("LATE");
  if (scheduled && !onLeave && lastOut && day < today && net < schedule.dayMinutes - 30) flags.push("SHORT");
  if (extra - paidExtra >= 15) flags.push("UNAPPROVED_EXTRA");
  return {
    day, dow, holiday, scheduled, swappedIn: Boolean(swapIn), swappedOff: Boolean(swapOff), leave: onLeave ? leave.kind : null,
    firstIn: firstIn ? localTime(firstIn) : null, lastOut: lastOut ? localTime(lastOut) : null, open,
    workedMinutes: net, lunchMinutes: lunch, expectedMinutes: expected, extraMinutes: extra, paidExtraMinutes: paidExtra,
    multiplier: dow === 7 || holiday ? 2 : 1.5,
    payout: approved[0]?.payout || null, flags,
  };
}

/** a week (Monday to Sunday) of days, with its totals */
export function timesheetWeek({ monday, schedule, entries = [], requests = [], leave = [], now = new Date() }) {
  const today = localDate(now);
  const days = [];
  for (let i = 0; i < 7; i += 1) {
    const day = addDays(monday, i);
    const mine = entries.filter((e) => localDate(e.in) === day);
    const off = leave.find((l) => l.fromDate <= day && l.toDate >= day) || null;
    days.push(timesheetDay({ day, schedule, entries: mine, requests, leave: off, now, today }));
  }
  const sum = (k) => days.reduce((n, d) => n + d[k], 0);
  return { monday, days, workedMinutes: sum("workedMinutes"), expectedMinutes: sum("expectedMinutes"), extraMinutes: sum("extraMinutes"), paidExtraMinutes: sum("paidExtraMinutes"),
    flags: days.reduce((n, d) => n + d.flags.filter((f) => f !== "NOT_YET").length, 0) };
}

/** money for approved extra time taken as pay: minutes × hourly rate × 1.5 (Sunday or public holiday 2×) */
export function overtimeCents(days, hourly) {
  return Math.round(days.reduce((n, d) => n + (d.payout === "PAY" ? (d.paidExtraMinutes / 60) * hourly * d.multiplier : 0), 0));
}
export const hoursText = (min) => { const m = Math.max(0, Math.round(Number(min) || 0)); const h = Math.floor(m / 60), r = m % 60; return !h && r ? `${r} min` : r ? `${h} h ${r} min` : `${h} h`; };
