// The CRM calendar (founder 2026-10-22: "yes build all four", plan artifact CdZ1wmRyQpMNKfy2Fyzi6P). A church's next
// step is either an appointment or a to-do. A demo or a visit takes a block of time nothing else may share, with driving
// time between two stops in person; a call or a message is a to-do that is fitted into the gaps, never on top of an
// appointment. One check guards every way a time gets booked: the rep's own edits, logging, the planners, Postpone and
// the website's demo form. Times are church time (SAST, UTC+2 all year, no daylight saving).

// a message or a reminder ("Await reply", "Check in 3 weeks") takes no block of time: it only keeps off appointments
export const STEP_MINUTES = Object.freeze({ DEMO: 45, VISIT: 60, CALL: 15, TASK: 0, MESSAGE: 0 });
export const DRIVE_MINUTES = 30; // between two stops in person (founder 2026-10-22)
export const DRIVE_ACROSS_CITY = 60; // when the two churches are in different cities
export const DAY_START = 8 * 60; // the earliest a step is placed by Churpay: 08:00
export const DAY_END = 17 * 60 + 30; // a placed step ends by 17:30
const STEP = 15; // free times are looked for every quarter of an hour
const SAST = 2 * 3600e3;

// What a step is, from its words: "Demo" or "Demo online GOOGLE MEET" is a demo; "Message to book demo" and "First call:
// introduce Churpay and book a demo" are not (booking one is a call or a message).
export function stepKind(step) {
  const s = String(step || "").toLowerCase();
  if (!s.trim()) return "TASK";
  const aboutDemo = /\bdemo\b|\bpresent/.test(s);
  const booking = /\bbook|\bask\b|\bintroduce|\bconfirm|\bremind/.test(s);
  if (aboutDemo && !booking) return "DEMO";
  if (/^\s*(visit|go to|pop in|drop in)\b|\bvisit the church\b|\bsee them\b|\bmeet (them|the|pastor)/.test(s)) return "VISIT";
  if (/^\s*(first )?call\b|\bphone\b|\bring\b|\bcall\b/.test(s)) return "CALL";
  if (/whatsapp|message|\bsms\b|e-?mail|\bsend\b|\blink\b|\btext\b/.test(s)) return "MESSAGE";
  return "TASK";
}
export const isAppointment = (kind) => kind === "DEMO" || kind === "VISIT";
// a demo on a call or a video link is not in person, so no driving before or after it
export const isOnline = (step) => /online|google meet|\bmeet\b.*link|zoom|teams|video|virtual|\bcall\b|whatsapp/i.test(String(step || ""));
export const inPerson = (ev) => isAppointment(ev.kind) && (ev.kind === "VISIT" || !ev.online);

/** A lead's next step as a block on the calendar. */
export function eventOf(lead) {
  if (!lead?.nextStepAt) return null;
  const kind = stepKind(lead.nextStep);
  const start = new Date(lead.nextStepAt);
  if (!Number.isFinite(start.getTime())) return null;
  const minutes = STEP_MINUTES[kind];
  return {
    leadId: lead.id, churchName: lead.churchName || "", step: lead.nextStep || "", stage: lead.stage || null, kind,
    online: kind === "DEMO" ? isOnline(lead.nextStep) : false,
    start, end: new Date(start.getTime() + minutes * 60000), minutes,
    area: lead.area || null, town: lead.town || null, city: lead.city || null,
    driveMinutes: lead.driveMinutes == null ? null : Number(lead.driveMinutes),
  };
}

// Driving time between two stops in person: what the rep set for either church, else 30 minutes, or an hour when the
// two are in different cities.
export function driveBetween(a, b) {
  if (!inPerson(a) || !inPerson(b)) return 0;
  const set = [a.driveMinutes, b.driveMinutes].filter((m) => m != null && Number.isFinite(m));
  if (set.length) return Math.max(...set);
  const city = (e) => String(e.city || "").trim().toLowerCase();
  return city(a) && city(b) && city(a) !== city(b) ? DRIVE_ACROSS_CITY : DRIVE_MINUTES;
}

// How long before and after an appointment nothing else fits: its driving time when it is in person.
const pad = (ev) => (inPerson(ev) ? (ev.driveMinutes != null ? ev.driveMinutes : DRIVE_MINUTES) : 0);
const overlaps = (s1, e1, s2, e2) => s1 < e2 && s2 < e1;
// a to-do of no length (a message) still takes the minute it is at
const endOf = (ev) => (ev.end.getTime() > ev.start.getTime() ? ev.end.getTime() : ev.start.getTime() + 60000);

/**
 * What the booking runs into among the rep's other steps.
 * An appointment: other appointments it overlaps (reason OVERLAP) or leaves too little driving time between (DRIVE).
 * A to-do: the appointment (with its driving time) it would sit on, and for a call another call at the same time.
 */
export function clashesFor(booking, events) {
  const out = [];
  const bs = booking.start.getTime(), be = endOf(booking);
  for (const ev of events) {
    if (!ev || (booking.leadId && ev.leadId === booking.leadId)) continue;
    const es = ev.start.getTime(), ee = endOf(ev);
    if (isAppointment(booking.kind)) {
      if (!isAppointment(ev.kind)) continue;
      if (overlaps(bs, be, es, ee)) { out.push({ ...brief(ev), reason: "OVERLAP" }); continue; }
      const gap = driveBetween(booking, ev) * 60000;
      if (gap && overlaps(bs - gap, be + gap, es, ee)) out.push({ ...brief(ev), reason: "DRIVE", driveMinutes: gap / 60000 });
    } else if (isAppointment(ev.kind)) {
      const p = pad(ev) * 60000;
      if (overlaps(bs, be, es - p, ee + p)) out.push({ ...brief(ev), reason: overlaps(bs, be, es, ee) ? "OVERLAP" : "DRIVE" });
    } else if (booking.kind !== "MESSAGE" && ev.kind !== "MESSAGE" && booking.minutes && ev.minutes && overlaps(bs, be, es, ee)) {
      out.push({ ...brief(ev), reason: "OVERLAP" });
    }
  }
  // an online demo cannot happen while the rep drives between two stops in person
  if (isAppointment(booking.kind) && !inPerson(booking)) {
    for (const w of driveWindows(events.filter((e) => e && !(booking.leadId && e.leadId === booking.leadId)))) {
      if (overlaps(bs, be, w.start.getTime(), w.end.getTime()) && !out.some((c) => c.leadId === w.to.leadId)) out.push({ ...brief(w.to), reason: "DRIVE", driveMinutes: w.minutes });
    }
  }
  return out;
}
// the driving between two stops in person on the same day: from the end of the first, as long as it takes (or until
// the second starts, when there is less time than that)
function driveWindows(events) {
  const stops = events.filter(inPerson).sort((a, b) => a.start - b.start);
  const out = [];
  for (let i = 1; i < stops.length; i += 1) {
    const a = stops[i - 1], b = stops[i];
    if (new Date(a.start.getTime() + SAST).toISOString().slice(0, 10) !== new Date(b.start.getTime() + SAST).toISOString().slice(0, 10)) continue;
    const minutes = driveBetween(a, b);
    const start = new Date(Math.min(a.end.getTime(), b.start.getTime()));
    out.push({ from: a, to: b, minutes, start, end: new Date(start.getTime() + minutes * 60000) });
  }
  return out;
}
const brief = (ev) => ({ leadId: ev.leadId, churchName: ev.churchName, step: ev.step, kind: ev.kind, online: ev.online, start: ev.start.toISOString(), end: ev.end.toISOString() });

// church-time minutes of the day and day of the week for an instant
const local = (d) => { const l = new Date(d.getTime() + SAST); return { min: l.getUTCHours() * 60 + l.getUTCMinutes(), dow: l.getUTCDay() }; };
const atLocal = (d, minutes) => { const l = new Date(d.getTime() + SAST); l.setUTCHours(0, 0, 0, 0); return new Date(l.getTime() - SAST + minutes * 60000); };

/** Moves the booking to `start`, keeping its length. */
export const movedTo = (booking, start) => ({ ...booking, start, end: new Date(start.getTime() + booking.minutes * 60000) });

/**
 * The first times from `from` on (in quarter hours, weekdays 08:00 to 17:30) where the booking fits with nothing in
 * the way. `count` times, at least `spacing` minutes apart and at most `perDay` on one day.
 */
export function freeTimes(booking, events, { from = booking.start, count = 1, spacing = 0, perDay = 99, days = 21, now = new Date() } = {}) {
  const out = []; const perDayCount = {};
  let t = new Date(Math.max(from.getTime(), now.getTime()));
  t = new Date(Math.ceil(t.getTime() / (STEP * 60000)) * STEP * 60000);
  const stop = t.getTime() + days * 864e5;
  while (t.getTime() < stop && out.length < count) {
    const { min, dow } = local(t);
    if (dow === 0 || dow === 6 || min + booking.minutes > DAY_END) { t = atLocal(new Date(t.getTime() + 864e5), DAY_START); continue; }
    if (min < DAY_START) { t = atLocal(t, DAY_START); continue; }
    const day = new Date(t.getTime() + SAST).toISOString().slice(0, 10);
    const last = out[out.length - 1];
    const spaced = !last || t.getTime() - last.getTime() >= spacing * 60000;
    if (spaced && (perDayCount[day] || 0) < perDay && !clashesFor(movedTo(booking, t), events).length) {
      out.push(t); perDayCount[day] = (perDayCount[day] || 0) + 1;
    }
    t = new Date(t.getTime() + STEP * 60000);
  }
  return out;
}

/**
 * The check every booking goes through. An appointment that runs into another is refused (with up to four free times
 * to offer) unless the rep chose "Book anyway"; a to-do that sits on an appointment is moved to the next free gap by
 * itself and the rep is told.
 */
export function checkBooking(booking, events, { force = false, now = new Date() } = {}) {
  const clashes = clashesFor(booking, events);
  if (!clashes.length) return { ok: true, at: booking.start };
  if (isAppointment(booking.kind)) {
    if (force) return { ok: true, at: booking.start, forced: true, clashes };
    // two later the same day, then the next days
    const suggestions = freeTimes(booking, events, { from: booking.start, count: 4, spacing: 45, perDay: 2, now });
    return { ok: false, clashes, suggestions };
  }
  const [at] = freeTimes(booking, events, { from: booking.start, count: 1, now });
  if (!at) return { ok: true, at: booking.start, clashes }; // nothing free in three weeks: leave it where the rep put it
  return { ok: true, at, moved: { from: booking.start, to: at, because: clashes[0] } };
}

const fmt = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", weekday: "short", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", hour12: false });
const hm = (d) => new Date(d).toLocaleTimeString("en-ZA", { timeZone: "Africa/Johannesburg", hour: "2-digit", minute: "2-digit", hour12: false });
const kindWord = (k, online) => (k === "DEMO" ? (online ? "online demo" : "demo") : k === "VISIT" ? "visit" : k === "CALL" ? "call" : "step");

/** The words the rep reads when a booking is refused, e.g. "Wed 28 Oct 12:00–12:45 is your demo at St Pius X". */
export function clashMessage(booking, clashes) {
  const c = clashes[0];
  if (!c) return "";
  const what = `${kindWord(c.kind, c.online)} at ${c.churchName}`;
  const more = clashes.length > 1 ? ` and ${clashes.length - 1} more` : "";
  if (c.reason === "DRIVE") return `Too close to your ${what} (${hm(c.start)}–${hm(c.end)}): you need about ${c.driveMinutes || DRIVE_MINUTES} minutes to drive between them${more}.`;
  return `${fmt(c.start)}–${hm(c.end)} is your ${what}${more}.`;
}
export const movedMessage = (moved) => `Moved to ${fmt(moved.to)}: ${fmt(moved.from)} was during your ${kindWord(moved.because.kind, moved.because.online)} at ${moved.because.churchName}.`;

/**
 * Where to put new first steps for a rep (the morning planner, imports, inbound): one time for each kind given,
 * weekdays from tomorrow 09:00, half an hour apart, at most `perDay` a day counting what is already planned, never on
 * an appointment or another call.
 */
export function planFreeSlots(kinds, events, { perDay = 10, now = new Date(), hours = null } = {}) {
  const taken = {};
  for (const ev of events) {
    if (!ev || ev.start.getTime() < now.getTime()) continue;
    const day = new Date(ev.start.getTime() + SAST).toISOString().slice(0, 10);
    taken[day] = (taken[day] || 0) + 1;
  }
  // the times of day to try, in order: the rep's best-answered hours first when given (founder 2026-10-25: calls go
  // into the hours that answer best), else every half hour from 09:00
  const slots = Array.isArray(hours) && hours.length
    ? hours.flatMap((h) => [h * 60, h * 60 + 30]).filter((m) => m >= DAY_START && m < DAY_END)
    : Array.from({ length: Math.floor((DAY_END - 9 * 60) / 30) }, (_, i) => 9 * 60 + i * 30);
  const out = []; const placed = [...events];
  const first = atLocal(new Date(now.getTime() + 864e5), 0);
  let d = 0;
  for (const kind of kinds) {
    let at = null;
    while (!at && d < 120) {
      const day = new Date(first.getTime() + d * 864e5);
      const key = new Date(day.getTime() + SAST).toISOString().slice(0, 10);
      const { dow } = local(day);
      if (dow === 0 || dow === 6 || (taken[key] || 0) >= perDay) { d += 1; continue; }
      for (const m of slots) {
        if (m + STEP_MINUTES[kind] > DAY_END) continue;
        const b = { leadId: null, kind, minutes: STEP_MINUTES[kind], start: atLocal(day, m) };
        b.end = new Date(b.start.getTime() + b.minutes * 60000);
        // one planned step a slot, messages too (they take no time, but a rep still does them one by one)
        if (placed.some((p) => p.planned && p.start.getTime() === b.start.getTime()) || clashesFor(b, placed).length) continue;
        b.planned = true; at = b.start; placed.push(b); taken[key] = (taken[key] || 0) + 1; break;
      }
      if (!at) d += 1;
    }
    out.push(at);
  }
  return out;
}

/** A day's driving blocks between stops in person, for the calendar: from the end of one to the start of the next. */
export function drivingBlocks(events) {
  return driveWindows(events).map((w) => ({ from: w.from.churchName, to: w.to.churchName, fromLeadId: w.from.leadId, toLeadId: w.to.leadId, start: w.start.toISOString(), end: w.end.toISOString(), minutes: w.minutes, short: w.to.start.getTime() - w.from.end.getTime() < w.minutes * 60000 }));
}

/**
 * The to-dos that sit on an appointment (or a call on another call) moved into the next free gap, earliest first.
 * Demos and visits stay where they are. Returns [{ leadId, churchName, step, from, to, because }].
 */
export function tidyMoves(events, { now = new Date() } = {}) {
  const fixed = events.filter((e) => isAppointment(e.kind) || e.start.getTime() < now.getTime());
  const todos = events.filter((e) => !isAppointment(e.kind) && e.start.getTime() >= now.getTime()).sort((a, b) => a.start - b.start);
  // the ones already in a free place keep it first, so a moved call never pushes out one that was fine
  const placed = [...fixed]; const toMove = [];
  for (const ev of todos) (clashesFor(ev, placed).length ? toMove : placed).push(ev);
  const moves = [];
  for (const ev of toMove) {
    const because = clashesFor(ev, placed)[0];
    const [at] = freeTimes(ev, placed, { from: ev.start, count: 1, now });
    if (!at) { placed.push(ev); continue; }
    placed.push(movedTo(ev, at));
    moves.push({ leadId: ev.leadId, churchName: ev.churchName, step: ev.step, from: ev.start.toISOString(), to: at.toISOString(), because });
  }
  return moves;
}

// ---- reading and guarding a rep's week in the database --------------------------------------------------------------
const LEAD_EVENT_COLUMNS = `id, church_name as "churchName", next_step as "nextStep", next_step_at as "nextStepAt", stage, area, town, city, drive_minutes as "driveMinutes"`;
/** A rep's next steps between two times as calendar blocks (a lost church has none). */
export async function repEvents(dbLike, ownerEmail, from, to) {
  if (!ownerEmail) return [];
  const rows = await dbLike.any(
    `select ${LEAD_EVENT_COLUMNS} from sales_leads
      where lower(owner_email) = lower($1) and next_step_at >= $2 and next_step_at < $3 and stage <> 'LOST' and next_step is not null`,
    [ownerEmail, new Date(from), new Date(to)]);
  return rows.map(eventOf).filter(Boolean);
}

/**
 * The check for one church's next step. Returns { at, moved, forced, clashes } to save, or { refused } with the words,
 * the clashes and the free times to offer. A time in the past (logging what happened) and a church nobody owns are
 * not checked.
 */
export async function guardBooking(dbLike, { lead, ownerEmail, step, at, bookAnyway = false, now = new Date() }) {
  const when = at ? new Date(at) : null;
  if (!when || !Number.isFinite(when.getTime()) || !ownerEmail || when.getTime() < now.getTime() - 15 * 60000) return { at: when };
  if (["WON", "LOST"].includes(String(lead?.stage || "").toUpperCase())) return { at: when };
  const booking = eventOf({ ...lead, nextStep: step, nextStepAt: when });
  if (!booking) return { at: when };
  const events = await repEvents(dbLike, ownerEmail, new Date(when.getTime() - 864e5), new Date(when.getTime() + 22 * 864e5));
  const r = checkBooking(booking, events, { force: bookAnyway, now });
  if (!r.ok) {
    return { refused: { error: clashMessage(booking, r.clashes), code: "CLASH", booking: { kind: booking.kind, online: booking.online, start: booking.start.toISOString(), end: booking.end.toISOString(), minutes: booking.minutes }, clashes: r.clashes, suggestions: r.suggestions.map((d) => d.toISOString()) } };
  }
  return { at: r.at, forced: Boolean(r.forced), clashes: r.clashes || [], moved: r.moved ? { from: r.moved.from.toISOString(), to: r.moved.to.toISOString(), churchName: r.moved.because.churchName, message: movedMessage(r.moved) } : null };
}
export const forcedNote = (clashes) => `Booked anyway at the same time as ${clashes.map((c) => c.churchName).filter(Boolean).slice(0, 3).join(", ")}`;

// ---- website demo bookings (founder 2026-10-22, decision 4): the form offers only times when someone who takes them is
// free. Those are the sales reps marked "Gets website sign-ups"; with none, the owner, until a rep is set.
export async function demoTakers(dbLike) {
  const reps = await dbLike.any(
    `select lower(r.email) as email from sales_reps r
      where r.active and r.takes_inbound
        and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`);
  if (reps.length) return reps.map((r) => r.email);
  const owners = await dbLike.any(
    `select lower(r.email) as email from sales_reps r
      where r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'OWNER')`);
  return owners.map((r) => r.email);
}
const onlineMeeting = (meetingType) => /meet|zoom|teams|online|video|whatsapp/i.test(String(meetingType || ""));
const demoAt = (date, time) => new Date(`${date}T${time}:00+02:00`);
/** Is this rep free for a website demo at `at`? (online unless the church asked for one at the church) */
export function freeForDemo(events, at, meetingType = "Google Meet") {
  const booking = { leadId: null, kind: "DEMO", online: meetingType == null ? true : onlineMeeting(meetingType), minutes: STEP_MINUTES.DEMO, start: at, end: new Date(at.getTime() + STEP_MINUTES.DEMO * 60000) };
  return !clashesFor(booking, events).length;
}
/** The website's times (date + "HH:MM") between `from` and `days` later when nobody who takes demos is free. */
export async function busyDemoSlots(dbLike, { from = new Date(), days = 45, slots = [], meetingType = null } = {}) {
  const takers = await demoTakers(dbLike);
  if (!takers.length) return [];
  const start = new Date(`${new Date(from.getTime() + SAST).toISOString().slice(0, 10)}T00:00:00+02:00`);
  const end = new Date(start.getTime() + (days + 1) * 864e5);
  const weeks = await Promise.all(takers.map((email) => repEvents(dbLike, email, new Date(start.getTime() - 864e5), end)));
  const busy = [];
  for (let d = 0; d <= days; d += 1) {
    const date = new Date(start.getTime() + d * 864e5 + SAST).toISOString().slice(0, 10);
    for (const time of slots) {
      const at = demoAt(date, time);
      if (!weeks.some((events) => freeForDemo(events, at, meetingType))) busy.push({ date, time });
    }
  }
  return busy;
}
/** Of these reps, the ones free for the demo a website booking asked for (all of them when the lead has no demo time). */
export async function repsFreeForLead(dbLike, emails, lead) {
  const at = lead?.nextStepAt ? new Date(lead.nextStepAt) : null;
  if (!at || stepKind(lead.nextStep) !== "DEMO") return emails;
  const out = [];
  for (const email of emails) {
    const events = await repEvents(dbLike, email, new Date(at.getTime() - 864e5), new Date(at.getTime() + 864e5));
    if (freeForDemo(events, at, isOnline(lead.nextStep) ? "online" : "At the church")) out.push(email);
  }
  return out;
}
