// Kept promises (founder 2026-11-16: "how can we make sure sales reps don't miss appointments and follow-up messages
// they promised to send"; "build all five"). Churpay never messages the church here: every nudge goes to the rep.
//   1 A promise is a dated step   a rep's entry on an open church is saved with what happens next and when (the form and
//                                 the activities route); that step is one row in sales_promises
//   2 Reminders before it is due  the evening before a demo or visit and an hour before it: the CRM bell and a
//                                 WhatsApp to the rep (the approved sales_pipeline_reminder). An ordinary promised
//                                 step (a call, a message) no longer rings when it falls due: see FEWER below
//   3 One tap                     the bell opens the church with the planned step's action ready (public/super/sales-crm.js)
//   4 Missed steps escalate       two hours late the rep is nudged, once for all her late steps together; at 17:00
//                                 the owner is told who kept what; a demo
//                                 or visit whose time passed must be answered (done, moved, no-show) before anything else
//   5 A score                     promises kept on their day, per rep, this week
// FEWER (founder 2026-11-24, with a photo of a rep's bell: "sales rep doesnt want these so much reminders as they make
// her miss important ones"). Her list was mostly "Promised now: ..." lines, one for every call and message she had
// planned, each with a WhatsApp, and the demo reminders were lost among them. Now: demos and visits keep every
// reminder; an ordinary step does not ring at its time (it is on her Today list already); the steps still not done two
// hours later come as ONE reminder, not one each.
import { stepKind, isAppointment } from "./sales-calendar.js";
import { notifyRep } from "./sales-rep-tools.js";

const TZ = "Africa/Johannesburg";
const SAST = 2 * 3600e3;
const clip = (v, n) => (v == null ? "" : String(v).replace(/\s+/g, " ").trim().slice(0, n));
const hm = (d) => new Date(d).toLocaleTimeString("en-ZA", { timeZone: TZ, hour: "2-digit", minute: "2-digit", hour12: false });
const localDay = (d) => new Date(new Date(d).getTime() + SAST).toISOString().slice(0, 10);
const endOfLocalDay = (d) => new Date(`${localDay(d)}T23:59:59+02:00`);
const first = (name) => String(name || "").trim().split(/\s+/)[0] || "there";
// (times are compared to the second throughout: one written by the database keeps microseconds, one from the API does not)
// what counts as having done it: the rep reached out or met them (a note or a re-plan does not)
export const CONTACT_KINDS = ["CALL", "WHATSAPP", "EMAIL", "VISIT", "DEMO", "SMS"];
export const APPOINTMENT_GRACE_MS = 30 * 60000; // a demo is asked about half an hour after its time

/** Monday 00:00 church time of the week `now` falls in, and the Monday after. */
export function weekRange(now = new Date()) {
  const day = localDay(now); const dow = (new Date(`${day}T12:00:00Z`).getUTCDay() + 6) % 7;
  const from = new Date(new Date(`${day}T00:00:00+02:00`).getTime() - dow * 864e5);
  return { from, to: new Date(from.getTime() + 7 * 864e5) };
}

/**
 * How a promise ended, from what happened on the church after it was made. `contactAt` is the first call, message, visit
 * or demo logged after the promise was made (null when there was none); `leadOpen` says the church is still being worked.
 */
export function settle(promise, { contactAt = null, leadOpen = true, now = new Date() } = {}) {
  if (contactAt) return { status: new Date(contactAt) <= endOfLocalDay(promise.dueAt) ? "KEPT" : "LATE", doneAt: new Date(contactAt) };
  if (!leadOpen) return { status: "DROPPED", doneAt: null };
  return { status: "MOVED", doneAt: null, now };
}

/** The score from a week's promises: kept on the day against everything that fell due (moved and dropped are left out). */
export function score(rows, now = new Date()) {
  let kept = 0, late = 0, missed = 0, open = 0;
  for (const r of rows) {
    if (r.status === "KEPT") kept += 1;
    else if (r.status === "LATE") late += 1;
    else if (r.status === "OPEN") { if (endOfLocalDay(r.dueAt) < now) missed += 1; else if (new Date(r.dueAt) <= now) open += 1; }
  }
  const total = kept + late + missed;
  return { kept, late, missed, dueNow: open, total, rate: total ? Math.round((kept / total) * 100) : null };
}

/**
 * Called when a rep saves an entry: the church's open promise is settled against what was just logged, and the step the
 * rep set (with its time) becomes the new promise. A step Churpay planned by itself is not a promise.
 */
export async function recordPromise(db, { leadId, ownerEmail, step, at, madeBy, repChose = true, now = new Date() }) {
  await settleLead(db, leadId, { now });
  const due = at ? new Date(at) : null;
  if (!ownerEmail || !clip(step, 160) || !due || !Number.isFinite(due.getTime())) return null;
  const kind = stepKind(step);
  if (!repChose && !isAppointment(kind)) return null;
  // the same step at the same time is one promise (the job may already have found a booked demo)
  const twin = await db.oneOrNone(`select id from sales_promises where lead_id = $1 and status = 'OPEN' and abs(extract(epoch from (due_at - $2::timestamptz))) < 1`, [leadId, due]);
  if (twin) { await db.none(`update sales_promises set step = $2, kind = $3 where id = $1`, [twin.id, clip(step, 160), kind]); return twin; }
  return db.oneOrNone(
    `insert into sales_promises (lead_id, owner_email, step, kind, source, due_at, made_by, made_at)
     values ($1, lower($2), $3, $4, $5, $6, $7, clock_timestamp())
     on conflict (lead_id, due_at) where status = 'OPEN' do update set step = excluded.step, kind = excluded.kind
     returning id`, [leadId, ownerEmail, clip(step, 160), kind, isAppointment(kind) ? "APPOINTMENT" : "REP", due, madeBy || null]);
}

/** Open promises of one church (or all) whose step is no longer the church's next step are closed with how they ended. */
export async function settleLead(db, leadId = null, { now = new Date() } = {}) {
  const rows = await db.any(
    `select p.id, p.due_at as "dueAt", p.made_at as "madeAt", l.stage,
            (l.next_step_at is not null and abs(extract(epoch from (l.next_step_at - p.due_at))) < 1 and l.stage not in ('WON','LOST')) as "still",
            (select min(a.created_at) from sales_activities a where a.lead_id = p.lead_id and a.created_at > p.made_at
               and a.kind = any($2::text[]) and coalesce(a.actor_email, '') <> 'system') as "contactAt"
       from sales_promises p join sales_leads l on l.id = p.lead_id
      where p.status = 'OPEN' ${leadId ? "and p.lead_id = $1" : "and $1::uuid is null"}`, [leadId, CONTACT_KINDS]);
  let closed = 0;
  for (const r of rows) {
    // the step is still the plan and nothing was logged: it stays open (and counts as missed once its day is over)
    if (r.still && !r.contactAt) continue;
    const end = settle(r, { contactAt: r.contactAt, leadOpen: !["WON", "LOST"].includes(String(r.stage || "").toUpperCase()), now });
    await db.none(`update sales_promises set status = $2, done_at = $3, closed_at = now() where id = $1 and status = 'OPEN'`, [r.id, end.status, end.doneAt]);
    closed += 1;
  }
  return closed;
}

/** Booked demos and visits become promises by themselves, whoever booked them (the rep, the website, the calendar). */
export async function trackAppointments(db, { now = new Date() } = {}) {
  const rows = await db.any(
    `select l.id, lower(l.owner_email) as "ownerEmail", l.next_step as step, l.next_step_at as at from sales_leads l
      where l.owner_email is not null and l.next_step is not null and l.next_step_at >= $1::timestamptz - interval '1 day' and l.next_step_at < $1::timestamptz + interval '8 days'
        and l.stage not in ('WON','LOST')
        and not exists (select 1 from sales_promises p where p.lead_id = l.id and abs(extract(epoch from (p.due_at - l.next_step_at))) < 1)`, [now]);
  let made = 0;
  for (const r of rows) {
    if (!isAppointment(stepKind(r.step))) continue;
    await db.none(
      `insert into sales_promises (lead_id, owner_email, step, kind, source, due_at, made_by) values ($1, $2, $3, $4, 'APPOINTMENT', $5, 'system')
       on conflict (lead_id, due_at) where status = 'OPEN' do nothing`, [r.id, r.ownerEmail, clip(r.step, 160), stepKind(r.step), r.at]);
    made += 1;
  }
  return made;
}

const WORD = { DEMO: "Demo", VISIT: "Visit" };
const mark = (db, id, key) => db.oneOrNone(`update sales_promises set reminders = reminders || jsonb_build_object($2::text, now()) where id = $1 and not (reminders ? $2) returning id`, [id, key]);

/**
 * The reminders, run every few minutes between 06:00 and 21:00 church time. Each nudge is claimed on its promise first,
 * so it goes once however many servers run. `whatsapp({ to, firstName, summary })` sends the rep's WhatsApp (left out in
 * tests and when the switch is off); the bell always gets it.
 */
export async function runPromiseReminders(db, { now = new Date(), whatsapp = null } = {}) {
  const out = { tracked: 0, settled: 0, eve: 0, hour: 0, due: 0, late: 0, owner: 0, whatsapp: 0 };
  const hourNow = Number(hm(now).slice(0, 2));
  if (hourNow < 6 || hourNow >= 21) return out;
  out.tracked = await trackAppointments(db, { now });
  out.settled = await settleLead(db, null, { now });
  const open = await db.any(
    `select p.id, p.lead_id as "leadId", p.owner_email as "ownerEmail", p.step, p.kind, p.source, p.due_at as "dueAt", p.reminders,
            l.church_name as "churchName", r.full_name as "repName", r.phone as "repPhone", coalesce(r.digest_sms_enabled, true) as "phoneOn"
       from sales_promises p join sales_leads l on l.id = p.lead_id left join sales_reps r on lower(r.email) = p.owner_email
      where p.status = 'OPEN' and p.due_at >= $1::timestamptz - interval '2 days' and p.due_at < $1::timestamptz + interval '2 days'
      order by p.due_at`, [now]);
  const tell = async (p, kind, title, body, summary) => {
    await notifyRep(db, { to: p.ownerEmail, leadId: p.leadId, kind, title, body });
    if (whatsapp && p.repPhone && p.phoneOn && summary) {
      const r = await whatsapp({ to: p.repPhone, firstName: first(p.repName), summary: clip(summary, 160) }).catch((e) => ({ ok: false, error: e?.message }));
      if (r?.ok) out.whatsapp += 1; else if (r?.error && !r?.skipped) console.error("[sales-promises] WhatsApp to the rep failed", p.ownerEmail, r.error);
    }
  };
  const today = localDay(now), tomorrow = localDay(new Date(now.getTime() + 864e5));
  // the evening before: tomorrow's demos and visits, one WhatsApp per rep with all of them
  if (hourNow >= 17) {
    const byRep = new Map();
    for (const p of open) {
      if (p.source !== "APPOINTMENT" || localDay(p.dueAt) !== tomorrow || p.reminders?.eve) continue;
      if (!(await mark(db, p.id, "eve"))) continue;
      await notifyRep(db, { to: p.ownerEmail, leadId: p.leadId, kind: "PROMISE_SOON", title: `Tomorrow ${hm(p.dueAt)}: ${WORD[p.kind] || "Meeting"} at ${p.churchName}`, body: p.step });
      if (!byRep.has(p.ownerEmail)) byRep.set(p.ownerEmail, []);
      byRep.get(p.ownerEmail).push(p); out.eve += 1;
    }
    for (const list of byRep.values()) {
      const p = list[0];
      if (!whatsapp || !p.repPhone || !p.phoneOn) continue;
      const summary = `tomorrow ${list.slice(0, 3).map((x) => `${hm(x.dueAt)} ${(WORD[x.kind] || "meeting").toLowerCase()} at ${clip(x.churchName, 30)}`).join(", ")}${list.length > 3 ? ` and ${list.length - 3} more` : ""}`;
      const r = await whatsapp({ to: p.repPhone, firstName: first(p.repName), summary: clip(summary, 160) }).catch((e) => ({ ok: false, error: e?.message }));
      if (r?.ok) out.whatsapp += 1;
    }
  }
  const lateSteps = new Map();
  for (const p of open) {
    const due = new Date(p.dueAt).getTime(), t = now.getTime();
    const appointment = p.source === "APPOINTMENT";
    // an hour before a demo or visit
    if (appointment && due > t && due - t <= 65 * 60000 && !p.reminders?.hour) {
      if (await mark(db, p.id, "hour")) { await tell(p, "PROMISE_SOON", `${hm(p.dueAt)} today: ${WORD[p.kind] || "Meeting"} at ${p.churchName}`, p.step, `${(WORD[p.kind] || "meeting").toLowerCase()} at ${p.churchName} at ${hm(p.dueAt)} today`); out.hour += 1; }
    }
    // (an ordinary promised step does not ring when it falls due: FEWER, at the top of this file)
    // two hours late, still today: a demo or visit asks what happened; ordinary steps are gathered per rep below
    if (t - due >= 2 * 3600e3 && localDay(p.dueAt) === today && !p.reminders?.late) {
      if (await mark(db, p.id, "late")) {
        if (appointment) await tell(p, "PROMISE_LATE", `What happened at ${p.churchName}?`, `The ${(WORD[p.kind] || "meeting").toLowerCase()} was at ${hm(p.dueAt)}. Say it was done, moved or a no-show.`, `say what happened at ${p.churchName}: the ${(WORD[p.kind] || "meeting").toLowerCase()} was at ${hm(p.dueAt)}`);
        else { if (!lateSteps.has(p.ownerEmail)) lateSteps.set(p.ownerEmail, []); lateSteps.get(p.ownerEmail).push(p); }
        out.late += 1;
      }
    }
  }
  // the ordinary steps that are two hours late: ONE reminder per rep, however many there are
  for (const list of lateSteps.values()) {
    const p = list[0];
    if (list.length === 1) await tell(p, "PROMISE_LATE", `Two hours late: ${p.step}`, `${p.churchName} is waiting since ${hm(p.dueAt)}.`, `${p.churchName} is still waiting: ${p.step} (promised ${hm(p.dueAt)})`);
    else {
      const names = list.slice(0, 6).map((x) => `${clip(x.churchName, 40)} (${clip(x.step, 40)}, ${hm(x.dueAt)})`).join(" · ") + (list.length > 6 ? ` and ${list.length - 6} more` : "");
      await tell({ ...p, leadId: null }, "PROMISE_LATE", `${list.length} promised steps are late`, names, `${list.length} promised steps are late: ${list.slice(0, 3).map((x) => clip(x.churchName, 28)).join(", ")}${list.length > 3 ? ` and ${list.length - 3} more` : ""}`);
    }
  }
  // 17:00: the owner hears, per rep, what was promised for today and not done
  if (hourNow >= 17) {
    const missed = open.filter((p) => localDay(p.dueAt) === today && new Date(p.dueAt) <= now && !p.reminders?.owner);
    const byRep = new Map();
    for (const p of missed) { if (!(await mark(db, p.id, "owner"))) continue; if (!byRep.has(p.ownerEmail)) byRep.set(p.ownerEmail, []); byRep.get(p.ownerEmail).push(p); }
    if (byRep.size) {
      const owners = (await db.any(`select lower(email) as email from super_admin_credentials where upper(coalesce(super_role, '')) = 'OWNER'`)).map((r) => r.email);
      for (const [rep, list] of byRep) {
        const name = first(list[0].repName || rep);
        const title = `${name}: ${list.length} promise${list.length === 1 ? "" : "s"} not kept today`;
        const body = list.slice(0, 6).map((p) => `${p.churchName} (${p.step}, ${hm(p.dueAt)})`).join(" · ") + (list.length > 6 ? ` and ${list.length - 6} more` : "");
        for (const to of owners) if (to !== rep) { await db.none(`insert into sales_notifications (recipient_email, kind, lead_id, title, body, actor_email) values ($1, 'PROMISE_MISSED', $2, $3, $4, $5)`, [to, list.length === 1 ? list[0].leadId : null, clip(title, 200), clip(body, 600), rep]); out.owner += 1; }
      }
    }
  }
  return out;
}

/** This week's promises for one rep (or everyone, by rep), with the score. */
export async function promiseScore(db, { repEmail = null, now = new Date() } = {}) {
  const { from, to } = weekRange(now);
  const rows = await db.any(
    `select p.owner_email as "ownerEmail", p.status, p.due_at as "dueAt", p.step, p.kind, p.lead_id as "leadId", l.church_name as "churchName", coalesce(r.full_name, p.owner_email) as "repName"
       from sales_promises p join sales_leads l on l.id = p.lead_id left join sales_reps r on lower(r.email) = p.owner_email
      where p.due_at >= $1 and p.due_at < $2 ${repEmail ? "and p.owner_email = lower($3)" : "and $3::text is null"}
      order by p.due_at`, [from, to, repEmail]);
  const byRep = new Map();
  for (const r of rows) { if (!byRep.has(r.ownerEmail)) byRep.set(r.ownerEmail, { email: r.ownerEmail, name: r.repName, rows: [] }); byRep.get(r.ownerEmail).rows.push(r); }
  const reps = [...byRep.values()].map((x) => ({ email: x.email, name: x.name, ...score(x.rows, now),
    missedList: x.rows.filter((r) => r.status === "OPEN" && new Date(r.dueAt) <= now).map((r) => ({ leadId: r.leadId, churchName: r.churchName, step: r.step, dueAt: r.dueAt, kind: r.kind })) }));
  return { from, to, reps, mine: repEmail ? reps[0] || { email: repEmail, ...score([], now), missedList: [] } : null };
}

/** Demos and visits of this rep whose time has passed with nothing said: the CRM asks about them before anything else. */
export async function unresolvedAppointments(db, repEmail, { now = new Date() } = {}) {
  await trackAppointments(db, { now }); // a demo booked a moment ago is known here without waiting for the job
  return db.any(
    `select p.lead_id as "leadId", l.church_name as "churchName", p.step, p.kind, p.due_at as "at", l.stage
       from sales_promises p join sales_leads l on l.id = p.lead_id
      where p.status = 'OPEN' and p.source = 'APPOINTMENT' and p.owner_email = lower($1) and p.due_at < $2::timestamptz - interval '30 minutes'
        and p.due_at > $2::timestamptz - interval '21 days' and l.next_step_at is not null and abs(extract(epoch from (l.next_step_at - p.due_at))) < 1 and l.stage not in ('WON','LOST')
      order by p.due_at limit 5`, [repEmail, now]);
}
