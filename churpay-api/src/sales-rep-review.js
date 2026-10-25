// The rep review (founder 2026-10-25: 'we need ai to analysis crm for sales rep so that we can see we can improve' →
// 'yes build it', preview artifact Urm8em3ZLapsUwVfsooPZD): what the CRM already knows about a rep's month or week, in
// numbers, and CHUR AI reading them. CRM › Coaching shows it; every Monday 07:00 each rep gets their last week by email
// and the owner the team's. A rep sees only their own; only the owner compares reps.
// the AI helpers are loaded when a reading is written, so the numbers and their tests need no database module
const salesAiOn = (env = process.env) => Boolean(String(env.OPENAI_API_KEY || "").trim()) && !/^(1|true|yes|on)$/i.test(String(env.SALES_AI_OFF || ""));

const TZ = "Africa/Johannesburg";
const SAST = 2 * 3600e3;
const pct = (a, b) => (b ? Math.round((a / b) * 100) : null);
const clip = (v, n) => (v == null ? "" : String(v).replace(/\s+/g, " ").trim().slice(0, n));

/** "2026-10" (a month) or "week:2026-10-19" (the week starting that Monday) → { from, to, label, key } in church time. */
export function reviewPeriod(value, now = new Date()) {
  const v = String(value || "");
  let m = /^week:(\d{4}-\d{2}-\d{2})$/.exec(v);
  if (m) {
    const from = new Date(`${m[1]}T00:00:00+02:00`);
    const to = new Date(from.getTime() + 7 * 864e5);
    const end = new Date(to.getTime() - 864e5);
    const f = (d) => d.toLocaleDateString("en-ZA", { timeZone: TZ, day: "numeric", month: "short" });
    return { key: v, from, to: to > now ? now : to, label: `Week of ${f(from)} to ${f(end)}`, kind: "week" };
  }
  m = /^(\d{4})-(\d{2})$/.exec(v);
  const month = m ? `${m[1]}-${m[2]}` : new Date(now.getTime() + SAST).toISOString().slice(0, 7);
  const from = new Date(`${month}-01T00:00:00+02:00`);
  const next = new Date(from); next.setUTCMonth(next.getUTCMonth() + 1);
  const to = next > now ? now : next;
  return { key: month, from, to, label: from.toLocaleDateString("en-ZA", { timeZone: TZ, month: "long", year: "numeric" }) + (next > now ? " so far" : ""), kind: "month" };
}
/** The Monday before `now` (church time) as a week period: last week, for the Monday email. */
export function lastWeekKey(now = new Date()) {
  const local = new Date(now.getTime() + SAST);
  const dow = (local.getUTCDay() + 6) % 7; // Monday 0
  local.setUTCDate(local.getUTCDate() - dow - 7);
  return `week:${local.toISOString().slice(0, 10)}`;
}

/** The sales reps (people who sign in as SALES), or one of them. */
export async function salesReps(db, email = null) {
  return db.any(
    `select lower(c.email) as email, coalesce(r.full_name, c.email) as name, coalesce(r.monthly_target, 10) as target
       from super_admin_credentials c left join sales_reps r on lower(r.email) = lower(c.email)
      where upper(coalesce(c.super_role, '')) = 'SALES' and ($1::text is null or lower(c.email) = lower($1)) and coalesce(r.active, true)
      order by 2`, [email]);
}

/** The numbers for some reps over a period. */
export async function reviewNumbers(db, { reps, period }) {
  const emails = reps.map((r) => r.email);
  const p = [emails, period.from, period.to];
  const A = `lower(a.actor_email) = any($1) and a.created_at >= $2 and a.created_at < $3`;
  const L = `lower(l.owner_email) = any($1)`;
  const one = (sql) => db.one(sql, p);
  const acts = await db.any(`select a.kind, coalesce(a.outcome, '') as outcome, count(*)::int as n,
                                    count(*) filter (where a.note is not null and length(a.note) > 15)::int as noted,
                                    count(*) filter (where a.chat::text like '%"CHURCH"%')::int as replies
                               from sales_activities a where ${A} group by 1, 2`, p);
  const sum = (f) => acts.filter(f).reduce((n, r) => n + r.n, 0);
  const calls = sum((r) => r.kind === "CALL"), reached = sum((r) => r.kind === "CALL" && r.outcome === "REACHED");
  const wa = sum((r) => r.kind === "WHATSAPP"), waReplies = acts.filter((r) => r.kind === "WHATSAPP").reduce((n, r) => n + r.replies, 0);
  const emailsSent = sum((r) => r.kind === "EMAIL" && r.outcome !== "REPLIED"), emailReplies = sum((r) => r.kind === "EMAIL" && r.outcome === "REPLIED");
  const contacts = sum((r) => ["CALL", "WHATSAPP", "EMAIL", "VISIT", "DEMO"].includes(r.kind));
  const noted = acts.filter((r) => ["CALL", "WHATSAPP", "EMAIL", "VISIT", "DEMO"].includes(r.kind)).reduce((n, r) => n + r.noted, 0);
  const effort = await one(`select count(*) filter (where a.kind <> 'STAGE')::int as entries, count(distinct (a.created_at at time zone '${TZ}')::date) filter (where a.kind <> 'STAGE')::int as days,
                                   count(*) filter (where a.kind = 'VISIT')::int as visits from sales_activities a where ${A}`);
  const speed = await one(`select count(*)::int as added, count(fa)::int as reached, count(*) - count(fa) as "notReached",
                                  round((percentile_cont(0.5) within group (order by extract(epoch from fa - created_at) / 86400))::numeric, 1)::float as "medianDays"
                             from (select l.created_at, (select min(a.created_at) from sales_activities a where a.lead_id = l.id and a.kind in ('CALL','WHATSAPP','EMAIL','VISIT','DEMO')) as fa
                                     from sales_leads l where ${L} and l.created_at >= $2 and l.created_at < $3) x`);
  const demos = await one(`select count(distinct a.lead_id) filter (where a.note ilike 'Demo booked%' or (a.kind = 'STAGE' and a.note like 'Moved to Demo%'))::int as booked,
                                  count(*) filter (where a.kind = 'DEMO')::int as done,
                                  count(*) filter (where a.kind = 'STAGE' and a.note like 'Demo postponed%')::int as moved
                             from sales_activities a join sales_leads l on l.id = a.lead_id where ${L} and a.created_at >= $2 and a.created_at < $3`);
  const result = await one(`select count(*) filter (where o.created_at >= $2 and o.created_at < $3)::int as "signingUp",
                                   count(*) filter (where l.stage = 'WON' and l.won_at >= $2 and l.won_at < $3)::int as won,
                                   count(*) filter (where l.stage = 'LOST' and l.lost_at >= $2 and l.lost_at < $3)::int as lost,
                                   count(*) filter (where l.stage = 'LOST' and l.lost_at >= $2 and l.lost_at < $3 and l.lost_category = 'HAS_SYSTEM')::int as "lostHadSystem",
                                   count(*) filter (where l.stage = 'DEMO')::int as "inDemo", count(*) filter (where l.stage not in ('WON','LOST'))::int as open
                              from sales_leads l left join church_onboarding_requests o on o.id = l.onboarding_request_id where ${L}`);
  const hours = await db.any(`select extract(hour from a.created_at at time zone '${TZ}')::int as h, count(*)::int as calls, count(*) filter (where a.outcome = 'REACHED')::int as reached
                                from sales_activities a where ${A} and a.kind = 'CALL' group by 1 order by 1`, p);
  const days = await db.any(`select extract(isodow from a.created_at at time zone '${TZ}')::int as d, count(*)::int as calls, count(*) filter (where a.outcome = 'REACHED')::int as reached
                               from sales_activities a where ${A} and a.kind = 'CALL' group by 1 order by 1`, p);
  const systems = await db.any(`select current_system as system, count(*)::int as n from sales_leads l where ${L} and current_system is not null group by 1 order by 2 desc limit 6`, [emails]);
  const target = reps.reduce((n, r) => n + Number(r.target || 10), 0);
  return {
    period: { key: period.key, label: period.label, kind: period.kind },
    effort: { entries: effort.entries, days: effort.days, perDay: effort.days ? Math.round(effort.entries / effort.days) : 0, visits: effort.visits },
    speed: { added: speed.added, reached: speed.reached, notReached: Number(speed.notReached || 0), medianDays: speed.medianDays },
    channels: {
      calls, callsReached: reached, callRate: pct(reached, calls),
      whatsapp: wa, whatsappReplies: waReplies, whatsappRate: pct(waReplies, wa),
      emails: emailsSent, emailReplies, emailRate: pct(emailReplies, emailsSent),
      contacts, noted, noteRate: pct(noted, contacts),
    },
    demos: { booked: demos.booked, done: demos.done, moved: demos.moved },
    result: { ...result, target: period.kind === "month" ? target : null },
    hours: hours.filter((h) => h.calls >= 5).map((h) => ({ ...h, rate: pct(h.reached, h.calls) })),
    days: days.map((d) => ({ day: ["", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][d.d], calls: d.calls, reached: d.reached, rate: pct(d.reached, d.calls) })),
    systems,
  };
}

/** The numbers as labelled lines, the only facts CHUR AI may use. No church names, phones or emails. */
export function reviewFacts(name, n) {
  const L = [];
  const r = (x) => (x == null ? "no figure" : `${x}%`);
  L.push(`Who: ${name}. Period: ${n.period.label}.`);
  L.push(`Entries logged (calls, WhatsApps, emails, visits, demos, notes): ${n.effort.entries} on ${n.effort.days} working days, about ${n.effort.perDay} a day. Visits: ${n.effort.visits}.`);
  L.push(`Churches added: ${n.speed.added}; reached at least once: ${n.speed.reached}; not reached yet: ${n.speed.notReached}; median days from added to first contact (of those reached): ${n.speed.medianDays ?? "no figure"}.`);
  L.push(`Calls: ${n.channels.calls}, answered ${n.channels.callsReached} (${r(n.channels.callRate)}). WhatsApps: ${n.channels.whatsapp}, with a reply logged ${n.channels.whatsappReplies} (${r(n.channels.whatsappRate)}). Emails: ${n.channels.emails}, replies ${n.channels.emailReplies} (${r(n.channels.emailRate)}).`);
  L.push(`Contacts with a written note: ${n.channels.noted} of ${n.channels.contacts} (${r(n.channels.noteRate)}).`);
  L.push(`Demos booked in the period: ${n.demos.booked}; demos done: ${n.demos.done}; demos moved: ${n.demos.moved}.`);
  L.push(`Applied on churpay.com (signing up): ${n.result.signingUp}; won: ${n.result.won}; lost: ${n.result.lost} (${n.result.lostHadSystem} because they already had a system). Churches in Demo now: ${n.result.inDemo}; open churches: ${n.result.open}.${n.result.target ? ` Target: ${n.result.target} paying churches this month.` : ""}`);
  for (const h of n.hours) L.push(`Calls at ${String(h.h).padStart(2, "0")}:00: ${h.calls}, answered ${h.rate}%.`);
  for (const d of n.days) L.push(`Calls on ${d.day}: ${d.calls}, answered ${d.rate}%.`);
  for (const s of n.systems) L.push(`Churches that say they use "${clip(s.system, 40)}": ${s.n}.`);
  return `FIGURES (the only facts you may use):\n- ${L.join("\n- ")}`;
}
export const READING_SCHEMA = {
  type: "object", additionalProperties: false, required: ["said", "works", "workOn", "week"],
  properties: {
    said: { type: "string", description: "Three or four sentences: what the numbers say, with the figures" },
    works: { type: "array", maxItems: 3, items: { type: "string", description: "Something that works, one sentence with its figure" } },
    workOn: { type: "array", maxItems: 4, items: { type: "string", description: "Something to work on and how, one sentence with its figure" } },
    week: { type: "array", maxItems: 3, items: { type: "string", description: "A move for this week, one practical sentence" } },
  },
};
const READING_INSTRUCTIONS = `You coach a sales rep at Churpay, a South African church giving app and church software company that sells to pastors.
Use ONLY the figures given; never invent a number. You may subtract or compare two figures that are given. Every point carries its figure.
Plain, warm, direct South African English, written to the rep by first name (or to the team). No church names, no phone numbers.
Be specific to these figures: where churches stop on the way to signing up, which way of reaching them works, which hours answer best, notes.
No generic sales advice, no pressure language. Rands and percentages as given.`;
export async function writeReading(db, { name, numbers, actor, fetchImpl }) {
  if (!salesAiOn()) return null;
  const { askModel } = await import("./sales-ai.js");
  const r = await askModel(db, { surface: "crm_rep_review", actor, schema: READING_SCHEMA, name: "rep_review", maxTokens: 900, effort: "medium", fetchImpl,
    instructions: READING_INSTRUCTIONS, input: reviewFacts(name, numbers) });
  return { said: clip(r.said, 900), works: (r.works || []).slice(0, 3).map((x) => clip(x, 300)), workOn: (r.workOn || []).slice(0, 4).map((x) => clip(x, 300)), week: (r.week || []).slice(0, 3).map((x) => clip(x, 300)) };
}

/**
 * The review for one rep or the team (repEmail null): numbers always fresh; the reading kept per period and person and
 * written again on request. The team review also lists each rep's main figures (owner only).
 */
export async function repReview(db, { periodKey, repEmail = null, write = false, actor = null, fetchImpl }) {
  const period = reviewPeriod(periodKey);
  const reps = await salesReps(db, repEmail);
  if (!reps.length) throw Object.assign(new Error(repEmail ? "That rep was not found." : "There are no sales reps yet."), { status: 404 });
  const name = repEmail ? String(reps[0].name || "").split(" ")[0] : "the team";
  const numbers = await reviewNumbers(db, { reps, period });
  const key = repEmail ? repEmail.toLowerCase() : "";
  let saved = await db.oneOrNone(`select reading, created_at as at from sales_rep_reviews where period = $1 and rep_email = $2`, [period.key, key]).catch(() => null);
  if (write) {
    const reading = await writeReading(db, { name, numbers, actor, fetchImpl });
    if (reading) {
      await db.none(`insert into sales_rep_reviews (period, rep_email, reading, numbers, created_by) values ($1, $2, $3::jsonb, $4::jsonb, $5)
                     on conflict (period, rep_email) do update set reading = excluded.reading, numbers = excluded.numbers, created_by = excluded.created_by, created_at = now()`,
        [period.key, key, JSON.stringify(reading), JSON.stringify(numbers), actor]);
      saved = { reading, at: new Date().toISOString() };
    }
  }
  const perRep = repEmail ? [] : await Promise.all(reps.map(async (r) => {
    const x = await reviewNumbers(db, { reps: [r], period });
    return { email: r.email, name: r.name, entries: x.effort.entries, callRate: x.channels.callRate, demosBooked: x.demos.booked, demosDone: x.demos.done, signingUp: x.result.signingUp, won: x.result.won, noteRate: x.channels.noteRate };
  }));
  return { who: repEmail ? reps[0].name : "The whole team", numbers, reading: saved?.reading || null, readingAt: saved?.at || null, perRep, aiOn: salesAiOn() };
}

// ---- the Monday email -------------------------------------------------------------------------------------------------
export function reviewEmailRows(n) {
  const r = (x) => (x == null ? "—" : `${x}%`);
  return [
    ["Logged", `${n.effort.entries} entries on ${n.effort.days} days`],
    ["Calls answered", `${n.channels.callsReached} of ${n.channels.calls} (${r(n.channels.callRate)})`],
    ["WhatsApp replies", `${n.channels.whatsappReplies} of ${n.channels.whatsapp} (${r(n.channels.whatsappRate)})`],
    ["Demos", `${n.demos.booked} booked · ${n.demos.done} done · ${n.demos.moved} moved`],
    ["Signing up · won", `${n.result.signingUp} · ${n.result.won}`],
    ["New churches", `${n.speed.added} added · ${n.speed.notReached} not reached yet`],
    ["Notes written", `${r(n.channels.noteRate)} of contacts`],
  ];
}
