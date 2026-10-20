// Lead health (founder 2026-10-17: 'for us not to loose leads what measure do we have … can we get reports of where we
// need to improve' → 'yes build'). Where churches leak out of the pipeline, by name; how fast and how often reps get
// through; where churches stall; whether a rep has more than they can work; why churches are lost; what is missing.
// One builder for the CRM's Lead health page and the owner's Monday email.

const TZ = "Africa/Johannesburg";
// every church in a leak, not the first 50 (founder 2026-10-20: 'Quiet for 14 days' said 50 when about 60 were quiet);
// the page shows them five at a time, so the cap only guards against a runaway list
const LEAK_LIST_MAX = 2000;
const OPEN = "l.stage not in ('WON','LOST')";
// a real try at reaching the church, by a person (not the system)
const TRIES = "a.kind in ('CALL','WHATSAPP','EMAIL','VISIT','DEMO') and coalesce(a.actor_email, '') <> 'system'";
const LOST_WORDS = { HAS_SYSTEM: "Already has a system", TOO_SMALL: "Too small for now", NOT_INTERESTED: "Not interested", NO_ANSWER: "Could not reach them", LATER: "Not now, try later", OTHER: "Other" };

export const LEAK_KINDS = [
  ["noRep", "No rep", "Nobody owns it, so nobody calls"],
  ["overdue", "Step overdue", "The planned step is more than a day late"],
  ["notContacted", "Not contacted in 2 days", "Added more than 2 days ago and nothing tried yet"],
  ["unreachable", "3+ tries, no answer", "Try another way: a visit, an email or Facebook"],
  ["demoStalled", "Demo with no outcome", "In Demo and nothing logged for 7 days"],
  ["quiet", "Quiet for 14 days", "Nothing logged for two weeks"],
];

export async function buildLeadHealth(db, { repEmail = null } = {}) {
  const p = repEmail ? [String(repEmail).toLowerCase()] : [];
  const mine = repEmail ? "and lower(l.owner_email) = $1" : "";
  const row = (sql) => db.one(sql, p);
  const rows = (sql) => db.any(sql, p);
  const leadCols = `l.id, l.church_name as "churchName", coalesce(r.full_name, l.owner_email) as "ownerName", l.next_step as "nextStep", l.next_step_at as "nextStepAt",
    l.created_at as "createdAt", l.source, l.stage, l.no_answer_count as "noAnswers", coalesce(l.last_activity_at, l.created_at) as "lastAt", l.city, l.province`;
  const FROM = `from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email)`;
  const noTry = `not exists (select 1 from sales_activities a where a.lead_id = l.id and ${TRIES})`;

  const [totals, noRep, overdue, notContacted, unreachable, demoStalled, quiet] = await Promise.all([
    row(`select count(*) filter (where ${OPEN})::int as open, count(*) filter (where l.stage = 'WON')::int as won, count(*) filter (where l.stage = 'LOST')::int as lost,
           count(*) filter (where ${OPEN} and ${noTry})::int as "neverTried" ${FROM} where true ${mine}`),
    repEmail ? Promise.resolve([]) : rows(`select ${leadCols} ${FROM} where ${OPEN} and l.owner_email is null order by l.created_at limit ${LEAK_LIST_MAX}`),
    rows(`select ${leadCols} ${FROM} where ${OPEN} ${mine} and l.next_step_at < now() - interval '1 day' order by l.next_step_at limit ${LEAK_LIST_MAX}`),
    rows(`select ${leadCols} ${FROM} where ${OPEN} ${mine} and l.created_at < now() - interval '2 days' and ${noTry} order by l.created_at limit ${LEAK_LIST_MAX}`),
    rows(`select ${leadCols} ${FROM} where ${OPEN} ${mine} and l.no_answer_count >= 3 order by l.no_answer_count desc limit ${LEAK_LIST_MAX}`),
    rows(`select ${leadCols} ${FROM} where l.stage = 'DEMO' ${mine} and coalesce(l.last_activity_at, l.created_at) < now() - interval '7 days' order by 10 limit ${LEAK_LIST_MAX}`),
    rows(`select ${leadCols} ${FROM} where ${OPEN} ${mine} and coalesce(l.last_activity_at, l.created_at) < now() - interval '14 days' order by 10 limit ${LEAK_LIST_MAX}`),
  ]);
  const days = (v) => Math.max(0, Math.floor((Date.now() - new Date(v).getTime()) / 864e5));
  const when = (v) => new Date(v).toLocaleDateString("en-ZA", { timeZone: TZ, day: "numeric", month: "short" });
  const leaks = {
    noRep: noRep.map((l) => ({ ...l, detail: `Added ${when(l.createdAt)} · ${String(l.source || "").replace(/_/g, " ").toLowerCase()}` })),
    overdue: overdue.map((l) => ({ ...l, detail: `${l.nextStep || "Next step"} · due ${when(l.nextStepAt)} (${days(l.nextStepAt)} days late)` })),
    notContacted: notContacted.map((l) => ({ ...l, detail: `Added ${days(l.createdAt)} days ago · nothing tried yet` })),
    unreachable: unreachable.map((l) => ({ ...l, detail: `No answer ×${l.noAnswers}` })),
    demoStalled: demoStalled.map((l) => ({ ...l, detail: `In Demo · nothing logged for ${days(l.lastAt)} days` })),
    quiet: quiet.map((l) => ({ ...l, detail: `Nothing logged for ${days(l.lastAt)} days` })),
  };

  // how fast a new church is first tried, and how many in 48 hours (churches added in the last 90 days)
  const first = `left join lateral (select min(a.created_at) as at from sales_activities a where a.lead_id = l.id and ${TRIES}) f on true`;
  const speedSql = (group, label) => rows(
    `select ${group} as ${label}, count(*)::int as leads, count(f.at)::int as tried,
            round((percentile_cont(0.5) within group (order by extract(epoch from f.at - l.created_at) / 3600) filter (where f.at is not null))::numeric, 1)::float as "medianHours",
            count(*) filter (where f.at is not null and f.at - l.created_at <= interval '48 hours')::int as "within48h"
       ${FROM} ${first} where l.created_at >= now() - interval '90 days' ${mine} group by 1 order by 2 desc`);
  const [bySource, byRepSpeed, pickup, stages, cohort, capacity, lost, gaps, regions] = await Promise.all([
    speedSql(`initcap(replace(l.source, '_', ' '))`, "source"),
    repEmail ? Promise.resolve([]) : speedSql(`coalesce(r.full_name, 'Nobody')`, "rep"),
    // calls in the last 30 days and how many were answered, per person
    db.any(`select coalesce(r.full_name, a.actor_email) as rep, count(*)::int as calls, count(*) filter (where a.outcome = 'REACHED')::int as reached
              from sales_activities a left join sales_reps r on lower(r.email) = lower(a.actor_email)
             where a.kind = 'CALL' and a.created_at >= now() - interval '30 days' and coalesce(a.actor_email, '') <> 'system' ${repEmail ? "and lower(a.actor_email) = $1" : ""}
             group by 1 order by 2 desc`, p),
    // each stage: how many, and how long they have sat there since the last stage change
    rows(`select l.stage, count(*)::int as n,
             round((percentile_cont(0.5) within group (order by extract(epoch from now() - coalesce(s.at, l.created_at)) / 86400))::numeric)::int as "medianDays"
            ${FROM} left join lateral (select max(a.created_at) as at from sales_activities a where a.lead_id = l.id and a.kind = 'STAGE') s on true
           where true ${mine} group by 1`),
    // churches added in the last 90 days: how far they got
    row(`select count(*)::int as added,
            count(*) filter (where exists (select 1 from sales_activities a where a.lead_id = l.id and ${TRIES}))::int as tried,
            count(*) filter (where exists (select 1 from sales_activities a where a.lead_id = l.id and (a.outcome = 'REACHED' or a.kind in ('VISIT','DEMO'))))::int as reached,
            count(*) filter (where l.stage in ('DEMO','ONBOARDING','TRIAL','WON') or exists (select 1 from sales_activities a where a.lead_id = l.id and a.kind = 'DEMO'))::int as demo,
            count(*) filter (where l.stage = 'WON')::int as won
           ${FROM} where l.created_at >= now() - interval '90 days' ${mine}`),
    // a rep's week: steps due against what they got through last week
    db.any(`select x.*, (select count(*)::int from sales_activities a where lower(a.actor_email) = x.email and ${TRIES} and a.created_at >= now() - interval '7 days') as "doneWeek"
              from (select coalesce(max(r.full_name), lower(l.owner_email)) as rep, lower(l.owner_email) as email, count(*) filter (where ${OPEN})::int as open,
                           count(*) filter (where ${OPEN} and l.next_step_at < now() + interval '7 days')::int as "dueWeek"
                      ${FROM} where l.owner_email is not null ${mine} group by 2) x order by x.open desc`, p),
    rows(`select coalesce(l.lost_category, 'OTHER') as category, count(*)::int as n ${FROM} where l.stage = 'LOST' ${mine} group by 1 order by 2 desc`),
    row(`select count(*) filter (where l.size_band is null)::int as "noSize", count(*) filter (where coalesce(l.interest, 'UNSURE') = 'UNSURE')::int as "unsureInterest",
            count(*) filter (where coalesce(l.phone, '') = '' and coalesce(l.email, '') = '')::int as "noContact", count(*) filter (where l.province is null)::int as "noRegion",
            count(*)::int as open ${FROM} where ${OPEN} ${mine}`),
    rows(`select coalesce(l.province, 'Not set') as province, count(*) filter (where ${OPEN})::int as open, count(*) filter (where l.stage = 'WON')::int as won,
            count(*) filter (where ${OPEN} and ${noTry})::int as "neverTried", count(*) filter (where ${OPEN} and l.next_step_at < now() - interval '1 day')::int as overdue,
            count(*) filter (where ${OPEN} and l.owner_email is null)::int as "noRep"
           ${FROM} where true ${mine} group by 1 order by 2 desc`),
  ]);
  const order = ["NEW", "CONTACTED", "DEMO", "ONBOARDING", "TRIAL", "WON", "LOST"];
  const stageList = order.map((k) => stages.find((s) => s.stage === k) || { stage: k, n: 0, medianDays: null });
  // overloaded: more steps due in a week than the rep got through last week, and more than 25 (five a working day)
  const cap = capacity.map((c) => ({ ...c, perDay: Math.ceil(c.dueWeek / 5), donePerDay: Math.round((c.doneWeek / 5) * 10) / 10,
    overloaded: c.dueWeek > 25 && c.dueWeek > c.doneWeek * 1.25 }));
  const leakCount = Object.fromEntries(Object.entries(leaks).map(([k, v]) => [k, v.length]));
  return {
    at: new Date().toISOString(), rep: repEmail, totals, leaks, leakCount,
    speed: { bySource, byRep: byRepSpeed }, pickup: pickup.map((x) => ({ ...x, rate: x.calls ? Math.round((x.reached / x.calls) * 100) : null })),
    stages: stageList, cohort, capacity: cap, lost: lost.map((x) => ({ category: x.category, label: LOST_WORDS[x.category] || x.category, n: x.n })), gaps, regions,
  };
}
