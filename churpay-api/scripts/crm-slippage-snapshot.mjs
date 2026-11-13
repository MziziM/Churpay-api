// CRM slippage snapshot (read-only). Where leads and follow-ups slip: leak counts, overdue age, weekly first-try speed,
// per rep, per source, stage ageing, lost reasons and the slipping churches by name (no contact details).
// Runs in ONE read-only transaction, so it cannot change anything. Prints JSON {datasetId: {rows, meta}} to stdout.
//
// On the server:  sudo node scripts/crm-slippage-snapshot.mjs > /tmp/crm-slippage.json
// Locally:        DATABASE_URL=postgresql://localhost:5432/churpay_test node scripts/crm-slippage-snapshot.mjs
import fs from "node:fs";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { buildLeadHealth, LEAK_KINDS } from "../src/sales-lead-health.js";

const ENV_FILE = "/etc/churpay/churpay-api.env";
if (!process.env.DATABASE_URL && fs.existsSync(ENV_FILE)) {
  const { default: dotenv } = await import("dotenv");
  Object.assign(process.env, dotenv.parse(fs.readFileSync(ENV_FILE)));
}
const ca = process.env.DATABASE_CA_CERT || process.env.DATABASE_SSL_CA || "";
// connect the way src/db.js does: fields from the URL, so its sslmode cannot override the CA check
const dbUrl = new URL(process.env.DATABASE_URL);
const local = /^(localhost|127\.0\.0\.1)$/.test(dbUrl.hostname);
const client = new pg.Client({
  host: dbUrl.hostname,
  port: dbUrl.port ? Number(dbUrl.port) : 5432,
  user: decodeURIComponent(dbUrl.username || ""),
  password: decodeURIComponent(dbUrl.password || ""),
  database: (dbUrl.pathname || "/").replace(/^\//, ""),
  ssl: local ? false : { ...(ca ? { ca: ca.replace(/\\n/g, "\n") } : {}), rejectUnauthorized: true, minVersion: "TLSv1.2" },
});
await client.connect();
await client.query("begin transaction read only");
const db = {
  any: async (sql, p = []) => (await client.query(sql, p)).rows,
  one: async (sql, p = []) => (await client.query(sql, p)).rows[0],
};

const OPEN = "l.stage not in ('WON','LOST')";
const TRIES = "a.kind in ('CALL','WHATSAPP','EMAIL','VISIT','DEMO') and coalesce(a.actor_email, '') <> 'system'";
const FROM = "from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email)";
const noTry = `not exists (select 1 from sales_activities a where a.lead_id = l.id and ${TRIES})`;

const health = await buildLeadHealth(db);

const summary = await db.one(`select
    count(*) filter (where ${OPEN})::int as open,
    count(*) filter (where l.stage = 'WON')::int as won,
    count(*) filter (where l.stage = 'LOST')::int as lost,
    count(*) filter (where ${OPEN} and ${noTry})::int as never_tried,
    count(*) filter (where ${OPEN} and l.next_step_at is null)::int as no_next_step,
    count(*) filter (where ${OPEN} and l.next_step_at < now() - interval '1 day')::int as overdue,
    count(*) filter (where ${OPEN} and coalesce(l.last_activity_at, l.created_at) < now() - interval '14 days')::int as quiet_14d,
    count(*) filter (where ${OPEN} and l.owner_email is null)::int as no_rep
  ${FROM}`);

// how late the overdue steps are
const overdueAge = await db.any(`select b.bucket, b.ord, count(l.id)::int as leads
  from (values ('1–3 days',1,1,3),('4–7 days',2,4,7),('8–14 days',3,8,14),('15–30 days',4,15,30),('Over 30 days',5,31,100000)) b(bucket, ord, lo, hi)
  left join sales_leads l on ${OPEN} and l.next_step_at < now() - interval '1 day'
       and floor(extract(epoch from now() - l.next_step_at) / 86400) between b.lo and b.hi
  group by b.bucket, b.ord order by b.ord`);

// week by week (Monday weeks, last 12): churches added, how many tried within 48h / ever, and the tries done that week
const weekly = await db.any(`with w as (
    select generate_series(date_trunc('week', (now() at time zone 'Africa/Johannesburg')) - interval '11 weeks',
                           date_trunc('week', (now() at time zone 'Africa/Johannesburg')), interval '1 week')::date as week),
  added as (
    select date_trunc('week', l.created_at at time zone 'Africa/Johannesburg')::date as week, count(*)::int as added,
           count(*) filter (where f.at is not null and f.at - l.created_at <= interval '48 hours')::int as tried_48h,
           count(f.at)::int as tried_ever
      from sales_leads l left join lateral (select min(a.created_at) as at from sales_activities a where a.lead_id = l.id and ${TRIES}) f on true
     group by 1),
  done as (
    select date_trunc('week', a.created_at at time zone 'Africa/Johannesburg')::date as week, count(*)::int as tries,
           count(*) filter (where a.kind = 'CALL')::int as calls, count(*) filter (where a.kind = 'CALL' and a.outcome = 'REACHED')::int as calls_reached
      from sales_activities a where ${TRIES} group by 1)
  select to_char(w.week, 'YYYY-MM-DD') as week, coalesce(added.added, 0) as added, coalesce(added.tried_48h, 0) as tried_48h,
         coalesce(added.tried_ever, 0) as tried_ever, coalesce(done.tries, 0) as tries, coalesce(done.calls, 0) as calls,
         coalesce(done.calls_reached, 0) as calls_reached
    from w left join added using (week) left join done using (week) order by w.week`);

// per rep: their open book and what is slipping in it
const byRep = await db.any(`select coalesce(max(r.full_name), 'Nobody') as rep,
    count(*)::int as open,
    count(*) filter (where l.next_step_at < now() - interval '1 day')::int as overdue,
    count(*) filter (where l.next_step_at is null)::int as no_next_step,
    count(*) filter (where ${noTry})::int as never_tried,
    count(*) filter (where l.no_answer_count >= 3)::int as unreachable,
    count(*) filter (where coalesce(l.last_activity_at, l.created_at) < now() - interval '14 days')::int as quiet_14d,
    count(*) filter (where l.next_step_at < now() + interval '7 days')::int as due_7d,
    (select count(*)::int from sales_activities a where lower(a.actor_email) = lower(l.owner_email) and ${TRIES} and a.created_at >= now() - interval '7 days') as done_7d
  ${FROM} where ${OPEN} group by lower(l.owner_email), l.owner_email order by 2 desc`);

// per source, churches added in the last 90 days
const bySource = health.speed.bySource.map((s) => ({ source: s.source || "Not set", leads: s.leads, tried: s.tried, tried_48h: s.within48h, median_hours_to_first_try: s.medianHours }));

const stages = health.stages.map((s) => ({ stage: s.stage, leads: s.n, median_days_in_stage: s.medianDays }));
const leaks = LEAK_KINDS.map(([key, label, why]) => ({ leak: key, label, why, leads: health.leakCount[key] || 0 }));
const lost = health.lost.map((x) => ({ reason: x.label, leads: x.n }));
const pickup = health.pickup.map((x) => ({ rep: x.rep, calls_30d: x.calls, reached: x.reached, pickup_pct: x.rate }));

// the slipping churches, one row each, by name only (no phone, email or contact person)
const slipping = await db.any(`select l.id::text as id, l.church_name as church, coalesce(r.full_name, 'Nobody') as rep, l.stage,
    initcap(replace(coalesce(l.source, ''), '_', ' ')) as source, coalesce(l.province, 'Not set') as province,
    case when l.next_step_at < now() - interval '1 day' then floor(extract(epoch from now() - l.next_step_at) / 86400)::int end as days_late,
    floor(extract(epoch from now() - coalesce(l.last_activity_at, l.created_at)) / 86400)::int as days_quiet,
    coalesce(l.no_answer_count, 0)::int as no_answers,
    (l.owner_email is null) as no_rep,
    (l.next_step_at is null) as no_next_step,
    (l.created_at < now() - interval '2 days' and ${noTry}) as never_tried
  ${FROM}
  where ${OPEN} and (l.owner_email is null or l.next_step_at is null or l.next_step_at < now() - interval '1 day'
     or (l.created_at < now() - interval '2 days' and ${noTry}) or l.no_answer_count >= 3
     or coalesce(l.last_activity_at, l.created_at) < now() - interval '14 days'
     or (l.stage = 'DEMO' and coalesce(l.last_activity_at, l.created_at) < now() - interval '7 days'))
  order by days_late desc nulls last, days_quiet desc`);

await client.query("rollback");
await client.end();

const at = new Date().toISOString();
const code = fs.readFileSync(fileURLToPath(import.meta.url), "utf8");
const meta = [
  { label: "crm-slippage-snapshot.mjs", value: code, type: "code", lang: "javascript" },
  { label: "Input", value: "Churpay production database: sales_leads, sales_activities, sales_reps (read-only transaction)" },
  { label: "Taken at", value: at },
];
const out = { summary: [{ ...summary, taken_at: at }], leaks, overdue_age: overdueAge, weekly, by_rep: byRep, by_source: bySource, stages, lost, pickup, slipping };
process.stdout.write(JSON.stringify(Object.fromEntries(Object.entries(out).map(([k, rows]) => [k, { rows, meta }]))));
