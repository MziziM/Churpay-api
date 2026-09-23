#!/usr/bin/env node
// One-off repair for leads written before 26a7f27d: logActivity did not stamp the lead, so a lead with real history
// showed "Last activity: -" in the CRM and in the CSV export. Fills only rows that are still null, from the lead's own
// activity history. Safe to run more than once — a second run updates nothing.
import dotenv from "dotenv";
dotenv.config({ path: process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env" });
const { db } = await import("../src/db.js");

const before = await db.one(`select count(*)::int as n from sales_leads where last_activity_at is null`);
const result = await db.result(`
  update sales_leads l
  set last_activity_at = a.last_at
  from (select lead_id, max(created_at) as last_at from sales_activities group by lead_id) a
  where a.lead_id = l.id and l.last_activity_at is null`);
const after = await db.one(`
  select count(*)::int as leads,
         count(*) filter (where last_activity_at is null)::int as still_null
  from sales_leads`);

console.log(JSON.stringify({ nullBefore: before.n, rowsUpdated: result.rowCount, ...after }, null, 2));
console.log("still_null counts leads that genuinely have no activity — those are correct as null.");
process.exit(0);
