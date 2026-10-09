// What the data-retention policy lets a job remove (founder 2026-10-09, batch 4): only the records nobody needs for
// the law. Runs monthly; counts are logged. Members, churches, money, tickets, staff and audit records are never touched.
import { db } from "./db.js";

export const RETENTION_RULES = Object.freeze([
  { what: "sign-in codes", sql: `delete from auth_login_challenges where expires_at < now() - interval '30 days'` },
  { what: "resolved error reports", sql: `delete from app_error_events where resolved_at is not null and resolved_at < now() - interval '90 days'` },
  { what: "resolved bounce records", sql: `delete from email_bounces where resolved_at is not null and resolved_at < now() - interval '365 days'` },
  { what: "read rep notifications", sql: `delete from sales_notifications where read_at is not null and read_at < now() - interval '180 days'` },
]);

export async function runRetention() {
  const out = {};
  for (const r of RETENTION_RULES) {
    try { out[r.what] = (await db.result(r.sql)).rowCount; }
    catch (err) { out[r.what] = `error: ${err?.message || err}`; }
  }
  return out;
}
