#!/usr/bin/env node
// Registers the pastor named on each church's profile as a member of that church with the Pastor role, the same way
// approving an onboarding request does now (founder 2026-09-29: "yes register the existing church").
//   node scripts/register-church-pastors.mjs            dry run: what each church would get; changes nothing
//   node scripts/register-church-pastors.mjs --apply    do it, one transaction per church
// Skipped: the demo church (seeded by seed-demo-church.mjs), churches with no pastor phone or email, a pastor who is
// already the admin or already a pastor there, and a person who belongs to another church.
import { db } from "../src/db.js";
import { ensureOnboardingPastorMember } from "../src/routes.super.js";

const apply = process.argv.includes("--apply");
const churches = await db.manyOrNone(
  `select id, name, pastor_full_name, pastor_phone, pastor_email
     from churches
    where coalesce(is_demo, false) = false
      and coalesce(active, true) = true
      and coalesce(nullif(trim(pastor_full_name), ''), '') <> ''
      and (coalesce(nullif(trim(pastor_phone), ''), '') <> '' or coalesce(nullif(trim(pastor_email), ''), '') <> '')
    order by name`
);
const tally = {};
for (const c of churches) {
  let result;
  try {
    await db.tx(async (t) => {
      result = await ensureOnboardingPastorMember(t, { churchId: c.id, fullName: c.pastor_full_name, phone: c.pastor_phone, email: c.pastor_email });
      if (!apply) throw Object.assign(new Error("dry run"), { dryRun: true });
    });
  } catch (err) {
    if (!err?.dryRun) result = { status: "failed", error: err?.message || String(err) };
  }
  tally[result.status] = (tally[result.status] || 0) + 1;
  console.log(`${apply ? "" : "[dry run] "}${c.name} · ${c.pastor_full_name} → ${result.status}${result.error ? ` (${result.error})` : ""}`);
}
console.log(`${churches.length} churches ·`, Object.entries(tally).map(([k, v]) => `${k} ${v}`).join(", ") || "nothing to do");
await db.close();
process.exit(0);
