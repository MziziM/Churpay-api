// Past CRM calls saved as "answered" whose whole note says nobody picked up ("No answer", "didn't pick up"…) become
// "no answer", in the activity and in the notification that was sent about it (founder 2026-11-16: "Sineminci called
// High Favor Global · answered" with the note "No answer"; "Yes, correct them"). New calls are already saved right.
// Lists first; nothing changes without --apply. Only the call's outcome and the notification's last word change:
// notes, next steps and the lead's counters are left as they are.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/crm-fix-no-answer-calls.mjs            (shows only)
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/crm-fix-no-answer-calls.mjs --apply    (corrects them)
import { db } from "../../src/db.js";
import { saysNoAnswer } from "../../src/routes.super-sales.js";

const apply = process.argv.includes("--apply");
const calls = await db.any(
  `select a.id, a.note, a.actor_email as "actor", a.created_at as "at", l.church_name as "church"
     from sales_activities a join sales_leads l on l.id = a.lead_id
    where a.kind = 'CALL' and a.outcome = 'REACHED' and a.note is not null and length(a.note) <= 40
    order by a.created_at`);
const wrong = calls.filter((c) => saysNoAnswer(c.note));
for (const c of wrong) console.log(`${new Date(c.at).toISOString().slice(0, 10)} · ${c.church} · ${c.actor} · note "${c.note}"`);
if (!wrong.length) { console.log("No calls to correct."); process.exit(0); }
if (!apply) { console.log(`${wrong.length} call${wrong.length === 1 ? "" : "s"} would change from answered to no answer. Add --apply to correct them.`); process.exit(0); }
const ids = wrong.map((c) => c.id);
const done = await db.tx(async (t) => {
  const a = await t.result(`update sales_activities set outcome = 'NO_ANSWER' where id = any($1::uuid[]) and kind = 'CALL' and outcome = 'REACHED'`, [ids]);
  const n = await t.result(`update sales_notifications set title = regexp_replace(title, ' · answered$', ' · no answer') where activity_id = any($1::uuid[]) and title ~ ' · answered$'`, [ids]);
  return { calls: a.rowCount, notifications: n.rowCount };
});
console.log(`Corrected ${done.calls} call${done.calls === 1 ? "" : "s"} and ${done.notifications} notification${done.notifications === 1 ? "" : "s"}.`);
process.exit(0);
