// Tidy a rep's coming weeks once (founder 2026-10-22, decision 3: "move the calls and messages that sit on Sine's demos
// now"). Calls, messages and reminders that sit on a demo or a visit (or a call on another call) move to the next free
// gap; demos and visits stay exactly where they are. Each church gets a line on its timeline, and the rep one CRM
// notification listing what moved. Running it twice is safe: the second run finds nothing to move.
//
//   node scripts/ops/crm-tidy-clashes.mjs sine            (shows only; a part of the rep's name or email)
//   node scripts/ops/crm-tidy-clashes.mjs sine --apply    (moves them)
import { db } from "../../src/db.js";
import { repEvents, tidyMoves } from "../../src/sales-calendar.js";

const who = String(process.argv[2] || "").trim().toLowerCase();
const apply = process.argv.includes("--apply");
if (!who || who.startsWith("--")) { console.error("Usage: node scripts/ops/crm-tidy-clashes.mjs <rep name or email> [--apply]"); process.exit(2); }
const reps = await db.any(`select lower(email) as email, full_name as name from sales_reps where active and (lower(email) like $1 or lower(full_name) like $1)`, [`%${who}%`]);
if (reps.length !== 1) { console.error(reps.length ? `More than one rep matches: ${reps.map((r) => r.name).join(", ")}` : "No active rep matches."); process.exit(2); }
const rep = reps[0];
const now = new Date();
const events = await repEvents(db, rep.email, new Date(now.getTime() - 864e5), new Date(now.getTime() + 60 * 864e5));
const moves = tidyMoves(events, { now });
const fmt = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", weekday: "short", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", hour12: false });
const what = (c) => `${c.kind === "DEMO" ? (c.online ? "online demo" : "demo") : c.kind === "VISIT" ? "visit" : "call"} at ${c.churchName}`;
console.log(`${rep.name}: ${events.length} steps in the next 60 days, ${moves.length} to move.`);
for (const m of moves) console.log(`  ${m.churchName} · ${m.step}: ${fmt(m.from)} → ${fmt(m.to)} (sat on the ${what(m.because)})`);
if (!apply) { console.log(moves.length ? "Shown only. Add --apply to move them." : "Nothing to move."); process.exit(0); }
await db.tx(async (t) => {
  for (const m of moves) {
    const row = await t.oneOrNone(`update sales_leads set next_step_at = $3, updated_at = now() where id = $1 and next_step_at = $2 returning id`, [m.leadId, new Date(m.from), new Date(m.to)]);
    if (!row) continue; // changed since it was read: left as it is
    await t.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'NOTE', $2, 'system')`, [m.leadId, `Calendar tidied: "${m.step}" moved from ${fmt(m.from)} to ${fmt(m.to)}, off the ${what(m.because)}`]);
  }
  if (moves.length) {
    const lines = moves.slice(0, 25).map((m) => `${m.churchName}: ${fmt(m.from)} → ${fmt(m.to)}`);
    await t.none(`insert into sales_notifications (recipient_email, kind, title, body, actor_email) values ($1, 'CALENDAR', $2, $3, 'system')`,
      [rep.email, `Your calendar was tidied: ${moves.length} call${moves.length === 1 ? "" : "s"} and message${moves.length === 1 ? "" : "s"} moved off your demos and visits`,
        `Your demos and visits stay where they were. ${lines.join(" · ")}${moves.length > 25 ? ` · and ${moves.length - 25} more` : ""}`]);
  }
});
console.log(`${moves.length} moved. ${rep.name} has one notification in the CRM listing them.`);
process.exit(0);
