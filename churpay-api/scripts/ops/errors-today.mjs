#!/usr/bin/env node
// The errors Churpay recorded lately, for fixing them. Read-only: changes nothing, marks nothing resolved.
// Shows each error's message, where it happened, how often, when, which church was using it last, and the first
// lines of its trace. No member details are printed.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/errors-today.mjs"
//   … errors-today.mjs --hours=72        further back
//   … errors-today.mjs --all             also the ones already marked resolved
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const hours = Number(arg("hours")) || 24;
const all = process.argv.includes("--all");
const when = (d) => (d ? new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" }) : "-");

const rows = await db.any(
  `select e.source, e.tag, e.message, e.stack, e.route, e.status, e.occurrences, e.first_seen_at, e.last_seen_at, e.resolved_at, c.name as church
     from app_error_events e left join churches c on c.id = e.last_church_id
    where e.last_seen_at > now() - ($1 || ' hours')::interval ${all ? "" : "and e.resolved_at is null"}
    order by e.last_seen_at desc limit 40`, [String(hours)]);
console.log(`${rows.length} error(s) seen in the last ${hours} hours${all ? "" : " and still open"}.\n`);
let n = 0;
for (const r of rows) {
  n += 1;
  console.log(`${n}. ${String(r.message || "(no message)").replace(/\s+/g, " ").slice(0, 300)}`);
  console.log(`   where: ${[r.source, r.tag, r.route, r.status ? "status " + r.status : ""].filter(Boolean).join(" · ") || "-"}`);
  console.log(`   seen ${r.occurrences || 1} time(s) · first ${when(r.first_seen_at)} · last ${when(r.last_seen_at)}${r.church ? " · last church: " + r.church : ""}${r.resolved_at ? " · RESOLVED" : ""}`);
  const stack = String(r.stack || "").split("\n").map((l) => l.trim()).filter((l) => l && !/node_modules|node:internal/.test(l)).slice(0, 7);
  for (const line of stack) console.log(`      ${line.slice(0, 200)}`);
  console.log("");
}
process.exit(0);
