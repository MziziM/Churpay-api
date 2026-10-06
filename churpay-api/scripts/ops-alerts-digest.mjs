// The morning alerts digest for the Claude morning check (founder 2026-10-06: "when im not there the machine is still
// running"). Runs on the main server from .github/workflows/morning-alerts.yml and prints Markdown: every open error
// the platform noticed, with where it happened and a short stack. Read-only. Emails, phone numbers and long numbers
// are blanked so no member's details leave the server.
import { db } from "../src/db.js";

const scrub = (text) =>
  String(text || "")
    .replace(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/gi, "<email>")
    .replace(/\+?\d[\d\s-]{7,}\d/g, "<number>")
    .replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi, "<id>");

const rows = await db.manyOrNone(
  `select source, tag, message, route, status, occurrences, first_seen_at, last_seen_at, left(coalesce(stack,''), 900) as stack
     from app_error_events
    where resolved_at is null and last_seen_at > now() - interval '3 days'
    order by last_seen_at desc
    limit 60`
);
const sast = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", dateStyle: "medium", timeStyle: "short" });

let out = `# Churpay alerts · ${sast(new Date())}\n\n`;
out += rows.length ? `${rows.length} open error${rows.length === 1 ? "" : "s"} seen in the last 3 days, newest first.\n` : "No open errors in the last 3 days.\n";
rows.forEach((r, i) => {
  out += `\n## ${i + 1}. ${scrub(r.message).slice(0, 200)}\n\n`;
  out += `- Where: ${r.source}${r.tag ? ` · ${scrub(r.tag)}` : ""}${r.route ? ` · ${scrub(r.route)}` : ""}${r.status ? ` · HTTP ${r.status}` : ""}\n`;
  out += `- Seen: ${r.occurrences} time${r.occurrences === 1 ? "" : "s"}, first ${sast(r.first_seen_at)}, last ${sast(r.last_seen_at)}\n`;
  if (r.stack) out += `\n\`\`\`\n${scrub(r.stack)}\n\`\`\`\n`;
});
process.stdout.write(out);
process.exit(0);
