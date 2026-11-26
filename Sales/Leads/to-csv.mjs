// Researched church leads (JSON array) → a CSV the CRM's Import / export button reads.
// usage: node Sales/Leads/to-csv.mjs in1.json [in2.json …] > Sales/Leads/gauteng-YYYY-MM-DD.csv
// A row with "walkIn": true may have no phone or email. Duplicates inside the batch (same phone, email or church+area) are dropped; the CRM skips ones already in the pipeline.
import fs from "node:fs";

const rows = process.argv.slice(2).flatMap((f) => JSON.parse(fs.readFileSync(f, "utf8")));
const digits = (v) => String(v || "").replace(/\D/g, "").slice(-9);
const seen = new Set();
const cell = (v) => {
  const s = String(v ?? "").replace(/\s+/g, " ").trim();
  return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
};
const out = [["Church", "Contact", "Role", "Phone", "Email", "Area", "Size", "Source", "Detail", "Interest", "Next step", "Notes"].join(",")];
for (const r of rows) {
  // no public phone or email: kept only as a walk-in (a church near the rep worth visiting in person)
  if (!r?.churchName || (!r.phone && !r.email && !r.walkIn)) continue;
  const keys = [digits(r.phone) && "p" + digits(r.phone), r.email && "e" + r.email.toLowerCase(), `n${r.churchName}@${r.area}`.toLowerCase()].filter(Boolean);
  if (keys.some((k) => seen.has(k))) continue;
  keys.forEach((k) => seen.add(k));
  const notes = [r.denomination && `Denomination: ${r.denomination}`, r.serviceTimes && `Services: ${r.serviceTimes}`, r.why && `Why: ${r.why}`, r.sourceUrl && `Found: ${r.sourceUrl}`].filter(Boolean).join(" · ");
  out.push([r.churchName, r.contactName, r.contactRole, r.phone, r.email, r.area, r.sizeBand, "OTHER", "Claude research", "UNSURE", r.walkIn ? "Walk in: visit and meet the pastor" : "First call: introduce Churpay, book a demo", notes].map(cell).join(","));
}
process.stdout.write(out.join("\n") + "\n");
console.error(`${out.length - 1} leads`);
