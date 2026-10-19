// What's new drafts (founder 2026-10-19: 'yes draft what is new always'). Claude writes the notes for each ship into
// scripts/ops/whats-new/<date>.json; this adds them to Churches › What's new as DRAFTS (not shown to churches until
// published there). A note whose title is already there is skipped, so running it twice is safe.
//
//   node scripts/ops/whats-new-drafts.mjs 2026-10-19            (shows only)
//   node scripts/ops/whats-new-drafts.mjs 2026-10-19 --apply    (adds the drafts)
//
// Each note: { at: ship time (ISO), title (≤ ~50), body (≤ 140), audience?: ALL | PAYING | STARTER }
import { readFileSync } from "node:fs";
import { db } from "../../src/db.js";

const day = String(process.argv[2] || "").trim();
const apply = process.argv.includes("--apply");
if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) { console.error("Usage: node scripts/ops/whats-new-drafts.mjs <YYYY-MM-DD> [--apply]"); process.exit(2); }
const notes = JSON.parse(readFileSync(new URL(`./whats-new/${day}.json`, import.meta.url), "utf8"));
let added = 0;
for (const n of notes) {
  const audience = ["ALL", "PAYING", "STARTER"].includes(n.audience) ? n.audience : "ALL";
  if (!n.title || !n.body || String(n.body).length > 140) { console.log(`skipped (title missing or body over 140): ${n.title}`); continue; }
  const had = await db.oneOrNone(`select id from owner_updates where title = $1`, [n.title]);
  if (had) { console.log(`already there: ${n.title}`); continue; }
  console.log(`${apply ? "draft added" : "would add"}: ${n.title} — ${n.body} (${audience})`);
  if (apply) { await db.none(`insert into owner_updates (title, body, audience, published_at, created_by, created_at, updated_at) values ($1, $2, $3, null, 'claude', $4, $4)`, [n.title, n.body, audience, n.at || new Date().toISOString()]); added += 1; }
}
console.log(apply ? `${added} draft${added === 1 ? "" : "s"} added. Publish them in the owner portal › Churches › What's new.` : "Shown only. Add --apply to add them as drafts.");
process.exit(0);
