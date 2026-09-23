import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-09-23: the demo church is what reps show other churches, so it can't be empty. The seeder fills it —
// and must never reach a real person or a real church.
const src = await readFile(new URL("../scripts/seed-demo-church.mjs", import.meta.url), "utf8");

test("only the church marked is_demo, and never twice without --reset", () => {
  assert.match(src, /select id, name, join_code from churches where is_demo is true/);
  assert.match(src, /if \(rows\.length !== 1\) throw/);
  assert.match(src, /is already seeded \(\$\{already\.n\} demo members\)\. Use --reset/);
  assert.match(src, /update churches set platform_fee_tier = 'CHURCH_PLUS' where id = \$1 and is_demo is true/);
});

test("seeded people cannot be contacted or sign in", () => {
  const memberInsert = src.slice(src.indexOf('await insertMany(t, "members",'), src.indexOf("counts.members"));
  assert.doesNotMatch(memberInsert, /"phone"|"email"/, "no phone or email: no reminder, receipt, SMS or WhatsApp reaches a real person");
  assert.match(src, /const unusableHash = `!demo-no-login-/);
  assert.doesNotMatch(src.slice(src.indexOf('"church_member_profiles"')), /"alternate_phone"|"whatsapp_number"|"emergency_contact_phone"/);
});

test("every seeded row is tagged so a reset removes exactly the seed", () => {
  for (const tag of ["member_id like 'DM-%'", "reference like 'DEMO%'", "m_payment_id like 'DEMO-%'", "code like 'DEMO-%'", "slug like 'demo-%'", "notes = '${TAG}'"]) {
    assert.ok(src.includes(tag), `reset misses ${tag}`);
  }
  // households the engine built from seeded people go too, so no row points at a deleted member
  assert.match(src, /\["church_households", `church_id = \$1 and id in \(select household_id from church_household_members where member_pk in \$\{seeded\}\)/);
});
