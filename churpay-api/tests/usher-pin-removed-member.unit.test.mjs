// founder 2026-11-20: "the machine shows thabiso only while we have more ushers". The portal offered a PIN to people
// who had been removed from the church; the card machine (rightly) leaves removed people out, so the two disagreed.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("the portal's PIN list and the card machine use the same rule: not removed, has a PIN", () => {
  const machine = read("src/routes.card-machine.js");
  assert.match(machine, /where church_id=\$1 and deleted_at is null and counter_pin_hash is not null/);
  const portal = read("src/routes.payments.js");
  const list = portal.slice(portal.indexOf('"/admin/counter-members"'), portal.indexOf('"/admin/counter-members"') + 900);
  assert.match(list, /and deleted_at is null/);
});

test("a removed person cannot be given a PIN, and their old PIN no longer counts cash", () => {
  const portal = read("src/routes.payments.js");
  assert.match(portal, /where id=\$1 and church_id=\$2 and deleted_at is null and coalesce\(account_type, 'PERSONAL'\) not in \('DEVICE', 'OFFICE'\)\s+limit 1/);
  assert.match(portal, /and m\.deleted_at is null\s+and coalesce\(m\.account_type, 'PERSONAL'\) not in \('DEVICE', 'OFFICE'\)\s+and m\.counter_pin_hash is not null/);
  assert.match(portal, /and id = any\(\$2::uuid\[\]\)\s+and deleted_at is null/);
});
