import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Founder 2026-10-05 ("yes build it"): members' own cash records and the after-service count are matched, so an
// envelope is never counted twice. Exercised end to end on the local API the same day (count, approve, deposit,
// reject the count, reject one envelope); these keep the shape in place.
const api = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const sql = await readFile(new URL("../migrations/20261005_1100__cash_count_envelopes.sql", import.meta.url), "utf8");
const kiosk = await readFile(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8");
const portal = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");

test("an envelope found in the bag is a line of the count (kind ENVELOPE), one count at most", () => {
  assert.match(sql, /add column if not exists kind text not null default 'LOOSE'/);
  assert.match(sql, /ux_cash_count_entries_envelope on church_cash_count_entries \(payment_intent_id\) where kind = 'ENVELOPE'/);
  assert.match(api, /values \(\$1,\$2,\$3,\$4,\$5,'ENVELOPE'\)/);
  assert.match(api, /pi\.cash_count_id is null and coalesce\(pi\.cash_verified_by_admin, false\) = false/);
});

test("rejecting a count, or one envelope, hands the envelope back to waiting instead of rejecting it", () => {
  assert.match(api, /await releaseCountEnvelopes\(db, churchId, \{ cashCountId \}\);/);
  assert.match(api, /await releaseCountEnvelopes\(db, churchId, \{ paymentIntentIds: \[paymentIntentId\] \}\);/);
});

test("the kiosk ticks envelopes and counts only the loose cash; the portal flags an envelope not found", () => {
  assert.match(kiosk, /envelopeIds: foundEnvelopes\.map\(\(env\) => env\.id\)/);
  assert.match(kiosk, /const total = looseCents \+ envelopeCents;/);
  assert.match(portal, /'Not found in the count'/);
});
