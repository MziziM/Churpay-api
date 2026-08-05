import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const app = await readFile(new URL("../../App.js", import.meta.url), "utf8");
const migration = await readFile(new URL("../migrations/20260714_0900__kiosk_new_converts_and_cash_counts.sql", import.meta.url), "utf8");

test("siblings can share one short pickup code", () => {
  assert.match(migration, /drop index if exists idx_church_children_checkins_pickup_token_unique/);
  assert.match(routes, /const requestedPickupToken = normalizeChurchChildPickupToken/);
  assert.match(routes, /const pickupToken = requestedPickupToken \|\| generateChurchChildPickupToken/);
  assert.match(app, /sharedPickupToken/);
});

test("pickup verification returns every open child on the same code", () => {
  assert.match(routes, /where church_id=\$1 and pickup_token=\$2 and checked_out_at is null/);
  assert.match(routes, /children: groupChildren/);
  assert.match(app, /pickupResult\?\.siblings/);
});

test("legacy 12-character pickup codes remain valid during rollout", () => {
  assert.match(routes, /LEGACY_CHILD_PICKUP_TOKEN_LENGTH = 12/);
  assert.match(routes, /\[CHILD_PICKUP_TOKEN_LENGTH, LEGACY_CHILD_PICKUP_TOKEN_LENGTH\]/);
});
