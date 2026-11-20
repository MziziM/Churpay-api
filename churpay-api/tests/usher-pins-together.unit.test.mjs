// founder 2026-11-20: several ushers set up in one step, each with their own PIN shown once.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { isWeakCounterPin, makeCounterPin } from "../src/church-kiosk-policy.js";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("easy PINs are refused", () => {
  for (const pin of ["0000", "1111", "9999", "1234", "0123", "6789", "4321", "9876", "12", "abcd"]) assert.equal(isWeakCounterPin(pin), true, pin);
  for (const pin of ["4821", "1357", "0042", "9081"]) assert.equal(isWeakCounterPin(pin), false, pin);
});

test("a made PIN is four digits and skips the easy ones", () => {
  const picks = [1111, 1234, 42];
  assert.equal(makeCounterPin(() => picks.shift()), "0042");
  assert.throws(() => makeCounterPin(() => 1111));
});

test("the route leaves out people with a PIN, removed people and device logins, and keeps only the hash", () => {
  const src = read("src/routes.payments.js");
  const at = src.indexOf('"/admin/counter-pins/bulk"');
  assert.ok(at > 0);
  const body = src.slice(at, at + 2600);
  assert.match(body, /deleted_at is null and counter_pin_hash is null/);
  assert.match(body, /not in \('DEVICE', 'OFFICE'\)/);
  assert.match(body, /ids\.length > 30/);
  assert.match(body, /crypto\.randomInt\(0, 10000\)/);
  assert.match(body, /set counter_pin_hash=\$3[^`"]*and counter_pin_hash is null/, "never overwrites a PIN set meanwhile");
  assert.match(body, /requireChurchAdminRole/);
});

test("the portal lets several people be chosen and says the PINs show once", () => {
  const app = read("public/admin/beta-app.js");
  assert.match(app, /'\/api\/admin\/counter-pins\/bulk'/);
  assert.match(app, /'Give ' \+ chosen\.length \+ ' people a PIN'/);
  assert.match(app, /Write these down now\. They are not shown again\./);
});
