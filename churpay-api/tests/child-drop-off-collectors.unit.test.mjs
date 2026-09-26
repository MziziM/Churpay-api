import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

// 2026-09-26: household adults drop off, parents collect, the desk picks who is collecting.
const routes = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const kiosk = fs.readFileSync(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8");
const migration = fs.readFileSync(new URL("../migrations/20260926_2100__child_dropped_off_by.sql", import.meta.url), "utf8");

test("only dropped_off_by gives a non-parent sight of a check-in (never the staff who checked in)", () => {
  assert.match(migration, /add column if not exists dropped_off_by_member_pk/);
  // member-facing filters and pickup-token reuse must not treat checked_in_by (staff or kids-desk device) as family
  assert.doesNotMatch(routes, /or cc\.checked_in_by_member_pk = \$\d/);
  assert.doesNotMatch(routes, /or checked_in_by_member_pk\s*=\s*\$\d/);
  assert.doesNotMatch(routes, /parent_member_pk = \$3 or checked_in_by_member_pk = \$3/);
  assert.doesNotMatch(routes, /ck\.checked_in_by_member_pk = m\.id/);
  assert.match(routes, /ck\.dropped_off_by_member_pk = m\.id/);
});

test("kids desk records a household adult as the dropper and refuses anyone outside the household", () => {
  assert.match(routes, /req\.body\?\.droppedOffByMemberPk/);
  assert.match(routes, /DROPPER_NOT_IN_HOUSEHOLD/);
  assert.match(routes, /async function findChurchChildrenDeskMatches/);
  assert.match(kiosk, /Which family\?/);
  assert.match(kiosk, /dropping off, not the parent/);
});

test("kiosk pickup: the desk taps who is collecting, only allowed people can be chosen", () => {
  assert.match(routes, /async function listChurchChildPickupCollectors/);
  assert.match(kiosk, /Who is collecting\? Tap them\./);
  assert.match(kiosk, /disabled=\{!c\.allowed \|\| childrenSubmitting\}/);
});
