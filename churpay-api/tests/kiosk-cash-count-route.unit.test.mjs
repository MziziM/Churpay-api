import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const source = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("cash-count endpoint verifies both personal PIN hashes", () => {
  const route = source.slice(source.indexOf('"/church-life/cash-counts"'), source.indexOf('"/admin/church-life/check-ins/register-member"'));
  assert.match(route, /bcrypt\.compare\(people\.recorderPin, recorder\.counterPinHash\)/);
  assert.match(route, /bcrypt\.compare\(people\.witnessPin, witness\.counterPinHash\)/);
  assert.match(route, /validateCashCountPeople\(req\.body\)/);
});

test("cash-count money enters the existing review queue as PREPARED, never confirmed", () => {
  const route = source.slice(source.indexOf('"/church-life/cash-counts"'), source.indexOf('"/admin/church-life/check-ins/register-member"'));
  assert.match(route, /'PREPARED','cash'/);
  assert.match(route, /cash_verified_by_admin, metadata, cash_count_id/);
  assert.match(
    route,
    /formatDateIsoLike\(service\?\.serviceDate \|\| service\?\.service_date\) \|\| todayUtcIsoDate\(\)/,
    "PostgreSQL DATE values must be normalized to YYYY-MM-DD before inserting payment intents"
  );
  assert.doesNotMatch(route, /String\(service\?\.serviceDate[^;]+\.slice\(0, 10\)/);
  assert.doesNotMatch(route, /'CONFIRMED','cash'/);
});

test("cash review rows expose recorder and witness attribution", () => {
  const queueRoute = source.slice(source.indexOf('router.get("/admin/cash-givings"'), source.indexOf('"/admin/cash-givings/bulk/confirm"'));
  assert.match(queueRoute, /recordedByMemberId/);
  assert.match(queueRoute, /recordedByMemberName/);
  assert.match(queueRoute, /witnessedByMemberId/);
  assert.match(queueRoute, /witnessedByMemberName/);
});

test("admin workspace has a direct pending cash-count feed", () => {
  const route = source.slice(source.indexOf('"/admin/church-life/cash-counts"'), source.indexOf('"/admin/church-life/check-ins/register-member"'));
  assert.match(route, /cc\.status/);
  assert.match(route, /recorderName/);
  assert.match(route, /witnessName/);
  assert.match(route, /totalAmountCents/);
  assert.match(route, /requireChurchGrowthActive/);
});

test("device accounts are explicitly blocked from cash confirmation", () => {
  assert.match(source, /Kiosk devices cannot confirm or reject cash counts/);
  assert.match(source, /requirePersonalCashReviewer/);
});

test("counter-only PIN access can be assigned to any personal church member", () => {
  const setupRoute = source.slice(source.indexOf('"/admin/members/:memberId/counter-pin"'), source.indexOf('"/admin/church-life/whatsapp/settings"'));
  assert.match(setupRoute, /coalesce\(account_type, 'PERSONAL'\) not in \('DEVICE', 'OFFICE'\)/);
  assert.doesNotMatch(setupRoute, /Only admin, finance, pastor/);
  assert.match(setupRoute, /counters: rows/);

  const countRoute = source.slice(source.indexOf('"/church-life/cash-counts"'), source.indexOf('"/admin/church-life/cash-counts"'));
  assert.match(countRoute, /Recorder and witness must be personal church members/);
  assert.doesNotMatch(countRoute, /isEligibleCashCounterRole/);
});

test("kiosk can list only counters whose PIN access was approved by an admin", () => {
  const route = source.slice(
    source.indexOf('"/church-life/cash-counts/counters"'),
    source.indexOf('"/church-life/cash-counts"', source.indexOf('"/church-life/cash-counts/counters"'))
  );
  assert.match(route, /and m\.counter_pin_hash is not null/);
  assert.doesNotMatch(source, /"\/church-life\/cash-counts\/counters\/:memberId\/pin"/);
});
