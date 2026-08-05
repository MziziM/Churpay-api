import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const source = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("registration accepts the new-convert flag and creates a NEW_CONVERTS follow-up", () => {
  const route = source.slice(source.indexOf('"/admin/church-life/check-ins/register-member"'), source.indexOf('"/admin/church-life/check-ins/live"'));
  assert.match(route, /const newConvert = toBoolean\(req\.body\?\.newConvert\) === true/);
  assert.match(route, /upsertNewConvertFollowup/);
  assert.match(source, /followup_type='NEW_CONVERTS'/);
});

test("minimal kiosk registration requires only a full name", () => {
  const route = source.slice(source.indexOf('"/admin/church-life/check-ins/register-member"'), source.indexOf('"/admin/church-life/check-ins/live"'));
  assert.match(route, /if \(!fullName\)/);
  assert.doesNotMatch(route, /if \(!phone && !email\)/);
  assert.doesNotMatch(route, /if \(!country\)/);
  assert.doesNotMatch(route, /if \(!emergencyContactName\)/);
  assert.doesNotMatch(route, /if \(!occupation\)/);
});
