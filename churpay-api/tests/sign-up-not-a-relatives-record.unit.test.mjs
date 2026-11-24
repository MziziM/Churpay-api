// Founder 2026-11-24, after Faith Tabernacle's move ("what will happen when people register themselves on the app
// when we have their details" → "fix it"): a sign-up takes over the record the church has for that phone or email,
// but never a relative's record. A daughter using her mother's number is told to use her own.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const src = fs.readFileSync(new URL("../src/routes.auth.js", import.meta.url), "utf8");
// the rule on its own, lifted out of the route file (which needs a database to load)
const body = src.slice(src.indexOf("const NAME_TITLES ="), src.indexOf("export const SIGN_UP_SOMEONE_ELSES_RECORD"));
const signUpNameFitsRecord = new Function(body.replace("export function", "function") + "\nreturn signUpNameFitsRecord;")();

test("the same person, written differently, still gets their record", () => {
  assert.equal(signUpNameFitsRecord("Nomsa Zwane", "Mrs Nomsa Zwane"), true);
  assert.equal(signUpNameFitsRecord("Manyangane Billa", "Dr Manyangane Raymond Billa"), true);
  assert.equal(signUpNameFitsRecord("Thandi Mokoena", "Thandiwe Mokoena"), true);
  assert.equal(signUpNameFitsRecord("Dlamini Sipho", "Sipho Dlamini"), true); // surname first
  assert.equal(signUpNameFitsRecord("S Dlamini", "Sipho Dlamini"), true);
  assert.equal(signUpNameFitsRecord("sipho  DLAMINI", "Sipho Dlamini"), true);
});

test("a relative on the same phone does not", () => {
  assert.equal(signUpNameFitsRecord("Lwazi Zwane", "Mrs Nomsa Zwane"), false);
  assert.equal(signUpNameFitsRecord("karabo makgato", "Hope Makgato"), false);
  assert.equal(signUpNameFitsRecord("Thato Denis Billa", "Balekane Billa"), false);
  assert.equal(signUpNameFitsRecord("T Billa", "Balekane Billa"), false);
});

test("with no name to compare, sign-up behaves as before", () => {
  assert.equal(signUpNameFitsRecord("", "Hope Makgato"), true);
  assert.equal(signUpNameFitsRecord("Hope Makgato", ""), true);
});

test("all three sign-up paths check it, only for a record that can still be taken over", () => {
  const guard = /if \(matchedMember && !isAdminRole\(matchedMember\.role\) && canClaimMemberProfile\(matchedMember\) && !signUpNameFitsRecord\(/g;
  assert.equal((src.match(guard) || []).length, 3);
  assert.equal((src.match(/code: "SOMEONE_ELSES_RECORD"/g) || []).length, 3);
  assert.doesNotMatch(src.slice(src.indexOf("export const SIGN_UP_SOMEONE_ELSES_RECORD"), src.indexOf("async function touchMemberLastActive")), /full_name|matchedName/); // the message never names the other person
});
