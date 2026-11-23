// Founder 2026-11-23: "does our form for members ask if they male or female?" (no) … "add them becuase i think
// churches will want to know attendance reports using genders".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const api = read("src/routes.payments.js");
const portal = read("public/admin/beta-app.js");

test("the server keeps an adult's gender as MALE, FEMALE or nothing, and never requires it", () => {
  const src = api.slice(api.indexOf("function normalizeMemberGender(value) {"), api.indexOf("async function saveMemberGender"));
  const normalizeMemberGender = new Function(src + "; return normalizeMemberGender;")();
  assert.equal(normalizeMemberGender("male"), "MALE");
  assert.equal(normalizeMemberGender(" F "), "FEMALE");
  assert.equal(normalizeMemberGender("Woman"), "FEMALE");
  assert.equal(normalizeMemberGender(""), null);
  assert.equal(normalizeMemberGender("UNSPECIFIED"), null);
  assert.equal(normalizeMemberGender(undefined), null);
  // saved on the person's profile in this church; a profile is made only when a gender was given
  assert.match(api, /update church_member_profiles set gender = \$3, updated_at = now\(\) where church_id = \$1 and member_pk = \$2/);
  assert.match(api, /if \(!done\.rowCount && gender\) \{/);
});

test("Add member, Edit member and a visitor at the door each save it, and reads hand it back", () => {
  assert.match(api, /if \(normalizeMemberGender\(req\.body\?\.gender\)\) await saveMemberGender\(churchId, created\.id, req\.body\.gender\);/);
  assert.match(api, /if \(Object\.prototype\.hasOwnProperty\.call\(req\.body \|\| \{\}, "gender"\)\) \{\n        const savedGender = await saveMemberGender\(churchId, memberPk, req\.body\.gender\);/);
  assert.match(api, /if \(visitorMode && member\?\.id && normalizeMemberGender\(req\.body\?\.visitorGender\)\) \{/);
  assert.equal((api.match(/    gender: normalizeMemberGender\(row\?\.gender\),/g) || []).length, 2);
  // the list, the one-person read and the profile page's record
  assert.equal((api.match(/ p\.occupation,\n +p\.gender,/g) || []).length, 3);
});

test("the portal asks on Add member, Edit member and Add visitor, with Not said first, and shows it on the profile", () => {
  const field = "{label:'Gender', name:'gender', type:'select', options:[{label:'Not said', value:''}, {label:'Female', value:'FEMALE'}, {label:'Male', value:'MALE'}]},";
  const form = (name) => portal.slice(portal.indexOf("      " + name + ":{ title:"), portal.indexOf("      ] },", portal.indexOf("      " + name + ":{ title:")));
  for (const name of ["addMember", "editMemberProfile", "addVisitor"]) assert.ok(form(name).includes(field), name);
  assert.doesNotMatch(form("addMember"), /name:'gender'[^}]*required:true/);
  assert.match(portal, /gender:String\(payload\.gender \|\| ''\)\.trim\(\)\.toUpperCase\(\) \|\| null,\n          country:/);
  assert.match(portal, /visitorGender:String\(payload\.gender \|\| ''\)\.trim\(\)\.toUpperCase\(\) \|\| undefined,/);
  assert.equal((portal.match(/\['Gender', memberGenderWord\(profile\.gender\)\],/g) || []).length, 2);
  assert.match(portal, /function memberGenderWord\(value\)\{ var g = String\(value \|\| ''\)\.toUpperCase\(\); return g === 'MALE' \? 'Male' : g === 'FEMALE' \? 'Female' : ''; \}/);
});
