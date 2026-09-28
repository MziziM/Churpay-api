import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { dedupeHouseholdChildren } from "../src/households.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "..", "..");
// The app translates its words (t()/tk() from src/lib/i18n). Read it with the wrappers peeled off, so these checks
// still pin the English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const app = untranslated(fs.readFileSync(path.join(root, "App.js"), "utf8"));
const routes = fs.readFileSync(path.join(here, "..", "src", "routes.payments.js"), "utf8");
const screen = fs.readFileSync(path.join(root, "src", "components", "ui", "Screen.js"), "utf8");

// "check-in shows Boteng twice": the children lookup gathers records from every adult in the home, so a child
// entered by both parents came back once per parent.
test("a child recorded under both parents is one child, and the requester's own record is the one kept", () => {
  const rows = [
    { id: "a", parentMemberPk: "mpho", childName: "Boteng Omohau Mzizi", dateOfBirth: "2018-04-01" },
    { id: "b", parentMemberPk: "mzwakhe", childName: "Boteng Omohau  Mzizi", dateOfBirth: "2018-04-01" },
    { id: "c", parentMemberPk: "mzwakhe", childName: "Another Child", dateOfBirth: "2020-01-01" },
  ];
  const out = dedupeHouseholdChildren(rows, "mzwakhe");
  assert.deepEqual(out.map((r) => r.id), ["b", "c"]);
});

test("a linked child is matched on their own account, whatever name each parent typed", () => {
  const rows = [
    { id: "a", parentMemberPk: "p1", childMemberPk: "kid-1", childName: "Boteng" },
    { id: "b", parentMemberPk: "p2", childMemberPk: "kid-1", childName: "Boteng Mzizi" },
  ];
  assert.equal(dedupeHouseholdChildren(rows, "p2").length, 1);
  assert.equal(dedupeHouseholdChildren(rows, "p2")[0].id, "b");
});

test("two different children who share a name but not a birthday are both kept", () => {
  const rows = [
    { id: "a", parentMemberPk: "p", childName: "Thabo", dateOfBirth: "2016-01-01" },
    { id: "b", parentMemberPk: "p", childName: "Thabo", dateOfBirth: "2019-01-01" },
  ];
  assert.equal(dedupeHouseholdChildren(rows, "p").length, 2);
});

test("the children endpoint returns the de-duplicated list", () => {
  assert.match(routes, /const unique = dedupeHouseholdChildren\(children\.map\(normalizeChurchHouseholdChildRow\), req\.user\.id\);/);
  assert.match(routes, /returned: unique\.length/);
});

// "still I can't check in my wife": check-in only ever recorded the signed-in person.
test("a member can check in the people they live with, and only those", () => {
  assert.match(routes, /Array\.isArray\(req\.body\?\.householdMemberPks\)/);
  // verified server-side against the requester's own CONFIRMED household
  assert.match(routes, /where hm1\.church_id = \$1 and hm1\.member_pk = \$2 and hm1\.status = 'CONFIRMED'/);
  assert.match(routes, /join church_household_members hm2 on hm2\.household_id = hm1\.household_id and hm2\.status = 'CONFIRMED'/);
  // and the row says who did it
  assert.match(routes, /\[churchId, finalCampusId, serviceId, person\.memberPk, person\.memberId \|\| null, method, req\.user\.id,/);
  assert.match(app, /const lifeAdultRows = \(lifeHousehold\?\.household\?\.members \|\| \[\]\)\.filter\(/);
  assert.match(app, /await submitCheckIn\(\{ householdMemberPks \}\)/);
});

test("Church Life shows every tile and a My family card, so family is never nine tiles deep", () => {
  assert.doesNotMatch(app, /churchLifeHomeActions\.slice\(0, 8\)/);
  assert.match(app, /eyebrow: "My family",/);
});

test("a tablet page is not split into columns at all, so nothing floats in the middle of a tall screen", () => {
  const two = screen.slice(screen.indexOf("export const TwoColumns"), screen.indexOf("export const Screen"));
  assert.doesNotMatch(two, /alignItems: "center", gap, flex: 1/);
  assert.doesNotMatch(two, /flexDirection: "row"/);
});
