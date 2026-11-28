// Children who come to church alone (founder 2026-11-20: "some of townships kids come alone in church unlike in city so
// we need to fix this"). His choices: only the child's name is required; after the service the teacher lets them go.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { readAloneChild, birthYearFromAge, ageOfChild, nameWords, personName, LEFT_ALONE_SQL } from "../src/children-alone.js";
import { showAloneChild } from "../src/routes.children-alone.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const today = new Date("2026-11-20T08:00:00Z");

test("only the child's name is required", () => {
  const { child, error } = readAloneChild({ childName: "  thabo   mokoena " }, { today });
  assert.equal(error, undefined);
  assert.equal(child.childName, "Thabo Mokoena");
  assert.equal(child.birthYear, null);
  assert.equal(child.homeArea, null);
  assert.equal(child.adultPhone, null);
  assert.equal(child.gender, "UNSPECIFIED");
  assert.match(readAloneChild({ childName: " " }, { today }).error, /name/);
  assert.match(readAloneChild({}, { today }).error, /name/);
});

test("the age said at the desk becomes a birth year, and no birthday is made up", () => {
  const { child } = readAloneChild({ childName: "Lerato", age: "7" }, { today });
  assert.equal(child.birthYear, 2019);
  assert.equal(child.dateOfBirth, null);
  assert.equal(birthYearFromAge(0, today), 2026);
  assert.equal(birthYearFromAge(18, today), null);
  assert.equal(birthYearFromAge("seven", today), null);
  assert.match(readAloneChild({ childName: "Lerato", age: "40" }, { today }).error, /0 to 17/);
  assert.equal(ageOfChild({ birthYear: 2019 }, today), 7);
  // a real birthday wins and is exact
  assert.equal(ageOfChild({ dateOfBirth: "2019-12-25", birthYear: 2019 }, today), 6);
  assert.equal(readAloneChild({ childName: "Lerato", dateOfBirth: "2019-12-25" }, { today }).child.birthYear, 2019);
  assert.match(readAloneChild({ childName: "Lerato", dateOfBirth: "2019-02-31" }, { today }).error, /real date/);
  assert.match(readAloneChild({ childName: "Lerato", dateOfBirth: "2030-01-01" }, { today }).error, /future/);
});

test("where they live and the adult at home are kept when given; a phone that is too short is refused", () => {
  const { child } = readAloneChild({ childName: "Lerato", homeArea: " Extension 2,  behind the school ", adultName: "gogo khumalo", adultPhone: "082 555 0101" }, { today });
  assert.equal(child.homeArea, "Extension 2, behind the school");
  assert.equal(child.adultName, "Gogo Khumalo");
  assert.equal(child.adultPhone, "082 555 0101");
  assert.match(readAloneChild({ childName: "Lerato", adultPhone: "0825" }, { today }).error, /too short/);
});

test("an edit changes only what was sent", () => {
  const { child } = readAloneChild({ schoolGrade: "Grade 2" }, { partial: true, today });
  assert.deepEqual(child, { schoolGrade: "Grade 2" });
  assert.match(readAloneChild({ childName: "" }, { partial: true, today }).error, /name/);
});

test("a typed name is matched word by word, and cannot smuggle a wildcard", () => {
  assert.deepEqual(nameWords("Tha  Mok"), ["%tha%", "%mok%"]);
  assert.deepEqual(nameWords(""), []);
  assert.deepEqual(nameWords("100%_"), ["%100\\%\\_%"]);
  assert.equal(personName("o'brien-smith"), "O'Brien-Smith");
});

test("what the desk gets back says the child comes alone", () => {
  const shown = showAloneChild({ id: "x", childName: "thabo mokoena", birthYear: 2017, homeArea: "Zone 4", timesSeen: "3", openCheckInId: "c1" }, today);
  assert.equal(shown.comesAlone, true);
  assert.equal(shown.childName, "Thabo Mokoena");
  assert.equal(shown.age, 9);
  assert.equal(shown.timesSeen, 3);
  assert.equal(shown.openCheckInId, "c1");
});

test("the database lets only a comes-alone child go home alone, and only when a signed-in person lets them go", () => {
  const sql = read("migrations/20261120_1200__children_come_alone.sql");
  assert.match(sql, /alter column parent_member_pk drop not null/);
  assert.match(sql, /check \(parent_member_pk is not null or comes_alone\)/);
  assert.match(sql, /add column if not exists left_alone boolean not null default false/);
  assert.match(sql, /if child\.comes_alone and child\.parent_member_pk is null and new\.left_alone\s+and new\.picked_up_parent_member_pk is null and new\.checked_out_by_member_pk is not null then/);
  assert.match(sql, /if new\.left_alone then raise exception 'Only a child saved as coming alone may go home alone\.'/);
  // the older rules are all still in the function: visitors, prohibited collectors, parents, reviewed collectors
  for (const kept of ["Walk-in pickup needs a supervisor", "not allowed to collect this child", "if is_parent then return new", "Collector permissions must be reviewed", "not approved for this child"]) assert.ok(sql.includes(kept), kept);
  assert.match(LEFT_ALONE_SQL, /hc\.comes_alone and hc\.parent_member_pk is null/);
});

test("the routes: save, find, edit and link are staff-only; release marks left_alone only for a comes-alone child", () => {
  const alone = read("src/routes.children-alone.js");
  assert.match(alone, /admin\("get", "\/admin\/church-life\/children-alone", "children\.household\.read"/);
  assert.match(alone, /admin\("post", "\/admin\/church-life\/children-alone", "children\.checkins\.write"/);
  assert.match(alone, /admin\("patch", "\/admin\/church-life\/children-alone\/:id", "children\.checkins\.write"/);
  assert.match(alone, /code: "CHILD_ALREADY_SAVED"/);
  assert.match(alone, /status\(422\)/);
  assert.doesNotMatch(alone, /status\(401\)/);
  // every query is held to the signed-in person's church
  assert.equal((alone.match(/church_id = \$[12]/g) || []).length >= 5, true);
  const main = read("src/routes.payments.js");
  assert.match(main, /router\.use\(createChildrenAloneRouter\(/);
  assert.match(main, /left join members p on p\.id = c\.parent_member_pk/);
  assert.match(main, /const leavesAlone = existing\.cameAlone === true && !namedCollector;/);
  assert.match(main, /left_alone = \$10::boolean/);
  assert.match(main, /left_alone = \(\$5::uuid is null and \$\{LEFT_ALONE_TODAY_SQL\}\)/);
  assert.match(main, /\(\(c\.comes_alone and c\.parent_member_pk is null\) or cc\.came_alone\) as "cameAlone"/);
  assert.match(main, /normalized\?\.comesAlone \? `alone:\$\{row\?\.id\}`/);
});

test("the portal: its own button, the words in the tables, and Going home for a child who came alone", () => {
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /addChildAlone:\{ title:'Add a child who comes alone', detail:''/);
  assert.match(portal, /actions:\['addChildProfile','addChildAlone',/);
  assert.match(portal, /\{label:'Child name', name:'childName', required:true\},\s+\{label:'Age', name:'age', inputType:'number'\}/);
  assert.match(portal, /row\.comesAlone \? 'Comes alone' : labelize/);
  assert.match(portal, /\{label:'Going home', action:'child-going-home', id:row\.id, hidden:out \|\| !row\.cameAlone\}/);
  assert.match(portal, /\{label:'Record pickup', action:'child-pickup-row', id:row\.id, hidden:out \|\| !!row\.cameAlone\}/);
  assert.match(portal, /' · Went home alone'/);
  assert.match(portal, /\{label:'Link to a parent', name:'parentRef'/);
});

test("the app: Came alone on the kiosk and the staff kids desk, in all three languages", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /export function CameAloneSheet\(/);
  assert.match(kiosk, /<Tile dashed title=\{t\("Came alone\?"\)\}/);
  assert.match(kiosk, /t\("Going home"\)/);
  assert.match(kiosk, /t\("Let \{children\} go home"/);
  const app = read("../App.js");
  assert.match(app, /key: "ALONE",\s+label: t\("Came alone"\)/);
  assert.match(app, /<CameAloneSheet\s+visible=\{cameAloneOpen\}/);
  const api = read("../src/api.js");
  assert.match(api, /export function listAdminChildrenAlone\(/);
  assert.match(api, /export function createAdminChildAlone\(/);
  for (const lang of ["en", "zu", "st"]) {
    const table = JSON.parse(read(`../src/i18n/${lang}.json`));
    for (const key of ["Came alone", "Came alone?", "Going home", "Add a new child", "Where they live", "Adult at home", "{name} has gone home."]) assert.ok(table[key], `${lang}: ${key}`);
  }
});

test("a child who came alone gets a wristband at a church on bands (founder 2026-11-20)", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /const bandsOn = kidBands\?\.enabled === true && !!onAttachKidBand;/);
  assert.match(kiosk, /if \(bandsOn && checkedIn\?\.id && !checkedIn\.bandCode\) setBandRow\(/);
  assert.match(kiosk, /<BandRow row=\{bandRow\} onAttach=\{attachBand\} \/>/);
  assert.match(kiosk, /t\("Next child"\)/);
  assert.match(kiosk, /<CameAloneSheet visible=\{aloneOpen\}.*kidBands=\{props\.kidBands\} onAttachKidBand=\{props\.onAttachKidBand\}/);
  assert.match(read("../App.js"), /kidBands=\{kidBands\}\s+onAttachKidBand=\{onAttachKidBand\}\s+\/>\s+<\/DeskCard>/);
  // the list says which band is on the child today
  assert.match(read("src/routes.children-alone.js"), /as "openBandCode"/);
  const shown = showAloneChild({ id: "x", childName: "Thabo", openCheckInId: "c1", openBandCode: "4JM7J4" }, today);
  assert.equal(shown.bandCode, "4JM-7J4");
  assert.equal(showAloneChild({ id: "x", childName: "Thabo" }, today).bandCode, null);
});

// Founder 2026-11-21: "what if a child that has parent came alone this week" -> "the fact parent allowed a child to come
// to church they also allow him to go".
test("a child who has a parent but came alone this week is checked in as came-alone, and the teacher may let them go", () => {
  const sql = read("migrations/20261121_1000__child_came_alone_today.sql");
  assert.match(sql, /add column if not exists came_alone boolean not null default false/);
  // the mark must already be on the check-in before the release: it cannot be put on at the moment of letting go
  assert.match(sql, /\(\(child\.comes_alone and child\.parent_member_pk is null\) or \(old\.came_alone and new\.came_alone\)\)/);
  assert.match(sql, /new\.left_alone and new\.picked_up_parent_member_pk is null and new\.checked_out_by_member_pk is not null/);
  assert.match(sql, /if new\.left_alone then raise exception 'Only a child who came alone may go home alone\.'/);
  for (const kept of ["Walk-in pickup needs a supervisor", "not allowed to collect this child", "if is_parent then return new", "Collector permissions must be reviewed", "not approved for this child"]) assert.ok(sql.includes(kept), kept);
  const main = read("src/routes.payments.js");
  // only a saved child, and never with an adult who brought them
  // (always a yes or no: the bare `&&` left it empty for a child not saved yet and the check-in failed, 21–28 Nov)
  assert.match(main, /Boolean\(householdChildId && !droppedOffByMemberPk && toBoolean\(req\.body\?\.cameAlone\) === true\),/);
  // the parent is told at check-in and when the child goes home
  assert.match(main, /came on their own and was checked in/);
  assert.match(main, /const title = leftAlone \? "Child went home" : "Child picked up";/);
  assert.match(main, /await notifyChurchChildPickupParent\(\{ churchId, checkIn: normalizedSaved, collector: leavesAlone \? null : collector, method: checkoutMethod, leftAlone: leavesAlone \}\);/);
});

test("the desk's name search finds any saved child; with no name it lists only those who come alone or are here alone", () => {
  const alone = read("src/routes.children-alone.js");
  assert.match(alone, /\(c\.comes_alone and c\.parent_member_pk is null\)\s+or \(\$2::text\[\] <> '\{\}' and nullif\(trim\(coalesce\(c\.child_name, ''\)\), ''\) is not null\)/);
  assert.match(alone, /cc\.checked_out_at is null and cc\.came_alone\)/);
  // Going home is offered only for a check-in that may go home alone
  assert.match(alone, /and \(c\.parent_member_pk is null or cc\.came_alone\) limit 1\) as "openCheckInId"/);
  const withParent = showAloneChild({ id: "x", childName: "naledi khumalo", parentName: "lerato khumalo" }, today);
  assert.deepEqual([withParent.comesAlone, withParent.parentName], [false, "Lerato Khumalo"]);
  assert.equal(showAloneChild({ id: "y", childName: "Thabo" }, today).comesAlone, true);
});

test("the app and the portal send the mark when a child is checked in from Came alone", () => {
  assert.match(read("../src/api.js"), /if \(cameAlone === true\) body\.cameAlone = true;/);
  assert.match(read("../src/kiosk/ChurchLifeKioskRedesign.js"), /householdChildId: child\.id, checkInMethod: method, cameAlone: true \}/);
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /\{label:'Came alone today', action:'child-alone-checkin', id:row\.id, cls:'ghost', hidden:!!row\.comesAlone \|\| !row\.id \|\| String\(row\.source \|\| 'HOUSEHOLD'\)\.toUpperCase\(\) === 'WALK_IN'\}/);
  assert.match(portal, /householdChildId:requirePayload\(payload, 'childId', 'Child'\),\s+cameAlone:true,/);
});
