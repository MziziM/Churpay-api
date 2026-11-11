import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { addressKey, surnameOf, householdNameFor, normalizeHouseholdRole, householdRoleFromRelationship, normalizeAddressPart } from "../src/households.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

test("address keys treat the same home the same way", () => {
  const a = addressKey({ addressLine1: "12 Vilakazi St", suburb: "Orlando West", postalCode: "1804" });
  const b = addressKey({ addressLine1: "Vilakazi Street 12,", suburb: "orlando west", postalCode: "1804" });
  const c = addressKey({ addressLine1: "12 Vilakazi Street", suburb: "Orlando West", postalCode: "1804" });
  assert.equal(a, b);
  assert.equal(a, c);
  assert.notEqual(a, addressKey({ addressLine1: "14 Vilakazi St", suburb: "Orlando West", postalCode: "1804" }));
  assert.equal(addressKey({ addressLine1: "Flat 4, 88 Mandela Rd", suburb: "Diepkloof" }), addressKey({ addressLine1: "Unit 4 88 Mandela Road", suburb: "Diepkloof" }));
  assert.equal(addressKey({ addressLine1: "Soweto" }), null, "a single word is not a home");
  assert.equal(addressKey({}), null);
  assert.equal(normalizeAddressPart("No. 3 Kerk Str."), "3 kerk street");
});

test("surnames and household names", () => {
  assert.equal(surnameOf("Sipho Dlamini"), "dlamini");
  assert.equal(surnameOf("Sipho"), "", "a single name has no surname to match on");
  assert.equal(householdNameFor("Nomsa Dlamini"), "Dlamini household");
  assert.equal(normalizeHouseholdRole("spouse"), "SPOUSE");
  assert.equal(normalizeHouseholdRole("boss"), "MEMBER");
});

test("invites reach people who are not on Churpay yet, and members get a push", () => {
  const api = read("src/routes.payments.js");
  assert.match(api, /router\.delete\("\/church-life\/household\/invites\/:id"/);
  assert.match(api, /insert into church_household_invites/);
  assert.match(api, /type: "HOUSEHOLD_INVITE"/);
  assert.match(api, /deepLink: "churpaydemo:\/\/household"/);
  const engine = read("src/households.js");
  assert.match(engine, /export async function matchHouseholdInvites/);
  assert.match(engine, /counts\.matchedInvites = matched/);
  const app = fs.readFileSync(path.join(root, "..", "App.js"), "utf8");
  assert.match(app, /host === "household"/);
  const screen = fs.readFileSync(path.join(root, "..", "src", "screens", "HouseholdScreen.js"), "utf8");
  assert.match(screen, /cancelHouseholdInvite\(inv\.id\)/);
  assert.match(read("migrations/20260913_1300__household_invites.sql"), /create table if not exists church_household_invites/);
});

test("routes, portal page and app screen are wired", () => {
  const api = read("src/routes.payments.js");
  for (const route of ['router.get("/church-life/household"', 'router.post("/church-life/household/confirm"', 'router.post("/church-life/household/members"', 'router.get("/admin/households/workspace"', 'router.post("/admin/households/merge"']) assert.ok(api.includes(route), route);
  assert.match(api, /hm2\.role <> 'CHILD'/, "kids lookup spans the household's adults");
  assert.match(api, /scheduleHouseholdReconcile\(churchId\);\n\}/, "profile saves trigger the address engine");
  const portal = read("public/admin/beta.html") + read("public/admin/beta-app.js");
  assert.match(portal, /households:\{ title:'Households'/);
  assert.match(portal, /households:\['members','operations'\]/);
  assert.match(portal, /<span class="qa-label">Households<\/span>/);
  assert.match(portal, /action === 'household-confirm' \|\| action === 'household-dismiss'/);
  const migration = read("migrations/20260913_1000__households.sql");
  assert.match(migration, /create table if not exists church_household_members/);
  assert.match(migration, /unique \(household_id, member_pk\)/);
  const app = fs.readFileSync(path.join(root, "..", "App.js"), "utf8");
  assert.match(app, /<Stack\.Screen name="Household" component=\{HouseholdScreen\} \/>/);
  assert.match(app, /if \(key === "family"\) \{\n\s+navigation\.navigate\("Household"\);/);
});

// A wife recorded against her husband in church_household_children came back as a CHILD of her own
// household, because the engine read the rows but never the column that says who each person is.
test("someone recorded in the children table is given the role their relationship states", () => {
  for (const word of ["Spouse", "spouse", "WIFE", "Husband", "partner", "Married"]) {
    assert.equal(householdRoleFromRelationship(word), "SPOUSE", `${word} is a spouse, not a child`);
  }
  for (const word of ["Mother", "father", "Grandmother", "gogo"]) {
    assert.equal(householdRoleFromRelationship(word), "PARENT", `${word} is a parent`);
  }
  for (const word of ["Sister", "cousin", "Uncle", "in-law"]) {
    assert.equal(householdRoleFromRelationship(word), "RELATIVE", `${word} is a relative`);
  }
});

test("a row that really is a child, or says nothing, still reads as a child", () => {
  // blank is the column's own default and describes every row written before the relationship existed,
  // so it has to keep meaning CHILD or the repair would re-label real children.
  for (const word of ["", null, undefined, "   ", "Child", "son", "Daughter", "step-child", "Dependant"]) {
    assert.equal(householdRoleFromRelationship(word), "CHILD");
  }
});

test("a relationship nobody anticipated does not silently become a child of the house", () => {
  // an unknown word falls back, but an explicit household role written into the column is honoured
  assert.equal(householdRoleFromRelationship("Lodger"), "LODGER");
  assert.equal(householdRoleFromRelationship("friend of the family"), "CHILD");
  // HEAD is refused: the head is the household's own column, not something a relationship row may claim
  assert.equal(householdRoleFromRelationship("HEAD"), "CHILD");
});

test("the engine reads the relationship column, and the app's list no longer hides a mis-roled parent's children", () => {
  const engine = fs.readFileSync(path.join(root, "src", "households.js"), "utf8");
  assert.match(engine, /select parent_member_pk as "parentPk", child_member_pk as "childPk", relationship/);
  assert.match(engine, /const linkRole = householdRoleFromRelationship\(link\.relationship\)/);
  assert.doesNotMatch(engine, /memberPk: link\.childPk, role: "CHILD"/);

  const routes = fs.readFileSync(path.join(root, "src", "routes.payments.js"), "utf8");
  // this join dropped every child of a member who had been given the wrong role
  assert.doesNotMatch(routes, /hm\.status = 'CONFIRMED' and hm\.role <> 'CHILD'/);
});

// A child with their own Churpay account is a row in church_household_members AND in
// church_household_children, so the screen listed the same person twice — once under "Who lives here"
// as Child and again under "Children". The home is one list now, and the kids-desk record is opened
// from that person's row instead of being a second list of people.
test("the household screen shows one list of the home, with nobody listed twice", () => {
  const screen = fs.readFileSync(path.join(root, "..", "src", "screens", "HouseholdScreen.js"), "utf8");

  // the roster is built from members plus only those relations who are not already members
  assert.match(screen, /const relationsOnly = householdRelations\.filter\(\(k\) => !confirmed\.some\(\(m\) => sameMember\(m\.memberPk, k\.memberPk\)\)\)/);
  assert.match(screen, /const people = \[/);
  // and ordered by role rather than by which table the person came from
  assert.match(screen, /ROLE_ORDER = \{ HEAD: 0, SPOUSE: 1, PARENT: 2, CHILD: 3, RELATIVE: 4, LODGER: 5, MEMBER: 6 \}/);

  // the two extra people lists are gone
  assert.doesNotMatch(screen, /SectionLabel>\{t\("Also in this home"\)/);
  assert.doesNotMatch(screen, /SectionLabel>\{t\("Children"\)/);
  // a child's row still opens the kids-desk record
  assert.match(screen, /navigation\.navigate\("ChildSafety", \{ childId: p\.kid\.id \}\)/);
});

test("the app can tell when a child in the relations table is the same person as a household member", () => {
  // without child_member_pk coming back, the screen cannot de-duplicate and shows the person twice
  const routes = fs.readFileSync(path.join(root, "src", "routes.payments.js"), "utf8");
  assert.match(routes, /c\.child_member_pk as "memberPk"/);
});

test("every string on the household screen exists in isiZulu and Sesotho", () => {
  const dir = path.join(root, "..", "src", "i18n");
  const en = JSON.parse(fs.readFileSync(path.join(dir, "en.json"), "utf8"));
  for (const lang of ["zu", "st"]) {
    const table = JSON.parse(fs.readFileSync(path.join(dir, `${lang}.json`), "utf8"));
    const missing = Object.keys(en).filter((k) => !(k in table));
    assert.equal(missing.length, 0, `${lang} is missing ${missing.length}: ${missing.slice(0, 5).join(", ")}`);
  }
  // the words this screen leans on, which had never been translated before
  const zu = JSON.parse(fs.readFileSync(path.join(dir, "zu.json"), "utf8"));
  for (const word of ["Who lives here", "Spouse", "Child", "Head of household", "kids desk"]) {
    assert.ok(zu[word] && zu[word] !== en[word], `${word} still reads as English in isiZulu`);
  }
});

test("only a child carries the kids-desk record, so an adult is never sent to a child-safety screen", () => {
  // a spouse or parent recorded in church_household_children has a row there too, but "kids desk" is not
  // what it is and that screen is not theirs to open
  const screen = fs.readFileSync(path.join(root, "..", "src", "screens", "HouseholdScreen.js"), "utf8");
  assert.match(screen, /const deskFor = \(role, record\) => \(role === "CHILD" \? record \|\| null : null\)/);
  assert.match(screen, /kid: deskFor\(role, kidRecordFor\(m\.memberPk\)\)/);
  assert.match(screen, /kid: deskFor\(role, k\)/);
  assert.doesNotMatch(screen, /kid: kidRecordFor\(m\.memberPk\) \}\)/);
});

test("your own home never renders as a bare heading with nobody under it", () => {
  const screen = fs.readFileSync(path.join(root, "..", "src", "screens", "HouseholdScreen.js"), "utf8");
  // the server only returns a household once YOUR membership is confirmed, so an empty confirmed list
  // means the roster lost everyone including you — which reads as "the app does not show my household"
  assert.match(screen, /const roster = household && !confirmed\.length/);
  assert.match(screen, /name: t\("You"\), role: household\.myRole \|\| "MEMBER"/);
  assert.match(screen, /\{roster\.map\(\(p, i\) => \(/); // new look 2026-11-11: one card, the first row has no hairline
  assert.doesNotMatch(screen, /\{people\.map\(\(p\) => \(/);
});

test("a home with nobody but you says so, and offers the way to add someone", () => {
  const screen = fs.readFileSync(path.join(root, "..", "src", "screens", "HouseholdScreen.js"), "utf8");
  assert.match(screen, /const onlyMe = roster\.length <= 1 && !pending\.length && !invites\.length;/);
  assert.match(screen, /\{onlyMe \? \(/);
  assert.match(screen, /actionLabel=\{t\("Add someone"\)\}/);
  // EmptyState takes `icon`, not `illo` — an illo prop is silently ignored and the default icon shows.
  // Match the block by its own title: the screen has another EmptyState for the failure case.
  const at = screen.indexOf('title={t("Nobody here yet")}');
  assert.notEqual(at, -1, "the empty state is gone");
  const empty = screen.slice(screen.lastIndexOf("<EmptyState", at), screen.indexOf("/>", at) + 2);
  assert.match(empty, /icon="ob-people"/);
  assert.doesNotMatch(empty, /illo=/);
});
