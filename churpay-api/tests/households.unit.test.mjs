import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { addressKey, surnameOf, householdNameFor, normalizeHouseholdRole, normalizeAddressPart } from "../src/households.js";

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
