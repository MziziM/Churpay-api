import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

// Founder 2026-11-24: Faith Tabernacle moves from Disciple Soft → "please build around disciple soft". Its exports
// are not published, so the move reads the headings such South African apps use, files saved with semicolons,
// reports with title lines above the headings, and Excel sheets.
const adminDir = new URL("../public/admin/", import.meta.url);
const source = fs.readFileSync(new URL("church-center-pack.mjs", adminDir), "utf8")
  .replace('"/admin/import-format.mjs"', JSON.stringify(new URL("import-format.mjs", adminDir).href));
const tmp = path.join(os.tmpdir(), `church-center-pack-ds-${process.pid}.mjs`);
fs.writeFileSync(tmp, source);
const { convertPack, detectExport, parseDate } = await import(pathToFileURL(tmp).href);

// a members report: title lines, semicolons, day/month/year, a cell group and its leader, a family, a branch
const members = "Faith Tabernacle;;;;;;;;;;;;;\nMembers report;24/11/2026;;;;;;;;;;;;\n" +
  "Member No;Title;Name;Surname;Gender;Date of Birth;ID Number;Cell Number;Email Address;Residential Address;Suburb;Marital Status;Cell Group;Cell Leader;Family;Branch;Date Joined\n" +
  "FT001;Mr;Sipho;Dlamini;Male;14/03/1985;8503145800081;082 555 0101;sipho@example.test;12 Vilakazi St;Soweto;Married;Soweto North;Sipho Dlamini;Dlamini;Main;05/02/2019\n" +
  "FT002;Mrs;Nomsa;Dlamini;Female;02/11/1988;;083 555 0102;;12 Vilakazi St;Soweto;Married;Soweto North;Sipho Dlamini;Dlamini;Main;05/02/2019\n" +
  "FT003;;Lwazi;Dlamini;Male;20/06/2015;;;;12 Vilakazi St;Soweto;;;;Dlamini;Main;\n" +
  "FT004;Ms;Thandi;Mokoena;Female;30/01/1992;;071 555 0104;thandi@example.test;8 Church St;Tembisa;Single;Tembisa East;Peter Nobody;;Tembisa;12/08/2021\n";
// giving: no member number on two lines, money written the South African way
const giving = "Receipt No;Date Paid;Member No;Member Name;Contribution Type;Amount (R);Payment Mode\n" +
  "R-1001;01/11/2026;FT001;Sipho Dlamini;Tithe;R 1 200,50;EFT\nR-1002;08/11/2026;;Thandi Mokoena;Offering;300,00;Cash\nR-1003;08/11/2026;;Unknown Visitor;Building Fund;150;Cash\n";
const pledges = "Member No,Member Name,Pledge Amount,Amount Paid,Date\nFT001,Sipho Dlamini,5000,1000,01/11/2026\n";
const pack = convertPack([{ name: "members.csv", text: members }, { name: "giving.csv", text: giving }, { name: "pledges.csv", text: pledges }], { dateFormat: "DMY", sourceName: "Disciple Soft" });
const of = (entity) => pack.rows.filter((r) => r.entity === entity);

test("each file is recognised; pledges are never read as gifts", () => {
  assert.deepEqual(pack.kinds.map((k) => k.kind), ["people", "donations", null]);
  assert.equal(detectExport(["Cell Group", "Member Name", "Cell Number"]), "groups");
  assert.equal(detectExport(["Member No", "Surname", "First Names", "Cell Number"]), "people");
  assert.ok(pack.warnings.some((w) => /pledges\.csv is a list of pledges/.test(w)));
  assert.equal(of("gift_history").length, 3);
});

test("members come across by member number, with day/month/year dates and South African headings", () => {
  const people = of("person");
  assert.deepEqual(people.map((r) => r.externalId), ["FT001", "FT002", "FT003", "FT004"]);
  const sipho = people[0].data;
  assert.equal(sipho.fullName, "Sipho Dlamini");
  assert.equal(sipho.dateOfBirth, "1985-03-14");
  assert.equal(sipho.phone, "082 555 0101");
  assert.equal(sipho.email, "sipho@example.test");
  const profile = of("profile").find((r) => r.data.personId === "FT001").data;
  assert.equal(profile.customFields.source, "Disciple Soft");
  assert.equal(profile.customFields.joined, "2019-02-05");
  assert.equal(profile.customFields.address, "12 Vilakazi St");
  assert.equal(profile.customFields.suburb, "Soweto");
  assert.equal(profile.customFields["ID Number"], "8503145800081"); // a heading the move does not name is still kept
  assert.equal(profile.customFields["Marital Status"], "Married");
  assert.equal(profile.householdName, "Dlamini");
  assert.equal(profile.householdRole, "PRIMARY");
  assert.deepEqual(of("campus").map((r) => r.data.name), ["Main", "Tembisa"]);
});

test("the family: the child is tied to the family's first adult", () => {
  const child = of("child");
  assert.equal(child.length, 1);
  assert.equal(child[0].data.personId, "FT003");
  assert.equal(child[0].data.parentId, "FT001");
});

test("cell groups come from the members list, with the leader", () => {
  const groups = of("group").map((r) => r.data);
  assert.deepEqual(groups.map((g) => g.name).sort(), ["Soweto North", "Tembisa East"]);
  assert.equal(groups.find((g) => g.name === "Soweto North").leaderId, "FT001");
  const members = of("group_member").map((r) => r.data);
  assert.equal(members.find((m) => m.personId === "FT001").role, "LEADER");
  assert.equal(members.find((m) => m.personId === "FT002").role, "MEMBER");
  assert.equal(members.filter((m) => m.groupId === "g:soweto-north").length, 2);
  // a leader who is not in the members list is said, not invented
  assert.equal(groups.find((g) => g.name === "Tembisa East").leaderId, undefined);
  assert.ok(pack.warnings.some((w) => /Tembisa East: the leader "Peter Nobody" is not in the People file/.test(w)));
});

test("giving: rand amounts, receipt numbers, and the giver found by name when there is no member number", () => {
  const gifts = of("gift_history");
  assert.deepEqual(gifts.map((r) => r.externalId), ["R-1001", "R-1002", "R-1003"]);
  assert.equal(gifts[0].data.amount, 1200.5);
  assert.equal(gifts[0].data.personId, "FT001");
  assert.equal(gifts[0].data.occurredAt, "2026-11-01T00:00:00.000Z");
  assert.equal(gifts[0].data.fund, "Tithe");
  assert.equal(gifts[0].data.method, "EFT");
  assert.equal(gifts[1].data.personId, "FT004");
  assert.equal(gifts[1].data.amount, 300);
  assert.equal(gifts[2].data.personId, undefined);
  assert.equal(pack.summary.giftTotal, 1650.5);
  assert.ok(pack.warnings.some((w) => /^1 donation could not be tied to a person/.test(w)));
});

test("a separate cell group list by name, a bare Cell heading, and Excel rows with day numbers", () => {
  const cells = "Cell,Member Name,Cell Number,Cell Leader\nSoweto North,Sipho Dlamini,0825550101,Yes\nSoweto North,Nomsa Dlamini,0835550102,\n";
  const sheet = [["Member No", "Full Names", "Cell", "Gender", "Date of Birth"], ["A1", "Sipho Dlamini", "0825550101", "M", "31120"], ["A2", "Nomsa Dlamini", "0835550102", "F", "32449"]];
  const p = convertPack([{ name: "Members.xlsx · Sheet1", rows: sheet }, { name: "cells.csv", text: cells }], { dateFormat: "DMY" });
  assert.deepEqual(p.kinds.map((k) => k.kind), ["people", "groups"]);
  const people = p.rows.filter((r) => r.entity === "person");
  assert.equal(people[0].data.phone, "0825550101"); // "Cell" full of numbers is the phone
  assert.equal(people[0].data.dateOfBirth, "1985-03-14");
  assert.equal(parseDate("45000"), "2023-03-15");
  const gm = p.rows.filter((r) => r.entity === "group_member").map((r) => r.data);
  assert.deepEqual(gm.map((m) => [m.personId, m.role]), [["A1", "LEADER"], ["A2", "MEMBER"]]);
  assert.equal(p.rows.find((r) => r.entity === "group").data.leaderId, "A1");
});

test("the move page offers Disciple Soft, reads Excel through the server, and the server saves nothing there", () => {
  const page = fs.readFileSync(new URL("beta-migration.js", adminDir), "utf8");
  assert.match(page, /\['disciplesoft', 'Disciple Soft', 'DMY'\]/);
  assert.match(page, /accept="\.csv,\.xlsx,\.txt" data-mig-files/);
  assert.match(page, /request\('\/api\/admin\/migrations\/read-sheet', \{ method: 'POST'/);
  assert.match(page, /source: state\.packSource \|\| 'planning_center'/);
  assert.match(page, /church-center-pack\.mjs\?v=20261124ds5/);
  const api = fs.readFileSync(new URL("../src/routes.migrations.js", import.meta.url), "utf8");
  const route = api.slice(api.indexOf('"/admin/migrations/read-sheet"'), api.indexOf('r.get(\n    "/admin/migrations",'));
  assert.match(api, /r\.use\("\/admin\/migrations", requireAdmin\);/);
  assert.match(route, /buffer\[0\] !== 0x50 \|\| buffer\[1\] !== 0x4b/);
  assert.doesNotMatch(route, /insert into|update /);
});

// Founder 2026-11-24: "faith tabernacle has imported but only 56 are showing out of 106". People who share a phone
// or email (a couple, a parent and children) were folded into one member.
test("people who share one phone or email all come across, each as themselves", () => {
  const csv = "Name,Surname,Cell Number,Email Address,Gender,Date of Birth,Family\n" +
    "Jabu,Shezi,0605550001,,Male,01/02/1980,Shezi\nZodwa,Shezi,060 555 0001,,Female,03/04/1982,Shezi\nSbu,Shezi,0605550001,,Male,05/06/2014,Shezi\n" +
    "Musa,Cele,0605550002,cele.family@example.test,Male,07/08/1975,Cele\nPhindi,Cele,0605550003,cele.family@example.test,Female,09/10/1977,Cele\n" +
    "Jabu,Shezi,0605550001,,Male,01/02/1980,Shezi\n";
  const p = convertPack([{ name: "members.csv", text: csv }], { dateFormat: "DMY", sourceName: "Disciple Soft" });
  const people = p.rows.filter((r) => r.entity === "person");
  assert.equal(people.length, 5); // five people; the repeated Jabu line is the same person, not a sixth
  assert.equal(new Set(people.map((r) => r.externalId)).size, 5);
  const by = (n) => people.find((r) => r.data.fullName === n).data;
  assert.equal(by("Jabu Shezi").phone, "0605550001");
  assert.equal(by("Zodwa Shezi").phone, undefined);
  assert.equal(by("Sbu Shezi").phone, undefined);
  assert.equal(by("Musa Cele").email, "cele.family@example.test");
  assert.equal(by("Phindi Cele").email, undefined);
  assert.equal(by("Phindi Cele").phone, "0605550003");
  const zodwa = p.rows.find((r) => r.entity === "profile" && r.data.personId === people.find((x) => x.data.fullName === "Zodwa Shezi").externalId).data;
  assert.equal(zodwa.customFields["shared phone"], "060 555 0001 (Jabu Shezi)");
  assert.ok(p.warnings.some((w) => /^3 people share a phone number or email/.test(w)));
});

test("the server links only the same person, and brings a different person across without the shared phone", () => {
  const api = fs.readFileSync(new URL("../src/routes.migrations.js", import.meta.url), "utf8");
  assert.match(api, /const self = holders\.find\(\(m\) => here\(m\) && sameFirstName\(m\.full_name, name\)\);/);
  assert.match(api, /if \(data\.linkExisting === true && holders\.every\(here\)\) \{\s+if \(byEmail\) useEmail = null;\s+if \(byPhone\) usePhone = null;/);
  assert.match(api, /name,\s+useEmail,\s+usePhone,/);
});

// Faith Tabernacle's real move (2026-11-24): 31 of 106 people were refused with "Email is invalid".
test("a badly written email never stops a person coming across", () => {
  const csv = "Member No,Name,Surname,Cell Number,Email Address,Gender\n" +
    "M1,Anna,Bala,0605551001,N/A,Female\nM2,Ben,Cira,0605551002,ben.cira@gmail,Male\nM3,Cara,Dube,0605551003,cara@example.test; other@example.test,Female\n" +
    "M4,Dan,Eloff,0605551004, Dan.Eloff@Example.Test. ,Male\nM5,Eve,Fani,0605551005,,Female\n";
  const p = convertPack([{ name: "members.csv", text: csv }], { dateFormat: "DMY", sourceName: "Disciple Soft" });
  const people = p.rows.filter((r) => r.entity === "person").map((r) => r.data);
  assert.equal(people.length, 5);
  assert.deepEqual(people.map((x) => x.email), [undefined, undefined, "cara@example.test", "dan.eloff@example.test", undefined]);
  const custom = (id) => p.rows.find((r) => r.entity === "profile" && r.data.personId === id).data.customFields;
  assert.equal(custom("M1")["email as written"], undefined); // "N/A" is not worth keeping
  assert.equal(custom("M2")["email as written"], "ben.cira@gmail");
  assert.equal(custom("M3")["email as written"], "cara@example.test; other@example.test");
  assert.ok(p.warnings.some((w) => /^2 people have no usable email address/.test(w)));
  const api = fs.readFileSync(new URL("../src/routes.migrations.js", import.meta.url), "utf8");
  assert.match(api, /if \(!lenient\) throw fail\(400, "Email is invalid\."\);\s+email = null;/);
});

// Faith Tabernacle's report listed "Manyangane Billa → sits under Dr Manyangane Raymond Billa": one person.
test("a title is not a name, and the repair script only touches the latest move and is a dry run unless told", async () => {
  const { sameFirstName } = await import("../src/routes.migrations.js");
  assert.equal(sameFirstName("Dr Manyangane Raymond Billa", "Manyangane Billa"), true);
  assert.equal(sameFirstName("Pastor Sipho Dlamini", "sipho dlamini"), true);
  assert.equal(sameFirstName("Hope Makgato", "karabo makgato"), false);
  assert.equal(sameFirstName("", ""), false);
  const csv = "Name,Surname,Cell Number,Gender\nDr Hope,Makgato,0605559001,Female\nHope,Makgato,0605559001,Female\nKarabo,Makgato,0605559001,Female\n";
  const p = convertPack([{ name: "m.csv", text: csv }], { dateFormat: "DMY" });
  assert.equal(p.rows.filter((r) => r.entity === "person").length, 2); // Dr Hope and Hope are one person; Karabo is another
  const script = fs.readFileSync(new URL("../scripts/ops/move-unfold.mjs", import.meta.url), "utf8");
  assert.match(script, /const apply = process\.argv\.includes\("--apply"\);/);
  assert.match(script, /status <> 'UNDONE' order by created_at desc limit 1/);
  assert.equal((script.match(/if \(apply/g) || []).length, 5); // every write sits behind --apply
  assert.equal((script.match(/await t\.none\(/g) || []).length, 6);
});

// Founder 2026-11-24: "the form is not complete becuase the information on excel is not on member".
test("the sheet's columns land in the member form's own fields; the rest becomes lines in Notes", async () => {
  const { profileFieldsFrom } = await import("../src/move-profile-fields.js");
  const out = profileFieldsFrom({ gender: "F", "ID Number": "8503145800081", Career: "Nurse", joined: "2019-02-05", address: "12 Vilakazi St", suburb: "Orlando West", city: "Soweto", "postal code": "1804",
    "Next of Kin": "Zanele Radebe", "Next of Kin Number": "060 555 3109", Baptised: "Yes", "Marital Status": "Married", Title: "Mrs", source: "Disciple Soft", "Home Language": "N/A", "Date Joined": "sometime in 2019" });
  assert.deepEqual(out.columns, { gender: "FEMALE", identification_number: "8503145800081", occupation: "Nurse", join_date: "2019-02-05", address_line1: "12 Vilakazi St", suburb: "Orlando West", city: "Soweto",
    postal_code: "1804", emergency_contact_name: "Zanele Radebe", emergency_contact_phone: "060 555 3109", baptism_status: "YES" });
  assert.deepEqual(out.extras, { "Marital Status": "Married", Title: "Mrs", "Date Joined": "sometime in 2019" }); // an unreadable date is kept as written
  const api = fs.readFileSync(new URL("../src/routes.migrations.js", import.meta.url), "utf8");
  assert.match(api, /const moved = profileFieldsFrom\(data\.customFields \|\| \{\}\);/);
  const fill = fs.readFileSync(new URL("../scripts/ops/move-fill-profiles.mjs", import.meta.url), "utf8");
  assert.match(fill, /if \(moved\.columns\[col\] == null \|\| !empty\) continue;/); // a field somebody filled in is never changed
  assert.match(fill, /if \(apply\) await t\.none\(`update church_member_profiles set/);
});

// Founder 2026-11-24: "add all the boxes so that all their deteals can appear".
test("details with no box of their own get one on the member form, and save back", async () => {
  const { moreDetailsOf, saveMoreDetails } = await import("../src/move-profile-fields.js");
  assert.deepEqual(moreDetailsOf({ gender: "Male", source: "Disciple Soft", "Marital Status": "Married", Languages: "Zulu", Career: "Teacher", "shared phone": "060 555 0001 (Jabu Shezi)" }),
    { "Marital Status": "Married", Languages: "Zulu", "Shared phone": "060 555 0001 (Jabu Shezi)" });
  const calls = [];
  const fake = { oneOrNone: async () => ({ custom_fields: { gender: "Male", source: "Disciple Soft", "Marital Status": "Married", Languages: "Zulu" } }), none: async (_q, params) => { calls.push(JSON.parse(params[2])); } };
  await saveMoreDetails(fake, "c", "m", { "Marital Status": "Widowed", Languages: "", "Economic Status": "Employed", Gender: "Female", source: "x" });
  assert.deepEqual(calls[0], { gender: "Male", source: "Disciple Soft", "Marital Status": "Widowed", "Economic Status": "Employed" }); // the form's own fields and the move's marker are never written here
  const app = fs.readFileSync(new URL("beta-app.js", adminDir), "utf8");
  assert.match(app, /var boxes = moreLabels\.map\(function\(label\)\{ return \{ label:label, name:'more:' \+ label, value:moreNow\[label\] \|\| '' \}; \}\);/);
  assert.match(app, /if\(name\.indexOf\('more:'\) === 0\)\{ moreDetails = moreDetails \|\| \{\}; moreDetails\[name\.slice\(5\)\]/);
  const api = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(api, /if \(req\.body\?\.moreDetails\) await saveMoreDetails\(db, churchId, memberPk, req\.body\.moreDetails\);/);
  assert.match(api, /moreDetails: moreDetailsOf\(row\?\.customFields\),/);
});
