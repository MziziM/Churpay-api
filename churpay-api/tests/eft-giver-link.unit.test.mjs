// Founder 2026-12-01: "other people will continue to use eft so i want when uploading statement on payments made by
// people will be able to link them with efts so their profiles will show the tithes and offering".
// A money-in line in the Bank inbox that is giving to a fund can carry who gave. The gift is then saved under that
// member (payment_intents.metadata.memberId, the key every profile, history and 18A reader uses).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { suggestGiver } from "../src/bank-inbox.js";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");
const members = [
  { id: "1", fullName: "Lerato Mokoena", phone: "0821234567", memberId: "DM-0003" },
  { id: "2", fullName: "Nthabiseng Nkosi", phone: "+27 71 555 0199", memberId: "DM-0055" },
  { id: "3", fullName: "Michael Ndlovu", phone: null, memberId: "DM-0073" },
  { id: "4", fullName: "Michael Ndlovu", phone: null, memberId: "DM-0098" },
  { id: "5", fullName: "Sipho", phone: "", memberId: "" },
];

test("a bank line names a member by member number, phone or full name", () => {
  assert.deepEqual(suggestGiver("ACB CREDIT LERATO MOKOENA TITHE", members), { memberPk: "1", name: "Lerato Mokoena", by: "name" });
  assert.equal(suggestGiver("Mokoena, Lerato tithe nov", members).memberPk, "1", "the words in any order");
  assert.equal(suggestGiver("PAYMENT FROM DM-0055 OFFERING", members).by, "member number");
  assert.equal(suggestGiver("payment dm0055", members).memberPk, "2");
  assert.equal(suggestGiver("FNB APP PAYMENT FROM 0715550199", members).by, "phone number");
  assert.equal(suggestGiver("TITHE 27821234567", members).memberPk, "1", "+27 and 0 are the same number");
});

test("no guess when the line names nobody, or could be two people", () => {
  assert.equal(suggestGiver("CASH DEP TITHE", members), null);
  assert.equal(suggestGiver("ACB CREDIT M NDLOVU TITHE", members), null, "an initial is not a name");
  assert.equal(suggestGiver("MICHAEL NDLOVU TITHE", members), null, "two members share the name: a person chooses");
  assert.equal(suggestGiver("LERATO MOKOENA AND NTHABISENG NKOSI", members), null);
  assert.equal(suggestGiver("SIPHO TITHE", members), null, "one word is not enough");
  assert.equal(suggestGiver("", members), null);
});

test("a statement gift with a giver is saved under that member, and only a member of this church", () => {
  const main = read("src/routes.payments.js");
  assert.match(main, /const rowGiver = rowGiverId && importType === "GIVING_INCOME"\s+\? await t\.oneOrNone\(\s+`select id::text as id, full_name as "fullName", phone, email from members where id = \$1 and church_id = \$2 and deleted_at is null`/);
  assert.match(main, /The person chosen for a line is not in this church any more\./);
  assert.match(main, /const payerType = rowGiver \? "member" :/);
  assert.match(main, /\.\.\.\(rowGiver \? \{ memberId: rowGiver\.id, giverLinkedBy: req\.user\?\.id \|\| null \} : \{\}\),/);
  // two named people can each give R500 on the same day; only that person's own repeat is a duplicate
  assert.match(main, /const givingKey = `\$\{date\}\|\$\{incomeAmount\.toFixed\(2\)\}\|\$\{rowGiver\?\.id \|\| ""\}`;/);
  assert.match(main, /and coalesce\(pi2\.metadata->>'memberId', ''\) = \$5\s+and \(\$5 = '' or coalesce\(t2\.reference, ''\) = \$6\)/);
  assert.match(main, /return res\.json\(\{ rows, categories, rules, givers \}\);/);
});

test("a remembered bank text can remember who gave, for giving to a fund only", () => {
  const inbox = read("src/bank-inbox.js");
  assert.match(inbox, /if \(cleanFund && kindOf\(kind\) === "INCOME" && \/\^\[0-9a-f-\]\{36\}\$\/i\.test\(String\(memberPk \|\| ""\)\)\) \{/);
  assert.match(inbox, /select id from members where id = \$1 and church_id = \$2 and deleted_at is null/);
  assert.match(read("migrations/20261201_0900__statement_rule_giver.sql"), /alter table church_statement_rules add column if not exists member_pk uuid references members\(id\) on delete set null;/);
});

test("the portal shows Who gave on giving lines, and a remembered giver is used only for the exact bank text", () => {
  const app = read("public/admin/beta-app.js");
  assert.match(app, /else if\(chosenGiver !== false && rule && rule\.memberPk && exactKeys\.indexOf\(rule\.matchKey\) >= 0\) line\.giver =/);
  assert.match(app, /memberPk:line\.giver && line\.giver\.memberPk \|\| undefined \}\);/);
  assert.match(app, /bankInboxGiver:\{ title:'Who gave', detail:'', cta:'Use this person',/);
  const sunset = read("public/admin/beta-sunset.js");
  assert.match(sunset, /if \(l\.kind !== 'INCOME' \|\| !l\.fundId \|\| l\.mixed \|\| l\.skipOnly\) return '';/);
  assert.match(sunset, /inboxBtn\(l\.giver \? esc\(l\.giver\.name\) : 'Who gave', 'inbox-giver', l\.id, null, 'chip' \+ \(l\.giver \? ' on' : ''\)\)/);
});
