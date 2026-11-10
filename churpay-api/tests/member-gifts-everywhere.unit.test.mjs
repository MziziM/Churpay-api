// A member's own gifts, wherever they gave (founder 2026-11-10: "when give on machines as visitors on demo will the gift
// show on my app?" → "yes do both"): the app's history lists gifts at any Churpay church, and a number typed 082… on a
// card machine finds the member whose record holds +27 82….
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const payments = fs.readFileSync(path.join(here, "../src/routes.payments.js"), "utf8");
const app = fs.readFileSync(path.join(here, "../../App.js"), "utf8");

test("one South African number however it was typed", () => {
  const body = payments.slice(payments.indexOf("function saPhoneKey(value)"), payments.indexOf("function saPhoneKeySql("));
  const saPhoneKey = new Function("normalizePhoneIdentity", `${body}; return saPhoneKey;`)((v) => String(v || "").replace(/[^0-9]/g, ""));
  for (const typed of ["082 555 0147", "0825550147", "+27 82 555 0147", "27825550147", "+27825550147"]) assert.equal(saPhoneKey(typed), "825550147", typed);
  assert.equal(saPhoneKey("+44 7700 900123"), "447700900123", "other countries keep every digit");
  assert.equal(saPhoneKey(""), "");
});

test("the member history: own gifts at every church, by phone in any form, email, or as their visitor row", () => {
  const at = payments.indexOf('router.get(["/churches/:churchId/transactions", "/churches/me/transactions"]');
  const route = payments.slice(at, payments.indexOf("res.json({\n      transactions: rows,", at));
  assert.match(route, /const memberPhoneDigits = saPhoneKey\(member\?\.phone\);/);
  assert.match(route, /where\[0\] = `\(\$1::text is not null and \$\{identityWhere\}\)`;/, "identity is the whole filter, not the home church");
  assert.doesNotMatch(route, /t\.church_id = \$1 and \$\{identityWhere\}/);
  assert.match(route, /const pendingWhere = \["\$1::text is not null", "tx_existing\.id is null"/);
  assert.equal((route.match(/saPhoneKeySql\(/g) || []).length, 2, "paid and pending match the phone the same way");
  assert.equal((route.match(/givenAsMemberSql\(/g) || []).length, 2, "paid and pending find gifts picked as their visitor row");
  assert.match(payments, /linked_member_pk::text = \$\{paramRef\}/);
  assert.match(route, /if \(!identityChecks\.length\) \{\s*return res\.json\(\{\s*transactions: \[\]/, "nobody without a phone, email or id sees anything");
});

test("the app says where a gift at another church went", () => {
  assert.match(app, /const elsewhere = homeChurchId && tx\?\.churchId && String\(tx\.churchId\) !== homeChurchId;/);
  assert.match(app, /=== "EXTERNAL_GIVE" \|\| elsewhere\) && tx\?\.churchName\) extra\.push\(`to \$\{tx\.churchName\}`\)/);
});
