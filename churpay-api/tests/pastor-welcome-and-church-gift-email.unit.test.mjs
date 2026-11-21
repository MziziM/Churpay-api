// Founder 2026-11-21: "why pastor at The saint cant login?" -> "please do coz the pastor cant login now", and
// "why emails dont go to the church when someone gave" -> "notify churches per gift vial email" -> "even if anonymous".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { pastorWelcomeParts, pastorSetPasswordLink, pastorNeedsWelcome, PASTOR_SET_PASSWORD_DAYS } from "../src/pastor-welcome-email.js";
import { buildChurchGiftEmail } from "../src/payment-notification-email.js";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");

test("the pastor is emailed a link to choose their password", () => {
  const link = pastorSetPasswordLink("karabo@example.test", "tok en", "https://api.churpay.com");
  assert.equal(link, "https://api.churpay.com/admin/?churchLogin=karabo%40example.test&setToken=tok%20en&own=1");
  const mail = pastorWelcomeParts({ pastorName: "Karabo Katake", churchName: "The Saint Tabernacle", email: "karabo@example.test", link });
  assert.equal(mail.subject, "Your pastor profile at The Saint Tabernacle is ready");
  assert.equal(mail.recipientName, "Karabo");
  assert.equal(mail.actionUrl, link);
  assert.equal(mail.actionLabel, "Choose my password");
  assert.match(mail.notes[0], new RegExp("works for " + PASTOR_SET_PASSWORD_DAYS + " days and only once"));
});

test("only a pastor who has never signed in is written to", () => {
  const base = { role: "pastor", email: "p@example.test", account_type: null };
  assert.deepEqual(pastorNeedsWelcome(base), { ok: true, why: "" });
  // the database fills last_active_at in when the row is made: that alone is not a sign-in
  assert.equal(pastorNeedsWelcome({ ...base, created_at: "2026-11-01T08:00:00Z", last_active_at: "2026-11-01T08:00:01Z" }).ok, true);
  assert.equal(pastorNeedsWelcome({ ...base, created_at: "2026-11-01T08:00:00Z", last_active_at: "2026-11-03T09:00:00Z" }).why, "Has signed in before");
  assert.equal(pastorNeedsWelcome({ ...base, password_reset_used_at: "2026-11-02" }).why, "Has signed in before");
  assert.equal(pastorNeedsWelcome({ ...base, terms_accepted_at: "2026-11-02" }).why, "Has signed in before");
  assert.equal(pastorNeedsWelcome({ ...base, profile_claimed_at: "2026-11-01" }).why, "Has signed in before");
  assert.equal(pastorNeedsWelcome({ ...base, email: "" }).why, "No email on the profile");
  assert.equal(pastorNeedsWelcome({ ...base, role: "admin" }).why, "Not a pastor");
  assert.equal(pastorNeedsWelcome({ ...base, account_type: "OFFICE" }).why, "A church login, not a person");
  assert.equal(pastorNeedsWelcome(null).ok, false);
});

test("approval sends it once the pastor's profile is made, and the page speaks to a person", () => {
  const api = read("src/routes.super.js");
  assert.match(api, /if \(result\?\.pastor\?\.status === "created" && result\.pastor\.memberId\) \{\s+sendPastorWelcome\(db, result\.pastor\.memberId\)/);
  const page = read("public/admin/app.js");
  assert.match(page, /const ownAccount = String\(qs\.get\("own"\) \|\| ""\) === "1";/);
  assert.match(page, /body: ownAccount \? `Choose a password for \$\{loginEmail\}\.` : /);
  // signing up still cannot take a pastor's profile over
  assert.match(read("src/routes.auth.js"), /if \(String\(memberRow\.role \|\| ""\)\.trim\(\)\.toLowerCase\(\) !== "member"\) return false;/);
});

test("the church is emailed for every gift; an anonymous giver is never named", () => {
  const named = buildChurchGiftEmail({ churchName: "The Saint Tabernacle", amount: 500, fundName: "Tithes", payerName: "Sipho Dlamini", provider: "Card", reference: "CP-123" });
  assert.equal(named.subject, "New gift — Tithes — R 500,00");
  assert.match(named.html, /Sipho Dlamini gave R(&nbsp;| |\u00a0)500,00 to Tithes\./);
  const anon = buildChurchGiftEmail({ churchName: "The Saint Tabernacle", amount: 500, fundName: "Tithes", payerName: "Sipho Dlamini", anonymous: true });
  assert.doesNotMatch(anon.html + (anon.text || ""), /Sipho/);
  assert.match(anon.html, /Anonymous/);
  const flow = read("src/payments/apply-payment-event.js");
  assert.match(flow, /const churchCopies = await buildChurchGiftNotifications\(db, \{/);
  assert.match(flow, /anonymous: isAnonymousIntent,/);
  const lib = read("src/payment-notification-email.js");
  // the church's own logins first; never the giver's own address
  assert.match(lib, /return parseEmailList\(\(office\.length \? office : rows\.map\(\(r\) => r\.email\)\)\.join\(","\)\);/);
  assert.match(lib, /\.filter\(\(email\) => email !== giver\)/);
});
