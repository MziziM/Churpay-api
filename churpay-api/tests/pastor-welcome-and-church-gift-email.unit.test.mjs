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

// Founder 2026-11-27 (Faith Tabernacle): the pastor's email given at sign-up was held by the church's sign-in, so the
// pastor's own profile was made without it. Once it is free, the profile takes it and the link goes there.
test("a pastor's profile with no email takes the sign-up email when it is free", async () => {
  const { pastorSignupEmail, sendPastorWelcome } = await import("../src/pastor-welcome-email.js");
  const fake = ({ member, others = 0, holder = null, writes = [] }) => ({
    writes,
    oneOrNone: async (sql) => (/from members m join churches c/.test(sql) ? member : /pending_email/.test(sql) && !/join churches/.test(sql) ? holder : member),
    one: async () => ({ n: others }),
    none: async (sql, args) => { writes.push([sql, args]); },
  });
  const m = { id: "p1", church_id: "c1", email: null, signup_email: "pastor@example.test" };
  assert.deepEqual(await pastorSignupEmail(fake({ member: m }), "p1"), { email: "pastor@example.test", why: "" });
  assert.equal((await pastorSignupEmail(fake({ member: { ...m, email: "x@example.test" } }), "p1")).email, null);
  assert.equal((await pastorSignupEmail(fake({ member: { ...m, signup_email: null } }), "p1")).why, "No pastor email on the church's sign-up");
  assert.equal((await pastorSignupEmail(fake({ member: m, others: 1 }), "p1")).why, "More than one pastor here has no email");
  assert.equal((await pastorSignupEmail(fake({ member: m, holder: { full_name: "Faith admin" } }), "p1")).why, "The sign-up email is still used by Faith admin");
  assert.equal((await pastorSignupEmail(fake({ member: null }), "p1")).why, "Not found");

  // sending saves the address on the profile first, then writes to it
  const state = { id: "p1", church_id: "c1", email: null, signup_email: "pastor@example.test", role: "pastor", full_name: "Dr Ray Billa", church_name: "Faith Tabernacle" };
  const sent = [];
  const db = {
    oneOrNone: async (sql) => (/pending_email/.test(sql) && !/join churches/.test(sql) ? null : { ...state }),
    one: async () => ({ n: 0 }),
    none: async (sql, args) => { if (/set email = \$2/.test(sql)) state.email = args[1]; },
  };
  const out = await sendPastorWelcome(db, "p1", { send: async (mail) => { sent.push(mail); } });
  assert.deepEqual([out.sent, out.to, sent[0].to], [true, "pastor@example.test", "pastor@example.test"]);

  const logins = fs.readFileSync(new URL("../src/church-logins.js", import.meta.url), "utf8");
  assert.match(logins, /lower\(nullif\(trim\(c\.pastor_email\), ''\)\) = lower\(\$2\)`, \[done\.churchId, done\.email\]\)\s+\.then\(\(rows\) => Promise\.all\(rows\.map\(\(r\) => sendPastorWelcome\(db, r\.id\)\)\)\)/);
});
