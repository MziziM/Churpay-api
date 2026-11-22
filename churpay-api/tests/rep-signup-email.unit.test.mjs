// Founder 2026-11-20: "i want to make it special for sales rep everytime we get a sign up by send email to them".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { repSignupEmailParts, ordinal, planLabel, salesSignupHook } from "../src/sales-signup-email.js";
import { buildBrandedInfoEmail } from "../src/email-branding.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

test("the email names the church, says which sign-up of the month it is, and opens the CRM", () => {
  const parts = repSignupEmailParts({ repFullName: "Sine Mokoena", churchName: " Faith  Tabernacle ", town: "Soweto", planCode: "growth_monthly", contactName: "Pastor John Dube", signedUpAt: "2026-11-20T09:42:00Z", monthCount: 3, monthName: "November", crmUrl: "https://api.churpay.com/super/sales" });
  assert.equal(parts.subject, "Congratulations, Faith Tabernacle has signed up");
  assert.equal(parts.recipientName, "Sine");
  // 2026-11-21: a congratulation, counting every church of theirs and the month beside it
  assert.equal(parts.headline, "Congratulations, Sine!");
  assert.equal(parts.intro, "Faith Tabernacle has signed up on Churpay. You brought them in. This is your 3rd church, and your 3rd in November. Well done.");
  assert.equal(parts.statusPill, "NEW CHURCH SIGNED UP");
  assert.deepEqual(parts.details, [["Church", "Faith Tabernacle"], ["Town", "Soweto"], ["Plan", "Growth"], ["Contact", "Pastor John Dube"], ["Signed up", "20 November at 11:42"]]);
  assert.equal(parts.actionUrl, "https://api.churpay.com/super/sales");
  const mail = buildBrandedInfoEmail(parts);
  assert.match(mail.html, /Faith Tabernacle has signed up on Churpay/);
  assert.match(mail.html, /Open the church in the CRM/);
});

test("a first sign-up says first; missing details are left out, never shown blank", () => {
  const parts = repSignupEmailParts({ repFullName: "", churchName: "Hope City", monthCount: 1, monthName: "November", crmUrl: "x" });
  assert.equal(parts.intro, "Hope City has signed up on Churpay. You brought them in. This is your first church. Well done.");
  assert.equal(parts.recipientName, "there");
  assert.deepEqual(parts.details, [["Church", "Hope City"], ["Plan", "Starter"]]);
});

test("ordinals and plan names", () => {
  assert.deepEqual([1, 2, 3, 4, 11, 12, 13, 21, 22, 23, 101, 111].map(ordinal), ["1st", "2nd", "3rd", "4th", "11th", "12th", "13th", "21st", "22nd", "23rd", "101st", "111th"]);
  assert.equal(planLabel("CHURCH_PLUS_ANNUAL"), "Church+");
  assert.equal(planLabel(""), "Starter");
});

test("it goes once, to the rep who owns the church, at the moment of the sign-up", () => {
  const crm = read("src/routes.super-sales.js");
  // claimed before sending, freed if the send fails
  assert.match(crm, /update church_onboarding_requests set rep_signup_email_at = now\(\) where id = \$1 and rep_signup_email_at is null returning id/);
  assert.match(crm, /update church_onboarding_requests set rep_signup_email_at = null where id = \$1/);
  // only a church a rep owns; refused and test sign-ups stay out; nothing older than two days
  assert.match(crm, /join sales_leads l on l\.onboarding_request_id = o\.id and l\.owner_email is not null\s+join sales_reps r on lower\(r\.email\) = lower\(l\.owner_email\) and r\.active/);
  assert.match(crm, /o\.rep_signup_email_at is null and o\.created_at >= now\(\) - interval '2 days'/);
  assert.match(crm, /not like '%@example\.com'/);
  assert.match(crm, /await sendRepSignupEmails\(\)\.catch/);
  assert.match(crm, /salesSignupHook\.run = \(\) => syncLeads\(\{ force: true \}\);/);
  const pub = read("src/routes.public.js");
  assert.match(pub, /salesSignupHook\.run\?\.\(\)\)\.catch\(\(\) => \{\}\)/);
  assert.equal(typeof salesSignupHook, "object");
  // old sign-ups are marked done by the migration: no burst of old news
  const sql = read("migrations/20261120_1500__rep_signup_email.sql");
  assert.match(sql, /add column if not exists rep_signup_email_at timestamptz/);
  assert.match(sql, /update church_onboarding_requests set rep_signup_email_at = now\(\) where rep_signup_email_at is null/);
});

test("the owner is always copied, with who brought the church in (founder 2026-11-20: copy me always)", () => {
  const copy = repSignupEmailParts({ repFullName: "Sine Mokoena", churchName: "Faith Tabernacle", town: "Soweto", planCode: "GROWTH", monthCount: 3, monthName: "November", crmUrl: "x", copyFor: "Mzwakhe Mzizi" });
  assert.equal(copy.recipientName, "Mzwakhe");
  assert.equal(copy.subject, "Sine signed up Faith Tabernacle");
  assert.equal(copy.intro, "Faith Tabernacle has signed up on Churpay. It is Sine's 3rd church, and their 3rd in November. This is your copy of the email they got.");
  assert.deepEqual(copy.details.slice(0, 2), [["Church", "Faith Tabernacle"], ["Rep", "Sine Mokoena"]]);
  assert.deepEqual(copy.notes, []);
  assert.equal(repSignupEmailParts({ repFullName: "Sine", churchName: "A", crmUrl: "x", copyFor: "" }).recipientName, "there");
  const crm = read("src/routes.super-sales.js");
  assert.match(crm, /upper\(coalesce\(c\.super_role, ''\)\) = 'OWNER' and lower\(c\.email\) <> \$1/);
  assert.match(crm, /copyFor: owner\.name/);
  assert.match(crm, /sign-up copy failed/);
});

// Founder 2026-11-21: "so everyemail will say your fisrst sign up even when it is the second to sales rep".
test("a rep's second church never reads as their first: all their churches are counted, with the month beside it", async () => {
  const { buildBrandedInfoEmail } = await import("../src/email-branding.js");
  // the first church signed up in October, this one is the first of November
  const parts = repSignupEmailParts({ repFullName: "Sine Mokoena", churchName: "The Saint Tabernacle", monthCount: 1, totalCount: 2, monthlyTarget: 10, monthName: "November", crmUrl: "https://api.churpay.com/super/sales" });
  assert.equal(parts.intro, "The Saint Tabernacle has signed up on Churpay. You brought them in. This is your 2nd church, and your first in November. Well done.");
  const html = buildBrandedInfoEmail(parts).html;
  assert.match(html, />Your churches</);
  assert.match(html, />2</);
  assert.match(html, />1 of 10</);
  assert.match(html, /nl-gift\.png/);
  const crm = fs.readFileSync(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(crm, /const counted = repSignupFigures\(signups, row\.signedUpAt\);/);
});

// Founder 2026-11-22: Sine's email said "1 in all" with two churches on trial.
test("a church counts however it reached the rep: the sign-up form, a church record, or its stage", async () => {
  const { repSignupFigures, REP_SIGNUPS_SQL } = await import("../src/sales-signup-email.js");
  assert.match(REP_SIGNUPS_SQL, /l\.onboarding_request_id is not null or l\.church_id is not null or l\.stage in \('ONBOARDING', 'TRIAL', 'WON'\)/);
  assert.match(REP_SIGNUPS_SQL, /l\.stage <> 'LOST'/);
  assert.match(REP_SIGNUPS_SQL, /coalesce\(c\.is_demo, false\) = false/);
  const rows = [
    { churchName: "Faith Tabernacle", at: "2026-10-30T09:00:00Z" },
    { churchName: "The Saint Tabernacle", at: "2026-11-21T18:57:00Z" },
    { churchName: "Later Church", at: "2026-11-25T10:00:00Z" }, // after this sign-up: not counted yet
  ];
  const f = repSignupFigures(rows, "2026-11-21T18:57:00Z");
  assert.equal(f.totalCount, 2);
  assert.equal(f.monthCount, 1);
  assert.equal(f.monthName, "November");
  assert.deepEqual(f.churches, ["Faith Tabernacle", "The Saint Tabernacle"]);
  // 31 Oct 23:30 in South Africa is still October there
  assert.equal(repSignupFigures([{ churchName: "A", at: "2026-10-31T21:30:00Z" }], "2026-10-31T21:30:00Z").monthName, "October");
  assert.equal(repSignupFigures([], "2026-11-21T18:57:00Z").totalCount, 1);
});
