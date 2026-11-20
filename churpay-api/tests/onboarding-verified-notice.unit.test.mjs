// Founder 2026-11-20: "so will i be notified" (when a church verifies its sign-up email) ... "yes build it".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { signupVerifiedEmailParts, sendSignupVerifiedNotice } from "../src/onboarding-verified-notice.js";
import { buildBrandedInfoEmail } from "../src/email-branding.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

test("the owner's email names the church, says it is ready to review, and opens Onboarding", () => {
  const parts = signupVerifiedEmailParts({
    churchName: " Faith  Tabernacle ", requestedJoinCode: "ft-00001", adminFullName: "John Dube", adminEmail: "office@faith.test",
    adminPhone: "082 000 0000", planLabel: "Growth, monthly", verifiedAt: "2026-11-20T13:05:00Z", reviewUrl: "https://api.churpay.com/super/onboarding",
  });
  assert.equal(parts.subject, "Faith Tabernacle verified its email: ready to review");
  assert.equal(parts.headline, "Faith Tabernacle is ready to review");
  assert.deepEqual(parts.details, [
    ["Church", "Faith Tabernacle"], ["Requested join code", "FT-00001"], ["Admin", "John Dube"], ["Admin email", "office@faith.test"],
    ["Admin phone", "082 000 0000"], ["Selected plan", "Growth, monthly"], ["Verified", "20 November at 15:05"],
  ]);
  const mail = buildBrandedInfoEmail(parts);
  assert.match(mail.html, /Faith Tabernacle is ready to review/);
  assert.match(mail.html, /Review the application/);
  assert.match(mail.html, /super\/onboarding/);
});

test("missing details are left out, never shown blank", () => {
  const parts = signupVerifiedEmailParts({ churchName: "Hope City", reviewUrl: "x" });
  assert.deepEqual(parts.details, [["Church", "Hope City"]]);
});

test("it goes once to each owner address, and a failed send never throws", async () => {
  const sent = [];
  const out = await sendSignupVerifiedNotice({
    row: { church_name: "Hope City", admin_email: "office@hope.test" },
    recipients: ["Owner@churpay.test", "owner@churpay.test", "", "ops@churpay.test"],
    reviewUrl: "x", buildEmail: buildBrandedInfoEmail, log: () => {},
    sendEmail: async (m) => { sent.push(m.to); if (m.to.startsWith("ops")) throw new Error("bounced"); },
  });
  assert.deepEqual(sent, ["owner@churpay.test", "ops@churpay.test"]);
  assert.equal(out.ok, false);
  assert.equal(out.failed, 1);
  const none = await sendSignupVerifiedNotice({ row: null, recipients: ["a@b.test"], buildEmail: buildBrandedInfoEmail, sendEmail: async () => {} });
  assert.equal(none.skipped, true);
});

test("both verify routes tell the owner, only on the first verification; a sign-up confirmed in the form says so in its one email", () => {
  const src = read("src/routes.public.js");
  assert.equal(src.split("await notifyOwnerSignupVerified(requestId);").length - 1, 2);
  // the GET route sends it inside the not-already-verified branch
  assert.match(src, /if \(!verified\.alreadyVerified\) \{[\s\S]{0,400}await notifyOwnerSignupVerified\(requestId\);\s+\}/);
  // the POST route returns early for an already verified email, before the notice
  const post = src.slice(src.indexOf('router.post("/church-onboarding/:requestId/verify-email"'), src.indexOf('router.get("/church-onboarding/:requestId/verify-email"'));
  assert.ok(post.indexOf("if (verified.alreadyVerified)") < post.indexOf("await notifyOwnerSignupVerified(requestId);"));
  assert.match(src, /emailVerified: emailConfirmed,/);
  assert.match(src, /has verified its admin email\. It is ready to review\./);
});
