// Founder 2026-11-20: "so when the church changes them back to their email the pastor can use their email" -> "yes build it".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { emailChangeAskParts, emailChangedNoticeParts, hashEmailChangeToken, emailChangeTokenLooksRight, emailChangeLink, EMAIL_CHANGE_DAYS } from "../src/church-logins.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

test("the new address is asked to confirm, and told nothing changes until it does", () => {
  const parts = emailChangeAskParts({ churchName: "Faith Tabernacle", currentEmail: "pastor@gmail.com", newEmail: "admin@faith.org", link: "https://api.churpay.com/f/e/abc" });
  assert.equal(parts.subject, "Confirm the new email for Faith Tabernacle's Churpay login");
  assert.match(parts.intro, /in place of pastor@gmail\.com/);
  assert.deepEqual(parts.details, [["Church", "Faith Tabernacle"], ["Signs in with now", "pastor@gmail.com"], ["New email", "admin@faith.org"]]);
  assert.equal(parts.actionUrl, "https://api.churpay.com/f/e/abc");
  assert.ok(parts.notes.includes("The password stays the same."));
  assert.equal(EMAIL_CHANGE_DAYS, 3);
});

test("the old address is told once it has changed", () => {
  const parts = emailChangedNoticeParts({ churchName: "Faith Tabernacle", oldEmail: "pastor@gmail.com", newEmail: "admin@faith.org" });
  assert.match(parts.intro, /now signs in with admin@faith\.org\. pastor@gmail\.com no longer signs in/);
  assert.match(parts.notes[0], /support@churpay\.com/);
});

test("the link's code is kept only as a hash and must look like one of ours", () => {
  assert.equal(hashEmailChangeToken("abc").length, 64);
  assert.notEqual(hashEmailChangeToken("abc"), hashEmailChangeToken("abd"));
  assert.equal(emailChangeTokenLooksRight("a".repeat(32)), true);
  assert.equal(emailChangeTokenLooksRight("short"), false);
  assert.equal(emailChangeTokenLooksRight("../../etc/passwd_0123456789abcdef"), false);
  assert.match(emailChangeLink("tok"), /\/f\/e\/tok$/);
});

test("the email changes only when the new address confirms; refusals are 4xx, never 401", () => {
  const src = read("src/church-logins.js");
  // asking only sets the pending change; the login's email is untouched
  const ask = src.slice(src.indexOf('router.post("/admin/church-logins/:id/email"'), src.indexOf('router.post("/admin/church-logins/:id/email/cancel"'));
  assert.match(ask, /update members set pending_email = \$2, pending_email_token_hash = \$3/);
  assert.doesNotMatch(ask, /set email =/);
  assert.match(ask, /"SAME_EMAIL"/);
  assert.match(ask, /"CHURCH_EMAIL_TAKEN"/);
  assert.match(ask, /lower\(pending_email\) = \$1 and pending_email_expires_at > now\(\)/); // two logins cannot wait on one address
  assert.match(ask, /"EMAIL_NOT_SENT"/); // a link that never went out is taken back
  // confirming: unexpired code, church logins only, the address still free, the password untouched
  const pub = src.slice(src.indexOf("export function createChurchLoginEmailPublicRouter"), src.indexOf("export function createChurchLoginsRouter"));
  assert.match(pub, /m\.pending_email_token_hash = \$1 and m\.pending_email_expires_at > now\(\)\s+and m\.account_type = 'OFFICE'/);
  assert.match(pub, /update members set email = pending_email, email_verified = true/);
  assert.doesNotMatch(pub, /password_hash/);
  assert.match(pub, /CHURCH_LOGIN_EMAIL_CHANGED/);
  assert.match(pub, /emailChangedNoticeParts/);
  assert.doesNotMatch(src, /status\(401\)/);
  const index = read("src/index.js");
  assert.ok(index.indexOf('app.get("/f/e/:token"') < index.indexOf('app.get("/f/:token"')); // before the catch-all /f/ page
  assert.match(index, /app\.use\("\/api\/public\/church-login-email", createChurchLoginEmailPublicRouter\(/);
  assert.match(read("migrations/20261120_1700__church_login_email_change.sql"), /add column if not exists pending_email text/);
});

test("the portal: Change email on a login, the wait shown as a word, and a way to cancel", () => {
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /changeChurchLoginEmail:\{ title:'Change email', detail:'', cta:'Send confirmation'/);
  // 2026-11-23: a church login is a line of Access › People now; its buttons and words are the same
  assert.match(portal, /\{label:'Change email', action:'church-login-email', id:g\.id, more:true, hidden:!!g\.pendingEmail\}/);
  assert.match(portal, /\{label:'Cancel email change', action:'church-login-email-cancel'/);
  assert.match(portal, /'Waiting for ' \+ g\.pendingEmail \+ ' to confirm'/);
  const page = read("public/church-login-email.html");
  assert.match(page, /Confirm this email/);
  assert.match(page, /method: 'POST'/); // opening the link changes nothing; the button does
});
