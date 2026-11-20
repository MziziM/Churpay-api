import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("a church login is a church-owned account kept out of people lists (founder 2026-10-14)", async () => {
  const mig = await read("../migrations/20261014_1300__church_logins.sql");
  assert.match(mig, /check \(account_type in \('PERSONAL', 'DEVICE', 'OFFICE'\)\)/);
  const src = await read("../src/routes.payments.js");
  assert.doesNotMatch(src, /coalesce\(m\.account_type, 'PERSONAL'\) <> 'DEVICE'\s*\n\s*and \(/); // people lists skip both
  assert.match(src, /coalesce\(m\.account_type, 'PERSONAL'\) not in \('DEVICE', 'OFFICE'\)/);
});

test("church logins sign in to the admin portal only, never the member app, and not once switched off", async () => {
  const auth = await read("../src/routes.auth.js");
  assert.match(auth, /code: "CHURCH_LOGIN_ADMIN_ONLY"/);
  assert.match(auth, /code: "CHURCH_LOGIN_OFF"/);
});

test("Admin and Finance are never given to someone's own account any more", async () => {
  const src = await read("../src/routes.payments.js");
  assert.match(src, /code: "USE_CHURCH_LOGIN"/);
});

test("handing a login over resets its password, removes passkeys and records who used it", async () => {
  const src = await read("../src/church-logins.js");
  const patch = src.slice(src.indexOf('router.patch("/admin/church-logins/:id"'), src.indexOf('router.post("/admin/church-logins/:id/send-link"'));
  assert.match(patch, /password_hash = \$3/);
  assert.match(patch, /update passkeys set revoked_at = now\(\)/);
  assert.match(patch, /insert into church_login_holders/);
  assert.match(patch, /You cannot change the access of the login you are signed in with/);
  assert.match(src, /This is the church's last admin/);
});

test("church sign-up asks for the church's email and approval makes it a church login (founder 2026-10-14)", async () => {
  const pub = await read("../src/routes.public.js");
  assert.match(pub, /code: "CHURCH_EMAIL_REQUIRED"/);
  assert.match(pub, /code: "CHURCH_EMAIL_TAKEN"/);
  const sup = await read("../src/routes.super.js");
  assert.match(sup, /const adminResult = await createOnboardingChurchLogin\(t, \{/);
  const fn = sup.slice(sup.indexOf("export async function createOnboardingChurchLogin"), sup.indexOf("export async function ensureOnboardingPastorMember"));
  assert.match(fn, /'admin', \$4, 'OFFICE', \$5, true/);
  assert.match(fn, /return createOrPromoteAdminMember\(t,/); // a request from before keeps the old way
});

test("a pastor whose email is the church login's email still gets their own profile (founder 2026-11-20)", async () => {
  const sup = await read("../src/routes.super.js");
  const fn = sup.slice(sup.indexOf("export async function ensureOnboardingPastorMember"), sup.indexOf("function normalizeTransactionSourceFilter"));
  // the church login is not taken for the pastor
  assert.match(fn, /coalesce\(account_type, 'PERSONAL'\) not in \('DEVICE', 'OFFICE'\)/);
  // the login keeps the email; the pastor's profile is made by phone
  assert.match(fn, /emailTaken \? null : normalizedEmail \|\| null/);
  assert.match(fn, /if \(emailTaken && !normalizedPhone\) return \{ status: "email_is_church_login" \};/);
});
