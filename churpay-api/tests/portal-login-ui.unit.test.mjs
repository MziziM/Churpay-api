import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (relativePath) => fs.readFileSync(path.join(root, relativePath), "utf8");

// New look sign-in (founder 2026-11-11: "building them for real", from the sign-in demo). Bare screens: wordmark on
// paper + the workspace's words and drawing, then "Welcome back." and the form. No sub-lines, no workspace label,
// no placeholders, no "Protected with two-step verification" (founder: "even these").
test("Admin and workspace logins share the new-look sign-in", () => {
  const adminHtml = read("public/admin/index.html");
  const workspaceHtml = read("public/super/login/index.html");
  const css = read("public/assets/newlook/sign-in.css");
  const js = read("public/assets/newlook/sign-in.js");

  for (const html of [adminHtml, workspaceHtml]) {
    const auth = html.slice(html.indexOf('class="auth-view portal-auth'), html.indexOf("</section>", html.indexOf('class="auth-view portal-auth')));
    assert.match(auth, /nl-auth/);
    assert.match(html, /\/assets\/newlook\/sign-in\.css\?v=/);
    assert.match(html, /\/assets\/newlook\/sign-in\.js\?v=/);
    assert.doesNotMatch(html, /portal-auth-sunset\.(css|js)/);
    assert.doesNotMatch(html, /Protected with two-step verification/);
    assert.match(auth, /<h1[^>]*>Welcome back\.<\/h1>/);
    assert.doesNotMatch(auth, /placeholder=/, "no placeholder text on the sign-in form");
    assert.doesNotMatch(auth, /class="auth-sub">(?!Enter the 6-digit)|auth-eyebrow|auth-context-chip|portalVisualBody|auth-secure/);
    for (const id of ["loginForm", "identifierInput", "passwordInput", "twoFactorCodeInput", "twoFactorResendBtn", "authError", "authStatus", "loginBtn", "passkeyBtn"]) {
      assert.match(auth, new RegExp(`id="${id}"`), `${id} kept for the login script`);
    }
  }
  assert.match(adminHtml, /data-for="admin"/);
  assert.match(adminHtml, /Keep ministry moving\./);

  assert.match(css, /Figtree-Variable\.woff2/);
  assert.match(css, /::placeholder\{color:transparent!important\}/);
  assert.match(css, /#promptBody\{display:none!important\}/);
  assert.match(css, /@media \(max-width:760px\)/);
  assert.match(css, /@media \(prefers-reduced-motion:reduce\)/);
  assert.match(js, /admin: 'ob-church', owner: 'il-growth', support: 'il-support', sales: 'ob-checklist'/);
  assert.match(js, /illustrations-sunset\.svg\.html\?v=/);
});

test("Workspace login keeps each context's words and recovery details", () => {
  const appJs = read("public/super/login/app.js");

  assert.match(appJs, /portal-auth--support/);
  assert.match(appJs, /Help churches move forward\./);
  assert.match(appJs, /Every church, one next step\./);
  assert.match(appJs, /Sign in to support/);
  assert.match(appJs, /authView\.setAttribute\("data-for", loginContext\)/);
  assert.doesNotMatch(appJs, /identifierInput\.placeholder =/);
});
