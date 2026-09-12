import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (relativePath) => fs.readFileSync(path.join(root, relativePath), "utf8");

test("Admin and workspace logins share the sunset sign-in shell", () => {
  const adminHtml = read("public/admin/index.html");
  const workspaceHtml = read("public/super/login/index.html");
  const authCss = read("public/assets/brand/portal-auth-sunset.css");
  const authJs = read("public/assets/brand/portal-auth-sunset.js");

  for (const html of [adminHtml, workspaceHtml]) {
    assert.match(html, /portal-auth-shell/);
    assert.match(html, /portal-auth-sunset\.css\?v=/);
    assert.match(html, /portal-auth-sunset\.js\?v=/);
    assert.doesNotMatch(html, /portal-auth\.css\?v=20260901splitauth1/);
    assert.match(html, /Protected with two-step verification/);
  }

  assert.match(authCss, /Figtree-Variable\.woff2/);
  assert.match(authCss, /\.portal-auth-photo[^{]*\{display:none\}/);
  assert.match(authCss, /@media \(max-width:760px\)/);
  assert.match(authCss, /@media \(prefers-reduced-motion:reduce\)/);
  assert.match(authJs, /svg\('il-sunday', '0 0 392 150'\)/);
  assert.match(authJs, /churpay-wordmark\.png/);
});

test("Support login keeps its own context and recovery details", () => {
  const appJs = read("public/super/login/app.js");

  assert.match(appJs, /portal-auth--support/);
  assert.match(appJs, /Help churches move forward\./);
  assert.match(appJs, /support@churpay\.com/);
  assert.match(appJs, /Sign in to support/);
});
