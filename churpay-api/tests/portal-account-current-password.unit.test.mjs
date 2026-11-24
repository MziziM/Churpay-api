// Founder 2026-11-24: "when changing passong admin portal no current passord box to enter". The server refuses a new
// password without the current one, and the portal's Your account form never asked for it, so no password could change.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("Your account asks for the current password and sends it with a new one", async () => {
  const app = await src("public/admin/beta-app.js");
  const at = app.indexOf("updateMyAccount:{ title:'Your account'");
  const form = app.slice(at, app.indexOf("] },", at));
  assert.ok(form.indexOf("name:'currentPassword', inputType:'password'") > 0, "the box is on the form");
  assert.ok(form.indexOf("name:'currentPassword'") < form.indexOf("name:'password', inputType:'password'"), "before the new password");
  assert.match(app, /if\(!current\.trim\(\)\) throw new Error\('Type your current password to set a new one\.'\);/);
  assert.match(app, /body\.password = password; body\.currentPassword = current;/);
  const api = await src("src/routes.auth.js");
  assert.match(api, /Current password is required to change password\./);
});
