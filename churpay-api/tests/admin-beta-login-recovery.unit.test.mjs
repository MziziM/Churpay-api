import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const appJs = fs.readFileSync(new URL("../public/admin/app.js", import.meta.url), "utf8");
const betaHtml = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));
const adminHtml = fs.readFileSync(new URL("../public/admin/index.html", import.meta.url), "utf8");

test("successful admin login starts a fresh inactivity window before returning to beta", () => {
  const loginStart = appJs.indexOf("async function onLoginSubmit(event)");
  const loginEnd = appJs.indexOf("function bindNavigation()", loginStart);
  const loginHandler = appJs.slice(loginStart, loginEnd);
  const tokenIndex = loginHandler.indexOf("setToken(data.token)");
  const activityIndex = loginHandler.indexOf("writeSharedLastActivity(Date.now())");
  const redirectIndex = loginHandler.indexOf("redirectToBetaIfRequested()");

  assert.ok(loginStart >= 0 && loginEnd > loginStart);
  assert.ok(tokenIndex >= 0);
  assert.ok(activityIndex > tokenIndex, "activity must reset after authentication succeeds");
  assert.ok(redirectIndex > activityIndex, "activity must reset before redirecting back to beta");
});

test("beta inactivity logout clears the expired shared timestamp", () => {
  const redirectStart = betaHtml.indexOf("function redirectToAdminLogin()");
  const redirectEnd = betaHtml.indexOf("function readBetaLastActivity()", redirectStart);
  const redirectHandler = betaHtml.slice(redirectStart, redirectEnd);

  assert.ok(redirectStart >= 0 && redirectEnd > redirectStart);
  assert.match(redirectHandler, /removeItem\(TOKEN_KEY\)/);
  assert.match(redirectHandler, /removeItem\(LAST_ACTIVITY_KEY\)/);
});

test("admin shell loads the admin script, and the server stamps its version from the file itself", () => {
  // the hand-bumped ?v= pinned here went stale the day the script changed; the server now stamps every portal
  // asset with its content hash (tests/portal-asset-stamp.unit.test.mjs), so any ?v= in the page is fine
  assert.match(adminHtml, /<script src="\/admin\/app\.js\?v=[^"]+"><\/script>/);
});
