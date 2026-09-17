import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const betaHtml = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));

test("admin beta logs out after 30 minutes without user activity", () => {
  assert.match(betaHtml, /INACTIVITY_TIMEOUT_MS\s*=\s*30\s*\*\s*60\s*\*\s*1000/);
  assert.match(betaHtml, /LAST_ACTIVITY_KEY\s*=\s*'churpay\.admin\.lastActivityAt'/);
  assert.match(betaHtml, /function startBetaInactivityWatch\(\)/);
  assert.match(betaHtml, /if\(!startBetaInactivityWatch\(\)\) return;/);
  assert.match(betaHtml, /window\.setInterval\(function\(\)[\s\S]*Date\.now\(\) - last >= INACTIVITY_TIMEOUT_MS/);
});

test("admin beta checks expiry before recording resumed activity", () => {
  const handlerStart = betaHtml.indexOf("function onBetaUserActivity()");
  const handlerEnd = betaHtml.indexOf("function onBetaVisibilityChange()", handlerStart);
  const activityHandler = betaHtml.slice(handlerStart, handlerEnd);
  assert.ok(handlerStart >= 0 && handlerEnd > handlerStart);
  assert.match(activityHandler, /Date\.now\(\) - activityAt >= INACTIVITY_TIMEOUT_MS/);
  assert.ok(
    activityHandler.indexOf("expireBetaSession()") < activityHandler.indexOf("writeBetaLastActivity(Date.now())"),
    "expiry must be checked before resumed activity can extend the session"
  );
});

test("admin beta synchronizes inactivity and logout across tabs", () => {
  assert.match(betaHtml, /window\.addEventListener\('storage',onBetaStorageActivity\)/);
  assert.match(betaHtml, /event\.key === TOKEN_KEY && !event\.newValue/);
  assert.match(betaHtml, /event\.key !== LAST_ACTIVITY_KEY/);
  assert.match(betaHtml, /document\.addEventListener\('visibilitychange',onBetaVisibilityChange\)/);
});
